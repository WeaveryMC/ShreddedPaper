#!/usr/bin/env python3
"""Startup WorldStore recovery across disposable multi-dimension JVMs.

A boots with an empty journal and restores nothing: each of the three default
dimensions must report MISSING, then one COMPLETE before Done. A's first
automatic snapshot then commits epoch 1, sequence 1 in every dimension while
the epoch-1 startup grant is still alive.

B starts from empty target directories before A's lease expires, waits for the
drain, restores version 1 at epoch 2, and automatically commits sequence 2 in
each dimension. B is killed before it can allocate sequence 3. A fresh A waits
for B's lease to drain, restores version 2 at epoch 3, and then the same local
world is restarted: it validates the latest snapshot with reused=true and adds
no commit.

The copied negative worlds contain divergent or partial Region files. Startup
must reject them without changing the copied target .mca files. Corrupt journal
copies must either be rejected by the primary's existing integrity check or
produce a Java startup failure without Done; primary rejection and an over-RPC
DATA_LOSS are reported separately.

Every process and temporary world, key, journal and log is disposable and
loopback-only. No real network or config is touched.
"""

import argparse
from collections import deque
from contextlib import ExitStack
import hashlib
import importlib.util
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import zlib


def load_region_helpers():
    """Load the existing Region runner even when Python runs with -I."""
    path = Path(__file__).resolve().with_name("test_worldstore_region.py")
    spec = importlib.util.spec_from_file_location("_loom_worldstore_region_startup", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load the WorldStore Region helpers from {path}")
    module = importlib.util.module_from_spec(spec)
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


REGION = load_region_helpers()
PROBE = REGION.PROBE
LEASE_SECONDS = PROBE.LEASE_SECONDS
RESTORED_LEASE_SECONDS = 180
# A also needs time for the first full-Region capture. Keep an independent test
# budget so a slow disk cannot make the first operation expire before admission.
SOURCE_LEASE_SECONDS = 90
# B needs time for three materializations, the initial world save and its first
# fixed-delay save after A's drain. This is a test budget, not a production lease
# extension; a fresh A must still wait for B to expire.
B_LEASE_SECONDS = 120
STARTUP_TIMEOUT_MILLIS = 240000
UNAVAILABLE_RESTORE_TIMEOUT_MILLIS = 5000
# The startup MISSING probe grants epoch 1. Auto-save must use that grant
# before it expires, then be stopped before its fixed delay can add sequence 2.
AUTO_SAVE_MILLIS = 12000
REGION_X, REGION_Z = REGION.REGION_X, REGION.REGION_Z
REGION_TEXT = f"{REGION_X},{REGION_Z}"
REGION_SIZE = REGION.REGION_SIZE
CHUNKS_PER_REGION = REGION.CHUNKS_PER_REGION
LOOPBACK = REGION.LOOPBACK
COMMAND = REGION.COMMAND
WORLDS = ("minecraft:overworld", "minecraft:the_nether", "minecraft:the_end")
WORLD_SET = set(WORLDS)
AUTO_SAVE_TIMEOUT = 180

MISSING = re.compile(r"LOOM_WORLDSTORE_STARTUP_MISSING world=(\S+) region=(\d+),(\d+)\b")
RESTORED = re.compile(
    r"LOOM_WORLDSTORE_STARTUP_RESTORED epoch=(\d+) writtenEpoch=(\d+) sequence=(\d+) "
    r"chunks=(\d+) reused=(true|false|0|1|yes|no) world=(\S+) region=(\d+),(\d+)\b")
COMPLETE = re.compile(r"LOOM_WORLDSTORE_STARTUP_COMPLETE targets=(\d+)\b")
FAILED = re.compile(r"LOOM_WORLDSTORE_STARTUP_FAILED\b(.*)$")
DONE = re.compile(r"Done \(")
COMMITTED = re.compile(
    r"LOOM_WORLDSTORE_COMMITTED epoch=(\d+) sequence=(\d+) fixture=(\w+) world=(\S+) "
    r"region=(\d+),(\d+) chunks=(\d+) operation=([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\b")


class StartupObservation:
    def __init__(self):
        self.done_index = None
        self.complete = None
        self.complete_index = None
        self.missing = {}
        self.restored = {}
        self.early_auto_save = []


def file_digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def target_region_files(directory):
    """Map the actual Paper 26.3 dimension storage folders to target Region files."""
    world = directory / "world"
    if not world.is_dir():
        raise RuntimeError(f"the disposable world directory is missing: {world}")
    filename = f"r.{(REGION_X * REGION_SIZE) >> 5}.{(REGION_Z * REGION_SIZE) >> 5}.mca"
    found = {}
    for path in world.rglob(filename):
        if path.parent.name != "region":
            continue
        relative = path.relative_to(world)
        storage = relative.parts[:-2]
        if storage in ((), ("dimensions", "minecraft", "overworld")):
            dimension = "minecraft:overworld"
        elif storage in (("DIM-1",), ("dimensions", "minecraft", "the_nether")):
            dimension = "minecraft:the_nether"
        elif storage in (("DIM1",), ("dimensions", "minecraft", "the_end")):
            dimension = "minecraft:the_end"
        else:
            raise RuntimeError(f"unsupported Paper 26.3 Region layout: {relative}")
        if dimension in found:
            raise RuntimeError(f"multiple {dimension} target Region files: {found[dimension]} and {path}")
        found[dimension] = path
    if set(found) != WORLD_SET:
        raise RuntimeError(
            f"the actual Paper 26.3 dimension layout exposed {sorted(found)}; expected {sorted(WORLD_SET)}")
    return found


def assert_region_slots(path):
    with path.open("rb") as source:
        header = source.read(4096)
    if len(header) != 4096:
        raise RuntimeError(f"truncated Region file header: {path}")
    offsets = [int.from_bytes(header[index:index + 4], "big") for index in range(0, 4096, 4)]
    occupied = {slot for slot, offset in enumerate(offsets) if offset != 0}
    expected = {x + z * 32 for x in range(REGION_SIZE) for z in range(REGION_SIZE)}
    if occupied != expected:
        raise RuntimeError(
            f"Region file {path} has {len(occupied)} occupied slots; expected exactly "
            f"{CHUNKS_PER_REGION} ({sorted(expected)[:4]}...{sorted(expected)[-4:]})")
    return path


def assert_all_dimensions(directory):
    files = target_region_files(directory)
    for dimension in WORLDS:
        assert_region_slots(files[dimension])
    return files


def write_configuration(directory, node, address, auto_save_millis, lease_seconds,
                        restore_timeout_millis=STARTUP_TIMEOUT_MILLIS):
    REGION.write_server_configuration(directory, node, address, auto_save_millis, lease_seconds)
    with (directory / "shreddedpaper.yml").open("a") as config:
        config.write(f'  world-store-auto-restore-regions: ["{REGION_TEXT}"]\n')
        config.write(f"  world-store-auto-restore-timeout-millis: {restore_timeout_millis}\n")


def mutate_divergent(path):
    """Replace a block palette entry with an equal-length valid ID in a copied zlib chunk."""
    data = bytearray(path.read_bytes())
    if len(data) < 8192:
        raise RuntimeError(f"cannot make a divergent target from a tiny Region file: {path}")
    entries = [int.from_bytes(data[index:index + 4], "big") for index in range(0, 4096, 4)]
    replacements = (
        (b"\x00\x0fminecraft:stone", b"\x00\x0fminecraft:glass"),
        (b"\x00\x14minecraft:netherrack", b"\x00\x14minecraft:blackstone"),
        (b"\x00\x13minecraft:end_stone", b"\x00\x13minecraft:deepslate"),
    )
    for original, replacement in replacements:
        assert len(original) == len(replacement), "palette replacements must preserve NBT byte lengths"
        for entry in entries:
            if entry == 0:
                continue
            # Region header entries are a 3-byte sector location plus a 1-byte sector count.
            sector = entry >> 8
            count = entry & 0xFF
            if sector == 0 or count == 0:
                continue
            offset = sector * 4096
            allocated = count * 4096
            if offset + allocated > len(data):
                continue
            length = int.from_bytes(data[offset:offset + 4], "big")
            if length <= 1 or 4 + length > allocated:
                continue
            compression = data[offset + 4]
            if compression != 2:  # zlib
                continue
            compressed = bytes(data[offset + 5:offset + 4 + length])
            try:
                chunk = zlib.decompress(compressed)
            except zlib.error:
                continue
            if original not in chunk:
                continue
            changed = chunk.replace(original, replacement)
            if changed == chunk or len(changed) != len(chunk):
                continue
            for level in (9, 6, 4, 1):
                recompressed = zlib.compress(changed, level)
                new_length = 1 + len(recompressed)
                if 4 + new_length > allocated:
                    continue
                record = struct.pack(">I", new_length) + b"\x02" + recompressed
                data[offset:offset + allocated] = record + b"\0" * (allocated - len(record))
                path.write_bytes(data)
                proof = zlib.decompress(bytes(data[offset + 5:offset + 4 + new_length]))
                if replacement not in proof or original in proof:
                    raise RuntimeError(f"divergent chunk did not persist a valid equal-length palette edit: {path}")
                return
    raise RuntimeError(
        f"no zlib chunk in {path} contained a supported equal-length palette string in its original sectors")


def mutate_partial(path):
    """Keep half of the 8x8 header slots in a disposable copy."""
    expected = sorted(x + z * 32 for x in range(REGION_SIZE) for z in range(REGION_SIZE))
    with path.open("r+b") as target:
        header = bytearray(target.read(4096))
        if len(header) != 4096:
            raise RuntimeError(f"truncated Region file header: {path}")
        for slot in expected[len(expected) // 2:]:
            header[slot * 4:slot * 4 + 4] = b"\0\0\0\0"
        target.seek(0)
        target.write(header)


def await_startup(child, seconds=240):
    observation = StartupObservation()
    index = 0
    for line in child.lines(seconds, 0):
        index += 1
        text = line.rstrip("\r\n")
        failure = FAILED.search(text)
        if failure is not None:
            raise RuntimeError(f"{child.log.name}: {text.strip()}")
        missing = MISSING.search(text)
        if missing is not None:
            world = missing.group(1)
            if world in observation.missing:
                raise RuntimeError(f"{child.log.name}: duplicate startup MISSING for {world}")
            observation.missing[world] = (index, int(missing.group(2)), int(missing.group(3)))
        restored = RESTORED.search(text)
        if restored is not None:
            world = restored.group(6)
            if world in observation.restored:
                raise RuntimeError(f"{child.log.name}: duplicate startup RESTORED for {world}")
            observation.restored[world] = (
                index, int(restored.group(1)), int(restored.group(2)), int(restored.group(3)),
                int(restored.group(4)), restored.group(5).lower(), int(restored.group(7)),
                int(restored.group(8)))
        complete = COMPLETE.search(text)
        if complete is not None:
            if observation.complete is not None:
                raise RuntimeError(f"{child.log.name}: duplicate startup COMPLETE")
            observation.complete = int(complete.group(1))
            observation.complete_index = index
        elif observation.complete is None and (
                "LOOM_WORLDSTORE_AUTO_SAVE" in text or "LOOM_WORLDSTORE_COMMITTED" in text):
            observation.early_auto_save.append(text.strip())
        if DONE.search(text):
            observation.done_index = index
            break
    if observation.done_index is None:
        raise RuntimeError(f"timed out after {seconds}s waiting for Done ( in {child.log.name}")
    return observation


def validate_startup(observation, expected_missing, expected_restored):
    if observation.early_auto_save:
        raise RuntimeError(
            "automatic save activity was logged before startup COMPLETE: "
            f"{observation.early_auto_save[0]}")
    if observation.complete is None or observation.complete_index is None:
        raise RuntimeError("startup logged Done without LOOM_WORLDSTORE_STARTUP_COMPLETE")
    if observation.complete != len(WORLDS):
        raise RuntimeError(f"startup COMPLETE targets={observation.complete}; expected {len(WORLDS)}")
    event_indexes = [value[0] for value in observation.missing.values()]
    event_indexes.extend(value[0] for value in observation.restored.values())
    if event_indexes and max(event_indexes) >= observation.complete_index:
        raise RuntimeError("startup COMPLETE was logged before a target record")
    if observation.complete_index >= observation.done_index:
        raise RuntimeError("startup COMPLETE was not logged before Done (")

    missing_worlds = set(observation.missing)
    if missing_worlds != set(expected_missing):
        raise RuntimeError(f"startup MISSING worlds={sorted(missing_worlds)}; expected {sorted(expected_missing)}")
    for world, (_, x, z) in observation.missing.items():
        if (x, z) != (REGION_X, REGION_Z):
            raise RuntimeError(f"startup MISSING used Region {x},{z} for {world}")

    restored_worlds = set(observation.restored)
    if restored_worlds != set(expected_restored):
        raise RuntimeError(f"startup RESTORED worlds={sorted(restored_worlds)}; "
                           f"expected {sorted(expected_restored)}")
    for world, expected in expected_restored.items():
        (_, epoch, written_epoch, sequence, chunks, reused, x, z) = observation.restored[world]
        if (epoch, written_epoch, sequence, chunks, reused, x, z) != (
                expected[0], expected[1], expected[2], CHUNKS_PER_REGION, expected[3], REGION_X, REGION_Z):
            raise RuntimeError(
                f"startup RESTORED for {world} was epoch={epoch} writtenEpoch={written_epoch} "
                f"sequence={sequence} chunks={chunks} reused={reused} region={x},{z}; "
                f"expected {expected[0]}/{expected[1]}/{expected[2]} chunks={CHUNKS_PER_REGION} "
                f"reused={expected[3]} region={REGION_TEXT}")


def await_failure(child, seconds=180, exit_seconds=90):
    failure = None
    done = None
    try:
        for line in child.lines(seconds, 0):
            text = line.rstrip("\r\n")
            if DONE.search(text):
                done = text.strip()
                break
            if FAILED.search(text):
                failure = text.strip()
                break
    except RuntimeError:
        # The process may exit immediately after writing its failure record.
        pass

    if done is not None:
        raise RuntimeError(f"{child.log.name} logged Done before a startup failure: {done}")
    text = child.log.read_text(errors="replace")
    if failure is None:
        for line in text.splitlines():
            if DONE.search(line):
                raise RuntimeError(f"{child.log.name} logged Done without the expected startup failure")
            if FAILED.search(line):
                failure = line.strip()
                break
    if failure is None:
        raise RuntimeError(f"{child.log.name} did not log LOOM_WORLDSTORE_STARTUP_FAILED")

    if child.process.poll() is None:
        try:
            code = child.process.wait(timeout=exit_seconds)
        except subprocess.TimeoutExpired:
            raise RuntimeError(
                f"{child.log.name} logged a startup failure but stayed alive for {exit_seconds}s; "
                "the log was preserved instead of killing it before it could finish")
    else:
        code = child.process.returncode
    final = child.log.read_text(errors="replace")
    if DONE.search(final):
        raise RuntimeError(f"{child.log.name} eventually logged Done after a startup failure")
    if COMPLETE.search(final):
        raise RuntimeError(f"{child.log.name} logged COMPLETE despite a startup failure")
    return failure, code, final


def wait_for_commits(child, epoch, sequence, seconds=AUTO_SAVE_TIMEOUT):
    found = {}
    last_failure = None
    for line in child.lines(seconds, 0):
        text = line.rstrip("\r\n")
        match = COMMITTED.search(text)
        if match is not None:
            commit_epoch, commit_sequence, fixture, world, x, z, chunks = (
                int(match.group(1)), int(match.group(2)), match.group(3).lower(), match.group(4),
                int(match.group(5)), int(match.group(6)), int(match.group(7)))
            if world not in WORLD_SET:
                raise RuntimeError(f"automatic save used an unexpected world: {text.strip()}")
            if world in found:
                raise RuntimeError(f"{world} allocated more than one automatic sequence: {text.strip()}")
            if (commit_epoch, commit_sequence, fixture, x, z, chunks) != (
                    epoch, sequence, "checkpoint", REGION_X, REGION_Z, CHUNKS_PER_REGION):
                raise RuntimeError(
                    f"automatic save was epoch={commit_epoch} sequence={commit_sequence} "
                    f"fixture={fixture} region={x},{z} chunks={chunks}; "
                    f"expected epoch={epoch} sequence={sequence} checkpoint {REGION_TEXT} "
                    f"chunks={CHUNKS_PER_REGION}: {text.strip()}")
            found[world] = time.monotonic()
            print(f"{child.log.name}: {world} auto-saved epoch={epoch} sequence={sequence}", flush=True)
            if len(found) == len(WORLDS):
                return found
        if "LOOM_WORLDSTORE_AUTO_SAVE_FAILED" in text:
            last_failure = text.strip()
    detail = f"; last automatic-save failure: {last_failure}" if last_failure else ""
    raise RuntimeError(f"timed out after {seconds}s waiting for three automatic commit receipts{detail}")


def freeze_auto_save(child):
    """Wait for admitted work, then prevent every fixed-delay follow-up."""
    REGION.send_message(child, f"{COMMAND} pause-region-auto-save", REGION.AUTO_SAVE_PAUSED, 60,
                        tolerate_failures=True)
    REGION.send_message(child, f"{COMMAND} stop-region-auto-save", REGION.AUTO_SAVE_STOPPED, 30,
                        tolerate_failures=True)


def stop_server(child, timeout=90):
    if child.process.poll() is None:
        try:
            child.command("stop")
        except BrokenPipeError:
            pass
    try:
        code = child.process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"{child.log.name} did not shut down within {timeout}s")
    if code != 0:
        raise RuntimeError(f"{child.log.name} did not shut down cleanly: {code}")
    return code


def audit_commits(log, epoch, sequence):
    records = []
    for line in log.read_text(errors="replace").splitlines():
        match = COMMITTED.search(line)
        if match is None:
            continue
        records.append((
            int(match.group(1)), int(match.group(2)), match.group(3).lower(), match.group(4),
            int(match.group(5)), int(match.group(6)), int(match.group(7))))
    if len(records) != len(WORLDS):
        raise RuntimeError(f"{log.name} contains {len(records)} commit receipts; expected {len(WORLDS)}: {records}")
    if {record[3] for record in records} != WORLD_SET:
        raise RuntimeError(f"{log.name} commit receipts cover {sorted(record[3] for record in records)}")
    for record in records:
        if record != (epoch, sequence, "checkpoint", record[3], REGION_X, REGION_Z, CHUNKS_PER_REGION):
            raise RuntimeError(f"{log.name} has an unexpected commit receipt: {record}")
    return records


def assert_no_commits(log):
    for line in log.read_text(errors="replace").splitlines():
        if COMMITTED.search(line) is not None:
            raise RuntimeError(f"{log.name} allocated a WorldStore sequence unexpectedly: {line.strip()}")


def build_sidecar_launcher(launch, binaries, keys, address):
    def sidecar(node):
        child = launch(
            [binaries["loom-sidecar"], "--identity", str(keys[node]), "--node-id", node,
             "--authority", address, "--listen", LOOPBACK, "--grpc", "127.0.0.1:0"],
            f"{node}-sidecar.log")
        grpc_address = child.startup()["grpc_address"]
        host, _, port = grpc_address.rpartition(":")
        if host != "127.0.0.1" or not port.isdigit() or int(port) == 0:
            raise RuntimeError(f"{node} did not advertise a loopback ephemeral gRPC address")
        return grpc_address
    return sidecar


def run(args, root, children):
    binaries = REGION.build_binaries(args.loom, root)
    keys, allow = REGION.worker_identities(binaries, root)

    with ExitStack() as stack:
        def launch(command, log_name, cwd=None, console=False):
            child = PROBE.Child(command, root / log_name, cwd=cwd, console=console)
            children.append(child)
            stack.callback(child.close)
            return child

        def primary(listen, log_name, store=None, journal=None):
            store = root / "leases" if store is None else store
            journal = root / "journal" if journal is None else journal
            return launch(
                [binaries["loom-coordinator"], "serve-region-authority",
                 "--store", str(store), "--world-store", str(journal),
                 "--identity", str(keys["coordinator"]), "--listen", listen, *allow],
                log_name)

        def server(directory, node, address, auto_save_millis, lease_seconds, log_name,
                   restore_timeout_millis=STARTUP_TIMEOUT_MILLIS):
            if not directory.exists():
                directory.mkdir()
            write_configuration(directory, node, address, auto_save_millis, lease_seconds,
                                restore_timeout_millis)
            if args.vanilla_jar:
                cache = directory / "cache"
                cache.mkdir(exist_ok=True)
                cached_jar = cache / "mojang_26.3.jar"
                if not cached_jar.exists():
                    shutil.copyfile(args.vanilla_jar, cached_jar)
            return launch(
                [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
                 "-jar", str(args.paperclip), "--nogui"],
                log_name, cwd=directory, console=True)

        coordinator = primary(LOOPBACK, "primary.log")
        startup = coordinator.startup()
        address = next(
            item for item in startup["listen_addresses"] if item.startswith("/ip4/127.0.0.1/udp/"))
        if not re.fullmatch(r"/ip4/127\.0\.0\.1/udp/[1-9]\d*/quic-v1/p2p/[^/]+", address):
            raise RuntimeError("the primary did not advertise its disposable loopback endpoint")
        bind_address = address.split("/p2p/", 1)[0]
        print(f"primary listening at {address}", flush=True)
        sidecar = build_sidecar_launcher(launch, binaries, keys, address)
        address_a = sidecar("node-a")
        address_b = sidecar("node-b")

        # A starts with empty local targets and an empty journal. Every dimension
        # must obtain the epoch-1 MISSING probe, then one COMPLETE before Done.
        a_directory = root / "node-a"
        a = server(a_directory, "node-a", address_a, AUTO_SAVE_MILLIS, SOURCE_LEASE_SECONDS,
                   "node-a-minecraft.log")
        a_observation = await_startup(a)
        validate_startup(a_observation, WORLD_SET, {})
        print("A startup: three dimensions are empty in both local target and primary journal", flush=True)

        # The startup grant is epoch 1. The first fixed-delay auto-save must
        # still write as epoch 1, sequence 1 in every dimension.
        a_commits = wait_for_commits(a, 1, 1)
        freeze_auto_save(a)
        last_a_commit = max(a_commits.values())
        if time.monotonic() >= last_a_commit + SOURCE_LEASE_SECONDS:
            raise RuntimeError("A's epoch-1 automatic saves did not finish inside the startup lease window")

        # Start B while A's last grant is still alive so its startup restore has
        # to wait for the drain and retry within the bounded restore timeout.
        b_directory = root / "node-b"
        b = server(b_directory, "node-b", address_b, AUTO_SAVE_MILLIS, B_LEASE_SECONDS,
                   "node-b-minecraft.log")
        if time.monotonic() >= last_a_commit + SOURCE_LEASE_SECONDS:
            raise RuntimeError("B missed the pre-expiry startup window")
        print("B started before A's lease drained", flush=True)
        a.crash()
        audit_commits(a.log, 1, 1)

        b_observation = await_startup(b)
        validate_startup(b_observation, set(), {world: (2, 1, 1, "false") for world in WORLDS})
        assert_all_dimensions(b_directory)
        print("B startup restored v1 at epoch 2 in all three dimensions", flush=True)

        b_commits = wait_for_commits(b, 2, 2)
        freeze_auto_save(b)
        audit_commits(b.log, 2, 2)
        last_b_commit = max(b_commits.values())
        b.crash()
        print("B was killed after sequence 2; no sequence 3 was admitted", flush=True)

        # A fresh JVM owns empty targets and starts before B's grant expires.
        # Its startup must wait for the drain and restore v2 at epoch 3.
        recovery_directory = root / "node-a-recovery"
        recovery = server(recovery_directory, "node-a", address_a, 0, RESTORED_LEASE_SECONDS,
                          "node-a-recovery-minecraft.log")
        if time.monotonic() >= last_b_commit + B_LEASE_SECONDS:
            raise RuntimeError("the fresh A missed B's pre-expiry startup window")
        recovery_observation = await_startup(recovery)
        validate_startup(recovery_observation, set(), {world: (3, 2, 2, "false") for world in WORLDS})
        assert_all_dimensions(recovery_directory)
        stop_server(recovery)
        assert_no_commits(recovery.log)
        print("fresh A startup restored v2 at epoch 3 in all three dimensions", flush=True)

        # Keep a disposable v2 fixture before restarting the same local world.
        fixture_directory = root / "fixture-v2"
        shutil.copytree(recovery_directory, fixture_directory,
                        ignore=shutil.ignore_patterns("logs"))

        # A same-node restart inside the long-lived grant must validate the
        # local v2 Region files and report reused=true without another commit.
        local_restart = server(recovery_directory, "node-a", address_a, 0, RESTORED_LEASE_SECONDS,
                               "node-a-local-restart.log")
        restart_observation = await_startup(local_restart)
        validate_startup(restart_observation, set(), {world: (3, 2, 2, "true") for world in WORLDS})
        assert_all_dimensions(recovery_directory)
        stop_server(local_restart)
        assert_no_commits(local_restart.log)
        print("same local world restart validated v2 with reused=true and no commit", flush=True)

        # Negative target copies must be rejected without touching their .mca
        # files. Mutations happen only in copied disposable worlds.
        for label, mutation in (("divergent", mutate_divergent), ("partial", mutate_partial)):
            negative_directory = root / f"negative-{label}"
            shutil.copytree(fixture_directory, negative_directory)
            files = target_region_files(negative_directory)
            for dimension in WORLDS:
                mutation(files[dimension])
            before = {dimension: file_digest(files[dimension]) for dimension in WORLDS}

            negative = server(negative_directory, "node-a", address_a, 0, RESTORED_LEASE_SECONDS,
                              f"node-a-negative-{label}.log")
            failure, exit_code, text = await_failure(negative)
            if exit_code != 70:
                raise RuntimeError(f"{label} target startup failure exited with {exit_code}; expected 70")
            if FAILED.search(failure) is None:
                raise RuntimeError(f"{label} target did not preserve its startup failure token")
            for dimension in WORLDS:
                path = files[dimension]
                if not path.exists() or file_digest(path) != before[dimension]:
                    raise RuntimeError(f"{label} startup overwrote the {dimension} target .mca: {path}")
            assert_no_commits(negative.log)
            print(f"{label} target rejected: exit={exit_code} failure={failure}", flush=True)

        # Stop the good primary before copying a byte-for-byte journal. The
        # copied lease grants still name node-a at epoch 3 for the Java path.
        coordinator.close()
        for label, corrupt in (("payload", REGION.corrupt_payload), ("database", REGION.corrupt_database)):
            lease_copy = root / f"leases-corrupt-{label}"
            journal_copy = root / f"journal-corrupt-{label}"
            shutil.copytree(root / "leases", lease_copy)
            shutil.copytree(root / "journal", journal_copy)
            corrupt(journal_copy)

            damaged = primary(bind_address, f"primary-corrupt-{label}.log",
                              store=lease_copy, journal=journal_copy)
            try:
                damaged.startup()
            except RuntimeError as exception:
                if damaged.process.poll() is None:
                    try:
                        damaged.process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        damaged.close()
                        raise RuntimeError(
                            f"the {label}-damaged primary neither started nor exited: {exception}")
                evidence = REGION.CORRUPTION.search(damaged.log.read_text(errors="replace"))
                if evidence is None:
                    raise RuntimeError(
                        f"the {label}-damaged primary exited without journal-corruption evidence: {exception}")
                print(f"{label} corruption: primary integrity check rejected the journal at startup "
                      f"(no Java RPC DATA_LOSS claim)", flush=True)
                unavailable_directory = root / f"unavailable-{label}-target"
                unavailable = server(
                    unavailable_directory, "node-a", address_a, 0, RESTORED_LEASE_SECONDS,
                    f"node-a-unavailable-{label}.log",
                    restore_timeout_millis=UNAVAILABLE_RESTORE_TIMEOUT_MILLIS)
                failure, exit_code, text = await_failure(unavailable)
                if exit_code != 70:
                    raise RuntimeError(
                        f"the {label}-unavailable Java startup exited with {exit_code}; expected 70")
                if FAILED.search(failure) is None:
                    raise RuntimeError(f"{label}-unavailable Java startup did not keep its failure token")
                assert_no_commits(unavailable.log)
                print(f"{label} corruption: primary refused to open; Java with a "
                      f"{UNAVAILABLE_RESTORE_TIMEOUT_MILLIS} ms recovery timeout failed as unavailable "
                      f"authority (exit=70, no Done; not RPC DATA_LOSS): {failure}", flush=True)
                damaged.close()
                continue

            # The primary accepted the damaged store: the Java startup path must
            # still fail closed. Only call it DATA_LOSS when that token is logged.
            print(f"{label} corruption: primary opened; attempting Java startup restore", flush=True)
            time.sleep(3)
            target_directory = root / f"corrupt-{label}-target"
            target = server(target_directory, "node-a", address_a, 0, RESTORED_LEASE_SECONDS,
                            f"node-a-corrupt-{label}.log")
            failure, exit_code, text = await_failure(target)
            if exit_code != 70:
                raise RuntimeError(
                    f"{label}-damaged Java startup failure exited with {exit_code}; expected 70")
            evidence = REGION.CORRUPTION.search(failure) or REGION.CORRUPTION.search(text)
            if evidence is None:
                evidence = REGION.CORRUPTION.search(damaged.log.read_text(errors="replace"))
            if evidence is None:
                raise RuntimeError(
                    f"{label}-damaged Java startup failed without journal-corruption evidence: {failure}")
            assert_no_commits(target.log)
            data_loss = re.search(r"DATA_LOSS|data loss", text + "\n" + failure)
            classification = "Java over-RPC DATA_LOSS" if data_loss else "Java startup rejection (no DATA_LOSS token)"
            print(f"{label} corruption: {classification}; exit={exit_code} failure={failure}", flush=True)
            damaged.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("java", nargs="?", default="java")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True),
                        help="optional local base jar, verified by Paperclip")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="loom-worldstore-startup-") as directory:
        root = Path(directory)
        children = []
        try:
            run(args, root, children)
        except Exception:
            for child in children:
                with child.log.open(errors="replace") as log:
                    print(f"--- {child.log.name} ---", flush=True)
                    print("".join(deque(log, maxlen=200)), flush=True)
            raise
        if any(child.process.poll() is None for child in children):
            raise RuntimeError("a disposable process was not reaped")
    if root.exists():
        raise RuntimeError("temporary test files were not removed")
    print("PASS: startup missing/restore/complete ordering, epoch-1 auto-save, drained takeover, "
          "reused local validation, negative target rejection, and corrupt-journal fail-closed "
          "behavior; cleanup complete")


if __name__ == "__main__":
    main()
