#!/usr/bin/env python3
"""Full-Region WorldStore acceptance across disposable, seed-fixed JVMs.

A commits automatic version 1 of Region 100,100. The primary is killed and the
same operation is retried exactly; repeated manual saves must reuse the original
sequence. B then owns epoch 2, rejects a stale A write, restores all 64 chunks
twice, and automatically commits version 2. After B is killed, a fresh JVM
restores version 2 at epoch 3. Finally, damaged copies of the journal must be
refused by primary startup or restore, never reported as a successful restore.

All worlds are empty and disposable, every listener is on an ephemeral loopback
port, and both the processes and the temporary directory are removed on exit.
"""

import argparse
from collections import deque
from contextlib import ExitStack
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time


def load_probe():
    """Load the existing probe module even when Python runs with -I."""
    path = Path(__file__).resolve().with_name("test_worldstore_probe.py")
    spec = importlib.util.spec_from_file_location("_loom_worldstore_probe", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load the WorldStore probe helpers from {path}")
    module = importlib.util.module_from_spec(spec)
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


PROBE = load_probe()
LEASE_SECONDS = PROBE.LEASE_SECONDS
REGION = PROBE.REGION
REGION_X, REGION_Z = (int(value) for value in REGION.split())
REGION_SIZE = 8
CHUNKS_PER_REGION = REGION_SIZE * REGION_SIZE
COMMAND = "loom-worldstore-probe"
LOOPBACK = "/ip4/127.0.0.1/udp/0/quic-v1"
AUTO_SAVE_MILLIS_A = 60000
AUTO_SAVE_MILLIS_B = 1000
LEVEL_SEED = "848269240"

COMMITTED = re.compile(
    r"LOOM_WORLDSTORE_COMMITTED epoch=(\d+) sequence=(\d+) fixture=(\w+)\b"
    r" world=minecraft:overworld\b.*?\boperation=([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\b")
RESTORED = re.compile(
    r"LOOM_WORLDSTORE_REGION_RESTORED epoch=(\d+) writtenEpoch=(\d+) sequence=(\d+) "
    r"chunks=(\d+) reused=([A-Za-z0-9_-]+)")
STATUS = re.compile(r"LOOM_WORLDSTORE_STATUS sequence=(\d+) epoch=(\d+) writer=(\S+)")
STALE = re.compile(r"LOOM_WORLDSTORE_STALE_REJECTED epoch=(\d+)\b.*?\bstatus=([^,\s]+)")
AUTO_SAVE_PAUSED = re.compile(r"LOOM_WORLDSTORE_AUTO_SAVE_PAUSED\b")
AUTO_SAVE_RESUMED = re.compile(r"LOOM_WORLDSTORE_AUTO_SAVE_RESUMED\b")
AUTO_SAVE_STOPPED = re.compile(r"LOOM_WORLDSTORE_AUTO_SAVE_STOPPED\b")
FAILURE = re.compile(r"LOOM_WORLDSTORE_[A-Z_]*FAILED")
TRANSIENT = re.compile(
    r"UNAVAILABLE|DEADLINE_EXCEEDED|RESOURCE_EXHAUSTED|Unavailable|DeadlineExceeded|"
    r"connection|Connection|reconnect|timed out|timeout", re.IGNORECASE)
CORRUPTION = re.compile(
    r"corrupt|checksum|digest|damaged|unexpected EOF|invalid database|truncat|"
    r"out of bounds|invalid page|out of range|DATA_LOSS|data loss|too small|"
    r"file size|page size|freelist", re.IGNORECASE)


def receipt(match):
    epoch, sequence, fixture, operation = (
        int(match.group(1)), int(match.group(2)), match.group(3).lower(), match.group(4).lower())
    if fixture not in ("checkpoint", "stone", "gold"):
        raise RuntimeError(f"unexpected WorldStore fixture in log: {fixture}")
    return epoch, sequence, fixture, operation


def restored(match):
    epoch, written_epoch, sequence, chunks = (int(match.group(index)) for index in range(1, 5))
    reused_text = match.group(5).lower()
    reused = reused_text not in ("false", "0", "no")
    return epoch, written_epoch, sequence, chunks, reused


def wait_message(child, pattern, seconds, offset=0, tolerate_failures=False):
    failures = []
    for line in child.lines(seconds, offset):
        match = pattern.search(line)
        if match is not None:
            return match
        if FAILURE.search(line) is not None:
            if not tolerate_failures:
                raise RuntimeError(f"{child.log.name}: {line.strip()}")
            failures.append(line.strip())
    detail = f"; last failure: {failures[-1]}" if failures else ""
    raise RuntimeError(
        f"timed out after {seconds}s waiting for {pattern.pattern} in {child.log.name}{detail}")


def send_message(child, command, pattern, seconds, tolerate_failures=False):
    offset = child.log.stat().st_size
    child.command(command)
    return wait_message(child, pattern, seconds, offset, tolerate_failures)


def command_outcome(child, command, pattern, seconds):
    """Return ('matched', Match), ('failed', line), or ('timeout', '')."""
    offset = child.log.stat().st_size
    child.command(command)
    for line in child.lines(seconds, offset):
        match = pattern.search(line)
        if match is not None:
            return "matched", match
        if FAILURE.search(line) is not None:
            return "failed", line.strip()
    return "timeout", ""


def rejected_restore(child, command, timeout=120):
    """Require a failure, retrying only transport-level failures."""
    deadline = time.monotonic() + timeout
    last = "no attempt"
    while time.monotonic() < deadline:
        offset = child.log.stat().st_size
        child.command(command)
        failure = None
        seconds = min(30.0, max(1.0, deadline - time.monotonic()))
        for line in child.lines(seconds, offset):
            if RESTORED.search(line) is not None:
                raise RuntimeError(f"{child.log.name} reported a successful restore: {line.strip()}")
            if FAILURE.search(line) is not None:
                failure = line.strip()
                break
        if failure is None:
            last = "timed out waiting for a failure"
        elif TRANSIENT.search(failure) is not None:
            last = failure
        else:
            return failure
        time.sleep(1)
    raise RuntimeError(f"{child.log.name} did not reject the restore within the deadline: {last}")


def region_status(child, timeout=60):
    command = f"{COMMAND} region-status {REGION}"
    deadline = time.monotonic() + timeout
    last = "no attempt"
    while time.monotonic() < deadline:
        remaining = max(1.0, min(20.0, deadline - time.monotonic()))
        kind, value = command_outcome(child, command, STATUS, remaining)
        if kind == "matched":
            return int(value.group(1)), int(value.group(2)), value.group(3)
        if kind == "failed":
            last = value
            if TRANSIENT.search(value) is None:
                raise RuntimeError(f"Region status was rejected: {value}")
        else:
            last = "timed out waiting for a status record"
        time.sleep(1)
    raise RuntimeError(f"Region status did not complete: {last}")


def exact_retry(child, operation, fixture, timeout=180):
    command = f"{COMMAND} save-region {REGION} {operation} 0 {fixture}"
    deadline = time.monotonic() + timeout
    last = "no attempt"
    while time.monotonic() < deadline:
        remaining = max(1.0, min(20.0, deadline - time.monotonic()))
        kind, value = command_outcome(child, command, COMMITTED, remaining)
        if kind == "matched":
            return value
        if kind == "failed":
            last = value
            if TRANSIENT.search(value) is None:
                raise RuntimeError(f"exact WorldStore retry was rejected: {value}")
        else:
            last = "timed out waiting for a receipt"
        time.sleep(1)
    raise RuntimeError(f"exact WorldStore retry did not finish: {last}")


def region_file(directory):
    chunk_x = REGION_X * REGION_SIZE
    chunk_z = REGION_Z * REGION_SIZE
    file_x = chunk_x >> 5
    file_z = chunk_z >> 5
    # Audit only Overworld CHUNK_DATA. Entity/POI stores and other dimensions use
    # the same filename but have independent Region sequences and semantics.
    world = directory / "world"
    if not world.exists():
        return None
    paths = [path for path in world.rglob(f"r.{file_x}.{file_z}.mca")
             if path.parent.name == "region" and "DIM-1" not in path.parts and "DIM1" not in path.parts]
    if len(paths) > 1:
        raise RuntimeError(f"multiple Overworld chunk Region files in {world}: {paths}")
    return paths[0] if paths else None


def assert_region_file(directory):
    path = region_file(directory)
    if path is None:
        raise RuntimeError(f"the restored Region file is missing under {directory}")
    data = path.read_bytes()
    if len(data) < 4096:
        raise RuntimeError(f"truncated Region file header: {path}")
    offsets = [int.from_bytes(data[index:index + 4], "big") for index in range(0, 4096, 4)]
    occupied = {slot for slot, offset in enumerate(offsets) if offset != 0}
    # Region (100,100) starts at chunk (800,800), so all eight by eight local
    # slots in file r.25.25.mca must be present and nothing else may be.
    expected = {x + z * 32 for x in range(REGION_SIZE) for z in range(REGION_SIZE)}
    if occupied != expected:
        raise RuntimeError(
            f"Region file {path} has {len(occupied)} occupied slots; expected exactly "
            f"{CHUNKS_PER_REGION} ({sorted(expected)[:4]}...{sorted(expected)[-4:]})")
    return path


def all_receipts(child):
    found = []
    for line in child.log.read_text(errors="replace").splitlines():
        match = COMMITTED.search(line)
        if match is not None:
            found.append(receipt(match))
    return found


def suspend(child):
    if child.process.poll() is not None:
        raise RuntimeError(f"{child.log.name} exited before it could be suspended")
    os.kill(child.process.pid, signal.SIGSTOP)


def resume(child):
    if child.process.poll() is None:
        try:
            os.kill(child.process.pid, signal.SIGCONT)
        except ProcessLookupError:
            pass


def write_server_configuration(directory, node, address, auto_save_millis, lease_seconds=LEASE_SECONDS):
    (directory / "eula.txt").write_text("eula=true\n")
    (directory / "server.properties").write_text(
        "server-ip=127.0.0.1\nserver-port=0\nonline-mode=false\nenable-query=false\n"
        f"enable-rcon=false\nlevel-name=world\nlevel-seed={LEVEL_SEED}\n"
        "view-distance=2\nsimulation-distance=2\nmax-players=1\n")
    (directory / "shreddedpaper.yml").write_text(
        "loom:\n"
        "  enabled: false\n"
        "  world-store-probe-enabled: true\n"
        f"  world-store-auto-save-interval-millis: {auto_save_millis}\n"
        f"  world-store-auto-save-regions: [\"{REGION_X},{REGION_Z}\"]\n"
        f"  node-id: '{node}'\n"
        f"  sidecar-address: '{address}'\n"
        f"  lease-duration-millis: {lease_seconds * 1000}\n"
        "  rpc-timeout-millis: 5000\n")


def build_binaries(loom, root):
    go = shutil.which("go")
    if go is None:
        raise RuntimeError("Go is required to build the test sidecars and primary")
    binaries = {}
    for name in ("loom-coordinator", "loom-sidecar", "loom-transport"):
        path = root / name
        subprocess.run(
            [go, "-C", str(loom), "build", "-o", str(path), f"./cmd/{name}"],
            check=True, timeout=180, env=dict(os.environ, CGO_ENABLED="0"))
        binaries[name] = str(path)
    return binaries


def worker_identities(binaries, root):
    keys = {name: root / f"{name}.key" for name in ("coordinator", "node-a", "node-b")}
    allow = []
    for worker in ("node-a", "node-b"):
        for attempt in range(3):
            try:
                output = subprocess.check_output(
                    [binaries["loom-transport"], "id", "--identity", str(keys[worker])], timeout=60)
                break
            except subprocess.TimeoutExpired:
                if attempt == 2:
                    raise
                time.sleep(attempt + 1)
        peer = json.loads(output)["node_id"]
        allow.extend(("--allow-worker", f"{worker}={peer}"))
    return keys, allow


def corrupt_payload(journal):
    database = journal / "worldstore.db"
    data = bytearray(database.read_bytes())
    marker = b"moonrise-region-checkpoint-v1"
    positions = [index for index in range(len(data)) if data.startswith(marker, index)]
    if not positions:
        raise RuntimeError("the journal does not contain a full-Region checkpoint payload to corrupt")
    for position in positions:
        payload = position + len(marker)
        for writer in (b"node-b", b"node-a"):
            if data.startswith(writer, payload):
                payload += len(writer)
                break
        else:
            payload += 64
        target = payload + 128
        if target >= len(data):
            target = min(payload, len(data) - 1)
        data[target] ^= 0xFF
    database.write_bytes(data)


def corrupt_database(journal):
    database = journal / "worldstore.db"
    data = database.read_bytes()
    if len(data) < 8192:
        raise RuntimeError("the journal database is too small to truncate meaningfully")
    database.write_bytes(data[:4096])


def run(args, root, children):
    binaries = build_binaries(args.loom, root)
    keys, allow = worker_identities(binaries, root)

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

        def server(directory_name, node, address, auto_save_millis, log_name):
            directory = root / directory_name
            directory.mkdir()
            write_server_configuration(directory, node, address, auto_save_millis)
            if args.vanilla_jar:
                cache = directory / "cache"
                cache.mkdir()
                shutil.copyfile(args.vanilla_jar, cache / "mojang_26.3.jar")
            child = launch(
                [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
                 "-jar", str(args.paperclip), "--nogui"],
                log_name, cwd=directory, console=True)
            wait_message(child, re.compile(r"Done \("), 240, tolerate_failures=True)
            return child, directory

        coordinator = primary(LOOPBACK, "primary.log")
        startup = coordinator.startup()
        address = next(
            item for item in startup["listen_addresses"]
            if item.startswith("/ip4/127.0.0.1/udp/"))
        if not re.fullmatch(r"/ip4/127\.0\.0\.1/udp/[1-9]\d*/quic-v1/p2p/[^/]+", address):
            raise RuntimeError("the primary did not advertise its disposable loopback endpoint")
        bind_address = address.split("/p2p/", 1)[0]
        print(f"primary listening at {address}", flush=True)

        address_a = sidecar("node-a")
        address_b = sidecar("node-b")

        # A's lone automatic save is the first full-Region version. The long
        # interval keeps any further automatic save out of the later phases.
        a, _ = server("node-a", "node-a", address_a, AUTO_SAVE_MILLIS_A,
                      "node-a-minecraft.log")
        match = wait_message(a, COMMITTED, 180, 0, tolerate_failures=True)
        epoch_a, sequence_a, fixture_a, operation_a = receipt(match)
        if epoch_a != 1 or sequence_a != 1:
            raise RuntimeError(
                f"A's first automatic save was epoch={epoch_a} sequence={sequence_a}, "
                "expected epoch=1 sequence=1")
        print(f"A auto-saved v1: epoch={epoch_a} sequence={sequence_a} "
              f"fixture={fixture_a} operation={operation_a}", flush=True)

        # Without a test-only dropped-receipt switch, the documented fallback is
        # to stop the primary after the durable commit, restart it, and retry the
        # same operation. A cache hit and a journal replay share the same
        # assertion: no second sequence. The dedicated Go restart test remains
        # in the journal repository; this restart is only the Java fallback.
        coordinator.crash()
        coordinator = primary(bind_address, "primary-restarted.log")
        restarted = coordinator.startup()
        if restarted["node_id"] != startup["node_id"] or address not in restarted["listen_addresses"]:
            raise RuntimeError("the restarted primary changed its endpoint or identity")
        print("primary restarted on the original loopback endpoint", flush=True)

        for label in ("after-primary-restart", "duplicate"):
            match = exact_retry(a, operation_a, fixture_a)
            epoch, sequence, fixture, operation = receipt(match)
            if (epoch, sequence, fixture, operation) != (epoch_a, sequence_a, fixture_a, operation_a):
                raise RuntimeError(
                    f"{label} save returned epoch={epoch} sequence={sequence} "
                    f"fixture={fixture} operation={operation}; no new sequence is allowed")
            print(f"exact retry {label}: epoch={epoch} sequence={sequence} reused receipt",
                  flush=True)

        status = region_status(a)
        if status != (1, epoch_a, "node-a"):
            raise RuntimeError(f"unexpected Region status after retries: {status}")
        print(f"A Region status: sequence={status[0]} epoch={status[1]} writer={status[2]}",
              flush=True)

        # Stop A from scheduling another automatic save while B boots. The
        # frozen JVM keeps its identity and local snapshot for the stale probe.
        stack.callback(lambda: resume(a))
        suspend(a)
        drained_by = time.monotonic() + LEASE_SECONDS + 0.5
        time.sleep(max(0.0, drained_by - time.monotonic()))

        b, b_directory = server("node-b", "node-b", address_b, AUTO_SAVE_MILLIS_B,
                                "node-b-minecraft.log")
        # Keep the scheduler from advancing v1 between the two restores and the
        # stale-owner check. pause() waits for any already admitted attempt.
        send_message(b, f"{COMMAND} pause-region-auto-save", AUTO_SAVE_PAUSED, 60,
                     tolerate_failures=True)
        if region_file(b_directory) is not None:
            raise RuntimeError("B has the test Region file before the restore")
        # The Java restore emits REGION_RESTORED only after verifying the
        # checkpoint fixture: one named entity, the diamond chest, and HOME POI.
        match = send_message(b, f"{COMMAND} restore-region {REGION}", RESTORED, 180)
        epoch_b, written_b, sequence_b, chunks_b, reused_b = restored(match)
        if (epoch_b, written_b, sequence_b, chunks_b, reused_b) != (2, 1, 1, 64, False):
            raise RuntimeError(
                "B's first restore was not the full version-1 Region: "
                f"epoch={epoch_b} writtenEpoch={written_b} sequence={sequence_b} "
                f"chunks={chunks_b} reused={reused_b}")
        print(f"B restored v1: epoch={epoch_b} writtenEpoch={written_b} sequence={sequence_b} "
              f"chunks={chunks_b} reused={reused_b}", flush=True)

        match = send_message(b, f"{COMMAND} restore-region {REGION}", RESTORED, 180)
        epoch_b2, written_b2, sequence_b2, chunks_b2, reused_b2 = restored(match)
        if (epoch_b2, written_b2, sequence_b2, chunks_b2) != (2, 1, 1, 64):
            raise RuntimeError(
                "B's repeated restore did not reuse version 1: "
                f"epoch={epoch_b2} writtenEpoch={written_b2} sequence={sequence_b2} "
                f"chunks={chunks_b2}")
        if not reused_b2:
            raise RuntimeError("B's repeated restore did not report reused=true")
        assert_region_file(b_directory)
        print(f"B repeated restore: epoch={epoch_b2} writtenEpoch={written_b2} "
              f"sequence={sequence_b2} chunks={chunks_b2} reused={reused_b2}", flush=True)

        # Resume A only after B owns epoch 2. A delayed automatic save may also
        # wake up, but it is stale now and may only add a failure line.
        resume(a)
        before_stale = region_status(b)
        if before_stale[0] != 1:
            raise RuntimeError(f"B already advanced the sequence before the stale probe: {before_stale}")
        match = send_message(
            a, f"{COMMAND} stale-region {REGION} 1", STALE, 120, tolerate_failures=True)
        stale_epoch, stale_status = int(match.group(1)), match.group(2)
        if stale_epoch != 1 or stale_status != "FAILED_PRECONDITION":
            raise RuntimeError(
                f"stale epoch was not rejected with FAILED_PRECONDITION: "
                f"epoch={stale_epoch} status={stale_status}")
        after_stale = region_status(b)
        if after_stale != before_stale or after_stale[0] != 1:
            raise RuntimeError(
                f"the stale attempt changed the Region sequence: before={before_stale} "
                f"after={after_stale}")
        print(f"A stale epoch rejected: epoch={stale_epoch} status={stale_status}; "
              f"sequence stayed {after_stale[0]}", flush=True)

        # Only now may B's fixed-delay scheduler capture the restored state as v2.
        send_message(b, f"{COMMAND} resume-region-auto-save", AUTO_SAVE_RESUMED, 30)

        # A is no longer needed; closing it also prevents its automatic timer
        # from firing again during the second recovery.
        a.close()

        # B's automatic save promotes the restored state to version 2.
        match = wait_message(b, COMMITTED, 180, 0, tolerate_failures=True)
        epoch_b_auto, sequence_b_auto, fixture_b_auto, operation_b_auto = receipt(match)
        if (epoch_b_auto, sequence_b_auto) != (2, 2):
            raise RuntimeError(
                "B's automatic save was not version 2 at epoch 2: "
                f"epoch={epoch_b_auto} sequence={sequence_b_auto}")
        # Freeze the scheduler before auditing; otherwise a healthy next periodic
        # cycle could legitimately allocate sequence 3 while status is being read.
        send_message(b, f"{COMMAND} stop-region-auto-save", AUTO_SAVE_STOPPED, 30)
        status_b = region_status(b)
        if status_b != (2, 2, "node-b"):
            raise RuntimeError(f"unexpected B Region status after its automatic save: {status_b}")
        print(f"B auto-saved v2: epoch={epoch_b_auto} sequence={sequence_b_auto} "
              f"fixture={fixture_b_auto} operation={operation_b_auto}", flush=True)
        # Auto-save admissions are stopped, so no later periodic operation can
        # allocate a third sequence while the crashed Region file is inspected.
        b.crash()
        assert_region_file(b_directory)
        b_receipts = all_receipts(b)
        if not b_receipts or {item[1] for item in b_receipts} != {2}:
            raise RuntimeError(f"B allocated an unexpected sequence before the crash: {b_receipts}")
        print("B was killed after version 2; no extra B sequence was allocated", flush=True)

        # A fresh JVM starts with an empty world and automatic saving disabled.
        # It restores version 2 only after the drained lease permits epoch 3.
        drained_by = time.monotonic() + LEASE_SECONDS + 0.5
        fresh, fresh_directory = server("node-a-recovery", "node-a", address_a,
                                        0, "node-a-recovery-minecraft.log")
        if region_file(fresh_directory) is not None:
            raise RuntimeError("the recovery JVM has the test Region file before the restore")
        time.sleep(max(0.0, drained_by - time.monotonic()))
        match = send_message(fresh, f"{COMMAND} restore-region {REGION}", RESTORED, 180)
        epoch_c, written_c, sequence_c, chunks_c, reused_c = restored(match)
        if (epoch_c, written_c, sequence_c, chunks_c, reused_c) != (3, 2, 2, 64, False):
            raise RuntimeError(
                "the fresh JVM did not perform the second recovery as version 2: "
                f"epoch={epoch_c} writtenEpoch={written_c} sequence={sequence_c} "
                f"chunks={chunks_c} reused={reused_c}")
        print(f"fresh A restored v2: epoch={epoch_c} writtenEpoch={written_c} "
              f"sequence={sequence_c} chunks={chunks_c} reused={reused_c}", flush=True)

        match = send_message(fresh, f"{COMMAND} restore-region {REGION}", RESTORED, 180)
        epoch_c2, written_c2, sequence_c2, chunks_c2, reused_c2 = restored(match)
        if (epoch_c2, written_c2, sequence_c2, chunks_c2) != (3, 2, 2, 64):
            raise RuntimeError(
                "the repeated second recovery did not reuse version 2: "
                f"epoch={epoch_c2} writtenEpoch={written_c2} sequence={sequence_c2} "
                f"chunks={chunks_c2}")
        if not reused_c2:
            raise RuntimeError("the repeated second recovery did not report reused=true")
        assert_region_file(fresh_directory)
        status_c = region_status(fresh)
        if status_c[0] != 2:
            raise RuntimeError(f"the second recovery changed the journal sequence: {status_c}")
        if all_receipts(fresh):
            raise RuntimeError("the recovery JVM allocated a new sequence instead of only restoring")
        print(f"fresh A repeated restore: epoch={epoch_c2} writtenEpoch={written_c2} "
              f"sequence={sequence_c2} chunks={chunks_c2} reused={reused_c2}", flush=True)

        # A can only have receipted sequence 1, and B sequence 2. Repeats and the
        # stale attempt therefore added no sequence.
        a_sequences = {item[1] for item in all_receipts(a)}
        if a_sequences != {1}:
            raise RuntimeError(f"A allocated an unexpected sequence: {sorted(a_sequences)}")
        b_sequences = {item[1] for item in all_receipts(b)}
        if b_sequences != {2}:
            raise RuntimeError(f"B allocated an unexpected sequence: {sorted(b_sequences)}")
        print("sequence audit: A={1}, B={2}; repeats and stale attempt added none", flush=True)

        # Stop the good primary before taking a byte-for-byte journal copy.
        coordinator.close()

        for label, corrupt in (("payload", corrupt_payload), ("database", corrupt_database)):
            store_copy = root / f"leases-{label}"
            journal_copy = root / f"journal-{label}"
            shutil.copytree(root / "leases", store_copy)
            shutil.copytree(root / "journal", journal_copy)
            corrupt(journal_copy)
            damaged = primary(bind_address, f"primary-corrupt-{label}.log",
                              store=store_copy, journal=journal_copy)
            try:
                damaged.startup()
            except RuntimeError as exception:
                if damaged.process.poll() is None:
                    damaged.close()
                    raise RuntimeError(
                        f"the {label}-damaged primary neither started nor exited: {exception}")
                log = damaged.log.read_text(errors="replace")
                if CORRUPTION.search(log) is None:
                    raise RuntimeError(
                        f"the {label}-damaged primary was rejected without journal-corruption "
                        f"evidence: {exception}")
                print(f"{label} damage: primary rejected the journal at startup", flush=True)
                damaged.close()
                continue

            # Some implementations detect damage only when the payload is read.
            # A clean target makes any reported success a real failure.
            path = region_file(fresh_directory)
            if path is not None:
                path.unlink()
            failure = rejected_restore(
                fresh, f"{COMMAND} restore-region {REGION}")
            evidence = CORRUPTION.search(failure)
            if evidence is None:
                evidence = CORRUPTION.search(damaged.log.read_text(errors="replace"))
            if evidence is None:
                raise RuntimeError(
                    f"{label} restore failed without journal-corruption evidence: {failure}")
            print(f"{label} damage: restore rejected without a success record", flush=True)
            damaged.close()

        resume(a)
        a.close()
        fresh.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("java", nargs="?", default="java")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True),
                        help="optional local base jar, verified by Paperclip")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="loom-worldstore-region-") as directory:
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
    print("PASS: full-Region WorldStore recovery, reuse, stale fencing, and damage rejection; "
          "cleanup complete")


if __name__ == "__main__":
    main()
