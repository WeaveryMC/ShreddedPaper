#!/usr/bin/env python3
"""Single-JVM real-player Region crossing acceptance on a disposable world.

One Minecraft server owns two adjacent Loom Regions (100,100 and 101,100) on
node-a behind one coordinator and one sidecar.  A real loopback TCP client joins
at the configured spawn in 100,100, crosses the Region boundary, and places an
exact gold block in chunk 808,800 of 101,100.  The observer plugin installed
into the server must report the membership transition and the two leader
leases; no transfer or handoff path may appear.

The world is generated once by a Loom-disabled setup JVM, which also creates a
stone floor and clears the exact target column.  The setup JVM then stops and
the control plane starts.  The formal JVM starts with ordinary ticking and all
probe, auto-save, and startup-restore features disabled.

After the player is READY and PLACED, the harness keeps the client online for at
least five seconds, validates the membership/lease records, issues an ordinary
save-all flush, and runs :shreddedpaper-server:gameplayDiskAudit while the
player is still online.  The client then disconnects through its stdin contract,
exactly one LOOM_REGION_QUIT record after the disconnect request must report the
correct player and destination, and absence from both the source and destination
Regions.  The server then stops normally and the disk audit is repeated.  Any
LOOM_REGION_ERROR record fails the run.  The audit is authoritative for play_time
growth, playerdata Pos in Region 101,100, the gold inventory entry, and the exact
target block.

All listeners, identities, binaries, worlds, plugins, logs, and temporary files
are disposable loopback-only artifacts and are removed on exit.  This runner
does not modify the production runtime and does not claim a passing end-to-end
run by itself; the observer plugin is a parallel dependency.
"""

import argparse
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timezone
import importlib.util
import math
from pathlib import Path
import re
import shutil
import sys
import tempfile
import time
import uuid as uuidlib


def load_module(filename, name):
    """Load an existing helper module by path, compatible with python3 -I."""
    path = Path(__file__).resolve().with_name(filename)
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load the integration helpers from {path}")
    module = importlib.util.module_from_spec(spec)
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


GAMEPLAY = load_module("test_real_player_gameplay.py", "_loom_real_player_crossing_gameplay")
STARTUP = GAMEPLAY.STARTUP
REGION = GAMEPLAY.REGION
PROBE = GAMEPLAY.PROBE
REPO_ROOT = GAMEPLAY.REPO_ROOT

OWNER = "node-a"
REGION_FROM = (100, 100)
REGION_TO = (101, 100)
REGION_FROM_TEXT = "100,100"
REGION_TO_TEXT = "101,100"
OWNED_REGIONS = (REGION_FROM_TEXT, REGION_TO_TEXT)
PLAYER_NAME = "LoomCrossingA"
SPAWN = (12926.5, 101.0, 12804.5)
SPAWN_BLOCK = (12926, 101, 12804)
TARGET = (12930, 101, 12806)
CHUNK = (808, 800)
FORCELOAD = (12920, 12800, 12935, 12815)
FLOOR = (12924, 100, 12802, 12932, 100, 12806)
AIR = (12924, 101, 12802, 12932, 103, 12806)
AUDIT_MIN_PLAY_TIME = 40
HOLD_SECONDS = GAMEPLAY.HOLD_SECONDS
SETUP_TIMEOUT = GAMEPLAY.SETUP_TIMEOUT
SERVER_READY_TIMEOUT = GAMEPLAY.SERVER_READY_TIMEOUT
CLIENT_PLACED_TIMEOUT = GAMEPLAY.CLIENT_PLACED_TIMEOUT
CLIENT_DISCONNECT_TIMEOUT = GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT
SERVER_STOP_TIMEOUT = GAMEPLAY.SERVER_STOP_TIMEOUT
GRADLE_TIMEOUT = GAMEPLAY.GRADLE_TIMEOUT
MEMBERSHIP_TIMEOUT = 120
QUIT_TIMEOUT = 60
OBSERVER_TASK = ":shreddedpaper-server:gameplayObserverPluginJar"
OBSERVER_PLUGIN_NAME = "LoomRegionMembership.jar"
OBSERVER_PLUGIN_PATH = REPO_ROOT / "shreddedpaper-server" / "build" / "test-plugins" / OBSERVER_PLUGIN_NAME

MEMBERSHIP_TOKEN = "LOOM_REGION_MEMBERSHIP"
LEASE_TOKEN = "LOOM_REGION_LEASE"
QUIT_TOKEN = "LOOM_REGION_QUIT"
DONE = GAMEPLAY.DONE
CLIENT_DISCONNECTED = GAMEPLAY.CLIENT_DISCONNECTED

PREFLIGHT_TRANSIENT = re.compile(
    r"DEADLINE_EXCEEDED|UNAVAILABLE|CANCELLED|Connection refused|connect failed|"
    r"timed out|TimeoutException|worker did not acquire its complete tick footprint",
    re.IGNORECASE)
AUDIT_OK = re.compile(
    r"LOOM_GAMEPLAY_DISK_OK uuid=([0-9a-fA-F-]{32,36}) play_time=(\d+) block=(\S+)")
EXPIRY_FIELD = re.compile(
    r"(?<![A-Za-z0-9_])(?P<key>expir(?:y|esAt|es_at)[A-Za-z_]*)\s*=\s*(?P<value>[^\s,)]+)",
    re.IGNORECASE)
ISO_EXPIRY = re.compile(
    r"(?<![A-Za-z0-9_])(?P<key>expir(?:y|esAt|es_at)[A-Za-z_]*)\s*=\s*"
    r"(?P<value>\d{4}-\d{2}-\d{2}T[^\s,)]+)",
    re.IGNORECASE)
QUIT_ERROR_FIELD = re.compile(r"\b(?:error|exception|failed|failure)\b", re.IGNORECASE)
CROSSING_FORBIDDEN_LITERALS = (
    "LOOM_GAMEPLAY_FAIL_STOP",
    "LOOM_REGION_ERROR",
    "RegionNotAssigned",
    "Skipping Loom Region tick",
    "moved too quickly",
    "moved wrongly",
    "invalid_player_movement",
)
CROSSING_FORBIDDEN_PATTERNS = (
    re.compile(r"\bmoved too quickly\b|\bmoved wrongly\b", re.IGNORECASE),
    re.compile(r"\binvalid[_ ]player[_ ]movement\b", re.IGNORECASE),
    re.compile(r"\binvalid move(?:ment)?(?: player)? packet\b", re.IGNORECASE),
    re.compile(r"\bposition[ _-]?correction\b|\bposition corrected\b", re.IGNORECASE),
    re.compile(r"(?<![A-Za-z0-9])LOOM_POSITION_[A-Z_]*"),
    re.compile(
        r"(?<![A-Za-z0-9])(?:transfer|handoff|hand-off|hand off)(?![A-Za-z0-9])",
        re.IGNORECASE),
)


@dataclass(frozen=True)
class Membership:
    player: str
    source: tuple
    destination: tuple
    from_count: int
    to_count: int


@dataclass(frozen=True)
class Lease:
    world: object
    region: tuple
    owner: str
    epoch: int
    state: str
    expiry_seconds: float
    expiry_text: str


@dataclass(frozen=True)
class Quit:
    player: str
    region: tuple
    present: bool
    region_missing: object
    source_present: bool


def single_field(line, name, required=True):
    """Read exactly one name=value token from a structured log record."""
    values = re.findall(
        r"(?<![A-Za-z0-9_])" + re.escape(name) + r"\s*=\s*([^\s]+)", line)
    if not values:
        if required:
            raise RuntimeError(f"log record is missing {name}=...: {line.strip()}")
        return None
    if len(values) != 1:
        raise RuntimeError(f"log record repeats {name}=...: {line.strip()}")
    return values[0]


def integer_field(line, name):
    raw = single_field(line, name)
    try:
        return int(raw)
    except ValueError as exception:
        raise RuntimeError(
            f"log record has a non-integer {name}={raw!r}: {line.strip()}") from exception


def parse_region_pair(value, label):
    match = re.fullmatch(r"(-?\d+),(-?\d+)", value)
    if match is None:
        raise RuntimeError(f"{label} is not an x,z Region pair: {value!r}")
    return int(match.group(1)), int(match.group(2))


def parse_membership_line(line):
    if MEMBERSHIP_TOKEN not in line:
        return None
    raw_player = single_field(line, "player")
    try:
        player = str(uuidlib.UUID(raw_player))
    except ValueError as exception:
        raise RuntimeError(
            f"membership record has an invalid player UUID {raw_player!r}: {line.strip()}") from exception
    source = parse_region_pair(single_field(line, "from"), "membership from")
    destination = parse_region_pair(single_field(line, "to"), "membership to")
    from_count = integer_field(line, "fromCount")
    to_count = integer_field(line, "toCount")
    if from_count < 0 or to_count < 0:
        raise RuntimeError(f"membership counts must not be negative: {line.strip()}")
    return Membership(player, source, destination, from_count, to_count)


def parse_expiry(line):
    match = ISO_EXPIRY.search(line) or EXPIRY_FIELD.search(line)
    if match is None:
        raise RuntimeError(f"lease record has no expiry field: {line.strip()}")
    key = match.group("key")
    raw = match.group("value")
    normalized_key = key.lower().replace("_", "")
    millis = normalized_key.endswith("ms") or "millis" in normalized_key
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}T.*", raw):
        text = raw[:-1] + "+00:00" if raw[-1:].lower() == "z" else raw
        # Java Instant.toString may carry nanosecond precision; datetime only
        # needs microsecond precision, and older Pythons reject longer fractions.
        text = re.sub(r"(\.\d{6})\d+", r"\1", text)
        try:
            instant = datetime.fromisoformat(text)
        except ValueError as exception:
            raise RuntimeError(f"lease expiry is not a valid timestamp: {raw!r}") from exception
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=timezone.utc)
        return instant.timestamp(), raw
    try:
        numeric = float(raw)
    except ValueError as exception:
        raise RuntimeError(f"lease expiry is neither a timestamp nor numeric: {raw!r}") from exception
    if not math.isfinite(numeric) or numeric <= 0:
        raise RuntimeError(f"lease expiry is not a positive finite value: {raw!r}")
    if millis:
        seconds = numeric / 1000.0
    elif "second" in normalized_key:
        seconds = numeric
    elif numeric >= 1.0e17:
        seconds = numeric / 1.0e9
    elif numeric >= 1.0e14:
        seconds = numeric / 1.0e6
    elif numeric >= 1.0e11:
        seconds = numeric / 1.0e3
    else:
        seconds = numeric
    return seconds, raw


def parse_lease_line(line):
    if LEASE_TOKEN not in line:
        return None
    world = single_field(line, "world", required=False)
    bracket = re.search(r"\bregion\s*=\s*RegionPos\[\s*(-?\d+)\s*,\s*(-?\d+)\s*\]", line)
    if bracket is not None:
        region = (int(bracket.group(1)), int(bracket.group(2)))
    else:
        region = parse_region_pair(single_field(line, "region"), "lease region")
    owner = single_field(line, "owner")
    epoch = integer_field(line, "epoch")
    state = single_field(line, "state")
    expiry_seconds, expiry_text = parse_expiry(line)
    return Lease(world, region, owner, epoch, state, expiry_seconds, expiry_text)


def parse_quit_line(line):
    if QUIT_TOKEN not in line:
        return None
    if QUIT_ERROR_FIELD.search(line):
        raise RuntimeError(f"quit record reports an error or exception: {line.strip()}")
    raw_player = single_field(line, "player")
    try:
        player = str(uuidlib.UUID(raw_player))
    except ValueError as exception:
        raise RuntimeError(
            f"quit record has an invalid player UUID {raw_player!r}: {line.strip()}") from exception
    region = parse_region_pair(single_field(line, "region"), "quit region")
    source_region = parse_region_pair(
        single_field(line, "sourceRegion"), "quit sourceRegion")
    present_raw = single_field(line, "present").lower()
    if present_raw != "false":
        raise RuntimeError(
            f"quit record must explicitly report present=false, got {present_raw!r}: {line.strip()}")
    missing = parse_boolean_field(line, "regionMissing")
    if parse_boolean_field(line, "sourcePresent"):
        raise RuntimeError(
            f"quit record must explicitly report sourcePresent=false: {line.strip()}")
    parse_boolean_field(line, "sourceRegionMissing")
    if source_region != REGION_FROM or region != REGION_TO:
        raise RuntimeError(
            f"quit record covers {source_region}->{region}; expected "
            f"{REGION_FROM}->{REGION_TO}: {line.strip()}")
    return Quit(player, region, False, missing, False)


def parse_boolean_field(line, name):
    raw = single_field(line, name).lower()
    if raw not in ("true", "false"):
        raise RuntimeError(f"log record has a non-boolean {name}={raw!r}: {line.strip()}")
    return raw == "true"


def collect_records(text):
    memberships = []
    leases = []
    quits = []
    for line in text.splitlines():
        membership = parse_membership_line(line)
        if membership is not None:
            memberships.append(membership)
        lease = parse_lease_line(line)
        if lease is not None:
            leases.append(lease)
        quit_record = parse_quit_line(line)
        if quit_record is not None:
            quits.append(quit_record)
    return memberships, leases, quits


def validate_membership(records, expected_uuid):
    if len(records) != 1:
        raise RuntimeError(
            f"expected exactly one {MEMBERSHIP_TOKEN} record, found {len(records)}: "
            f"{[(item.player, item.source, item.destination) for item in records]}")
    record = records[0]
    if record.player != expected_uuid:
        raise RuntimeError(
            f"membership player {record.player} does not match the real client UUID {expected_uuid}")
    if record.source != REGION_FROM or record.destination != REGION_TO:
        raise RuntimeError(
            f"membership crossed {record.source}->{record.destination}; expected "
            f"{REGION_FROM}->{REGION_TO} only (reverse or duplicate transitions are forbidden)")
    if record.from_count != 0 or record.to_count != 1:
        raise RuntimeError(
            f"membership counts are fromCount={record.from_count} toCount={record.to_count}; "
            "expected fromCount=0 toCount=1")
    return record


def validate_leases(records, observed_at):
    if len(records) != 2:
        raise RuntimeError(
            f"expected exactly two {LEASE_TOKEN} records for {REGION_FROM} and {REGION_TO}, "
            f"found {len(records)}: {[(item.region, item.state) for item in records]}")
    by_region = {}
    for record in records:
        by_region.setdefault(record.region, []).append(record)
    for region in (REGION_FROM, REGION_TO):
        entries = by_region.get(region, [])
        if len(entries) != 1:
            raise RuntimeError(
                f"expected exactly one {LEASE_TOKEN} record for Region {region}, found {len(entries)}")
        lease = entries[0]
        if lease.owner != OWNER:
            raise RuntimeError(
                f"Region {region} lease owner {lease.owner!r} does not match {OWNER!r}: {lease}")
        if lease.epoch <= 0:
            raise RuntimeError(f"Region {region} lease epoch is not positive: {lease.epoch}")
        if lease.state.upper() != "LEADER":
            raise RuntimeError(f"Region {region} lease state is {lease.state!r}; expected LEADER")
        if lease.world is not None and lease.world not in ("minecraft:overworld", "overworld"):
            raise RuntimeError(
                f"Region {region} lease world {lease.world!r} is not the Overworld")
        if not math.isfinite(lease.expiry_seconds) or lease.expiry_seconds <= observed_at:
            raise RuntimeError(
                f"Region {region} lease expiry {lease.expiry_text!r} is not after the "
                f"observation time {observed_at:.3f}")
    return by_region[REGION_FROM][0], by_region[REGION_TO][0]


def validate_quit(records, expected_uuid, required=False):
    if not records:
        if required:
            raise RuntimeError(
                f"expected exactly one {QUIT_TOKEN} record with present=false after the "
                "real disconnect, found none")
        return None
    if len(records) != 1:
        raise RuntimeError(
            f"expected exactly one {QUIT_TOKEN} record, found {len(records)}")
    record = records[0]
    if record.player != expected_uuid:
        raise RuntimeError(
            f"quit player {record.player} does not match the real client UUID {expected_uuid}")
    if record.region != REGION_TO or record.present or record.source_present:
        raise RuntimeError(
            f"quit record does not prove removal from {REGION_FROM} and {REGION_TO}: {record}")
    # Identity, coordinates and both membership checks are enforced while parsing.
    return record


def validate_crossing_log(text, expected_uuid, lease_observed_at, require_quit=False):
    reject_region_errors(text, "the Region log validation")
    memberships, leases, quits = collect_records(text)
    membership = validate_membership(memberships, expected_uuid)
    source_lease, destination_lease = validate_leases(leases, lease_observed_at)
    quit_record = validate_quit(quits, expected_uuid, required=require_quit)
    return membership, source_lease, destination_lease, quit_record


def reject_region_errors(text, phase):
    index = text.find("LOOM_REGION_ERROR")
    if index >= 0:
        raise RuntimeError(
            f"the observer plugin reported LOOM_REGION_ERROR during {phase}: "
            f"{GAMEPLAY.line_at(text, index)}")


def await_crossing_records(server, client, expected_uuid, seconds=MEMBERSHIP_TIMEOUT):
    deadline = time.monotonic() + seconds
    while True:
        text = server.log.read_text(errors="replace")
        reject_region_errors(text, "the Region membership observation")
        memberships, leases, _ = collect_records(text)
        if len(memberships) > 1:
            validate_membership(memberships, expected_uuid)
        if len(leases) > 2:
            validate_leases(leases, time.time())
        if len(leases) == 2 and {item.region for item in leases} != {REGION_FROM, REGION_TO}:
            raise RuntimeError(
                f"the two {LEASE_TOKEN} records cover "
                f"{sorted({item.region for item in leases})}; expected "
                f"{sorted((REGION_FROM, REGION_TO))}")
        if len(memberships) == 1 and len(leases) == 2:
            observed_at = time.time()
            validate_crossing_log(text, expected_uuid, observed_at)
            print(
                f"membership and both leader leases observed: {memberships[0].source}->"
                f"{memberships[0].destination} fromCount={memberships[0].from_count} "
                f"toCount={memberships[0].to_count}",
                flush=True)
            return text, observed_at
        client.assert_alive("waiting for the Region membership and lease records")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(
                f"timed out after {seconds}s waiting for one {MEMBERSHIP_TOKEN} record and "
                f"two {LEASE_TOKEN} records in {server.log.name}; output tail:\n"
                f"{GAMEPLAY.tail(text)}")
        time.sleep(min(remaining, 0.25))


def await_quit_record(server, expected_uuid, log_offset, seconds=QUIT_TIMEOUT):
    deadline = time.monotonic() + seconds
    while True:
        # Only the post-disconnect suffix is quit evidence. The full log remains
        # authoritative for the single membership and lease observations.
        text = GAMEPLAY.read_log_since(server, log_offset)
        reject_region_errors(text, "the Region quit observation")
        _, _, quit_records = collect_records(text)
        if quit_records:
            record = validate_quit(quit_records, expected_uuid, required=True)
            print(
                "quit record: present=false"
                + ("" if record.region_missing is None
                   else f" regionMissing={str(record.region_missing).lower()}"),
                flush=True)
            return record, text
        if server.process.poll() is not None:
            raise RuntimeError(
                f"{server.log.name} exited before logging the required {QUIT_TOKEN} "
                f"with present=false; output tail:\n{GAMEPLAY.tail(text)}")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(
                f"timed out after {seconds}s waiting for exactly one {QUIT_TOKEN} record "
                f"with present=false in {server.log.name}; output tail:\n"
                f"{GAMEPLAY.tail(text)}")
        time.sleep(min(remaining, 0.25))


def validate_crossing_coordinates():
    spawn_region = (int(SPAWN[0] // 128), int(SPAWN[2] // 128))
    target_region = (TARGET[0] // 128, TARGET[2] // 128)
    spawn_chunk = (int(SPAWN[0]) // 16, int(SPAWN[2]) // 16)
    target_chunk = (TARGET[0] // 16, TARGET[2] // 16)
    block_from_spawn = (int(SPAWN[0] // 1), int(SPAWN[1] // 1), int(SPAWN[2] // 1))
    if REGION_TO[0] != REGION_FROM[0] + 1 or REGION_TO[1] != REGION_FROM[1]:
        raise RuntimeError(
            f"the crossing fixture requires adjacent Regions, got {REGION_FROM} and {REGION_TO}")
    if spawn_region != REGION_FROM:
        raise RuntimeError(f"spawn {SPAWN} is in Region {spawn_region}, expected {REGION_FROM}")
    if target_region != REGION_TO:
        raise RuntimeError(f"target {TARGET} is in Region {target_region}, expected {REGION_TO}")
    if target_chunk != CHUNK:
        raise RuntimeError(f"target chunk {target_chunk} does not match audit chunk {CHUNK}")
    if spawn_chunk != (807, 800):
        raise RuntimeError(f"spawn chunk {spawn_chunk} is not the expected 807,800")
    if block_from_spawn != SPAWN_BLOCK:
        raise RuntimeError(f"spawn_block {SPAWN_BLOCK} does not match spawn {SPAWN}")
    if TARGET[1] != 101 or TARGET[2] != 12806:
        raise RuntimeError(f"target {TARGET} is not the expected y=101 z=12806 fixture")
    if not (FORCELOAD[0] // 16 <= spawn_chunk[0] <= FORCELOAD[2] // 16):
        raise RuntimeError("forceload does not cover the spawn chunk")
    if not (FORCELOAD[1] // 16 <= spawn_chunk[1] <= FORCELOAD[3] // 16):
        raise RuntimeError("forceload does not cover the spawn chunk")
    if not (FORCELOAD[0] // 16 <= target_chunk[0] <= FORCELOAD[2] // 16):
        raise RuntimeError("forceload does not cover the target chunk")
    if not (FORCELOAD[1] // 16 <= target_chunk[1] <= FORCELOAD[3] // 16):
        raise RuntimeError("forceload does not cover the target chunk")
    if not (FLOOR[0] <= SPAWN_BLOCK[0] <= FLOOR[3]
            and FLOOR[2] <= SPAWN_BLOCK[2] <= FLOOR[5]):
        raise RuntimeError("the stone floor does not cover the spawn block")
    if not (FLOOR[0] <= TARGET[0] <= FLOOR[3] and FLOOR[2] <= TARGET[2] <= FLOOR[5]):
        raise RuntimeError("the stone floor does not cover the target block")
    if not (AIR[0] <= SPAWN_BLOCK[0] <= AIR[3] and AIR[2] <= SPAWN_BLOCK[2] <= AIR[5]
            and AIR[1] <= SPAWN_BLOCK[1] <= AIR[4]):
        raise RuntimeError("the air volume does not cover the spawn block")
    if not (AIR[0] <= TARGET[0] <= AIR[3] and AIR[2] <= TARGET[2] <= AIR[5]
            and AIR[1] <= TARGET[1] <= AIR[4]):
        raise RuntimeError("the air volume does not cover the target block")


def crossing_setup_spec():
    validate_crossing_coordinates()
    return {
        "spawn_block": SPAWN_BLOCK,
        "target": TARGET,
        "forceload": FORCELOAD,
        "floor": FLOOR,
        "air": AIR,
        "tokens": {
            "floor": "LOOM_SETUP_CROSSING_FLOOR",
            "space": "LOOM_SETUP_CROSSING_SPACE",
            "below": "LOOM_SETUP_CROSSING_TARGET_BELOW",
            "target": "LOOM_SETUP_CROSSING_TARGET_AIR",
        },
    }


def await_crossing_startup(child, seconds=SERVER_READY_TIMEOUT):
    """Require the owned spawn Region before Done; 101,100 readiness is optional."""
    expected_records = []
    optional_records = []
    for line in child.lines(seconds, 0):
        text = line.rstrip("\r\n")
        if GAMEPLAY.GAMEPLAY_READY in text:
            world, region, owner, epoch = GAMEPLAY.parse_gameplay_ready_line(text)
            if world != "minecraft:overworld":
                continue
            if owner != OWNER:
                raise RuntimeError(
                    f"{child.log.name}: readiness owner {owner!r} does not match {OWNER!r}: "
                    f"{text.strip()}")
            if epoch <= 0:
                raise RuntimeError(f"{child.log.name}: readiness epoch is not positive: {text.strip()}")
            if region == REGION_FROM:
                expected_records.append((text, epoch))
            else:
                optional_records.append((text, region, epoch))
        if DONE.search(text):
            if not expected_records:
                raise RuntimeError(
                    f"{child.log.name} reached Done before the required Overworld "
                    f"{GAMEPLAY.GAMEPLAY_READY} for {REGION_FROM_TEXT}")
            epochs = {epoch for _, epoch in expected_records}
            if len(epochs) != 1:
                raise RuntimeError(
                    f"{child.log.name}: readiness reported multiple epochs: {sorted(epochs)}")
            epoch = epochs.pop()
            for optional, region, optional_epoch in optional_records:
                print(
                    f"{child.log.name}: optional readiness for {region[0]},{region[1]} "
                    f"epoch={optional_epoch} (101,100 readiness is not required): "
                    f"{optional.strip()}",
                    flush=True)
            print(
                f"{child.log.name}: {GAMEPLAY.GAMEPLAY_READY} region={REGION_FROM_TEXT} "
                f"owner={OWNER} epoch={epoch} preceded Done",
                flush=True)
            return epoch
    raise RuntimeError(
        f"timed out after {seconds}s waiting for {REGION_FROM_TEXT} readiness and Done in "
        f"{child.log.name}")


def build_observer_plugin(stack, children, root, gradle):
    log = root / "observer-plugin-build.log"
    command = gradle + [OBSERVER_TASK, *GAMEPLAY.gradle_disposable_flags(gradle)]
    process = GAMEPLAY.GradleProcess(command, log, REPO_ROOT)
    children.append(process)
    stack.callback(process.close)
    try:
        code = process.wait(GRADLE_TIMEOUT)
    except Exception:
        process.close()
        raise
    process.close()
    text = log.read_text(errors="replace")
    if code != 0:
        raise RuntimeError(
            f"{OBSERVER_TASK} failed with exit {code}; output tail:\n{GAMEPLAY.tail(text)}")
    if not OBSERVER_PLUGIN_PATH.is_file():
        raise RuntimeError(
            f"{OBSERVER_TASK} succeeded but did not produce {OBSERVER_PLUGIN_PATH}; "
            "the observer plugin dependency has not landed in this worktree")
    print(f"observer plugin built: {OBSERVER_PLUGIN_PATH}", flush=True)
    return OBSERVER_PLUGIN_PATH


def install_observer_plugin(server_directory, plugin_jar):
    plugins = server_directory / "plugins"
    plugins.mkdir(parents=True, exist_ok=True)
    installed = plugins / OBSERVER_PLUGIN_NAME
    shutil.copyfile(plugin_jar, installed)
    if not installed.is_file():
        raise RuntimeError(f"the observer plugin was not installed at {installed}")
    print(f"observer plugin installed at {installed}", flush=True)
    return installed


def assert_formal_configuration(server_directory):
    text = (server_directory / "shreddedpaper.yml").read_text()
    required = (
        "  enabled: true\n",
        "  tick-probe-enabled: false\n",
        "  checkpoint-probe-enabled: false\n",
        "  migration-probe-enabled: false\n",
        "  world-store-probe-enabled: false\n",
        "  world-store-auto-save-interval-millis: 0\n",
        "  world-store-auto-save-regions: []\n",
        "  world-store-auto-restore-regions: []\n",
        '  owned-regions: ["100,100", "101,100"]\n',
        f"  node-id: '{OWNER}'\n",
    )
    missing = [line for line in required if line not in text]
    if missing:
        raise RuntimeError(
            f"the formal Loom configuration is missing or wrong: {missing}\n{text}")
    print("formal configuration: two owned Regions, ordinary tick, every probe/auto-save/"
          "restore disabled", flush=True)


def hold_online(client, placed_at):
    while True:
        client.assert_alive("the five-second online hold")
        client.assert_no_token(CLIENT_DISCONNECTED, "the five-second online hold")
        remaining = placed_at + HOLD_SECONDS - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 0.25))


def assert_audit_success(text, identifier, label):
    match = AUDIT_OK.search(text)
    if match is None:
        raise RuntimeError(
            f"{label} did not report {AUDIT_OK.pattern}; output tail:\n{GAMEPLAY.tail(text)}")
    reported_uuid = str(uuidlib.UUID(match.group(1)))
    if reported_uuid != identifier:
        raise RuntimeError(
            f"{label} audited UUID {reported_uuid}, expected the real client UUID {identifier}")
    block = match.group(3)
    if block != "minecraft:gold_block":
        raise RuntimeError(f"{label} target block is {block!r}, expected minecraft:gold_block")
    print(
        f"{label}: LOOM_GAMEPLAY_DISK_OK uuid={reported_uuid} "
        f"play_time={match.group(2)} block={block}",
        flush=True)
    return int(match.group(2))


def scan_crossing_forbidden(paths):
    GAMEPLAY.scan_forbidden(paths)
    for path in paths:
        if not path.exists():
            continue
        text = path.read_text(errors="replace")
        for literal in CROSSING_FORBIDDEN_LITERALS:
            index = text.find(literal)
            if index >= 0:
                raise RuntimeError(
                    f"forbidden token {literal!r} in {path}: {GAMEPLAY.line_at(text, index)}")
        for pattern in CROSSING_FORBIDDEN_PATTERNS:
            match = pattern.search(text)
            if match is not None:
                raise RuntimeError(
                    f"forbidden condition {pattern.pattern!r} in {path}: "
                    f"{GAMEPLAY.line_at(text, match.start())}")


def run(args, root, children, clients):
    validate_crossing_coordinates()
    if GAMEPLAY.AUDIT_MIN_PLAY_TIME != AUDIT_MIN_PLAY_TIME:
        raise RuntimeError(
            f"the shared gameplayDiskAudit minimum play_time is "
            f"{GAMEPLAY.AUDIT_MIN_PLAY_TIME}, expected {AUDIT_MIN_PLAY_TIME}")

    print("building disposable Loom coordinator, sidecar, and transport binaries", flush=True)
    binaries = REGION.build_binaries(args.loom, root)
    keys, allow = REGION.worker_identities(binaries, root)

    with ExitStack() as stack:
        def launch(command, log_name, cwd=None, console=False):
            child = PROBE.Child(command, root / log_name, cwd=cwd, console=console)
            children.append(child)
            stack.callback(child.close)
            return child

        server_directory = root / "server-a"
        setup_spec = crossing_setup_spec()

        # The one-time setup JVM runs with Loom disabled and no control-plane
        # connection.  It generates the world, floor, and exact target column,
        # then saves and stops normally before the coordinator is started.
        GAMEPLAY.write_server_files(
            server_directory, OWNER, 0, "127.0.0.1:1", False, None, args.vanilla_jar)
        setup = launch(
            [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
             "-jar", str(args.paperclip), "--nogui"],
            "setup.log", cwd=server_directory, console=True)
        REGION.wait_message(setup, DONE, SETUP_TIMEOUT, 0, tolerate_failures=True)
        GAMEPLAY.prepare_setup_world(setup, setup_spec)
        STARTUP.stop_server(setup, timeout=SERVER_STOP_TIMEOUT)
        print("setup JVM completed the crossing fixture and stopped normally", flush=True)

        gradle = GAMEPLAY.gradle_prefix()
        print(f"Gradle command: {' '.join(gradle)}", flush=True)
        plugin_jar = build_observer_plugin(stack, children, root, gradle)

        coordinator = launch(
            [binaries["loom-coordinator"], "serve-region-authority",
             "--store", str(root / "leases"), "--world-store", str(root / "journal"),
             "--identity", str(keys["coordinator"]), "--listen", REGION.LOOPBACK, *allow],
            "authority.log")
        startup = coordinator.startup()
        address = next(
            item for item in startup["listen_addresses"]
            if item.startswith("/ip4/127.0.0.1/udp/"))
        if not re.fullmatch(r"/ip4/127\.0\.0\.1/udp/[1-9]\d*/quic-v1/p2p/[^/]+", address):
            raise RuntimeError("the authority did not advertise a disposable loopback endpoint")
        print(f"authority listening at {address}", flush=True)

        sidecar = launch(
            [binaries["loom-sidecar"], "--identity", str(keys[OWNER]),
             "--node-id", OWNER, "--authority", address, "--listen", REGION.LOOPBACK,
             "--checkpoint-store", str(root / f"{OWNER}-checkpoints"), *allow,
             "--grpc", "127.0.0.1:0"],
            f"{OWNER}-sidecar.log")
        grpc_address = sidecar.startup()["grpc_address"]
        host, _, grpc_port = grpc_address.rpartition(":")
        if host != "127.0.0.1" or not grpc_port.isdigit() or int(grpc_port) == 0:
            raise RuntimeError(f"{OWNER} did not advertise a loopback ephemeral gRPC address")
        print(f"sidecar gRPC={grpc_address}", flush=True)

        # Exercise authenticated acquire/renew/release before spending time on
        # the formal JVM.  Only transport/startup failures are retried, at most
        # four bounded attempts, and every preflight lease is released by the
        # existing command itself.
        command = GAMEPLAY.maven_prefix() + [
            "-q", "-f", str(args.loom / "java" / "region-client" / "pom.xml"),
            "test-compile", "exec:java",
            f"-Dexec.args={grpc_address} {OWNER} integration_preflight_{OWNER} 1",
        ]
        for attempt in range(1, 5):
            log = root / f"preflight-attempt-{attempt}.log"
            preflight = GAMEPLAY.GradleProcess(command, log, args.loom)
            children.append(preflight)
            stack.callback(preflight.close)
            code = preflight.wait(120)
            preflight.close()
            text = log.read_text(errors="replace")
            if code == 0:
                print(f"control-plane preflight passed on attempt {attempt}: "
                      "acquire/renew/release", flush=True)
                break
            if attempt == 4 or PREFLIGHT_TRANSIENT.search(text) is None:
                raise RuntimeError(
                    f"control-plane preflight failed on attempt {attempt} with exit {code}:\n"
                    f"{GAMEPLAY.tail(text)}")
            time.sleep(1.0)

        server_port, = GAMEPLAY.discover_free_tcp_ports(1)
        print(f"Minecraft TCP endpoint: 127.0.0.1:{server_port}", flush=True)

        # Formal acceptance: ordinary ticking, both owned Regions, every probe,
        # auto-save, and startup-restore path disabled, and the observer plugin
        # installed before the JVM starts.
        GAMEPLAY.write_server_files(
            server_directory, OWNER, server_port, grpc_address, True,
            list(OWNED_REGIONS), args.vanilla_jar)
        assert_formal_configuration(server_directory)
        install_observer_plugin(server_directory, plugin_jar)

        server = launch(
            [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
             "-jar", str(args.paperclip), "--nogui"],
            "server.log", cwd=server_directory, console=True)
        epoch = await_crossing_startup(server)
        # Registration failure must stop the acceptance before launching a
        # client, rather than becoming an ambiguous membership timeout.
        REGION.wait_message(
            server, re.compile(r"\bLOOM_REGION_OBSERVER_READY\b"),
            30, 0, tolerate_failures=True)

        client = GAMEPLAY.ClientProcess(
            GAMEPLAY.client_command(gradle, server_port, PLAYER_NAME, SPAWN, TARGET),
            REPO_ROOT, root / "client.log", PLAYER_NAME)
        clients.append(client)
        stack.callback(client.close)

        identifier, placed_at = GAMEPLAY.await_client_ready_and_placed(client, PLAYER_NAME)
        REGION.wait_message(
            server, re.compile(re.escape(PLAYER_NAME) + r" joined the game"),
            CLIENT_PLACED_TIMEOUT, 0, tolerate_failures=True)
        print(f"real player joined: {PLAYER_NAME}={identifier}", flush=True)

        hold_online(client, placed_at)
        print(f"the player stayed online for at least {HOLD_SECONDS:.0f}s", flush=True)

        online_text, lease_observed_at = await_crossing_records(server, client, identifier)
        membership, source_lease, destination_lease, _ = validate_crossing_log(
            online_text, identifier, lease_observed_at)
        print(
            f"leases: {source_lease.region} epoch={source_lease.epoch} "
            f"expiry={source_lease.expiry_text}, {destination_lease.region} "
            f"epoch={destination_lease.epoch} expiry={destination_lease.expiry_text}; "
            "both owner=node-a state=LEADER", flush=True)

        client.assert_alive("the ordinary save")
        client.assert_no_token(CLIENT_DISCONNECTED, "the ordinary save")
        GAMEPLAY.assert_server_kept_player(server, PLAYER_NAME, "the ordinary save")
        save = GAMEPLAY.ordinary_save(server)
        print("the server acknowledged ordinary save-all flush while the player was online",
              flush=True)

        online_audit = GAMEPLAY.GradleProcess(
            GAMEPLAY.audit_command(gradle, server_directory, identifier, CHUNK, TARGET),
            root / "audit-online.log", REPO_ROOT)
        children.append(online_audit)
        stack.callback(online_audit.close)
        play_time_online, online_audit_text = GAMEPLAY.finish_audit(
            online_audit, "online gameplayDiskAudit")
        reported_online = assert_audit_success(
            online_audit_text, identifier, "online gameplayDiskAudit")
        if reported_online != play_time_online:
            raise RuntimeError(
                f"online audit reported inconsistent play_time values: "
                f"{play_time_online} vs {reported_online}")

        client.assert_alive("the online disk audit")
        client.assert_no_token(CLIENT_DISCONNECTED, "the online disk audit")
        GAMEPLAY.assert_server_kept_player(server, PLAYER_NAME, "the online disk audit")

        leave_offset = server.log.stat().st_size
        client.send_line("disconnect")
        client.wait_for_text(CLIENT_DISCONNECTED, CLIENT_DISCONNECT_TIMEOUT)
        code = client.wait_exit(120)
        if code != 0:
            raise RuntimeError(
                f"{client.name} exited with {code} after the real disconnect; "
                f"output tail:\n{GAMEPLAY.tail(client.text())}")
        client.close()
        REGION.wait_message(
            server,
            re.compile(re.escape(PLAYER_NAME) + r" (?:left the game|lost connection|disconnected)"),
            CLIENT_DISCONNECT_TIMEOUT, leave_offset, tolerate_failures=True)
        print("the real client disconnected and the server observed the departure", flush=True)

        # A normal disconnect must produce exactly one post-request observation
        # proving this UUID is absent from both tested Regions.
        quit_record, _ = await_quit_record(server, identifier, leave_offset)

        STARTUP.stop_server(server, timeout=SERVER_STOP_TIMEOUT)
        print("the formal server stopped normally", flush=True)

        stopped_audit = GAMEPLAY.GradleProcess(
            GAMEPLAY.audit_command(gradle, server_directory, identifier, CHUNK, TARGET),
            root / "audit-after-stop.log", REPO_ROOT)
        children.append(stopped_audit)
        stack.callback(stopped_audit.close)
        play_time_stopped, stopped_audit_text = GAMEPLAY.finish_audit(
            stopped_audit, "after-stop gameplayDiskAudit")
        reported_stopped = assert_audit_success(
            stopped_audit_text, identifier, "after-stop gameplayDiskAudit")
        if reported_stopped != play_time_stopped:
            raise RuntimeError(
                f"after-stop audit reported inconsistent play_time values: "
                f"{play_time_stopped} vs {reported_stopped}")
        if play_time_stopped <= play_time_online:
            raise RuntimeError(
                f"play_time did not grow across the online audit, disconnect, and normal stop: "
                f"online={play_time_online} after_stop={play_time_stopped}")
        print(
            f"play_time grew from {play_time_online} (online) to {play_time_stopped} "
            "(after normal stop)", flush=True)

        # Re-parse the complete log after shutdown.  This fails if shutdown or
        # quit handling added a reverse/duplicate membership, an unexpected
        # lease record, or a missing/duplicate valid quit observation.
        final_text = server.log.read_text(errors="replace")
        reject_region_errors(final_text, "the final Region log audit")
        membership, source_lease, destination_lease, quit_record = validate_crossing_log(
            final_text, identifier, lease_observed_at, require_quit=True)

        forbidden_paths = (
            server.log,
            root / "setup.log",
            client.log,
            root / "audit-online.log",
            root / "audit-after-stop.log",
        )
        scan_crossing_forbidden(forbidden_paths)
        print("forbidden crossing conditions were absent from every formal log", flush=True)

        summary = {
            "identifier": identifier,
            "player": PLAYER_NAME,
            "membership": membership,
            "source_lease": source_lease,
            "destination_lease": destination_lease,
            "quit": quit_record,
            "epoch": epoch,
            "port": server_port,
            "server_directory": str(server_directory),
            "chunk": CHUNK,
            "target": TARGET,
            "play_time_online": play_time_online,
            "play_time_after_stop": play_time_stopped,
            "save": save,
        }
    return summary


def print_summary(summary):
    membership = summary["membership"]
    source = summary["source_lease"]
    destination = summary["destination_lease"]
    quit_record = summary["quit"]
    print("PASS: single-JVM real-player Region crossing acceptance", flush=True)
    print(
        f"  membership: player={membership.player} from={REGION_FROM_TEXT} to={REGION_TO_TEXT} "
        f"fromCount={membership.from_count} toCount={membership.to_count}", flush=True)
    print(
        f"  leases: {REGION_FROM_TEXT} owner=node-a epoch={source.epoch} state=LEADER "
        f"expiry={source.expiry_text}; {REGION_TO_TEXT} owner=node-a epoch={destination.epoch} "
        f"state=LEADER expiry={destination.expiry_text}", flush=True)
    if quit_record is None:
        raise RuntimeError("the validated summary is missing the mandatory quit record")
    suffix = f" regionMissing={str(quit_record.region_missing).lower()}"
    print(f"  quit: player={quit_record.player} region={REGION_TO_TEXT} present=false "
          f"sourceRegion={REGION_FROM_TEXT} sourcePresent=false{suffix} "
          "(exactly one valid post-disconnect LOOM_REGION_QUIT required)",
          flush=True)
    print(
        f"  readiness: {REGION_FROM_TEXT} owner=node-a epoch>0 before Done "
        f"(reported epoch={summary['epoch']}); 101,100 readiness not required", flush=True)
    print(
        f"  world: serverDir={summary['server_directory']} "
        f"minecraft=127.0.0.1:{summary['port']} chunk={CHUNK[0]},{CHUNK[1]} "
        f"target={TARGET[0]},{TARGET[1]},{TARGET[2]}", flush=True)
    print(
        f"  ordinary save: {summary['save']} acknowledged while the player was online",
        flush=True)
    print(
        f"  online gameplayDiskAudit: play_time={summary['play_time_online']} "
        "(playerdata Pos Region 101,100, Inventory gold_block, exact target minecraft:gold_block)",
        flush=True)
    print(
        f"  after normal stop: play_time={summary['play_time_after_stop']} "
        f"(grew by {summary['play_time_after_stop'] - summary['play_time_online']}); "
        "same playerdata and exact target checks", flush=True)
    print(
        "  forbidden conditions: none (LOOM_GAMEPLAY_FAIL_STOP, LOOM_REGION_ERROR, "
        "RegionNotAssigned, Skipping Loom Region tick, AUTHORIZATION_FAILED, "
        "STALE_DISCARDED, REGION_CLOSED, UNFENCED_WRITE, moved too quickly/wrongly, "
        "invalid_player_movement, position correction, off-main/chunk-system crash, "
        "LOOM_TICK_PROBE, LOOM_WORLDSTORE_, transfer/handoff)", flush=True)
    print(
        "  cleanup: all disposable processes (authority, sidecar, setup/formal JVMs, client, "
        "Gradle invocations), plugin copy, world, and temporary directory were removed",
        flush=True)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Set LOOM_GRADLE_CMD and LOOM_MVN_CMD to override build tools "
               "(default: the repository Gradle wrapper and mvn from PATH).")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True),
                        help="Optional local Mojang 26.3 server jar; preseed the paperclip cache")
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True),
                        help="Paperclip jar for the disposable server")
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True),
                        help="Loom repository containing the Go commands")
    parser.add_argument("java", nargs="?", default="java",
                        help="Java 25 executable for the disposable server (default: java)")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="loom-real-player-crossing-") as directory:
        root = Path(directory)
        children = []
        clients = []
        try:
            summary = run(args, root, children, clients)
            if any(item.process.poll() is None for item in [*children, *clients]):
                raise RuntimeError("a disposable process was not reaped")
        except BaseException:
            print("--- Region-crossing harness failed; diagnostic tails follow ---", flush=True)
            GAMEPLAY.print_diagnostics(children, clients)
            raise
    if root.exists():
        raise RuntimeError("temporary test files were not removed")
    print_summary(summary)


if __name__ == "__main__":
    main()
