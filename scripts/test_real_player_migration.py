#!/usr/bin/env python3
"""Real-player A -> B player-session migration acceptance (player-only handoff).

This runner is the acceptance entry point for a bounded, real-TCP player handoff.
It intentionally does NOT move a Loom Region: node-a owns Region 100,100, node-b
owns Region 104,100 (and its complete tick footprint), and only the player session
is handed from A to B. The server-side handoff wiring is expected to expose the
operator-only console command and log contract below; this script is authored and
unit-tested ahead of that wiring and must not claim PASS without a complete run.

Server commands (console):
  A: loom-player-migration start <name> <targetNode>
  B: loom-player-migration prepare-target <uuid> <x> <y> <z> <yaw> <pitch>
  A: loom-player-migration commit <uuid> <host> <port>

Server log contract (all migration tokens use the LOOM_PLAYER_MIGRATION_ prefix):
  A LOOM_PLAYER_MIGRATION_SEALED player=<uuid> transferId=<32 hex> epoch=2 \
      target=node-b checksum=<64 hex>
  B LOOM_PLAYER_MIGRATION_TARGET_READY player=<uuid> transferId=<32 hex> epoch=2
  A LOOM_PLAYER_MIGRATION_COMMITTED player=<uuid> transferId=<32 hex> epoch=2
  A LOOM_PLAYER_MIGRATION_TRANSFER_SENT player=<uuid> transferId=<32 hex> \
      host=127.0.0.1 port=<B>
  B LOOM_PLAYER_MIGRATION_ADMITTED player=<uuid> transferId=<32 hex> epoch=2 \
      transferred=true
  A LOOM_PLAYER_MIGRATION_SOURCE_RELEASED player=<uuid> transferId=<32 hex>

Client log contract (implemented by LoomRealPlayerClient):
  LOOM_REAL_PLAYER READY|PLACED ... (session 1)
  LOOM_REAL_PLAYER TRANSFER_REQUEST ... session=1 host= port=
  LOOM_REAL_PLAYER TRANSFER_CONNECT ... session=2 ... intent=transfer
  LOOM_REAL_PLAYER RECONNECTED ... session=2
  LOOM_REAL_PLAYER TRANSFERRED_READY ... session=2 x= y= z=
  LOOM_REAL_PLAYER TRANSFERRED_PLACED ... session=2 x= y= z=
  LOOM_REAL_PLAYER DISCONNECTED ... session=2

Required configuration for both disposable servers:
  server.properties: accepts-transfers=true, online-mode=false, fixed level-seed,
    independent loopback port and world directory per JVM.
  shreddedpaper.yml: loom.enabled=true, loom.player-migration-enabled=true,
    loom.owned-regions=[<own region>], independent node-id/sidecar-address,
    all probes/auto-save/auto-restore disabled, and
    optimizations.write-player-saves-async: false.

Control plane:
  loom-coordinator serve-region-authority ... --player-session-store <dir>
  loom-sidecar ... --player-sessions (one independent sidecar per node)

Usage:
  test_real_player_migration.py [--vanilla-jar JAR] paperclip loom [java]

The runner never restarts the client process and never masks a normal LOGIN as a
migration. Failure at any stage is a hard failure; there is no PASS on a partial
timeline.
"""

import argparse
import hashlib
import importlib.util
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid as uuidlib
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent


def load_module(filename, name):
    """Load an existing helper module by path, compatible with python3 -I."""
    path = SCRIPT_DIR / filename
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load the integration helpers from {path}")
    module = importlib.util.module_from_spec(spec)
    previous_bytecode = sys.dont_write_bytecode
    previous_module = sys.modules.get(name)
    sys.dont_write_bytecode = True
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous_bytecode
        if previous_module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = previous_module
    return module


GAMEPLAY = load_module("test_real_player_gameplay.py", "_loom_migration_gameplay")
REGION = load_module("test_worldstore_region.py", "_loom_migration_region")
STARTUP = GAMEPLAY.STARTUP
PROBE = REGION.PROBE

SOURCE_NODE = "node-a"
TARGET_NODE = "node-b"
SOURCE_REGION = (100, 100)
TARGET_REGION = (104, 100)
SOURCE_REGION_TEXT = "100,100"
TARGET_REGION_TEXT = "104,100"
PLAYER_NAME = "LoomMigrateA"
SOURCE_SPAWN = (12806.5, 101.0, 12804.5)
TARGET_SPAWN = (13318.5, 101.0, 12804.5)
TRANSFER_YAW = 90.0
TRANSFER_PITCH = 0.0
FIRST_TARGET = (12808, 101, 12804)
SECOND_TARGET = (13320, 101, 12804)
RECOVERY_RECONNECT_POS = (SECOND_TARGET[0] - 0.5, TARGET_SPAWN[1], SECOND_TARGET[2] - 0.5)
FIRST_CHUNK = (800, 800)
SECOND_CHUNK = (832, 800)
EXPECTED_SESSION_EPOCH = 2
AUDIT_MIN_PLAY_TIME = 40
HOLD_SECONDS = 5.0
GOLD_BLOCK = "minecraft:gold_block"
# The client starts this deadline at its first PLACED record. A cold, disposable
# gameplayDiskAudit Gradle invocation plus the five-second hold and the seal must
# fit comfortably before the required transfer, so keep a wide bound.
TRANSFER_TIMEOUT_SECONDS = 900

# Setup fixtures. forceload/floor/air are inclusive block ranges.
FORCELOAD_A = (12800, 12800, 12815, 12815)
FORCELOAD_B = (13312, 12800, 13327, 12815)
FLOOR_A = (12800, 100, 12800, 12815, 100, 12815)
AIR_A = (12800, 101, 12800, 12815, 103, 12815)
FLOOR_B = (13312, 100, 12800, 13327, 100, 12815)
AIR_B = (13312, 101, 12800, 13327, 103, 12815)

SETUP_SPEC_A = {
    "spawn_block": (12806, 101, 12804),
    "target": FIRST_TARGET,
    "forceload": FORCELOAD_A,
    "floor": FLOOR_A,
    "air": AIR_A,
    "tokens": {
        "floor": "LOOM_MIGRATION_SETUP_A_FLOOR",
        "space": "LOOM_MIGRATION_SETUP_A_SPACE",
        "below": "LOOM_MIGRATION_SETUP_A_TARGET_BELOW",
        "target": "LOOM_MIGRATION_SETUP_A_TARGET_AIR",
    },
}
SETUP_SPEC_B = {
    "spawn_block": (13316, 101, 12804),
    "target": SECOND_TARGET,
    "forceload": FORCELOAD_B,
    "floor": FLOOR_B,
    "air": AIR_B,
    "tokens": {
        "floor": "LOOM_MIGRATION_SETUP_B_FLOOR",
        "space": "LOOM_MIGRATION_SETUP_B_SPACE",
        "below": "LOOM_MIGRATION_SETUP_B_TARGET_BELOW",
        "target": "LOOM_MIGRATION_SETUP_B_TARGET_AIR",
    },
}

SEALED_TOKEN = "LOOM_PLAYER_MIGRATION_SEALED"
TARGET_READY_TOKEN = "LOOM_PLAYER_MIGRATION_TARGET_READY"
COMMITTED_TOKEN = "LOOM_PLAYER_MIGRATION_COMMITTED"
TRANSFER_SENT_TOKEN = "LOOM_PLAYER_MIGRATION_TRANSFER_SENT"
ADMITTED_TOKEN = "LOOM_PLAYER_MIGRATION_ADMITTED"
SOURCE_RELEASED_TOKEN = "LOOM_PLAYER_MIGRATION_SOURCE_RELEASED"
FAILED_TOKEN = "LOOM_PLAYER_MIGRATION_FAILED"

CLIENT_READY_TOKEN = "LOOM_REAL_PLAYER READY"
CLIENT_PLACED_TOKEN = "LOOM_REAL_PLAYER PLACED"
TRANSFER_REQUEST_TOKEN = "LOOM_REAL_PLAYER TRANSFER_REQUEST"
TRANSFER_CONNECT_TOKEN = "LOOM_REAL_PLAYER TRANSFER_CONNECT"
TRANSFER_HOLD_TOKEN = "LOOM_REAL_PLAYER TRANSFER_HOLD"
LOGIN_CONNECT_TOKEN = "LOOM_REAL_PLAYER LOGIN_CONNECT"
RECONNECTED_TOKEN = "LOOM_REAL_PLAYER RECONNECTED"
TRANSFERRED_READY_TOKEN = "LOOM_REAL_PLAYER TRANSFERRED_READY"
TRANSFERRED_PLACED_TOKEN = "LOOM_REAL_PLAYER TRANSFERRED_PLACED"
CLIENT_DISCONNECTED_TOKEN = "LOOM_REAL_PLAYER DISCONNECTED"
CLIENT_ERROR_TOKEN = "LOOM_REAL_PLAYER ERROR"
AUDIT_OK_TOKEN = "LOOM_GAMEPLAY_DISK_OK"
AUDIT_ERROR_TOKEN = "LOOM_GAMEPLAY_DISK_ERROR"

TRANSFER_ID_RE = re.compile(r"[0-9a-f]{32}")
CHECKSUM_RE = re.compile(r"[0-9a-f]{64}")
CANONICAL_UUID_RE = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
FIELD_RE = re.compile(r"(?<![A-Za-z0-9_])([A-Za-z][A-Za-z0-9_]*)=([^\s,]+)")
TIMEOUT_FAILURE = re.compile(
    r"LOOM_PLAYER_MIGRATION_FAILED|LOOM_PLAYER_MIGRATION_ERROR|loom-player-migration failed|"
    r"Unknown or incomplete command|Incorrect argument for command|"
    r"LOOM_GAMEPLAY_FAIL_STOP|LOOM_REGION_ERROR|RegionNotAssigned")

REQUIRED_EVENT_KINDS = (
    "client_ready",
    "client_placed",
    "migration_sealed",
    "migration_target_ready",
    "migration_committed",
    "migration_transfer_sent",
    "transfer_request",
    "transfer_connect",
    "migration_admitted",
    "client_reconnected",
    "transferred_ready",
    "transferred_placed",
    "migration_source_released",
    "a_player_left",
    "b_player_joined",
    "client_disconnected",
    "b_player_left",
)

# Pairwise order: <first> must be observed before <second>.
REQUIRED_ORDER = (
    ("client_ready", "client_placed"),
    ("client_placed", "migration_sealed"),
    ("migration_sealed", "migration_target_ready"),
    ("migration_target_ready", "migration_committed"),
    ("migration_committed", "migration_transfer_sent"),
    ("migration_transfer_sent", "transfer_request"),
    ("transfer_request", "transfer_connect"),
    ("transfer_connect", "client_reconnected"),
    ("client_reconnected", "transferred_ready"),
    ("migration_transfer_sent", "migration_admitted"),
    ("migration_transfer_sent", "migration_source_released"),
    ("migration_transfer_sent", "a_player_left"),
    ("migration_admitted", "transferred_ready"),
    ("transferred_ready", "transferred_placed"),
    ("transferred_ready", "client_disconnected"),
    ("client_disconnected", "b_player_left"),
)

MIGRATION_FORBIDDEN_LITERALS = (
    "LOOM_PLAYER_MIGRATION_FAILED",
    "LOOM_PLAYER_MIGRATION_ERROR",
    "loom-player-migration failed",
    "LOOM_GAMEPLAY_FAIL_STOP",
    "LOOM_REGION_ERROR",
    "RegionNotAssigned",
    "Skipping Loom Region tick",
    "LOOM_MIGRATION_PROBE failed",
)
MIGRATION_FORBIDDEN_PATTERNS = (
    re.compile(r"\bmoved too quickly\b|\bmoved wrongly\b", re.IGNORECASE),
    re.compile(r"\binvalid[_ ]player[_ ]movement\b", re.IGNORECASE),
    re.compile(r"\bposition[ _-]?correction\b|\bposition corrected\b", re.IGNORECASE),
    re.compile(r"(?<![A-Za-z0-9])LOOM_POSITION_[A-Z_]*"),
)


class MigrationError(RuntimeError):
    """Raised when the handoff contract or its chronological evidence is violated."""


@dataclass(frozen=True)
class MigrationExpectation:
    player_uuid: str
    player_name: str = PLAYER_NAME
    source_node: str = SOURCE_NODE
    target_node: str = TARGET_NODE
    target_host: str = "127.0.0.1"
    target_port: int = 0
    source_spawn: tuple = SOURCE_SPAWN
    target_pos: tuple = TARGET_SPAWN
    first_target: tuple = FIRST_TARGET
    second_target: tuple = SECOND_TARGET
    epoch: int = EXPECTED_SESSION_EPOCH


@dataclass
class Event:
    kind: str
    side: str
    fields: dict = field(default_factory=dict)
    order: int = 0
    at: float = 0.0
    line: str = ""


def event(kind, side, fields, line="", at=0.0):
    return Event(kind=kind, side=side, fields=dict(fields), line=line, at=at)


# ---------------------------------------------------------------- token parsing

def parse_fields(line):
    fields = {}
    for key, value in FIELD_RE.findall(line):
        if key in fields:
            raise MigrationError(f"duplicate field {key}= in log record: {line.strip()}")
        fields[key] = value
    return fields


def require_fields(fields, names, token):
    missing = [name for name in names if name not in fields]
    if missing:
        raise MigrationError(f"{token} is missing required fields {missing}: {fields}")


def canonical_uuid(value, label):
    try:
        return str(uuidlib.UUID(value))
    except (ValueError, AttributeError) as exception:
        raise MigrationError(f"{label} is not a UUID: {value!r}") from exception


def require_transfer_id(value, label):
    if not isinstance(value, str) or TRANSFER_ID_RE.fullmatch(value) is None:
        raise MigrationError(f"{label} is not a 32-character lowercase transferId: {value!r}")
    return value


def require_checksum(value, label):
    if not isinstance(value, str) or CHECKSUM_RE.fullmatch(value) is None:
        raise MigrationError(f"{label} is not a 64-character lowercase SHA-256 checksum: {value!r}")
    return value


def require_int(value, label):
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exception:
        raise MigrationError(f"{label} is not an integer: {value!r}") from exception
    return parsed


def require_float(value, label):
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exception:
        raise MigrationError(f"{label} is not numeric: {value!r}") from exception
    if parsed != parsed or parsed in (float("inf"), float("-inf")):
        raise MigrationError(f"{label} is not finite: {value!r}")
    return parsed


def require_close(actual, expected, label, tolerance=0.001):
    if abs(actual - expected) > tolerance:
        raise MigrationError(f"{label} is {actual}, expected {expected} (tolerance {tolerance})")


def parse_server_event(side, line):
    """Parse one server log line into an Event, or return None."""
    if FAILED_TOKEN in line:
        return event("migration_failed", side, parse_fields(line), line)
    token = None
    for candidate in (SEALED_TOKEN, TARGET_READY_TOKEN, COMMITTED_TOKEN,
                      TRANSFER_SENT_TOKEN, ADMITTED_TOKEN, SOURCE_RELEASED_TOKEN):
        if candidate in line:
            token = candidate
            break
    if token is None:
        return None
    fields = parse_fields(line)
    if token == SEALED_TOKEN:
        require_fields(fields, ("player", "transferId", "epoch", "target", "checksum"), token)
        canonical_uuid(fields["player"], "SEALED player")
        require_transfer_id(fields["transferId"], "SEALED transferId")
        require_int(fields["epoch"], "SEALED epoch")
        require_checksum(fields["checksum"], "SEALED checksum")
        return event("migration_sealed", side, fields, line)
    if token == TARGET_READY_TOKEN:
        require_fields(fields, ("player", "transferId"), token)
        canonical_uuid(fields["player"], "TARGET_READY player")
        require_transfer_id(fields["transferId"], "TARGET_READY transferId")
        if "epoch" in fields:
            require_int(fields["epoch"], "TARGET_READY epoch")
        if "checksum" in fields:
            require_checksum(fields["checksum"], "TARGET_READY checksum")
        return event("migration_target_ready", side, fields, line)
    if token == COMMITTED_TOKEN:
        require_fields(fields, ("player", "transferId"), token)
        canonical_uuid(fields["player"], "COMMITTED player")
        require_transfer_id(fields["transferId"], "COMMITTED transferId")
        if "epoch" in fields:
            require_int(fields["epoch"], "COMMITTED epoch")
        if "checksum" in fields:
            require_checksum(fields["checksum"], "COMMITTED checksum")
        return event("migration_committed", side, fields, line)
    if token == TRANSFER_SENT_TOKEN:
        require_fields(fields, ("player", "transferId", "host", "port"), token)
        canonical_uuid(fields["player"], "TRANSFER_SENT player")
        require_transfer_id(fields["transferId"], "TRANSFER_SENT transferId")
        place = fields["port"]
        try:
            port = int(place)
        except ValueError as exception:
            raise MigrationError(f"TRANSFER_SENT port is not an integer: {place!r}") from exception
        if not 1 <= port <= 65535:
            raise MigrationError(f"TRANSFER_SENT port is out of range: {port}")
        if "epoch" in fields:
            require_int(fields["epoch"], "TRANSFER_SENT epoch")
        if "checksum" in fields:
            require_checksum(fields["checksum"], "TRANSFER_SENT checksum")
        return event("migration_transfer_sent", side, fields, line)
    if token == ADMITTED_TOKEN:
        require_fields(fields, ("player", "transferId", "epoch", "transferred"), token)
        canonical_uuid(fields["player"], "ADMITTED player")
        require_transfer_id(fields["transferId"], "ADMITTED transferId")
        require_int(fields["epoch"], "ADMITTED epoch")
        transferred = fields["transferred"].lower()
        if transferred not in ("true", "false"):
            raise MigrationError(f"ADMITTED transferred is not boolean: {fields['transferred']!r}")
        if transferred != "true":
            raise MigrationError("ADMITTED must report transferred=true; a plain LOGIN is not a migration")
        return event("migration_admitted", side, fields, line)
    if token == SOURCE_RELEASED_TOKEN:
        require_fields(fields, ("player", "transferId"), token)
        canonical_uuid(fields["player"], "SOURCE_RELEASED player")
        require_transfer_id(fields["transferId"], "SOURCE_RELEASED transferId")
        if "epoch" in fields:
            require_int(fields["epoch"], "SOURCE_RELEASED epoch")
        return event("migration_source_released", side, fields, line)
    raise MigrationError(f"unhandled player migration token {token}: {line.strip()}")


def parse_player_event(side, line):
    """Parse the ordinary join/leave line used as an anti-fake witness."""
    if PLAYER_NAME not in line:
        return None
    if side == "B":
        if "joined the game" in line:
            return event("b_player_joined", side, {"name": PLAYER_NAME}, line)
        if re.search(r"(?:left the game|lost connection|disconnected)", line):
            return event("b_player_left", side, {"name": PLAYER_NAME}, line)
        return None
    if side == "A" and re.search(r"(?:left the game|lost connection|disconnected)", line):
        return event("a_player_left", side, {"name": PLAYER_NAME}, line)
    return None


def parse_client_event(side, line):
    if CLIENT_ERROR_TOKEN in line:
        return event("client_error", side, {}, line)
    if TRANSFERRED_READY_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid", "session", "x", "y", "z"), TRANSFERRED_READY_TOKEN)
        if require_int(fields["session"], "TRANSFERRED_READY session") != 2:
            raise MigrationError(f"TRANSFERRED_READY is not session 2: {line.strip()}")
        canonical_uuid(fields["uuid"], "TRANSFERRED_READY uuid")
        for axis in ("x", "y", "z"):
            require_float(fields[axis], f"TRANSFERRED_READY {axis}")
        return event("transferred_ready", side, fields, line)
    if TRANSFERRED_PLACED_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid", "session", "x", "y", "z"), TRANSFERRED_PLACED_TOKEN)
        if require_int(fields["session"], "TRANSFERRED_PLACED session") != 2:
            raise MigrationError(f"TRANSFERRED_PLACED is not session 2: {line.strip()}")
        return event("transferred_placed", side, fields, line)
    if TRANSFER_REQUEST_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid", "session", "host", "port"), TRANSFER_REQUEST_TOKEN)
        if require_int(fields["session"], "TRANSFER_REQUEST session") != 1:
            raise MigrationError(f"TRANSFER_REQUEST must come from session 1: {line.strip()}")
        canonical_uuid(fields["uuid"], "TRANSFER_REQUEST uuid")
        return event("transfer_request", side, fields, line)
    if TRANSFER_CONNECT_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid", "session", "host", "port", "intent"), TRANSFER_CONNECT_TOKEN)
        if require_int(fields["session"], "TRANSFER_CONNECT session") != 2:
            raise MigrationError(f"TRANSFER_CONNECT is not session 2: {line.strip()}")
        if fields["intent"] != "transfer":
            raise MigrationError(f"TRANSFER_CONNECT intent is not transfer: {line.strip()}")
        canonical_uuid(fields["uuid"], "TRANSFER_CONNECT uuid")
        return event("transfer_connect", side, fields, line)
    if RECONNECTED_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid", "session"), RECONNECTED_TOKEN)
        if require_int(fields["session"], "RECONNECTED session") != 2:
            raise MigrationError(f"RECONNECTED is not session 2: {line.strip()}")
        return event("client_reconnected", side, fields, line)
    if CLIENT_DISCONNECTED_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name",), CLIENT_DISCONNECTED_TOKEN)
        session = require_int(fields["session"], "DISCONNECTED session") if "session" in fields else 1
        return event("client_disconnected", side, fields, line)
    if CLIENT_PLACED_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "x", "y", "z"), CLIENT_PLACED_TOKEN)
        return event("client_placed", side, fields, line)
    if CLIENT_READY_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid"), CLIENT_READY_TOKEN)
        canonical_uuid(fields["uuid"], "READY uuid")
        return event("client_ready", side, fields, line)
    return None


def parse_recovery_client_event(side, line):
    """Parse the additional events used only by the crash/restart acceptance path."""
    if TRANSFER_HOLD_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid", "session", "host", "port"), TRANSFER_HOLD_TOKEN)
        require(require_int(fields["session"], "TRANSFER_HOLD session") == 1,
                "TRANSFER_HOLD must precede the first target connection")
        canonical_uuid(fields["uuid"], "TRANSFER_HOLD uuid")
        return event("transfer_hold", side, fields, line)
    if LOGIN_CONNECT_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid", "session", "host", "port", "intent"), LOGIN_CONNECT_TOKEN)
        require(require_int(fields["session"], "LOGIN_CONNECT session") in (2, 3),
                "LOGIN_CONNECT must be the recovery or post-JoinComplete session")
        require(fields["intent"] == "login", "recovery connection must use ordinary LOGIN")
        canonical_uuid(fields["uuid"], "LOGIN_CONNECT uuid")
        return event("login_connect", side, fields, line)
    if RECONNECTED_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid", "session"), RECONNECTED_TOKEN)
        require(require_int(fields["session"], "RECONNECTED session") in (2, 3),
                "recovery RECONNECTED session must be 2 or 3")
        return event("client_reconnected", side, fields, line)
    if TRANSFERRED_READY_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("name", "uuid", "session", "x", "y", "z"), TRANSFERRED_READY_TOKEN)
        require(require_int(fields["session"], "TRANSFERRED_READY session") in (2, 3),
                "recovery TRANSFERRED_READY session must be 2 or 3")
        canonical_uuid(fields["uuid"], "TRANSFERRED_READY uuid")
        for axis in ("x", "y", "z"):
            require_float(fields[axis], f"TRANSFERRED_READY {axis}")
        return event("transferred_ready", side, fields, line)
    return parse_client_event(side, line)


def parse_audit_event(line):
    if AUDIT_OK_TOKEN in line:
        fields = parse_fields(line)
        require_fields(fields, ("uuid", "play_time", "block"), AUDIT_OK_TOKEN)
        canonical_uuid(fields["uuid"], "audit uuid")
        play_time = require_int(fields["play_time"], "audit play_time")
        if play_time <= 0:
            raise MigrationError(f"audit play_time is not positive: {play_time}")
        if fields["block"] != GOLD_BLOCK:
            raise MigrationError(f"audit target block is {fields['block']!r}, expected {GOLD_BLOCK}")
        return event("audit_ok", "disk", fields, line)
    if AUDIT_ERROR_TOKEN in line:
        return event("audit_error", "disk", parse_fields(line), line)
    return None


# ---------------------------------------------------------------- validation

def require(condition, message):
    if not condition:
        raise MigrationError(message)


def region_of(position):
    return (int(position[0] // 128), int(position[2] // 128))


def chunk_of(position):
    return (int(position[0]) // 16, int(position[2]) // 16)


def validate_fixture(source_region=SOURCE_REGION, target_region=TARGET_REGION,
                     source_spawn=SOURCE_SPAWN, target_spawn=TARGET_SPAWN,
                     first_chunk=FIRST_CHUNK, second_chunk=SECOND_CHUNK,
                     first_target=FIRST_TARGET, second_target=SECOND_TARGET,
                     forceload_a=FORCELOAD_A, floor_a=FLOOR_A, air_a=AIR_A,
                     forceload_b=FORCELOAD_B, floor_b=FLOOR_B, air_b=AIR_B):
    """Validate the player-only A->B fixture without touching the filesystem."""
    require(source_region != target_region,
            f"source and target Regions must differ, both are {source_region}")
    require(abs(source_region[0] - target_region[0]) > 2
            or abs(source_region[1] - target_region[1]) > 2,
            f"source {source_region} and target {target_region} 3x3 lock footprints overlap")
    require(region_of(source_spawn) == source_region,
            f"source spawn {source_spawn} is in Region {region_of(source_spawn)}, expected {source_region}")
    require(region_of(target_spawn) == target_region,
            f"target spawn {target_spawn} is in Region {region_of(target_spawn)}, expected {target_region}")
    require(region_of(first_target) == source_region,
            f"first target {first_target} is not in source Region {source_region}")
    require(region_of(second_target) == target_region,
            f"second target {second_target} is not in target Region {target_region}")
    require(chunk_of(first_target) == first_chunk,
            f"first target chunk {chunk_of(first_target)} != {first_chunk}")
    require(chunk_of(second_target) == second_chunk,
            f"second target chunk {chunk_of(second_target)} != {second_chunk}")
    for name, position, chunk in (("source spawn", source_spawn, chunk_of(source_spawn)),
                                  ("first target", first_target, first_chunk),
                                  ("second target", second_target, second_chunk)):
        require(0 <= position[0] and 0 <= position[2],
                f"{name} {position} is outside the positive coordinate plane")

    def covered_by(box, point):
        return (box[0] <= point[0] <= box[3] and box[1] <= point[1] <= box[4]
                and box[2] <= point[2] <= box[5])

    def forceload_covers(box, chunk):
        return (box[0] // 16 <= chunk[0] <= box[2] // 16
                and box[1] // 16 <= chunk[1] <= box[3] // 16)

    spawn_block_a = (int(source_spawn[0]), int(source_spawn[1]), int(source_spawn[2]))
    require(chunk_of(spawn_block_a) == chunk_of(source_spawn),
            "source spawn block and spawn position disagree on chunk")
    require(forceload_covers(forceload_a, chunk_of(source_spawn)),
            "source forceload does not cover the spawn chunk")
    require(forceload_covers(forceload_b, second_chunk),
            "target forceload does not cover the destination chunk")
    require(covered_by(floor_a, (spawn_block_a[0], 100, spawn_block_a[2])),
            "source stone floor does not cover the spawn block")
    require(covered_by(air_a, spawn_block_a), "source air volume does not cover the spawn block")
    require(covered_by(floor_a, (first_target[0], 100, first_target[2])),
            "source stone floor does not cover the first target")
    require(covered_by(air_a, first_target), "source air volume does not cover the first target")
    require(covered_by(floor_b, (second_target[0], 100, second_target[2])),
            "target stone floor does not cover the second target")
    require(covered_by(air_b, second_target), "target air volume does not cover the second target")
    require(covered_by(air_b, target_spawn), "target air volume does not cover the destination spawn")
    require(int(source_spawn[1]) == 101 and int(target_spawn[1]) == 101,
            "spawn Y must be 101 for the prepared floor/air fixture")


def render_migration_server_files(directory, node, port, sidecar_address, owned_region, vanilla_jar=None):
    """Write one disposable formal server directory (player-migration enabled)."""
    directory.mkdir(parents=True, exist_ok=True)
    if vanilla_jar is not None:
        cache = directory / "cache"
        cache.mkdir(exist_ok=True)
        shutil.copyfile(vanilla_jar, cache / "mojang_26.3.jar")
    (directory / "eula.txt").write_text("eula=true\n")
    (directory / "server.properties").write_text(
        "server-ip=127.0.0.1\n"
        f"server-port={port}\n"
        "online-mode=false\n"
        "white-list=false\n"
        "enforce-secure-profile=false\n"
        "gamemode=creative\n"
        "max-players=2\n"
        "view-distance=2\n"
        "simulation-distance=2\n"
        "spawn-protection=0\n"
        "allow-flight=true\n"
        "enable-query=false\n"
        "enable-rcon=false\n"
        "accepts-transfers=true\n"
        "level-name=world\n"
        "level-seed=848269240\n")
    owned = ", ".join(f'"{entry}"' for entry in GAMEPLAY.render_owned_regions(owned_region))
    (directory / "shreddedpaper.yml").write_text(
        "loom:\n"
        "  enabled: true\n"
        "  tick-probe-enabled: false\n"
        "  checkpoint-probe-enabled: false\n"
        "  migration-probe-enabled: false\n"
        "  player-migration-enabled: true\n"
        "  world-store-probe-enabled: false\n"
        "  world-store-auto-save-interval-millis: 0\n"
        "  world-store-auto-save-regions: []\n"
        "  world-store-auto-restore-regions: []\n"
        f"  owned-regions: [{owned}]\n"
        f"  node-id: '{node}'\n"
        f"  sidecar-address: '{sidecar_address}'\n"
        "  lease-duration-millis: 300000\n"
        "  renewal-interval-millis: 15000\n"
        "  tick-safety-margin-millis: 250\n"
        "  acquisition-timeout-millis: 10000\n"
        "  rpc-timeout-millis: 5000\n"
        "optimizations:\n"
        "  write-player-saves-async: false\n")


def assert_migration_configuration(directory, node, owned_region):
    """Require the formal configuration that player migration depends on."""
    text = (directory / "shreddedpaper.yml").read_text()
    required = (
        "  enabled: true\n",
        "  player-migration-enabled: true\n",
        "  migration-probe-enabled: false\n",
        "  world-store-probe-enabled: false\n",
        "  world-store-auto-save-interval-millis: 0\n",
        "  world-store-auto-save-regions: []\n",
        "  world-store-auto-restore-regions: []\n",
        f'  owned-regions: ["{owned_region}"]\n',
        f"  node-id: '{node}'\n",
        "optimizations:\n  write-player-saves-async: false\n",
    )
    missing = [line for line in required if line not in text]
    if missing:
        raise MigrationError(
            f"formal migration configuration is missing or wrong in {directory}: {missing}")
    properties = (directory / "server.properties").read_text()
    for line in ("accepts-transfers=true\n", "online-mode=false\n", "level-name=world\n"):
        if line not in properties:
            raise MigrationError(
                f"server.properties in {directory} is missing {line.strip()}")


# ---------------------------------------------------------------- timeline rules

def validate_migration_events(events, expectation):
    """Strictly validate the complete player-migration timeline and identity chain."""
    ordered = list(events)
    by_kind = {}
    for index, record in enumerate(ordered):
        require(isinstance(record, Event), f"timeline entry {index} is not an Event")
        by_kind.setdefault(record.kind, []).append((index, record))

    def one(kind):
        entries = by_kind.get(kind, [])
        if len(entries) != 1:
            found = [item[1].line.strip() for item in entries]
            raise MigrationError(
                f"expected exactly one {kind} event, found {len(entries)}: {found}")
        return entries[0]

    for kind in REQUIRED_EVENT_KINDS:
        one(kind)
    for kind in ("migration_failed", "client_error"):
        if by_kind.get(kind):
            raise MigrationError(
                f"the handoff emitted a forbidden {kind} event: {by_kind[kind][0][1].line.strip()}")

    index_by_kind = {kind: one(kind)[0] for kind in REQUIRED_EVENT_KINDS}
    for first, second in REQUIRED_ORDER:
        if index_by_kind[first] >= index_by_kind[second]:
            raise MigrationError(
                f"event order violation: {first} (index {index_by_kind[first]}) "
                f"must precede {second} (index {index_by_kind[second]})")

    ready = one("client_ready")[1]
    require(ready.fields.get("name") == expectation.player_name,
            f"client READY name {ready.fields.get('name')!r} != {expectation.player_name!r}")
    require(canonical_uuid(ready.fields["uuid"], "client READY uuid") == expectation.player_uuid,
            f"client READY uuid {ready.fields['uuid']} != expected player {expectation.player_uuid}")
    for kind in ("client_placed", "transferred_placed"):
        record = one(kind)[1]
        require(record.fields.get("name") == expectation.player_name,
                f"{kind} name {record.fields.get('name')!r} != {expectation.player_name!r}")
    placed = one("client_placed")[1]
    for axis, expected in zip(("x", "y", "z"), expectation.first_target):
        require_close(require_float(placed.fields[axis], "client_placed " + axis),
                      float(expected), "client_placed " + axis)
    placed_after = one("transferred_placed")[1]
    for axis, expected in zip(("x", "y", "z"), expectation.second_target):
        require_close(require_float(placed_after.fields[axis], "transferred_placed " + axis),
                      float(expected), "transferred_placed " + axis)

    sealed = one("migration_sealed")[1]
    require(canonical_uuid(sealed.fields["player"], "SEALED player") == expectation.player_uuid,
            f"SEALED player {sealed.fields['player']} != expected {expectation.player_uuid}")
    require(sealed.fields.get("target") == expectation.target_node,
            f"SEALED target {sealed.fields.get('target')!r} != {expectation.target_node!r}")
    sealed_epoch = require_int(sealed.fields["epoch"], "SEALED epoch")
    require(sealed_epoch == expectation.epoch,
            f"SEALED epoch {sealed_epoch} != expected {expectation.epoch}")
    transfer_id = require_transfer_id(sealed.fields["transferId"], "SEALED transferId")
    checksum = require_checksum(sealed.fields["checksum"], "SEALED checksum")

    player_kinds = ("migration_target_ready", "migration_committed", "migration_transfer_sent",
                    "migration_admitted", "migration_source_released", "transfer_request",
                    "transfer_connect")
    for kind in player_kinds:
        record = one(kind)[1]
        require(canonical_uuid(record.fields["player"] if "player" in record.fields
                               else record.fields["uuid"], kind + " player") == expectation.player_uuid,
                f"{kind} player does not match expected {expectation.player_uuid}")
    for kind in ("migration_target_ready", "migration_committed", "migration_transfer_sent",
                 "migration_admitted", "migration_source_released"):
        record = one(kind)[1]
        require(record.fields.get("transferId") == transfer_id,
                f"{kind} transferId {record.fields.get('transferId')!r} != SEALED {transfer_id}")
        if "checksum" in record.fields:
            require_checksum(record.fields["checksum"], kind + " checksum")
            require(record.fields["checksum"] == checksum,
                    f"{kind} checksum does not match the SEALED snapshot")
        if "epoch" in record.fields:
            epoch = require_int(record.fields["epoch"], kind + " epoch")
            require(epoch == expectation.epoch,
                    f"{kind} epoch {epoch} != expected {expectation.epoch}")

    admitted = one("migration_admitted")[1]
    require(admitted.fields.get("transferred", "").lower() == "true",
            "ADMITTED did not report transferred=true")

    transfer_sent = one("migration_transfer_sent")[1]
    for label, record in (("TRANSFER_SENT", transfer_sent),
                          ("TRANSFER_REQUEST", one("transfer_request")[1]),
                          ("TRANSFER_CONNECT", one("transfer_connect")[1])):
        require(record.fields.get("host") == expectation.target_host,
                f"{label} host {record.fields.get('host')!r} != {expectation.target_host!r}")
        require(require_int(record.fields["port"], label + " port") == expectation.target_port,
                f"{label} port {record.fields['port']} != expected target port {expectation.target_port}")
    require(one("transfer_connect")[1].fields.get("intent") == "transfer",
            "TRANSFER_CONNECT was not a TRANSFER-intent reconnect")
    require(require_int(one("transfer_request")[1].fields.get("session", "1"),
                        "TRANSFER_REQUEST session") == 1,
            "TRANSFER_REQUEST did not come from session 1")
    for kind in ("transfer_connect", "client_reconnected", "transferred_ready",
                 "transferred_placed"):
        require(require_int(one(kind)[1].fields.get("session", "1"), kind + " session") == 2,
                f"{kind} did not come from session 2")
    for kind in ("transfer_request", "transfer_connect", "client_reconnected",
                 "transferred_ready", "client_disconnected"):
        record = one(kind)[1]
        if "uuid" in record.fields:
            require(canonical_uuid(record.fields["uuid"], kind + " uuid") == expectation.player_uuid,
                    f"{kind} uuid does not match expected player {expectation.player_uuid}")
    require(require_int(one("client_disconnected")[1].fields.get("session", "1"),
                        "DISCONNECTED session") == 2,
            "the final client disconnect must come from session 2")

    transferred = one("transferred_ready")[1]
    for axis, expected in zip(("x", "y", "z"), expectation.target_pos):
        require_close(require_float(transferred.fields[axis], "TRANSFERRED_READY " + axis),
                      float(expected), "TRANSFERRED_READY " + axis, tolerance=0.001)

    for kind in ("a_player_left", "b_player_joined", "b_player_left"):
        record = one(kind)[1]
        require(record.fields.get("name") == expectation.player_name,
                f"{kind} does not name {expectation.player_name!r}")

    return {
        "validated": True,
        "player": expectation.player_uuid,
        "transfer_id": transfer_id,
        "checksum": checksum,
        "epoch": sealed_epoch,
        "source_node": expectation.source_node,
        "target_node": expectation.target_node,
        "target_host": expectation.target_host,
        "target_port": expectation.target_port,
        "timeline": [record.kind for record in ordered],
    }


def validate_recovery_events(events, expectation):
    """Validate the target-JVM crash/recovery timeline without weakening normal rules."""
    expected = (
        "client_ready", "client_placed", "migration_sealed", "migration_target_ready",
        "migration_committed", "migration_transfer_sent", "transfer_request", "transfer_hold",
        "migration_source_released", "a_player_left", "migration_target_ready", "login_connect",
        "migration_admitted", "recovery_admitted", "b_player_joined", "client_reconnected",
        "transferred_ready", "transferred_placed", "login_connect", "client_reconnected",
        "transferred_ready", "client_disconnected", "b_player_left",
    )
    ordered = list(events)
    require(len(ordered) == len(expected),
            f"recovery timeline has {len(ordered)} events, expected {len(expected)}")
    for index, (record, kind) in enumerate(zip(ordered, expected)):
        require(isinstance(record, Event) and record.kind == kind,
                f"recovery timeline position {index} is {getattr(record, 'kind', None)!r}, expected {kind}")
    by_kind = {}
    for record in ordered:
        by_kind.setdefault(record.kind, []).append(record)

    sealed = by_kind["migration_sealed"][0]
    player_uuid = canonical_uuid(sealed.fields["player"], "recovery SEALED player")
    require(player_uuid == expectation.player_uuid, "recovery player identity changed")
    require(sealed.fields.get("target") == expectation.target_node, "recovery target changed")
    epoch = require_int(sealed.fields["epoch"], "recovery SEALED epoch")
    require(epoch == expectation.epoch, "recovery session epoch changed")
    transfer_id = require_transfer_id(sealed.fields["transferId"], "recovery SEALED transferId")
    checksum = require_checksum(sealed.fields["checksum"], "recovery SEALED checksum")

    for record in ordered:
        if record.kind in ("migration_target_ready", "migration_committed", "migration_transfer_sent",
                           "migration_admitted", "migration_source_released", "recovery_admitted"):
            require(record.fields.get("transferId") == transfer_id,
                    f"{record.kind} changed the recovery transferId")
            if "epoch" in record.fields:
                require(require_int(record.fields["epoch"], record.kind + " epoch") == epoch,
                        f"{record.kind} changed the recovery epoch")
            if "checksum" in record.fields:
                require(record.fields["checksum"] == checksum,
                        f"{record.kind} changed the immutable snapshot checksum")
        if record.kind in ("migration_sealed", "migration_target_ready", "migration_committed",
                           "migration_transfer_sent", "migration_admitted", "migration_source_released",
                           "recovery_admitted"):
            require(canonical_uuid(record.fields["player"], record.kind + " player") == player_uuid,
                    f"{record.kind} player identity changed")

    for record in by_kind["login_connect"]:
        require(record.fields.get("intent") == "login", "recovery used TRANSFER intent instead of LOGIN")
        require(record.fields.get("host") == expectation.target_host,
                "recovery LOGIN used a different host")
        require(require_int(record.fields["port"], "LOGIN_CONNECT port") == expectation.target_port,
                "recovery LOGIN used a different destination port")
    for record, session in zip(by_kind["login_connect"], (2, 3)):
        require(require_int(record.fields["session"], "LOGIN_CONNECT session") == session,
                f"LOGIN_CONNECT session must be {session}")
    for record, session in zip(by_kind["client_reconnected"], (2, 3)):
        require(require_int(record.fields["session"], "RECONNECTED session") == session,
                f"RECONNECTED session must be {session}")
    for record, session in zip(by_kind["transferred_ready"], (2, 3)):
        require(require_int(record.fields["session"], "TRANSFERRED_READY session") == session,
                f"TRANSFERRED_READY session must be {session}")
        expected_position = expectation.target_pos if session == 2 else RECOVERY_RECONNECT_POS
        for axis, expected_value in zip(("x", "y", "z"), expected_position):
            require_close(require_float(record.fields[axis], "TRANSFERRED_READY " + axis),
                          float(expected_value), "TRANSFERRED_READY " + axis)

    hold = by_kind["transfer_hold"][0]
    require(require_int(hold.fields["session"], "TRANSFER_HOLD session") == 1,
            "TRANSFER_HOLD did not happen before the first target connection")
    require(hold.fields.get("host") == expectation.target_host,
            "TRANSFER_HOLD host changed")
    require(require_int(hold.fields["port"], "TRANSFER_HOLD port") == expectation.target_port,
            "TRANSFER_HOLD port changed")
    request = by_kind["transfer_request"][0]
    require(require_int(request.fields["session"], "TRANSFER_REQUEST session") == 1,
            "TRANSFER_REQUEST did not come from session 1")
    require(request.fields.get("host") == expectation.target_host,
            "TRANSFER_REQUEST host changed")
    require(require_int(request.fields["port"], "TRANSFER_REQUEST port") == expectation.target_port,
            "TRANSFER_REQUEST port changed")
    require(by_kind["migration_admitted"][0].fields.get("transferred", "").lower() == "true",
            "recovery admission did not report transferred=true")
    recovery = by_kind["recovery_admitted"][0]
    require(recovery.fields.get("resumed") == "true", "recovery record did not resume the snapshot")
    placed = by_kind["client_placed"][0]
    for axis, expected_value in zip(("x", "y", "z"), expectation.first_target):
        require_close(require_float(placed.fields[axis], "client_placed " + axis),
                      float(expected_value), "client_placed " + axis)
    placed_after = by_kind["transferred_placed"][0]
    for axis, expected_value in zip(("x", "y", "z"), expectation.second_target):
        require_close(require_float(placed_after.fields[axis], "transferred_placed " + axis),
                      float(expected_value), "transferred_placed " + axis)
    require(placed_after.fields.get("session") == "2",
            "second gold block was not placed by the recovered session")
    require(require_int(by_kind["client_disconnected"][0].fields.get("session", "1"),
                        "recovery DISCONNECTED session") == 3,
            "final ordinary disconnect must come from session 3")
    for kind in ("client_ready", "client_placed", "transferred_placed"):
        require(by_kind[kind][0].fields.get("name") == expectation.player_name,
                f"{kind} player name changed")
    for kind in ("b_player_joined", "b_player_left", "a_player_left"):
        require(by_kind[kind][0].fields.get("name") == expectation.player_name,
                f"{kind} player name changed")
    for kind in ("client_ready", "transfer_request", "transfer_hold", "login_connect",
                 "client_reconnected", "transferred_ready", "transferred_placed",
                 "client_disconnected"):
        for record in by_kind[kind]:
            require(canonical_uuid(record.fields["uuid"], kind + " uuid") == player_uuid,
                    f"{kind} UUID changed")
    return {
        "validated": True,
        "recovery": True,
        "player": player_uuid,
        "transfer_id": transfer_id,
        "checksum": checksum,
        "epoch": epoch,
        "source_node": expectation.source_node,
        "target_node": expectation.target_node,
        "target_host": expectation.target_host,
        "target_port": expectation.target_port,
        "timeline": [record.kind for record in ordered],
    }


def validate_stats(play_time_source, play_time_target_online, play_time_target_after_stop):
    """Reject a fresh-player reset and require target-side stats to keep growing."""
    values = (("source online play_time", play_time_source),
              ("target online play_time", play_time_target_online),
              ("target after-stop play_time", play_time_target_after_stop))
    parsed = {}
    for label, value in values:
        number = require_int(value, label)
        require(number > 0, f"{label} is not positive: {number}")
        parsed[label] = number
    source = parsed["source online play_time"]
    online = parsed["target online play_time"]
    stopped = parsed["target after-stop play_time"]
    require(online >= source,
            f"target play_time regressed: source={source} target={online}; "
            "this is the signature of a fresh player or a lost stats file")
    require(stopped >= online,
            f"target play_time regressed after the online audit: online={online} stopped={stopped}")
    return {
        "play_time_source": source,
        "play_time_target_online": online,
        "play_time_target_after_stop": stopped,
        "growth": stopped - online,
    }


NEGATIVE_AUDIT_BLOCK_REASONS = (
    "missing persisted target chunk",
    "expected minecraft:gold_block",
)


def validate_negative_audit(exit_code, text, label):
    """A source-side audit must fail specifically because the second block is absent.

    Any failure is not enough: a source whose playerdata position no longer matches
    the audited Region also fails, so that would mask a double write.
    """
    require(exit_code != 0,
            f"{label}: the source audit succeeded; the migrated block was written to node-a")
    require(AUDIT_ERROR_TOKEN in text,
            f"{label}: the source audit failed without {AUDIT_ERROR_TOKEN}; output tail:\n"
            + GAMEPLAY.tail(text))
    evidence = [reason for reason in NEGATIVE_AUDIT_BLOCK_REASONS if reason in text]
    require(evidence,
            f"{label}: the source audit failed for an unrelated reason (no missing chunk or "
            f"wrong-block evidence); output tail:\n{GAMEPLAY.tail(text)}")
    if "playerdata Pos" in text and "missing persisted target chunk" not in text:
        raise MigrationError(
            f"{label}: the source audit failed on playerdata position mapping, which would mask "
            f"a double write; output tail:\n{GAMEPLAY.tail(text)}")
    return text


# ---------------------------------------------------------------- source digest

def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def player_file_paths(server_directory, player_uuid):
    world = Path(server_directory) / "world"
    return (
        ("player_data", world / "players" / "data" / (player_uuid + ".dat")),
        ("stats", world / "players" / "stats" / (player_uuid + ".json")),
        ("advancements", world / "players" / "advancements" / (player_uuid + ".json")),
    )


def snapshot_player_files(server_directory, player_uuid):
    result = {}
    for kind, path in player_file_paths(server_directory, player_uuid):
        try:
            result[kind] = sha256_file(path) if path.is_file() else None
        except OSError:
            # The server may atomically replace the file between the check and the read.
            result[kind] = None
    return result


def wait_player_files(server_directory, player_uuid, seconds=60):
    """Wait until the sealed source files exist and are stable across two polls."""
    deadline = time.monotonic() + seconds
    previous = None
    while True:
        snapshot = snapshot_player_files(server_directory, player_uuid)
        ready = snapshot["player_data"] is not None and snapshot["stats"] is not None
        if ready and snapshot == previous:
            return snapshot
        if time.monotonic() >= deadline:
            raise MigrationError(
                f"timed out after {seconds}s waiting for stable source player files for "
                f"{player_uuid}: {snapshot}")
        previous = snapshot if ready else None
        time.sleep(0.25)


def validate_source_unchanged(baseline, after, label="source player files"):
    """After the seal the source must never write player data, stats or advancements again."""
    for kind in ("player_data", "stats"):
        require(baseline.get(kind) is not None,
                f"{label}: baseline {kind} is missing; cannot prove the source stopped writing")
    if baseline != after:
        changed = [kind for kind in sorted(set(baseline) | set(after))
                   if baseline.get(kind) != after.get(kind)]
        raise MigrationError(
            f"{label}: source files changed after the seal: {changed}; "
            f"before={baseline} after={after}")
    return after


# ---------------------------------------------------------------- forbidden scan

def scan_migration_forbidden(paths):
    """Reuse the existing gameplay scan and add the player-migration failure contract."""
    GAMEPLAY.scan_forbidden(paths)
    for path in paths:
        if not path.exists():
            continue
        text = path.read_text(errors="replace")
        for literal in MIGRATION_FORBIDDEN_LITERALS:
            index = text.find(literal)
            if index >= 0:
                raise MigrationError(
                    f"forbidden migration token {literal!r} in {path}: {GAMEPLAY.line_at(text, index)}")
        for pattern in MIGRATION_FORBIDDEN_PATTERNS:
            match = pattern.search(text)
            if match is not None:
                raise MigrationError(
                    f"forbidden migration condition {pattern.pattern!r} in {path}: "
                    f"{GAMEPLAY.line_at(text, match.start())}")


# ---------------------------------------------------------------- process helpers

def server_command(args):
    return [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
            "-jar", str(args.paperclip), "--nogui"]


def client_command(gradle, port, recovery=False):
    arguments = (
        f"127.0.0.1 {port} {PLAYER_NAME} "
        f"{SOURCE_SPAWN[0]:.1f} {SOURCE_SPAWN[1]:.0f} {SOURCE_SPAWN[2]:.1f} "
        f"{FIRST_TARGET[0]} {FIRST_TARGET[1]} {FIRST_TARGET[2]} "
        f"--place-after-transfer {SECOND_TARGET[0]} {SECOND_TARGET[1]} {SECOND_TARGET[2]} "
        f"--expect-transfer-pos {TARGET_SPAWN[0]:.1f} {TARGET_SPAWN[1]:.0f} {TARGET_SPAWN[2]:.1f} "
        f"--transfer-timeout {TRANSFER_TIMEOUT_SECONDS} --require-transfer")
    if recovery:
        arguments += " --pause-before-transfer --recovery-login"
    return gradle + [
        ":shreddedpaper-server:realPlayerClient",
        *GAMEPLAY.gradle_disposable_flags(gradle),
        f"--args={arguments}",
    ]


def audit_command(gradle, server_directory, identifier, chunk, target):
    return GAMEPLAY.audit_command(gradle, server_directory, identifier, chunk, target)


def wait_regex_line(child, pattern, seconds, offset, description):
    try:
        for line in child.lines(seconds, offset):
            if pattern.search(line):
                print(f"{child.log.name}: {line.strip()}", flush=True)
                return line
    except RuntimeError as exception:
        raise MigrationError(
            f"{child.log.name}: failed while waiting for {description}: {exception}") from exception
    raise MigrationError(
        f"timed out after {seconds}s waiting for {description} in {child.log.name}; tail:\n"
        f"{GAMEPLAY.tail(GAMEPLAY.read_log_since(child, offset))}")


def wait_event(child, side, parser, expected_kind, seconds, offset, events):
    """Wait for one contract event and append it to the observed timeline."""
    try:
        for line in child.lines(seconds, offset):
            record = parser(side, line)
            if record is not None:
                if record.kind == "client_error" or (record.kind == "migration_failed"
                                                       and expected_kind != "migration_failed"):
                    raise MigrationError(
                        f"handoff failure in {child.log.name}: {line.strip()}")
                if record.kind == expected_kind:
                    record.order = len(events) + 1
                    record.at = time.monotonic()
                    events.append(record)
                    print(f"{side}: {line.strip()}", flush=True)
                    return record
                continue
            if TIMEOUT_FAILURE.search(line):
                raise MigrationError(f"handoff failure in {child.log.name}: {line.strip()}")
    except RuntimeError as exception:
        raise MigrationError(
            f"{child.log.name}: failed while waiting for {expected_kind}: {exception}") from exception
    raise MigrationError(
        f"timed out after {seconds}s waiting for {expected_kind} in {child.log.name}; tail:\n"
        f"{GAMEPLAY.tail(GAMEPLAY.read_log_since(child, offset))}")


def wait_client_event(client, needle, expected_kind, seconds, events, parser=None):
    parser = parse_client_event if parser is None else parser
    try:
        line = client.wait_for_text(needle, seconds)
    except RuntimeError as exception:
        raise MigrationError(
            f"{client.name}: failed while waiting for {needle}: {exception}") from exception
    record = parser("C", line)
    if record is None or record.kind != expected_kind:
        raise MigrationError(
            f"{client.name}: {needle!r} produced unexpected record "
            f"{record.kind if record else None}: {line.strip()}")
    record.order = len(events) + 1
    record.at = time.monotonic()
    events.append(record)
    print(f"C: {line.strip()}", flush=True)
    return record


def command_and_wait(child, side, command, expected_kind, seconds, events, offset=None):
    if offset is None:
        offset = child.log.stat().st_size
    print(f"{side} console: {command}", flush=True)
    child.command(command)
    return wait_event(child, side, parse_server_event, expected_kind, seconds, offset, events)


PLAYER_EVENT_KINDS = ("a_player_left", "b_player_left", "b_player_joined")


def collect_server_log_events(path, side):
    events = []
    seen_player_kinds = set()
    text = Path(path).read_text(errors="replace")
    for line in text.splitlines():
        record = parse_server_event(side, line)
        if record is None:
            record = parse_player_event(side, line)
        if record is None:
            continue
        # A vanilla disconnect logs both "lost connection" and "left the game".
        # Both are the same ordinary leave witness; keep the first only.
        if record.kind in PLAYER_EVENT_KINDS:
            if record.kind in seen_player_kinds:
                continue
            seen_player_kinds.add(record.kind)
        events.append(record)
    return events


def collect_client_log_events(path):
    events = []
    text = Path(path).read_text(errors="replace")
    for line in text.splitlines():
        record = parse_client_event("C", line)
        if record is not None:
            events.append(record)
    return events


def collect_recovery_client_log_events(path):
    events = []
    text = Path(path).read_text(errors="replace")
    for line in text.splitlines():
        record = parse_recovery_client_event("C", line)
        if record is not None:
            events.append(record)
    return events


def validate_log_record_counts(a_events, b_events, c_events):
    """Reject duplicate stages and a restarted/second client even if a wait missed them."""
    combined = list(a_events) + list(b_events) + list(c_events)
    counts = {}
    for record in combined:
        counts[record.kind] = counts.get(record.kind, 0) + 1
    for kind in REQUIRED_EVENT_KINDS:
        if kind in PLAYER_EVENT_KINDS:
            sides = {record.side for record in combined if record.kind == kind}
            if len(sides) != 1:
                raise MigrationError(
                    f"logs contain {counts.get(kind, 0)} {kind} records from sides {sides}; "
                    "expected exactly one side with an ordinary join/leave witness")
        elif counts.get(kind, 0) != 1:
            raise MigrationError(
                f"logs contain {counts.get(kind, 0)} {kind} records; expected exactly one")
    for kind in ("migration_failed", "client_error"):
        if counts.get(kind):
            raise MigrationError(f"logs contain a forbidden {kind} record")
    invalid = sorted(set(counts) - set(REQUIRED_EVENT_KINDS))
    if invalid:
        raise MigrationError(f"logs contain unexpected migration records: {invalid}")
    return counts


def validate_log_record_order(a_events, b_events, c_events):
    """Validate the chronological order *inside* each log file, not just observation order."""
    def require_order(events, pairs, label):
        positions = {}
        for index, record in enumerate(events):
            positions.setdefault(record.kind, index)
        for first, second in pairs:
            if first in positions and second in positions and positions[first] >= positions[second]:
                raise MigrationError(
                    f"{label} log order violation: {first} (line index {positions[first]}) "
                    f"must precede {second} (line index {positions[second]})")

    require_order(a_events, (
        ("migration_sealed", "migration_committed"),
        ("migration_committed", "migration_transfer_sent"),
        ("migration_transfer_sent", "migration_source_released"),
    ), "A")
    require_order(b_events, (
        ("migration_target_ready", "migration_admitted"),
        ("migration_admitted", "b_player_left"),
    ), "B")
    require_order(c_events, (
        ("client_ready", "client_placed"),
        ("client_placed", "transfer_request"),
        ("transfer_request", "transfer_connect"),
        ("transfer_connect", "client_reconnected"),
        ("client_reconnected", "transferred_ready"),
        ("transferred_ready", "transferred_placed"),
        ("transferred_placed", "client_disconnected"),
    ), "client")


def finish_negative_audit(process, label):
    try:
        code = process.wait(GAMEPLAY.GRADLE_TIMEOUT)
    except subprocess.TimeoutExpired as exception:
        raise MigrationError(
            f"{label} did not finish within {GAMEPLAY.GRADLE_TIMEOUT}s") from exception
    finally:
        process.close()
    text = process.log.read_text(errors="replace") if process.log.exists() else ""
    return code, text


# ---------------------------------------------------------------- orchestration

def run(args, root, children, clients):
    validate_fixture()
    events = []

    print("building disposable Loom coordinator, sidecars, and player-session store", flush=True)
    binaries = REGION.build_binaries(args.loom, root)
    keys, allow = REGION.worker_identities(binaries, root)

    with ExitStack() as stack:
        def launch(command, log_name, cwd=None, console=False):
            child = PROBE.Child(command, root / log_name, cwd=cwd, console=console)
            children.append(child)
            stack.callback(child.close)
            return child

        server_a_dir = root / "server-a"
        server_b_dir = root / "server-b"

        # One disposable setup JVM per side prepares the spawn platform, the exact
        # target columns, and the forceloaded chunks before the control plane starts.
        for label, directory, node, spec in (
                ("a", server_a_dir, SOURCE_NODE, SETUP_SPEC_A),
                ("b", server_b_dir, TARGET_NODE, SETUP_SPEC_B)):
            GAMEPLAY.write_server_files(directory, node, 0, "127.0.0.1:1", False, None,
                                        args.vanilla_jar)
            setup = launch(server_command(args), f"setup-{label}.log", cwd=directory, console=True)
            REGION.wait_message(setup, GAMEPLAY.DONE, GAMEPLAY.SETUP_TIMEOUT, 0,
                                tolerate_failures=True)
            GAMEPLAY.prepare_setup_world(setup, spec)
            STARTUP.stop_server(setup, timeout=GAMEPLAY.SERVER_STOP_TIMEOUT)
            print(f"setup {label.upper()} completed and stopped normally", flush=True)

        coordinator = launch(
            [binaries["loom-coordinator"], "serve-region-authority",
             "--store", str(root / "leases"), "--world-store", str(root / "journal"),
             "--player-session-store", str(root / "player-sessions"),
             "--identity", str(keys["coordinator"]), "--listen", REGION.LOOPBACK, *allow],
            "authority.log")
        startup = coordinator.startup()
        address = next(
            item for item in startup["listen_addresses"]
            if item.startswith("/ip4/127.0.0.1/udp/"))
        if not re.fullmatch(r"/ip4/127\.0\.0\.1/udp/[1-9]\d*/quic-v1/p2p/[^/]+", address):
            raise MigrationError("the authority did not advertise a disposable loopback endpoint")
        print(f"authority listening at {address}", flush=True)

        def sidecar(node):
            child = launch(
                [binaries["loom-sidecar"], "--identity", str(keys[node]), "--node-id", node,
                 "--authority", address, "--listen", REGION.LOOPBACK,
                 "--checkpoint-store", str(root / f"{node}-checkpoints"), "--player-sessions",
                 *allow, "--grpc", "127.0.0.1:0"],
                f"{node}-sidecar.log")
            grpc_address = child.startup()["grpc_address"]
            host, _, port = grpc_address.rpartition(":")
            if host != "127.0.0.1" or not port.isdigit() or int(port) == 0:
                raise MigrationError(f"{node} did not advertise a loopback ephemeral gRPC address")
            return grpc_address

        grpc_a = sidecar(SOURCE_NODE)
        grpc_b = sidecar(TARGET_NODE)
        print(f"sidecar A gRPC={grpc_a}; sidecar B gRPC={grpc_b}", flush=True)

        port_a, port_b = GAMEPLAY.discover_free_tcp_ports(2)
        print(f"Minecraft TCP endpoints: A=127.0.0.1:{port_a} B=127.0.0.1:{port_b}", flush=True)

        render_migration_server_files(server_a_dir, SOURCE_NODE, port_a, grpc_a,
                                      [SOURCE_REGION_TEXT], args.vanilla_jar)
        render_migration_server_files(server_b_dir, TARGET_NODE, port_b, grpc_b,
                                      [TARGET_REGION_TEXT], args.vanilla_jar)
        assert_migration_configuration(server_a_dir, SOURCE_NODE, SOURCE_REGION_TEXT)
        assert_migration_configuration(server_b_dir, TARGET_NODE, TARGET_REGION_TEXT)

        server_a = launch(server_command(args), "server-a.log", cwd=server_a_dir, console=True)
        server_b = launch(server_command(args), "server-b.log", cwd=server_b_dir, console=True)
        epoch_a = GAMEPLAY.await_gameplay_startup(server_a, SOURCE_REGION, SOURCE_NODE)
        epoch_b = GAMEPLAY.await_gameplay_startup(server_b, TARGET_REGION, TARGET_NODE)
        print(f"gameplay admission: A={SOURCE_REGION_TEXT} epoch={epoch_a}, "
              f"B={TARGET_REGION_TEXT} epoch={epoch_b}", flush=True)

        gradle = GAMEPLAY.gradle_prefix()
        print(f"Gradle command: {' '.join(gradle)}", flush=True)
        client = GAMEPLAY.ClientProcess(client_command(gradle, port_a), GAMEPLAY.REPO_ROOT,
                                        root / "client.log", PLAYER_NAME)
        clients.append(client)
        stack.callback(client.close)

        ready_line = client.wait_for_text(GAMEPLAY.CLIENT_READY, GAMEPLAY.CLIENT_READY_TIMEOUT)
        player_uuid = GAMEPLAY.parse_client_ready(ready_line, PLAYER_NAME)
        ready = parse_client_event("C", ready_line)
        ready.order = len(events) + 1
        events.append(ready)
        print(f"client READY uuid={player_uuid}", flush=True)
        placed_line = client.wait_for_text(GAMEPLAY.CLIENT_PLACED, GAMEPLAY.CLIENT_PLACED_TIMEOUT)
        placed = parse_client_event("C", placed_line)
        placed.order = len(events) + 1
        events.append(placed)
        print("client PLACED the first gold block", flush=True)

        expect = MigrationExpectation(player_uuid=player_uuid, target_port=port_b)
        wait_regex_line(server_a, re.compile(re.escape(PLAYER_NAME) + r" joined the game"),
                        GAMEPLAY.CLIENT_PLACED_TIMEOUT, 0, "the source player join")
        client.assert_alive("the pre-migration hold")
        deadline = time.monotonic() + HOLD_SECONDS
        while time.monotonic() < deadline:
            client.assert_alive("the pre-migration hold")
            time.sleep(min(0.25, max(0.0, deadline - time.monotonic())))

        # Capture the source-side disk truth before the handoff: play_time, inventory,
        # and the exact first gold block must be durable and auditable online.
        save_a = GAMEPLAY.ordinary_save(server_a)
        audit_a = GAMEPLAY.GradleProcess(
            audit_command(gradle, server_a_dir, player_uuid, FIRST_CHUNK, FIRST_TARGET),
            root / "audit-a-online.log", GAMEPLAY.REPO_ROOT)
        children.append(audit_a)
        stack.callback(audit_a.close)
        play_time_source, _ = GAMEPLAY.finish_audit(audit_a, "source online gameplayDiskAudit")
        client.assert_alive("the source online audit")
        client.assert_no_token(TRANSFER_REQUEST_TOKEN, "the source online audit")
        print(f"source online save audited: play_time={play_time_source}", flush=True)

        # Phase 1: source seal. The same client process must stay connected throughout.
        sealed = command_and_wait(
            server_a, "A", f"loom-player-migration start {PLAYER_NAME} {TARGET_NODE}",
            "migration_sealed", GAMEPLAY.SERVER_READY_TIMEOUT, events)
        require(sealed.fields.get("target") == TARGET_NODE,
                f"SEALED target {sealed.fields.get('target')!r} != {TARGET_NODE!r}")
        require(require_int(sealed.fields["epoch"], "SEALED epoch") == EXPECTED_SESSION_EPOCH,
                f"SEALED epoch {sealed.fields['epoch']} != {EXPECTED_SESSION_EPOCH}")
        require(canonical_uuid(sealed.fields["player"], "SEALED player") == player_uuid,
                f"SEALED player {sealed.fields['player']} != {player_uuid}")
        source_snapshot = wait_player_files(server_a_dir, player_uuid)
        client.assert_alive("the source SEALED barrier")
        client.assert_no_token(TRANSFER_REQUEST_TOKEN, "the source SEALED barrier")
        client.assert_no_token(CLIENT_DISCONNECTED_TOKEN, "the source SEALED barrier")
        print("source sealed; the same client session stayed connected and was not saved", flush=True)

        # Phase 2: the target maps the immutable snapshot onto its explicit destination.
        b_join_offset = server_b.log.stat().st_size
        prepare = (f"loom-player-migration prepare-target {player_uuid} "
                   f"{TARGET_SPAWN[0]:.1f} {TARGET_SPAWN[1]:.1f} {TARGET_SPAWN[2]:.1f} "
                   f"{TRANSFER_YAW:.1f} {TRANSFER_PITCH:.1f}")
        command_and_wait(server_b, "B", prepare, "migration_target_ready",
                         GAMEPLAY.SERVER_READY_TIMEOUT, events)
        client.assert_alive("the target TARGET_READY barrier")
        client.assert_no_token(TRANSFER_REQUEST_TOKEN, "the target TARGET_READY barrier")
        print("target mapped the destination and reported TARGET_READY", flush=True)

        # Phase 3: commit, then transfer. The commit must be visible before the
        # client is allowed to receive and act on the transfer packet.
        a_release_offset = server_a.log.stat().st_size
        commit = f"loom-player-migration commit {player_uuid} 127.0.0.1 {port_b}"
        print(f"A console: {commit}", flush=True)
        server_a.command(commit)
        committed = wait_event(server_a, "A", parse_server_event, "migration_committed",
                               GAMEPLAY.SERVER_READY_TIMEOUT, a_release_offset, events)
        transfer_sent = wait_event(server_a, "A", parse_server_event, "migration_transfer_sent",
                                   GAMEPLAY.SERVER_READY_TIMEOUT, a_release_offset, events)
        require(require_int(transfer_sent.fields["port"], "TRANSFER_SENT port") == port_b,
                f"TRANSFER_SENT destination port {transfer_sent.fields['port']} != {port_b}")
        client.assert_alive("the commit/transfer boundary")

        transfer_request = wait_client_event(client, TRANSFER_REQUEST_TOKEN, "transfer_request",
                                            GAMEPLAY.CLIENT_READY_TIMEOUT, events)
        transfer_connect = wait_client_event(client, TRANSFER_CONNECT_TOKEN, "transfer_connect",
                                            GAMEPLAY.CLIENT_READY_TIMEOUT, events)
        admitted = wait_event(server_b, "B", parse_server_event, "migration_admitted",
                              GAMEPLAY.CLIENT_READY_TIMEOUT, b_join_offset, events)
        require(require_int(admitted.fields["epoch"], "ADMITTED epoch") == EXPECTED_SESSION_EPOCH,
                f"ADMITTED epoch {admitted.fields['epoch']} != {EXPECTED_SESSION_EPOCH}")
        wait_event(server_b, "B", parse_player_event, "b_player_joined",
                   GAMEPLAY.CLIENT_READY_TIMEOUT, b_join_offset, events)
        wait_client_event(client, RECONNECTED_TOKEN, "client_reconnected",
                          GAMEPLAY.CLIENT_READY_TIMEOUT, events)
        transferred_ready = wait_client_event(client, TRANSFERRED_READY_TOKEN, "transferred_ready",
                                             GAMEPLAY.CLIENT_READY_TIMEOUT, events)
        for axis, expected in zip(("x", "y", "z"), TARGET_SPAWN):
            require_close(require_float(transferred_ready.fields[axis], "TRANSFERRED_READY " + axis),
                          float(expected), "TRANSFERRED_READY " + axis)
        wait_event(server_a, "A", parse_server_event, "migration_source_released",
                   GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, a_release_offset, events)
        wait_event(server_a, "A", parse_player_event, "a_player_left",
                   GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, a_release_offset, events)
        wait_client_event(client, TRANSFERRED_PLACED_TOKEN, "transferred_placed",
                          GAMEPLAY.CLIENT_PLACED_TIMEOUT, events)
        print("player transferred with TRANSFER intent and placed the second gold block on B",
              flush=True)

        # Target-side online audit: inventory, stats and the exact target block.
        save_b = GAMEPLAY.ordinary_save(server_b)
        audit_b_online = GAMEPLAY.GradleProcess(
            audit_command(gradle, server_b_dir, player_uuid, SECOND_CHUNK, SECOND_TARGET),
            root / "audit-b-online.log", GAMEPLAY.REPO_ROOT)
        children.append(audit_b_online)
        stack.callback(audit_b_online.close)
        play_time_b_online, _ = GAMEPLAY.finish_audit(audit_b_online, "target online gameplayDiskAudit")
        client.assert_alive("the target online audit")

        # The source must not have the post-migration block: a source audit has to fail.
        negative = GAMEPLAY.GradleProcess(
            audit_command(gradle, server_a_dir, player_uuid, SECOND_CHUNK, SECOND_TARGET),
            root / "audit-a-second-block.log", GAMEPLAY.REPO_ROOT)
        children.append(negative)
        stack.callback(negative.close)
        negative_code, negative_text = finish_negative_audit(negative, "source second-block audit")
        validate_negative_audit(negative_code, negative_text, "source second-block audit")
        print("source has no post-migration block; only B wrote it", flush=True)

        # Final client disconnect through the real stdin contract.
        b_left_offset = server_b.log.stat().st_size
        client.send_line("disconnect")
        disconnected = wait_client_event(client, CLIENT_DISCONNECTED_TOKEN, "client_disconnected",
                                         GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, events)
        require(require_int(disconnected.fields.get("session", "1"), "DISCONNECTED session") == 2,
                "the final client disconnect is not from session 2")
        exit_code = client.wait_exit(120)
        if exit_code != 0:
            raise MigrationError(f"the client exited with {exit_code} after the real disconnect")
        client.close()
        wait_event(server_b, "B", parse_player_event, "b_player_left",
                   GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, b_left_offset, events)
        print("the transferred client disconnected and B observed the departure", flush=True)

        # B's final save proves the migrated stats continue to advance on the target.
        STARTUP.stop_server(server_b, timeout=GAMEPLAY.SERVER_STOP_TIMEOUT)
        audit_b_stopped = GAMEPLAY.GradleProcess(
            audit_command(gradle, server_b_dir, player_uuid, SECOND_CHUNK, SECOND_TARGET),
            root / "audit-b-after-stop.log", GAMEPLAY.REPO_ROOT)
        children.append(audit_b_stopped)
        stack.callback(audit_b_stopped.close)
        play_time_b_stopped, _ = GAMEPLAY.finish_audit(
            audit_b_stopped, "target after-stop gameplayDiskAudit")
        stats = validate_stats(play_time_source, play_time_b_online, play_time_b_stopped)

        # Source no-save proof: the sealed snapshot bytes must stay byte-identical
        # across the transfer and a normal source stop.
        source_after = snapshot_player_files(server_a_dir, player_uuid)
        validate_source_unchanged(source_snapshot, source_after,
                                  "source player files after the transfer")
        STARTUP.stop_server(server_a, timeout=GAMEPLAY.SERVER_STOP_TIMEOUT)
        source_final = snapshot_player_files(server_a_dir, player_uuid)
        validate_source_unchanged(source_snapshot, source_final,
                                  "source player files after a normal stop")

        # The source Region still contains the pre-migration block after its normal stop.
        audit_a_stopped = GAMEPLAY.GradleProcess(
            audit_command(gradle, server_a_dir, player_uuid, FIRST_CHUNK, FIRST_TARGET),
            root / "audit-a-after-stop.log", GAMEPLAY.REPO_ROOT)
        children.append(audit_a_stopped)
        stack.callback(audit_a_stopped.close)
        GAMEPLAY.finish_audit(audit_a_stopped, "source after-stop gameplayDiskAudit")

        # Full-log count validation also catches a restarted client or duplicate stage.
        a_events = collect_server_log_events(server_a.log, "A")
        b_events = collect_server_log_events(server_b.log, "B")
        c_events = collect_client_log_events(client.log)
        validate_log_record_counts(a_events, b_events, c_events)
        validate_log_record_order(a_events, b_events, c_events)
        summary = validate_migration_events(events, expect)
        summary.update({
            "play_time": stats,
            "source_snapshot": source_snapshot,
            "source_final": source_final,
            "epoch_a": epoch_a,
            "epoch_b": epoch_b,
            "port_a": port_a,
            "port_b": port_b,
            "server_directory_a": str(server_a_dir),
            "server_directory_b": str(server_b_dir),
            "save_a": save_a,
            "save_b": save_b,
            "audit_mode": "real-player player-only handoff",
        })

        forbidden_paths = (
            server_a.log, server_b.log, client.log,
            root / "setup-a.log", root / "setup-b.log",
            root / "audit-a-online.log", root / "audit-b-online.log",
            root / "audit-a-second-block.log",
            root / "audit-b-after-stop.log", root / "audit-a-after-stop.log",
        )
        scan_migration_forbidden(forbidden_paths)
        print("forbidden migration conditions were absent from every formal log", flush=True)
    return summary


def print_summary(summary):
    stats = summary["play_time"]
    print("PASS: real-player player-only A->B migration acceptance", flush=True)
    print(f"  player: {summary['player']} transferId={summary['transfer_id']} "
          f"epoch={summary['epoch']}", flush=True)
    print(f"  checksum: {summary['checksum']}", flush=True)
    print(f"  timeline: {' -> '.join(summary['timeline'])}", flush=True)
    print(f"  regions: source={SOURCE_REGION_TEXT} owner={summary['source_node']}; "
          f"target={TARGET_REGION_TEXT} owner={summary['target_node']} "
          f"(player-only handoff, no Region transfer)", flush=True)
    print(f"  traffic: A=127.0.0.1:{summary['port_a']} B=127.0.0.1:{summary['port_b']} "
          f"transfer target={summary['target_host']}:{summary['target_port']}", flush=True)
    print(f"  play_time: source_online={stats['play_time_source']} "
          f"target_online={stats['play_time_target_online']} "
          f"target_after_stop={stats['play_time_target_after_stop']} "
          f"(growth={stats['growth']})", flush=True)
    print(f"  source snapshot: {summary['source_snapshot']}", flush=True)
    print(f"  source final:    {summary['source_final']} (byte-identical after transfer and stop)",
          flush=True)
    print("  ordinary save: both servers acknowledged save-all flush while the relevant "
          "player state was durable", flush=True)
    print("  audits: source online + source after-stop (first block), target online + "
          "target after-stop (second block, inventory, play_time); source audit for the "
          "second block must fail", flush=True)
    print("  anti-fake: one client process, one UUID, TRANSFER intent, sealed->target-ready->"
          "committed->transfer ordering, no ordinary LOGIN, no client restart", flush=True)
    print("  forbidden conditions: none (migration failure, FAIL_STOP, Region errors, "
          "RegionNotAssigned, skipped Region tick, movement rejection, position correction)",
          flush=True)
    print("  cleanup: all disposable processes, worlds, sidecars, and temporary files were "
          "removed", flush=True)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="This runner is authored ahead of the server wiring; a complete run is "
               "required before any PASS claim.")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True),
                        help="Optional local Mojang 26.3 server jar; preseed the paperclip cache")
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True),
                        help="Paperclip jar for the disposable servers")
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True),
                        help="Loom repository containing the coordinator and sidecar commands")
    parser.add_argument("java", nargs="?", default="java",
                        help="Java executable for the disposable servers (default: java)")
    args = parser.parse_args()
    if args.vanilla_jar is not None and not args.vanilla_jar.is_file():
        parser.error(f"vanilla jar is not a file: {args.vanilla_jar}")
    if shutil.which(args.java) is None and not Path(args.java).is_file():
        parser.error(f"Java executable not found: {args.java}")

    with tempfile.TemporaryDirectory(prefix="loom-player-migration-") as directory:
        root = Path(directory)
        children = []
        clients = []
        try:
            summary = run(args, root, children, clients)
            if any(item.process.poll() is None for item in [*children, *clients]):
                raise MigrationError("a disposable process was not reaped")
        except BaseException:
            print("--- player-migration harness failed; diagnostic tails follow ---", flush=True)
            GAMEPLAY.print_diagnostics(children, clients)
            raise
    if root.exists():
        raise MigrationError("temporary test files were not removed")
    print_summary(summary)


if __name__ == "__main__":
    main()
