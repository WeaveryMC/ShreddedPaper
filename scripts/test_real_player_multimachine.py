#!/usr/bin/env python3
"""Real multi-machine A -> B player-session migration acceptance over SSH.

Topology (every host, port, domain, JDK and artifact path is a parameter; no
deployment value is stored in this repository):

* one public VPS runs only the Go coordinator and the SSH forward endpoint;
* node A and node B each run one Go sidecar and one independent Minecraft JVM;
* this host runs the real Gradle client and the Gradle disk audits.

Control plane: the coordinator listens on UDP/QUIC and the sidecars dial it
through the EasyTier dns4 magic domain as
``/dns4/<vps-name>/udp/<port>/quic-v1/p2p/<coordinator-peer>``.  The local
client reaches both Minecraft servers through two operator-provided SSH local
forwards (127.0.0.1:<local-a> -> A game port, 127.0.0.1:<local-b> -> B game
port) terminated on the VPS.  The commit destination, the client transfer
destination and the B admission therefore stay on loopback exactly like the
single-host harness.  This SSH forward is not NAT: it is a fixed
operator-provided transport path, not an automatic failover or HA layer.  The
client never restarts and a plain LOGIN is never accepted as a migration.
With --control-mode ssh, the coordinator binds VPS loopback and VPS-initiated
outbound local SSH tunnels from each sidecar to the VPS expose the coordinator
on each sidecar's loopback. That relay is not direct EasyTier connectivity or
NAT traversal, and provides no high-availability guarantee.

Deployment and cleanup: every remote host gets exactly one new mktemp
directory under its $HOME (never a fixed environment path).  Artifacts are
streamed with tar from the local staging directories into that directory.
Remote processes are started with setsid; their exact PGID/SID is recorded and
verified through ``/proc`` (PID == PGID == SID) before any signal, and they are
stopped with TERM/KILL
sent only to that recorded process group.  No name-based process matching is
used.  Remote audit data is streamed back with tar and extracted through a
strict allowlist (no absolute path, no "..", no links, bounded sizes) before
the existing Gradle disk audit runs on the local copy.  An SSH password, when
required, is read only from SSHPASS, or separately from VPS_SSHPASS and
NODE_SSHPASS. Split credentials are written only to fresh 0600 files in the
disposable local root and used through sshpass -f: secrets are never written
to this repository, passed on a command line, or printed.

The normal A -> B run requires SEALED -> TARGET_READY -> COMMITTED -> TRANSFER
-> ADMITTED and is validated with the existing migration parser and timeline
validator.  Normal recovery is reserved in the same state machine: the B-side
LOOM_PLAYER_MIGRATION_RECOVERY_ADMITTED record is parsed strictly by
``parse_recovery_event`` and is never produced by the normal run.  The opt-in
--fault-after-transfer-sent mode instead stops only the B JVM after the durable
TRANSFER_SENT barrier, restarts it with a new log/pid/FIFO, repeats the exact
same prepare-target, and requires ordinary LOGIN recovery plus a later ordinary
reconnect without a second recovery record.  This is target-JVM recovery, not
host failover, shared world storage, NAT traversal, or automatic HA.  Every wait is bounded;
failure prints bounded diagnostics and then removes the disposable remote
directories.

The separate --restart-after-transfer-sent coordinator|sidecar-b mode holds the
same client before target admission, stops the exact recorded control-process
PGID after source release, and starts a replacement in the same disposable root
with the same identity and authority.  The coordinator keeps its listen port;
sidecar-b keeps its loopback gRPC port.  Queried COMMITTED authority and the
retained snapshot are pinned before and after restart.  An operator-assisted,
idempotent repeat of prepare-target then resumes with ordinary LOGIN, followed
by an ACTIVE restore=false reconnect.  This is a real process restart, not RPC
response-loss injection, source takeover, a B-JVM crash, or an HA claim.

Usage (all values are deployment parameters, shown as placeholders):
  test_real_player_multimachine.py \
    --vps-ssh-host <vps-ssh-host> --vps-ssh-port <port> \
    --vps-ssh-user <user> --vps-domain <vps-dns4-name> \
    --node-a-ssh-host <a-ssh-host> --node-a-domain <a-dns4-name> \
    --node-b-ssh-host <b-ssh-host> --node-b-domain <b-dns4-name> \
    --node-ssh-user <user> --node-ssh-port <port> \
    --node-java <remote-jdk25-java> --paperclip <local-paperclip.jar> \
    [--vanilla-jar <local-mojang-jar>] [--a-port N] [--b-port N]
"""

import argparse
from contextlib import ExitStack
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import time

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


MIGRATION = load_module("test_real_player_migration.py", "_loom_multimachine_migration")
GAMEPLAY = MIGRATION.GAMEPLAY
REGION = MIGRATION.REGION
MigrationError = MIGRATION.MigrationError

PLAYER_NAME = MIGRATION.PLAYER_NAME
SOURCE_NODE = MIGRATION.SOURCE_NODE
TARGET_NODE = MIGRATION.TARGET_NODE
SOURCE_REGION = MIGRATION.SOURCE_REGION
TARGET_REGION = MIGRATION.TARGET_REGION
SOURCE_REGION_TEXT = MIGRATION.SOURCE_REGION_TEXT
TARGET_REGION_TEXT = MIGRATION.TARGET_REGION_TEXT
SOURCE_SPAWN = MIGRATION.SOURCE_SPAWN
TARGET_SPAWN = MIGRATION.TARGET_SPAWN
FIRST_TARGET = MIGRATION.FIRST_TARGET
SECOND_TARGET = MIGRATION.SECOND_TARGET
FIRST_CHUNK = MIGRATION.FIRST_CHUNK
SECOND_CHUNK = MIGRATION.SECOND_CHUNK
SETUP_SPEC_A = MIGRATION.SETUP_SPEC_A
SETUP_SPEC_B = MIGRATION.SETUP_SPEC_B
TRANSFER_REQUEST_TOKEN = MIGRATION.TRANSFER_REQUEST_TOKEN
TRANSFER_CONNECT_TOKEN = MIGRATION.TRANSFER_CONNECT_TOKEN
TRANSFER_HOLD_TOKEN = MIGRATION.TRANSFER_HOLD_TOKEN
LOGIN_CONNECT_TOKEN = MIGRATION.LOGIN_CONNECT_TOKEN
RECONNECTED_TOKEN = MIGRATION.RECONNECTED_TOKEN
TRANSFERRED_READY_TOKEN = MIGRATION.TRANSFERRED_READY_TOKEN
TRANSFERRED_PLACED_TOKEN = MIGRATION.TRANSFERRED_PLACED_TOKEN
CLIENT_DISCONNECTED_TOKEN = MIGRATION.CLIENT_DISCONNECTED_TOKEN
RECOVERY_ADMITTED_TOKEN = "LOOM_PLAYER_MIGRATION_RECOVERY_ADMITTED"

# Bound every external operation.  The values are deliberately generous but finite.
SSH_CONNECT_TIMEOUT = 20
SSH_COMMAND_TIMEOUT = 180
SSH_QUICK_TIMEOUT = 60
SSH_MAX_ATTEMPTS = 6


def ssh_retry_delay(attempt):
    return min(attempt, 2)
TRANSIENT_SSH_RE = re.compile(
    r"banner exchange|connection timed out|connection refused|connection reset|"
    r"broken pipe|connection closed|lost connection|stdio forwarding failed|no route to host|kex_exchange_identification|"
    r"operation timed out", re.IGNORECASE)
DEPLOY_TIMEOUT = 1800
LOG_POLL_SECONDS = 0.3
MAX_LOG_BYTES = 64 << 20
MAX_PULL_BYTES = 256 << 20
SERVER_STARTUP_TIMEOUT = 900
SETUP_STARTUP_TIMEOUT = 600
SERVER_STOP_TIMEOUT = 240
GROUP_STOP_GRACE = 30
FORWARD_READY_TIMEOUT = 180
PLAYER_FILE_WAIT_TIMEOUT = 120
ONE_TIME_PREFIX = "loom-multimachine"
REMOTE_LOOPBACK = "127.0.0.1"
CONTROL_SIDECARS_STAGE = "control-sidecars"
BINARY_NAMES = ("loom-coordinator", "loom-sidecar", "loom-transport")
CONTROL_ONLY_SCOPE = "control-preflight"
RESTART_AFTER_TRANSFER_SENT = ("coordinator", "sidecar-b")
RESTART_MAX_ATTEMPTS = 3
RESTART_QUERY_ATTEMPTS = 6


def require(condition, message):
    if not condition:
        raise MigrationError(message)


# ------------------------------------------------------------------ recovery

class RecoveryExpectation:
    """Reserved expectation for a future recovery branch; not exercised normally."""

    def __init__(self, player_uuid, transfer_id, epoch, checksum):
        self.player_uuid = MIGRATION.canonical_uuid(player_uuid, "recovery expectation player")
        self.transfer_id = MIGRATION.require_transfer_id(transfer_id, "recovery expectation transferId")
        self.epoch = MIGRATION.require_int(epoch, "recovery expectation epoch")
        self.checksum = MIGRATION.require_checksum(checksum, "recovery expectation checksum")


def parse_recovery_server_event(_side, line):
    if RECOVERY_ADMITTED_TOKEN not in line:
        return None
    return parse_recovery_event(line)


def parse_recovery_event(line, expectation=None):
    """Parse the reserved B-side recovery admission record.

    The normal runner never accepts this record: it exists so a later
    failure-reconnect branch can share the same state machine without weakening
    the normal SEALED -> TARGET_READY -> COMMITTED -> TRANSFER -> ADMITTED path.
    """
    if not isinstance(line, str) or RECOVERY_ADMITTED_TOKEN not in line:
        raise MigrationError(f"not a {RECOVERY_ADMITTED_TOKEN} record: {line!r}")
    fields = MIGRATION.parse_fields(line)
    MIGRATION.require_fields(
        fields, ("player", "transferId", "epoch", "checksum", "resumed"),
        RECOVERY_ADMITTED_TOKEN)
    player = MIGRATION.canonical_uuid(fields["player"], "recovery player")
    transfer_id = MIGRATION.require_transfer_id(fields["transferId"], "recovery transferId")
    epoch = MIGRATION.require_int(fields["epoch"], "recovery epoch")
    checksum = MIGRATION.require_checksum(fields["checksum"], "recovery checksum")
    resumed = fields["resumed"]
    require(resumed == "true", f"recovery resumed field must be exactly true: {resumed!r}")
    if expectation is not None:
        require(player == expectation.player_uuid,
                f"recovery player {player} != expected {expectation.player_uuid}")
        require(transfer_id == expectation.transfer_id,
                f"recovery transferId {transfer_id} != expected {expectation.transfer_id}")
        require(epoch == expectation.epoch,
                f"recovery epoch {epoch} != expected {expectation.epoch}")
        require(checksum == expectation.checksum,
                "recovery checksum does not match the sealed snapshot")
    return MIGRATION.event("recovery_admitted", "B", fields, line)


# ------------------------------------------------ synthetic failure evidence

# Pure-local contract oracle only: these witnesses are not production log tokens
# or a fault-injection mode. Sequences end at the tested retry barrier. A second
# pre-ACTIVE TRANSFER restore is legal; a post-ACTIVE restore is forbidden.
SYNTHETIC_FAILURE_FORBIDDEN = (
    "source_fallback", "source_acquire", "client_process_restarted", "process_crashed",
)
SYNTHETIC_CLEANUP_ASSERTIONS = {
    "client_reaped": True, "remote_process_groups_stopped": True,
    "remote_roots_removed": True,
}
SYNTHETIC_TRANSFER_FAILURE_MATRIX = (
    {
        "name": "mark-before-persistence", "rpc": "MarkTransferSent",
        "actor": SOURCE_NODE, "persistence": "before",
        "expected": (
            "A:transfer_packet", "control:mark_failed", "A:commit_retried",
            "control:mark_confirmed", "A:migration_committed", "A:migration_transfer_sent"),
        "forbidden": SYNTHETIC_FAILURE_FORBIDDEN + (
            "mark_response_lost", "snapshot_restore_retry", "migration_admit_failed"),
        "after_failure": {
            "state": "COMMITTED", "owner": TARGET_NODE, "transfer_sent": False,
            "snapshot": "retained", "restore_required": True, "login_recovery": "denied",
            "source_player_quiesced": True, "source_region_quiesced": True,
            "source_saves_skipped": True, "source_acquires": 0},
        "after_retry": {
            "state": "COMMITTED", "owner": TARGET_NODE, "transfer_sent": True,
            "snapshot": "retained", "restore_required": True, "login_recovery": "snapshot",
            "source_player_quiesced": True, "source_region_quiesced": False,
            "source_saves_skipped": True, "source_acquires": 0},
        "cleanup_assertions": dict(SYNTHETIC_CLEANUP_ASSERTIONS),
    },
    {
        "name": "mark-after-persistence-response-loss", "rpc": "MarkTransferSent",
        "actor": SOURCE_NODE, "persistence": "after-response-loss",
        "expected": (
            "A:transfer_packet", "control:mark_response_lost", "A:commit_retried",
            "control:authority_query", "A:migration_committed", "A:migration_transfer_sent"),
        "forbidden": SYNTHETIC_FAILURE_FORBIDDEN + (
            "mark_confirmed", "snapshot_restore_retry", "migration_admit_failed"),
        "after_failure": {
            "state": "COMMITTED", "owner": TARGET_NODE, "transfer_sent": True,
            "snapshot": "retained", "restore_required": True, "login_recovery": "snapshot",
            "source_player_quiesced": True, "source_region_quiesced": True,
            "source_saves_skipped": True, "source_acquires": 0},
        "after_retry": {
            "state": "COMMITTED", "owner": TARGET_NODE, "transfer_sent": True,
            "snapshot": "retained", "restore_required": True, "login_recovery": "snapshot",
            "source_player_quiesced": True, "source_region_quiesced": False,
            "source_saves_skipped": True, "source_acquires": 0},
        "cleanup_assertions": dict(SYNTHETIC_CLEANUP_ASSERTIONS),
    },
    {
        "name": "join-before-persistence", "rpc": "JoinComplete",
        "actor": TARGET_NODE, "persistence": "before",
        "expected": (
            "control:prepare_transfer", "B:snapshot_restore_initial",
            "control:join_failed", "B:migration_admit_failed", "B:target_disconnected",
            "control:prepare_transfer_retry", "B:snapshot_restore_retry"),
        "forbidden": SYNTHETIC_FAILURE_FORBIDDEN + (
            "join_response_lost", "join_retried", "prepare_login",
            "migration_admitted", "recovery_admitted"),
        "after_failure": {
            "state": "COMMITTED", "owner": TARGET_NODE, "transfer_sent": True,
            "snapshot": "retained", "restore_required": True, "login_recovery": "snapshot",
            "source_acquires": 0},
        "after_retry": {
            "state": "COMMITTED", "owner": TARGET_NODE, "transfer_sent": True,
            "snapshot": "retained", "restore_required": True, "login_recovery": "snapshot",
            "source_acquires": 0, "retained_snapshot_restored": True},
        "cleanup_assertions": dict(
            SYNTHETIC_CLEANUP_ASSERTIONS, pending_joins_cleared=True),
    },
    {
        "name": "join-after-persistence-response-loss", "rpc": "JoinComplete",
        "actor": TARGET_NODE, "persistence": "after-response-loss",
        "expected": (
            "control:prepare_transfer", "B:snapshot_restore_initial",
            "control:join_response_lost", "B:migration_admit_failed", "B:target_disconnected",
            "control:prepare_login", "control:join_retried", "B:migration_admitted"),
        "forbidden": SYNTHETIC_FAILURE_FORBIDDEN + (
            "join_failed", "prepare_transfer_retry", "snapshot_restore_retry",
            "recovery_admitted"),
        "after_failure": {
            "state": "ACTIVE", "owner": TARGET_NODE, "transfer_sent": True,
            "snapshot": "deleted", "restore_required": False, "login_recovery": "not_required",
            "source_acquires": 0},
        "after_retry": {
            "state": "ACTIVE", "owner": TARGET_NODE, "transfer_sent": True,
            "snapshot": "deleted", "restore_required": False, "login_recovery": "not_required",
            "source_acquires": 0, "live_files_preserved": True},
        "cleanup_assertions": dict(
            SYNTHETIC_CLEANUP_ASSERTIONS, pending_joins_cleared=True),
    },
)


def validate_synthetic_failure_window(name, evidence):
    """Check synthetic RPC evidence; never claim injection, crash, or real cleanup."""
    cases = [item for item in SYNTHETIC_TRANSFER_FAILURE_MATRIX if item["name"] == name]
    require(len(cases) == 1, f"unknown synthetic failure window: {name!r}")
    case = cases[0]
    require(isinstance(evidence, dict), f"{name}: evidence must be a mapping")
    require(evidence.get("process_crash") is False,
            f"{name}: process crashes are outside this synthetic oracle")
    identities = []
    fields = {"actor", "player", "transferId", "epoch", "checksum"}
    for label in ("recorded", "initial", "retry"):
        identity = evidence.get(label)
        require(isinstance(identity, dict) and set(identity) == fields,
                f"{name}: {label} identity has wrong fields")
        require(identity["actor"] == case["actor"], f"{name}: {label} has wrong actor")
        player = MIGRATION.canonical_uuid(identity["player"], f"{name} {label} player")
        require(player == identity["player"], f"{name}: {label} player is not canonical")
        MIGRATION.require_transfer_id(identity["transferId"], f"{name} {label} transferId")
        epoch = MIGRATION.require_int(identity["epoch"], f"{name} {label} epoch")
        require(epoch == MIGRATION.EXPECTED_SESSION_EPOCH, f"{name}: {label} wrong epoch")
        MIGRATION.require_checksum(identity["checksum"], f"{name} {label} checksum")
        identities.append(identity)
    require(identities[0] == identities[1] == identities[2],
            f"{name}: every attempt must use the recorded exact identity")

    records = evidence.get("events")
    require(isinstance(records, (list, tuple)), f"{name}: events must be a sequence")
    require(all(isinstance(getattr(record, "kind", None), str)
                and isinstance(getattr(record, "side", None), str) for record in records),
            f"{name}: every event needs a kind and side")
    actual = [f"{record.side}:{record.kind}" for record in records]
    positions = []
    for expected in case["expected"]:
        kind = expected.split(":", 1)[1]
        matches = [index for index, record in enumerate(records) if record.kind == kind]
        require(len(matches) == 1, f"{name}: expected one {kind}, got {len(matches)}")
        index = matches[0]
        require(actual[index] == expected, f"{name}: {kind} has wrong side")
        positions.append(index)
    require(positions == sorted(positions), f"{name}: events are out of order")
    for kind in case["forbidden"]:
        require(all(record.kind != kind for record in records),
                f"{name}: forbidden event {kind}")
    for phase in ("after_failure", "after_retry", "cleanup_assertions"):
        expected = case[phase]
        observed = evidence.get(phase)
        require(isinstance(observed, dict), f"{name}: {phase} must be a mapping")
        for key, wanted in expected.items():
            require(key in observed and type(observed[key]) is type(wanted)
                    and observed[key] == wanted,
                    f"{name}: {phase}.{key} expected {wanted!r}, got {observed.get(key)!r}")
    return {"failure_window": name, "rpc": case["rpc"], "persistence": case["persistence"],
            "validation_scope": "synthetic-contract-only", "process_crash_validated": False,
            "real_cleanup_proven": False}

# ------------------------------------------------------- real RPC fault windows

FAULT_PROXY_READY_TOKEN = "LOOM_FAULT_PROXY_READY"
FAULT_PROXY_INJECTED_TOKEN = "LOOM_FAULT_PROXY_INJECTED"
AUTHORITY_SNAPSHOT_TOKEN = "LOOM_AUTHORITY_SNAPSHOT"
JOIN_RETRY_WAIT_TOKEN = "LOOM_REAL_PLAYER JOIN_RETRY_WAIT"
JOIN_RETRY_CONNECT_TOKEN = "LOOM_REAL_PLAYER JOIN_RETRY_CONNECT"
ADMIT_FAILED_TOKEN = "LOOM_PLAYER_MIGRATION_ADMIT_FAILED"
FAULT_PROXY_MAIN_CLASS = "mc.weavery.loom.region.SessionFaultProxy"
RPC_FAULT_WINDOWS = {
    "mark-before-persistence": {
        "rpc": "MarkTransferSent", "mode": "before-persistence",
        "node": SOURCE_NODE, "side": "A", "retry": None, "restore": None,
    },
    "mark-after-response-loss": {
        "rpc": "MarkTransferSent", "mode": "after-response-loss",
        "node": SOURCE_NODE, "side": "A", "retry": None, "restore": None,
    },
    "join-before-persistence": {
        "rpc": "JoinComplete", "mode": "before-persistence",
        "node": TARGET_NODE, "side": "B", "retry": "transfer", "restore": "retained",
    },
    "join-after-response-loss": {
        "rpc": "JoinComplete", "mode": "after-response-loss",
        "node": TARGET_NODE, "side": "B", "retry": "login", "restore": "none",
    },
}

AUTHORITY_PROBE_SOURCE = "\n".join((
    "import java.time.Duration;",
    "import java.util.UUID;",
    "import mc.weavery.loom.region.PlayerSessionClient;",
    "import mc.weavery.loom.region.PlayerSessionView;",
    "import mc.weavery.loom.region.PrepareJoinResult;",
    "public final class SessionAuthorityProbe {",
    "    public static void main(String[] args) throws Exception {",
    "        if (args.length != 3) throw new IllegalArgumentException(\"target node uuid required\");",
    "        try (PlayerSessionClient client = new PlayerSessionClient(args[0], args[1], Duration.ofSeconds(30))) {",
    "            PlayerSessionView session = client.query(UUID.fromString(args[2]));",
    "            PrepareJoinResult join = client.prepareJoin(session.playerUuid(), session.transferId(),",
    "                    session.sessionEpoch(), session.snapshotChecksum(), true);",
    "            System.out.println(\"LOOM_AUTHORITY_SNAPSHOT node=\" + args[1]",
    "                    + \" player=\" + session.playerUuid() + \" epoch=\" + session.sessionEpoch()",
    "                    + \" owner=\" + (session.ownerNodeId().isEmpty() ? \"-\" : session.ownerNodeId())",
    "                    + \" state=\" + session.state() + \" source=\" + session.sourceNodeId()",
    "                    + \" target=\" + session.targetNodeId() + \" transferId=\" + session.transferId()",
    "                    + \" checksum=\" + session.snapshotChecksum() + \" snapshotSize=\" + session.snapshotSize()",
    "                    + \" transferSent=\" + session.transferSent()",
    "                    + \" restoreRequired=\" + join.restoreRequired()",
    "                    + \" snapshotBytes=\" + join.snapshot().length);",
    "        }",
    "    }",
    "}",
    ""))


def fault_window_spec(name):
    if name is None:
        return None
    require(name in RPC_FAULT_WINDOWS, f"unknown RPC fault window: {name!r}")
    return dict(RPC_FAULT_WINDOWS[name], name=name)


def control_restart_kind(args):
    value = getattr(args, "restart_after_transfer_sent", None)
    require(value is None or value in RESTART_AFTER_TRANSFER_SENT,
            f"unknown control restart component: {value!r}")
    return value


def parse_fault_proxy_ready(line):
    require(isinstance(line, str) and line.strip().startswith(FAULT_PROXY_READY_TOKEN + " "),
            f"not a {FAULT_PROXY_READY_TOKEN} record: {line!r}")
    fields = MIGRATION.parse_fields(line)
    require(set(fields) == {"port"}, f"fault proxy READY has wrong fields: {fields}")
    port = validate_port(MIGRATION.require_int(fields["port"], "fault proxy port"),
                         "fault proxy port")
    return f"127.0.0.1:{port}"


def parse_fault_proxy_event(side, line):
    if FAULT_PROXY_INJECTED_TOKEN not in line:
        return None
    fields = MIGRATION.parse_fields(line)
    MIGRATION.require_fields(fields, ("rpc", "mode", "count"), FAULT_PROXY_INJECTED_TOKEN)
    require(set(fields) == {"rpc", "mode", "count"},
            f"fault proxy injection has unexpected fields: {fields}")
    require(fields["count"] == "1", f"fault proxy injection count is not one: {fields}")
    return MIGRATION.event("fault_proxy_injected", side, fields, line)


def parse_fault_server_event(side, line):
    if ADMIT_FAILED_TOKEN not in line:
        record = MIGRATION.parse_server_event(side, line)
        if (record is not None and record.kind == "migration_failed"
                and record.fields.get("operation") == "commit;"):
            require("operation=commit; see the server log" in line,
                    f"unexpected migration failure operation format: {line}")
            record.fields["operation"] = "commit"
        return record
    fields = MIGRATION.parse_fields(line)
    MIGRATION.require_fields(fields, ("player", "transferId"), ADMIT_FAILED_TOKEN)
    MIGRATION.canonical_uuid(fields["player"], "ADMIT_FAILED player")
    MIGRATION.require_transfer_id(fields["transferId"], "ADMIT_FAILED transferId")
    return MIGRATION.event("migration_admit_failed", side, fields, line)


def _parse_session_three_client_event(side, line):
    fields = MIGRATION.parse_fields(line)
    if fields.get("session") != "3":
        return None
    if TRANSFER_CONNECT_TOKEN in line:
        MIGRATION.require_fields(fields, ("name", "uuid", "session", "host", "port", "intent"),
                                 TRANSFER_CONNECT_TOKEN)
        require(fields["intent"] == "transfer", "session 3 retry did not use TRANSFER intent")
        MIGRATION.canonical_uuid(fields["uuid"], "TRANSFER_CONNECT uuid")
        return MIGRATION.event("transfer_connect", side, fields, line)
    if TRANSFERRED_PLACED_TOKEN in line:
        MIGRATION.require_fields(fields, ("name", "uuid", "session", "x", "y", "z"),
                                 TRANSFERRED_PLACED_TOKEN)
        MIGRATION.canonical_uuid(fields["uuid"], "TRANSFERRED_PLACED uuid")
        for axis in ("x", "y", "z"):
            MIGRATION.require_float(fields[axis], "TRANSFERRED_PLACED " + axis)
        return MIGRATION.event("transferred_placed", side, fields, line)
    return None


def parse_fault_client_event(side, line):
    if JOIN_RETRY_WAIT_TOKEN in line or JOIN_RETRY_CONNECT_TOKEN in line:
        waiting = JOIN_RETRY_WAIT_TOKEN in line
        token = JOIN_RETRY_WAIT_TOKEN if waiting else JOIN_RETRY_CONNECT_TOKEN
        fields = MIGRATION.parse_fields(line)
        required = ("name", "uuid", "session", "retry", "restore", "replay")
        if not waiting:
            required += ("host", "port")
        MIGRATION.require_fields(fields, required, token)
        require(MIGRATION.require_int(fields["session"], token + " session") == (2 if waiting else 3),
                f"{token} has the wrong client session")
        require(fields["retry"] in ("transfer", "login"), f"invalid join retry: {fields}")
        require(fields["restore"] in ("retained", "none"), f"invalid join restore: {fields}")
        require(fields["replay"] == "none", f"join retry replay must be none: {fields}")
        MIGRATION.canonical_uuid(fields["uuid"], token + " uuid")
        return MIGRATION.event("join_retry_wait" if waiting else "join_retry_connect",
                               side, fields, line)
    session_three = _parse_session_three_client_event(side, line)
    if session_three is not None:
        return session_three
    return MIGRATION.parse_recovery_client_event(side, line)


def collect_fault_client_log_events(path):
    records = []
    for line in Path(path).read_text(errors="replace").splitlines():
        record = parse_fault_client_event("C", line)
        if record is not None:
            records.append(record)
    return records


def collect_fault_server_log_events(path, side):
    records = []
    for line in Path(path).read_text(errors="replace").splitlines():
        record = parse_fault_server_event(side, line)
        if record is None:
            record = MIGRATION.parse_player_event(side, line)
        if record is not None:
            records.append(record)
    return records


def parse_authority_snapshot(output):
    lines = [line for line in output.splitlines() if AUTHORITY_SNAPSHOT_TOKEN in line]
    require(len(lines) == 1, f"expected one authority snapshot, got {len(lines)}")
    fields = MIGRATION.parse_fields(lines[0])
    required = {"node", "player", "epoch", "owner", "state", "source", "target",
                "transferId", "checksum", "snapshotSize", "transferSent",
                "restoreRequired", "snapshotBytes"}
    require(set(fields) == required, f"authority snapshot has wrong fields: {fields}")
    snapshot = dict(fields)
    snapshot["player"] = MIGRATION.canonical_uuid(fields["player"], "authority player")
    snapshot["epoch"] = MIGRATION.require_int(fields["epoch"], "authority epoch")
    snapshot["snapshotSize"] = MIGRATION.require_int(fields["snapshotSize"], "authority snapshotSize")
    snapshot["snapshotBytes"] = MIGRATION.require_int(fields["snapshotBytes"], "authority snapshotBytes")
    require(snapshot["epoch"] > 0 and snapshot["snapshotSize"] > 0 and snapshot["snapshotBytes"] >= 0,
            f"invalid authority epoch or snapshot size: {snapshot}")
    MIGRATION.require_transfer_id(fields["transferId"], "authority transferId")
    MIGRATION.require_checksum(fields["checksum"], "authority checksum")
    require(fields["state"] in ("COMMITTED", "ACTIVE"), f"unexpected authority state: {fields}")
    for key in ("transferSent", "restoreRequired"):
        require(fields[key] in ("true", "false"), f"authority {key} is not boolean: {fields}")
        snapshot[key] = fields[key] == "true"
    snapshot["owner"] = "" if fields["owner"] == "-" else fields["owner"]
    require(bool(snapshot["restoreRequired"]) == (snapshot["snapshotBytes"] > 0),
            f"authority restoreRequired and snapshot bytes disagree: {snapshot}")
    return snapshot


def fault_event_sequence(spec):
    if spec["rpc"] == "MarkTransferSent":
        return (
            ("migration_sealed", None), ("migration_target_ready", None),
            ("transfer_request", 1), ("transfer_hold", 1),
            ("fault_proxy_injected", None), ("migration_failed", None),
            ("migration_committed", None), ("migration_transfer_sent", None),
            ("transfer_connect", 2), ("migration_admitted", None),
            ("client_reconnected", 2), ("transferred_ready", 2),
            ("transferred_placed", 2), ("client_disconnected", 2),
        )
    retry_kind = "transfer_connect" if spec["retry"] == "transfer" else "login_connect"
    sequence = [
        ("migration_sealed", None), ("migration_target_ready", None),
        ("migration_committed", None), ("migration_transfer_sent", None),
        ("transfer_request", 1), ("transfer_connect", 2),
        ("fault_proxy_injected", None), ("migration_admit_failed", None),
        ("join_retry_wait", 2), (retry_kind, 3), ("join_retry_connect", 3),
        ("migration_admitted", None), ("client_reconnected", 3),
        ("transferred_ready", 3),
    ]
    if spec["retry"] == "transfer":
        sequence.append(("transferred_placed", 3))
    sequence.append(("client_disconnected", 3))
    return tuple(sequence)


def validate_fault_event_sequence(spec, events):
    by_kind = {}
    for record in events:
        by_kind.setdefault(record.kind, []).append(record)

    def one(kind, session=None):
        candidates = by_kind.get(kind, [])
        if session is not None:
            candidates = [record for record in candidates
                          if MIGRATION.require_int(record.fields.get("session", "1"),
                                                   kind + " session") == session]
        require(len(candidates) == 1,
                f"{spec['name']}: expected one {kind} session={session}, got {len(candidates)}")
        return candidates[0]

    ordered = []
    for kind, session in fault_event_sequence(spec):
        record = one(kind, session)
        ordered.append(record)
    positions = [events.index(record) for record in ordered]
    require(positions == sorted(positions), f"{spec['name']}: fault events are out of order")
    require(not by_kind.get("client_error"), f"{spec['name']}: client emitted ERROR")
    require(not by_kind.get("recovery_admitted"),
            f"{spec['name']}: RPC fault used the B-JVM recovery shortcut")
    proxy = one("fault_proxy_injected")
    require(proxy.side == spec["side"] and proxy.fields.get("rpc") == spec["rpc"]
            and proxy.fields.get("mode") == spec["mode"] and proxy.fields.get("count") == "1",
            f"{spec['name']}: proxy injection does not match the selected window")
    if spec["rpc"] == "MarkTransferSent":
        require(one("migration_failed").fields.get("operation") == "commit",
                "Mark fault did not fail the exact source commit operation")
        require(not by_kind.get("migration_admit_failed"),
                "Mark fault unexpectedly reached JoinComplete failure")
        require(not by_kind.get("join_retry_wait") and not by_kind.get("join_retry_connect"),
                "Mark fault used a join retry control")
    else:
        require(not by_kind.get("migration_failed"),
                "Join fault unexpectedly failed the source commit")
        wait = one("join_retry_wait", 2)
        connect = one("join_retry_connect", 3)
        for record, session in ((wait, 2), (connect, 3)):
            require(record.fields.get("retry") == spec["retry"]
                    and record.fields.get("restore") == spec["restore"]
                    and record.fields.get("replay") == "none",
                    f"{spec['name']}: wrong retry/restore/replay control evidence")
        if spec["retry"] == "transfer":
            require(one("transfer_connect", 3).fields.get("intent") == "transfer",
                    "join retry did not use TRANSFER intent")
            require(not by_kind.get("login_connect"),
                    "pre-ACTIVE join retry used ordinary LOGIN")
        else:
            require(one("login_connect", 3).fields.get("intent") == "login",
                    "post-ACTIVE join retry did not use ordinary LOGIN")
            require(not [record for record in by_kind.get("transfer_connect", [])
                         if record.fields.get("session") == "3"],
                    "post-ACTIVE join retry reused TRANSFER intent")
            require(not [record for record in by_kind.get("transferred_placed", [])
                         if record.fields.get("session") == "3"],
                    "post-ACTIVE LOGIN replayed block placement")
    return ordered


def fault_expected_identity(events):
    sealed = [record for record in events if record.kind == "migration_sealed"]
    require(len(sealed) == 1, f"expected one SEALED record, got {len(sealed)}")
    fields = sealed[0].fields
    expected = {
        "player": MIGRATION.canonical_uuid(fields["player"], "SEALED player"),
        "transferId": MIGRATION.require_transfer_id(fields["transferId"], "SEALED transferId"),
        "epoch": MIGRATION.require_int(fields["epoch"], "SEALED epoch"),
        "checksum": MIGRATION.require_checksum(fields["checksum"], "SEALED checksum"),
    }
    for record in events:
        player = record.fields.get("player", record.fields.get("uuid"))
        if player is not None:
            require(MIGRATION.canonical_uuid(player, record.kind + " player") == expected["player"],
                    f"{record.kind} player identity drifted")
        if "transferId" in record.fields:
            require(record.fields["transferId"] == expected["transferId"],
                    f"{record.kind} transferId identity drifted")
        if "epoch" in record.fields:
            require(MIGRATION.require_int(record.fields["epoch"], record.kind + " epoch")
                    == expected["epoch"], f"{record.kind} epoch identity drifted")
        if "checksum" in record.fields:
            require(record.fields["checksum"] == expected["checksum"],
                    f"{record.kind} checksum identity drifted")
    return expected


def validate_fault_authority(spec, expected, before, after):
    # PrepareJoin is target-authorized. ACTIVE restore=false proves no replay;
    # it is not evidence about the authority's physical snapshot bucket deletion.
    require(before["node"] == TARGET_NODE and after["node"] == TARGET_NODE,
            "authority PrepareJoin probe must run as the target node")
    for label, snapshot in (("before", before), ("after", after)):
        for key, wanted in expected.items():
            require(snapshot[key] == wanted,
                    f"{spec['name']} {label} authority {key} does not match SEALED")
        require(snapshot["source"] == SOURCE_NODE and snapshot["target"] == TARGET_NODE,
                f"{spec['name']} {label} authority source/target drifted")
    before_sent = spec["mode"] == "after-response-loss" or spec["rpc"] == "JoinComplete"
    before_state = "ACTIVE" if spec["name"] == "join-after-response-loss" else "COMMITTED"
    before_restore = before_state != "ACTIVE"
    require(before["state"] == before_state and before["transferSent"] is before_sent
            and before["restoreRequired"] is before_restore,
            f"{spec['name']}: incorrect post-failure authority state: {before}")
    require(before["owner"] == TARGET_NODE,
            f"{spec['name']}: source regained ownership after injection")
    after_state = "COMMITTED" if spec["rpc"] == "MarkTransferSent" else "ACTIVE"
    after_restore = spec["rpc"] == "MarkTransferSent"
    require(after["state"] == after_state and after["transferSent"] is True
            and after["restoreRequired"] is after_restore and after["owner"] == TARGET_NODE,
            f"{spec['name']}: incorrect post-retry authority state: {after}")
    return {
        "after_failure": before,
        "after_retry": after,
    }


def validate_restart_snapshot(expected, snapshot, state):
    require(state in ("COMMITTED", "ACTIVE"), f"invalid restart authority expectation: {state}")
    require(snapshot["node"] == TARGET_NODE,
            "restart authority probe must run as the target node")
    for key, wanted in expected.items():
        require(snapshot[key] == wanted,
                f"restart authority {key} does not match SEALED")
    require(snapshot["source"] == SOURCE_NODE and snapshot["target"] == TARGET_NODE,
            "restart authority source/target drifted")
    restore = state == "COMMITTED"
    require(snapshot["state"] == state and snapshot["owner"] == TARGET_NODE
            and snapshot["transferSent"] is True and snapshot["restoreRequired"] is restore,
            f"incorrect {state} restart authority: {snapshot}")
    expected_bytes = snapshot["snapshotSize"] if restore else 0
    require(snapshot["snapshotBytes"] == expected_bytes,
            f"{state} restart snapshot replay evidence is inconsistent: {snapshot}")
    return snapshot


def validate_restart_authority(expected, before, after, active):
    validate_restart_snapshot(expected, before, "COMMITTED")
    validate_restart_snapshot(expected, after, "COMMITTED")
    validate_restart_snapshot(expected, active, "ACTIVE")
    require(before == after,
            "coordinator/sidecar restart changed COMMITTED authority or retained snapshot")
    return {
        "before_restart": before,
        "after_restart": after,
        "after_active_reconnect": active,
    }


def await_restart_authority(host, java, sidecar_address, player_uuid, expected,
                            state="COMMITTED", max_attempts=RESTART_QUERY_ATTEMPTS):
    require(isinstance(max_attempts, int) and not isinstance(max_attempts, bool)
            and 1 <= max_attempts <= 20, "restart authority attempts must be in 1..20")
    for attempt in range(1, max_attempts + 1):
        try:
            snapshot = capture_fault_authority(host, java, sidecar_address, player_uuid)
        except MigrationError as exception:
            if attempt == max_attempts:
                raise MigrationError(
                    f"{host.label}: {state} authority query failed after {attempt} attempts") from exception
            print(f"{host.label}: authority reconnect attempt {attempt}/{max_attempts} failed; "
                  "retrying with a bounded delay", flush=True)
            time.sleep(min(attempt, 2))
            continue
        validate_restart_snapshot(expected, snapshot, state)
        return snapshot, attempt
    raise AssertionError("unreachable")


def fault_client_command(gradle, port, spec):
    command = list(MIGRATION.client_command(gradle, port, recovery=False))
    require(command[-1].startswith("--args="), "unexpected real-client Gradle arguments")
    if spec["rpc"] == "MarkTransferSent":
        command[-1] += " --pause-before-transfer"
    else:
        command[-1] += f" --join-failure-recovery {spec['retry']}"
    return command


def wait_fault_client_session(client, token, kind, session, seconds, events):
    deadline = time.monotonic() + seconds
    while True:
        remaining = deadline - time.monotonic()
        require(remaining > 0, f"timed out waiting for {kind} session {session}")
        record = MIGRATION.wait_client_event(client, token, kind, remaining, events,
                                             parser=parse_fault_client_event)
        actual = MIGRATION.require_int(record.fields.get("session", "1"), kind + " session")
        if actual == session:
            return record
        require(actual < session, f"{kind} moved backwards from session {session} to {actual}")


def read_play_time(directory, player_uuid):
    path = Path(directory) / "world" / "players" / "stats" / f"{player_uuid}.json"
    value = json.loads(path.read_text())
    require(isinstance(value, dict), f"stats root is not an object: {path}")
    custom = value.get("stats", {}).get("minecraft:custom", {})
    play_time = custom.get("minecraft:play_time")
    require(type(play_time) is int and play_time >= 0,
            f"stats play_time is not a non-negative integer: {path}")
    return play_time


def validate_fault_full_logs(spec, a_events, b_events, c_events):
    combined = [*a_events, *b_events, *c_events]
    expected_keys = set()
    for kind, session in fault_event_sequence(spec):
        if kind in ("fault_proxy_injected", "migration_failed"):
            continue
        key = (kind, session)
        expected_keys.add(key)
        actual = [record for record in combined if record.kind == kind
                  and (session is None or MIGRATION.require_int(
                      record.fields.get("session", "1"), kind + " session") == session)]
        require(len(actual) == 1,
                f"{spec['name']}: full logs contain {len(actual)} {kind} session={session}")
    optional = set()
    if spec["rpc"] == "JoinComplete":
        optional = {("client_reconnected", 2), ("transferred_ready", 2),
                    ("transferred_placed", 2)}
    counted_kinds = {kind for kind, _session in expected_keys}
    for record in combined:
        if record.kind not in counted_kinds:
            continue
        session = MIGRATION.require_int(record.fields.get("session", "1"),
                                        record.kind + " session")
        key = (record.kind, session)
        require((record.kind, None) in expected_keys or key in expected_keys or key in optional,
                f"{spec['name']}: unexpected full-log event {key}")
    failures = [record for record in combined if record.kind == "migration_failed"]
    if spec["rpc"] == "MarkTransferSent":
        require(failures and all(record.fields.get("operation") == "commit" for record in failures),
                "full logs contain an unexpected source operation failure")
    else:
        require(not failures, "Join window contains an unexpected source commit failure")
    require(not any(record.kind == "client_error" for record in combined),
            "fault-window client log contains ERROR")


def scan_fault_forbidden(spec, paths):
    total_admit_failures = 0
    for path in paths:
        text = Path(path).read_text(errors="replace")
        for literal in MIGRATION.MIGRATION_FORBIDDEN_LITERALS:
            lines = [line for line in text.splitlines() if literal in line]
            if literal == "LOOM_PLAYER_MIGRATION_FAILED" and spec["rpc"] == "MarkTransferSent":
                require(all("operation=commit" in line for line in lines),
                        f"unexpected source operation failure in {path}")
            else:
                require(not lines, f"forbidden migration condition {literal!r} in {path}")
        for pattern in MIGRATION.MIGRATION_FORBIDDEN_PATTERNS:
            require(pattern.search(text) is None,
                    f"forbidden migration condition {pattern.pattern!r} in {path}")
        total_admit_failures += text.count(ADMIT_FAILED_TOKEN)
    if spec["rpc"] == "JoinComplete":
        require(total_admit_failures == 1,
                f"expected one ADMIT_FAILED across formal logs, got {total_admit_failures}")
    else:
        require(total_admit_failures == 0, "unexpected ADMIT_FAILED in formal logs")


# -------------------------------------------------------------- validation

DNS_LABEL_RE = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
SSH_HOST_RE = re.compile(r"[a-zA-Z0-9_.:\[\]-]+")
SSH_USER_RE = re.compile(r"[a-z_][a-z0-9._-]*")
PEER_ID_RE = re.compile(r"[1-9A-HJ-NP-Za-km-z]{20,100}")


def validate_dns_name(value, label):
    """Require a dotted dns name, never an IP literal or a multiaddress."""
    require(isinstance(value, str) and value, f"{label} must be a non-empty string")
    require(len(value) <= 253, f"{label} is too long: {value!r}")
    require(not any(character.isspace() for character in value),
            f"{label} must not contain whitespace: {value!r}")
    require("/" not in value and "@" not in value and ":" not in value,
            f"{label} must be a dns name, not a multiaddress or host:port: {value!r}")
    parts = value.split(".")
    require(len(parts) >= 2, f"{label} must be a dotted dns name: {value!r}")
    require(not all(part.isdigit() for part in parts),
            f"{label} is an IP literal; the dns4 magic name is required: {value!r}")
    for part in parts:
        require(DNS_LABEL_RE.fullmatch(part) is not None,
                f"{label} has an invalid dns label {part!r}: {value!r}")
    return value


def validate_ssh_host(value, label):
    require(isinstance(value, str) and value, f"{label} must be a non-empty string")
    require(SSH_HOST_RE.fullmatch(value) is not None,
            f"{label} contains invalid characters: {value!r}")
    return value


def validate_ssh_user(value, label):
    require(isinstance(value, str) and value and SSH_USER_RE.fullmatch(value) is not None,
            f"{label} is not a valid user name: {value!r}")
    return value


def validate_port(value, label, allow_zero=False):
    require(isinstance(value, int) and not isinstance(value, bool),
            f"{label} must be an integer: {value!r}")
    minimum = 0 if allow_zero else 1
    require(minimum <= value <= 65535, f"{label} is out of range: {value}")
    return value


def validate_process_id(value, label):
    require(isinstance(value, int) and not isinstance(value, bool) and value > 1,
            f"{label} must be a process ID greater than 1, got {value!r}")
    return value


def validate_absolute_remote_path(value, label):
    require(isinstance(value, str) and value.startswith("/"),
            f"{label} must be an absolute remote path: {value!r}")
    require("\n" not in value and "\r" not in value,
            f"{label} must not contain a newline: {value!r}")
    require(".." not in PurePosixPath(value).parts,
            f"{label} must not contain a parent segment: {value!r}")
    return value


def validate_relative_path(value, label):
    """Return one normalized relative POSIX path or raise.

    The value must round-trip through PurePosixPath unchanged, so absolute
    paths, drive-style paths, empty segments, "." and ".." segments are all
    rejected.  This is the single gate used for tar members and remote names.
    """
    require(isinstance(value, str) and value, f"{label} must be a non-empty path")
    require("\x00" not in value and "\n" not in value and "\r" not in value,
            f"{label} contains a control character: {value!r}")
    require("\\" not in value, f"{label} must use POSIX separators: {value!r}")
    parsed = PurePosixPath(value)
    require(not parsed.is_absolute(), f"{label} must be relative: {value!r}")
    require(str(parsed) == value,
            f"{label} is not a normalized relative path: {value!r}")
    require(all(part not in ("", ".", "..") for part in parsed.parts) and parsed.parts,
            f"{label} contains an invalid segment: {value!r}")
    return str(parsed)


def validate_one_time_directory(home, reported):
    """Require the directory just created by mktemp under that remote $HOME."""
    validate_absolute_remote_path(home, "remote HOME")
    validate_absolute_remote_path(reported, "one-time remote directory")
    require(home != "/", "remote HOME must not be /")
    prefix = home.rstrip("/") + "/" + ONE_TIME_PREFIX + "."
    require(reported.startswith(prefix),
            f"one-time directory {reported!r} is not under {prefix!r}")
    suffix = reported[len(prefix):]
    require(re.fullmatch(r"[A-Za-z0-9]+", suffix) is not None,
            f"one-time directory suffix is invalid: {suffix!r}")
    require(".." not in PurePosixPath(reported).parts,
            f"one-time directory contains a parent segment: {reported!r}")
    return reported


def validate_remote_child(root, path, label="remote path"):
    validate_absolute_remote_path(path, label)
    normalized = root.rstrip("/")
    require(path == normalized or path.startswith(normalized + "/"),
            f"{label} {path!r} is outside {root!r}")
    require(".." not in PurePosixPath(path).parts, f"{label} contains ..: {path!r}")
    return path


def validate_loopback_address(address, label):
    host, _, port = address.rpartition(":")
    require(host in (REMOTE_LOOPBACK, "localhost"),
            f"{label} must bind loopback, got {address!r}")
    require(port.isdigit(), f"{label} has no numeric port: {address!r}")
    validate_port(int(port), label + " port")
    return int(port)


def validate_peer_id(value, label):
    require(isinstance(value, str) and PEER_ID_RE.fullmatch(value) is not None,
            f"{label} is not a libp2p peer id: {value!r}")
    return value


def choose_control_port(hosts, requested, transport):
    if requested != 0 or transport != "ssh":
        return requested
    for candidate in range(20_000, 20_200):
        if all(host.text(discover_port_script(candidate), retry_on_timeout=True).strip() == str(candidate)
               for host in hosts):
            return candidate
    raise MigrationError("no common free TCP port for the SSH control relay")


def authority_multiaddr(domain, port, peer_id, transport="quic-v1"):
    """Build the authority multiaddr for direct or explicitly relayed transport."""
    validate_dns_name(domain, "control-plane domain")
    validate_port(port, "control-plane port")
    validate_peer_id(peer_id, "coordinator peer id")
    if transport == "quic-v1":
        return f"/dns4/{domain}/udp/{port}/quic-v1/p2p/{peer_id}"
    if transport == "tcp":
        return f"/dns4/{domain}/tcp/{port}/p2p/{peer_id}"
    if transport == "ssh":
        return f"/ip4/127.0.0.1/tcp/{port}/p2p/{peer_id}"
    raise MigrationError(f"unsupported control transport: {transport}")


def control_listen_address(transport, port):
    validate_port(port, "coordinator control port", allow_zero=True)
    if transport == "quic-v1":
        return f"/ip4/0.0.0.0/udp/{port}/quic-v1"
    if transport == "tcp":
        return f"/ip4/0.0.0.0/tcp/{port}"
    if transport == "ssh":
        return f"/ip4/127.0.0.1/tcp/{port}"
    raise MigrationError(f"unsupported control transport: {transport!r}")


def parse_control_plane_port(startup, transport="quic-v1"):
    """Read the real control-plane port from coordinator listen addresses."""
    require(isinstance(startup, dict), "coordinator startup record is not an object")
    addresses = startup.get("listen_addresses")
    require(isinstance(addresses, list) and addresses,
            "coordinator startup record has no listen addresses")
    for address in addresses:
        pattern = r"/udp/([0-9]{1,5})/quic-v1" if transport == "quic-v1" else r"/tcp/([0-9]{1,5})"
        match = re.search(pattern, str(address))
        if match is not None:
            return validate_port(int(match.group(1)), "coordinator UDP port")
    raise MigrationError(f"no QUIC listen address in coordinator startup: {addresses}")


def parse_sidecar_startup(startup, expected_peer):
    require(isinstance(startup, dict), "sidecar startup record is not an object")
    actual = startup.get("node_id")
    require(actual == expected_peer,
            f"sidecar node_id {actual!r} != expected peer {expected_peer!r}")
    address = startup.get("grpc_address")
    require(isinstance(address, str) and address, "sidecar startup has no gRPC address")
    port = validate_loopback_address(address, "sidecar gRPC address")
    return f"{REMOTE_LOOPBACK}:{port}"


def discover_port_script(start_port, attempts=200):
    """A bounded POSIX-sh port scan that never needs an external tool."""
    validate_port(start_port, "port discovery start")
    require(1 <= attempts <= 2000, "port discovery attempts are out of range")
    return (
        "set -e\n"
        f"port={start_port}\n"
        "i=0\n"
        f"while [ $i -lt {attempts} ]; do\n"
        "  hex=$(printf '%04X' \"$port\")\n"
        "  busy=0\n"
        "  for f in /proc/net/tcp /proc/net/tcp6; do\n"
        "    [ -r \"$f\" ] || continue\n"
        "    if awk -v p=\":$hex\" 'NR > 1 && $2 ~ (p \"$\") && $4 == \"0A\" { found = 1; exit } END { exit found ? 0 : 1 }' \"$f\"; then\n"
        "      busy=1\n"
        "    fi\n"
        "  done\n"
        "  if [ \"$busy\" -eq 0 ]; then printf '%s' \"$port\"; exit 0; fi\n"
        "  port=$((port + 1)); i=$((i + 1))\n"
        "done\n"
        "exit 3\n"
    )


# --------------------------------------------------------------------- ssh

class SshSession:
    """Local SSH settings shared by every remote host (password only via env)."""

    def __init__(self, known_hosts, control_path, use_password, password_files=None):
        self.known_hosts = Path(known_hosts)
        self.control_path = str(control_path)
        self.use_password = bool(use_password)
        self.password_files = dict(password_files or {})
        self.vps = None


def create_ssh_session(root):
    """Create per-role credentials without placing secrets in argv or the environment."""
    vps_secret = os.environ.get("VPS_SSHPASS")
    node_secret = os.environ.get("NODE_SSHPASS")
    if vps_secret is not None or node_secret is not None:
        require(vps_secret is not None and node_secret is not None,
                "set both VPS_SSHPASS and NODE_SSHPASS, or use the legacy SSHPASS only")
        files = {}
        for role, secret in (("vps", vps_secret), ("nodes", node_secret)):
            require(secret and "\n" not in secret and "\r" not in secret,
                    f"{role} SSH password must be nonempty and single-line")
            path = root / (role + "-sshpass")
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                handle.write(secret + "\n")
            files[role] = path
        return SshSession(root / "known_hosts", root / "cm-%C", True, files)
    return SshSession(root / "known_hosts", root / "cm-%C", bool(os.environ.get("SSHPASS")))


class _Completed:
    def __init__(self, returncode, stdout, stderr):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class SshHost:
    """One remote host reachable over SSH, with its own one-time root."""

    def __init__(self, session, label, ssh_host, ssh_user, ssh_port):
        self.session = session
        self.label = label
        self.ssh_host = ssh_host
        self.ssh_user = ssh_user
        self.ssh_port = ssh_port
        self.home = ""
        self.root = ""

    def build_argv(self, command):
        return build_ssh_argv(self.session, self, command)

    def run(self, script, timeout=SSH_COMMAND_TIMEOUT, check=True, retry_on_timeout=False,
            retry_quick_timeout=True):
        completed = self._run_bytes(script, timeout, retry_on_timeout=retry_on_timeout,
                                    retry_quick_timeout=retry_quick_timeout)
        stdout = completed.stdout.decode("utf-8", "replace")
        stderr = completed.stderr.decode("utf-8", "replace")
        if check and completed.returncode != 0:
            first_line = script.splitlines()[0] if script.splitlines() else script
            raise MigrationError(
                f"{self.label}: remote command failed with {completed.returncode}: "
                + first_line + "\nstderr tail:\n" + GAMEPLAY.tail(stderr))
        return _Completed(completed.returncode, stdout, stderr)

    def text(self, script, timeout=SSH_COMMAND_TIMEOUT, retry_on_timeout=False):
        return self.run(script, timeout=timeout, retry_on_timeout=retry_on_timeout).stdout

    def _run_bytes(self, script, timeout, retry_on_timeout=False, retry_quick_timeout=True):
        argv = self.build_argv(script)
        for attempt in range(1, SSH_MAX_ATTEMPTS + 1):
            try:
                completed = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                           stderr=subprocess.PIPE, timeout=timeout)
            except subprocess.TimeoutExpired as exception:
                retry = (timeout > SSH_QUICK_TIMEOUT and retry_on_timeout) or (timeout <= SSH_QUICK_TIMEOUT and retry_quick_timeout)
                if attempt == SSH_MAX_ATTEMPTS or not retry:
                    first_line = script.splitlines()[0] if script.splitlines() else script
                    raise MigrationError(
                        f"{self.label}: SSH command timed out after {timeout}s: "
                        + first_line) from exception
                print(f"{self.label}: SSH connection attempt timed out; retrying "
                      f"{attempt + 1}/{SSH_MAX_ATTEMPTS}", flush=True)
                time.sleep(ssh_retry_delay(attempt))
                continue
            if not is_transient_ssh_failure(completed) or attempt == SSH_MAX_ATTEMPTS:
                return completed
            print(f"{self.label}: transient SSH transport failure; retrying "
                  f"{attempt + 1}/{SSH_MAX_ATTEMPTS}", flush=True)
            time.sleep(ssh_retry_delay(attempt))

    def create_one_time_root(self):
        home = self.text('printf %s "$HOME"', timeout=SSH_QUICK_TIMEOUT)
        self.home = validate_absolute_remote_path(home.strip(), f"{self.label} HOME")
        script = (
            "umask 077\n"
            f'd=$(mktemp -d "$HOME/{ONE_TIME_PREFIX}.XXXXXX") || exit 7\n'
            'printf "%s" "$d"\n')
        try:
            reported = self.text(script, timeout=SSH_QUICK_TIMEOUT).strip()
            self.root = validate_one_time_directory(self.home, reported)
            self.run(f"test -d {shlex.quote(self.root)} && test -w {shlex.quote(self.root)}",
                     timeout=SSH_QUICK_TIMEOUT)
        except BaseException as failure:
            if self.root:
                try:
                    self.remove_one_time_root()
                except BaseException as cleanup_failure:
                    failure.add_note(
                        f"{self.label}: creation cleanup also failed; possible LEAK: "
                        f"{cleanup_failure}")
            else:
                failure.add_note(
                    f"{self.label}: one-time directory creation outcome is unverified; "
                    "refusing unsafe automatic deletion; possible LEAK")
            raise
        return self.root

    def remove_one_time_root(self):
        if not self.root:
            return
        validate_one_time_directory(self.home, self.root)
        deleted = self.run(f"rm -rf {shlex.quote(self.root)}", timeout=SSH_COMMAND_TIMEOUT,
                           check=False)
        require(deleted.returncode == 0,
                f"{self.label}: failed to remove one-time directory {self.root}: "
                + GAMEPLAY.tail(deleted.stderr))
        status = self.run(f"test -e {shlex.quote(self.root)}", timeout=SSH_QUICK_TIMEOUT,
                          check=False)
        if status.returncode == 0:
            raise MigrationError(
                f"{self.label}: one-time directory still exists after removal: {self.root}")
        require(status.returncode == 1,
                f"{self.label}: cannot verify one-time directory absence after removal: "
                + f"status={status.returncode} root={self.root}")
        print(f"{self.label}: removed one-time directory {self.root}", flush=True)
        self.root = ""


    def push_tree(self, local_directory, remote_directory):
        for attempt in range(1, SSH_MAX_ATTEMPTS + 1):
            try:
                return self._push_tree_once(local_directory, remote_directory)
            except MigrationError as exception:
                if not is_transient_ssh_failure(exception) or attempt == SSH_MAX_ATTEMPTS:
                    raise
                print(f"{self.label}: transient tar transport failure; retrying "
                      f"{attempt + 1}/{SSH_MAX_ATTEMPTS}", flush=True)
                time.sleep(ssh_retry_delay(attempt))

    def _push_tree_once(self, local_directory, remote_directory):
        validate_remote_child(self.root, remote_directory)
        remote_archive = f"{self.root}/artifact.tar"
        validate_remote_child(self.root, remote_archive)
        with tempfile.NamedTemporaryFile(prefix="loom-archive-", suffix=".tar") as stream:
            archive = Path(stream.name)
        try:
            with archive.open("wb") as output:
                write_tar_stream(local_directory, output)
            argv = build_scp_argv(self, archive, remote_archive)
            process = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, start_new_session=True)
            try:
                try:
                    _, stderr = process.communicate(timeout=DEPLOY_TIMEOUT)
                except subprocess.TimeoutExpired:
                    GAMEPLAY.terminate_process_group(process)
                    raise MigrationError(f"{self.label}: archive upload timed out")
            finally:
                if process.poll() is None:
                    GAMEPLAY.terminate_process_group(process)
            if process.returncode != 0:
                raise MigrationError(
                    f"{self.label}: archive upload failed with {process.returncode}:\n"
                    + GAMEPLAY.tail(stderr.decode("utf-8", "replace")))
            print(f"{self.label}: extracting archive in {remote_directory}", flush=True)
            self.run(f"mkdir -p {shlex.quote(remote_directory)} && cd {shlex.quote(remote_directory)} && tar -xf {shlex.quote(remote_archive)} && rm -f {shlex.quote(remote_archive)}",
                     timeout=DEPLOY_TIMEOUT)
        finally:
            archive.unlink(missing_ok=True)
        print(f"{self.label}: deployed {local_directory} -> {remote_directory}", flush=True)


    def pull_files(self, remote_directory, relative_paths):
        validate_remote_child(self.root, remote_directory)
        names = [validate_relative_path(name, "pulled file") for name in relative_paths]
        require(names, "refusing to pull an empty file list")
        script = (f"cd {shlex.quote(remote_directory)}\n"
                  "tar -cf - " + " ".join(shlex.quote(name) for name in names) + "\n")
        argv = self.build_argv(script)
        process = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, start_new_session=True)
        try:
            try:
                stdout, stderr = process.communicate(timeout=SSH_COMMAND_TIMEOUT)
            except subprocess.TimeoutExpired:
                GAMEPLAY.terminate_process_group(process)
                raise MigrationError(f"{self.label}: tar pull timed out: {remote_directory}")
        finally:
            if process.poll() is None:
                GAMEPLAY.terminate_process_group(process)
        if process.returncode != 0:
            raise MigrationError(
                f"{self.label}: tar pull from {remote_directory} failed with {process.returncode}:\n"
                + GAMEPLAY.tail(stderr.decode("utf-8", "replace")))
        require(len(stdout) <= MAX_PULL_BYTES,
                f"{self.label}: pulled tar exceeds {MAX_PULL_BYTES} bytes")
        return stdout

    def existing_files(self, remote_directory, candidates):
        validate_remote_child(self.root, remote_directory)
        names = [validate_relative_path(name, "remote candidate") for name in candidates]
        quoted = " ".join(shlex.quote(name) for name in names)
        script = (f"cd {shlex.quote(remote_directory)}\n"
                  f"for p in {quoted}; do [ -f \"$p\" ] && printf '%s\\n' \"$p\"; done\n")
        script += "exit 0\n"
        output = self.text(script, timeout=SSH_QUICK_TIMEOUT)
        found = [line.strip() for line in output.splitlines() if line.strip()]
        for name in found:
            require(name in names, f"{self.label}: remote reported an unexpected file {name!r}")
        require(len(set(found)) == len(found), f"{self.label}: duplicate remote file names")
        return found

    def region_directory(self, remote_directory):
        validate_remote_child(self.root, remote_directory)
        script = (f"cd {shlex.quote(remote_directory)}\n"
                  "for p in world/dimensions/minecraft/overworld/region world/region; do\n"
                  "  [ -d \"$p\" ] && printf '%s\\n' \"$p\"\n"
                  "done\n")
        script += "exit 0\n"
        output = self.text(script, timeout=SSH_QUICK_TIMEOUT)
        found = [line.strip() for line in output.splitlines() if line.strip()]
        allowed = ("world/region", "world/dimensions/minecraft/overworld/region")
        for name in found:
            require(name in allowed, f"{self.label}: unexpected region directory {name!r}")
        require(found, f"{self.label}: no world region directory under {remote_directory}")
        return found[0]

    def launch_process(self, label, script, remote_log, remote_pid, remote_fifo, local_log):
        self.run(script, timeout=SSH_QUICK_TIMEOUT)
        console_class = RemoteConsole if remote_fifo else RemoteLog
        console = console_class(self, remote_log, remote_fifo, local_log, label)
        try:
            pgid = wait_remote_pgid(self, remote_pid, self.root, label)
        except BaseException as failure:
            try:
                print(f"{self.label}: launch validation failed; remote log tail:\n"
                      + GAMEPLAY.tail(console.text(), 80), flush=True)
            except Exception as log_failure:
                failure.add_note(f"cannot read launch log: {log_failure}")
            try:
                recorded = self.run(f"cat {shlex.quote(remote_pid)} 2>/dev/null || true",
                                    timeout=SSH_QUICK_TIMEOUT, check=False).stdout.strip()
                if recorded.isdigit() and int(recorded) > 1:
                    stop_remote_process(RemoteProcess(
                        self, label, int(recorded), remote_pid, console))
            except Exception as cleanup_failure:
                failure.add_note(f"launch cleanup also failed: {cleanup_failure}")
            raise
        process = RemoteProcess(self, label, pgid, remote_pid, console)
        console.sync()
        print(f"{self.label}: started {label} PGID={pgid}", flush=True)
        return process


def build_scp_argv(endpoint, local_archive, remote_archive):
    """Build a complete archive upload without a long-lived remote tar stdin."""
    session = endpoint.session
    require(Path(local_archive).is_file(), f"local archive is missing: {local_archive}")
    validate_remote_child(endpoint.root, remote_archive)
    argv = build_ssh_argv(session, endpoint, "true")
    argv[argv.index("ssh")] = "scp"
    argv.insert(argv.index("scp") + 1, "-O")
    argv[argv.index("-p")] = "-P"
    argv[-2:] = [str(local_archive), f"{endpoint.ssh_user}@{endpoint.ssh_host}:{remote_archive}"]
    return argv


def is_transient_ssh_failure(completed):
    stderr = getattr(completed, "stderr", b"")
    if isinstance(stderr, str):
        stderr = stderr.encode("utf-8", "replace")
    if isinstance(completed, MigrationError):
        message = str(completed)
    else:
        message = getattr(completed, "message", None)
        if message is None:
            message = stderr.decode("utf-8", "replace") if isinstance(stderr, (bytes, bytearray)) else str(completed)
    transport_error = isinstance(completed, MigrationError)
    return ((transport_error or getattr(completed, "returncode", None) == 255)
            and TRANSIENT_SSH_RE.search(message) is not None)


def build_ssh_argv(session, endpoint, command):
    """Build one SSH invocation; the password is only ever read from SSHPASS."""
    validate_ssh_host(endpoint.ssh_host, f"{endpoint.label} SSH host")
    validate_ssh_user(endpoint.ssh_user, f"{endpoint.label} SSH user")
    validate_port(endpoint.ssh_port, f"{endpoint.label} SSH port")
    require(isinstance(command, str) and "\x00" not in command,
            f"{endpoint.label}: SSH command must be a string")
    argv = []
    if session.password_files:
        role = "vps" if endpoint.label == "vps" else "nodes"
        argv.extend(("sshpass", "-f", str(session.password_files[role])))
    elif session.use_password:
        argv.extend(("sshpass", "-e"))
    argv.extend((
        "ssh",
        "-o", f"ConnectTimeout={SSH_CONNECT_TIMEOUT}",
        "-o", "StrictHostKeyChecking=accept-new",
        "-o", "PubkeyAuthentication=no",
        "-o", "PasswordAuthentication=yes",
        "-o", "PreferredAuthentications=password",
        "-o", "IdentitiesOnly=yes",
        "-o", "IdentityAgent=none",
        "-o", "IdentityFile=/dev/null",
        "-o", "NumberOfPasswordPrompts=1",
        "-o", f"UserKnownHostsFile={session.known_hosts}",
        "-o", "ControlMaster=auto",
        "-o", "ControlPersist=60",
        "-o", f"ControlPath={session.control_path}",
        "-o", "LogLevel=ERROR",
        "-o", "BatchMode=no" if session.use_password else "BatchMode=yes",
        "-p", str(endpoint.ssh_port),
        f"{endpoint.ssh_user}@{endpoint.ssh_host}",
        command,
    ))
    if session.vps is not None and endpoint is not session.vps:
        jump = session.vps
        require(jump is not None,
                f"{endpoint.label}: VPS ProxyCommand endpoint is not configured")
        if session.password_files:
            authentication = ("sshpass", "-f", str(session.password_files["vps"]))
        elif session.use_password:
            authentication = ("sshpass", "-e")
        else:
            authentication = ()
        proxy_command = shlex.join((
            *authentication, "ssh",
            "-o", f"ConnectTimeout={SSH_CONNECT_TIMEOUT}",
            "-o", "StrictHostKeyChecking=accept-new",
            "-o", "PubkeyAuthentication=no",
            "-o", "PasswordAuthentication=yes",
            "-o", "PreferredAuthentications=password",
            "-o", "IdentitiesOnly=yes",
            "-o", "IdentityAgent=none",
            "-o", "IdentityFile=/dev/null",
            "-o", "NumberOfPasswordPrompts=1",
            "-o", f"UserKnownHostsFile={session.known_hosts}",
            "-o", "LogLevel=ERROR",
            "-o", "BatchMode=no" if session.use_password else "BatchMode=yes",
            "-W", "%h:%p", "-p", str(jump.ssh_port),
            f"{jump.ssh_user}@{jump.ssh_host}"))
        port_index = argv.index("-p")
        argv[port_index:port_index] = ["-o", f"ProxyCommand={proxy_command}"]
    return argv


def build_forward_argv(session, vps, local_port, target_domain, target_port):
    """Build the fixed SSH local forward used by the real client (not NAT)."""
    validate_port(local_port, "local forward port")
    validate_dns_name(target_domain, "forward target domain")
    validate_port(target_port, "forward target port")
    argv = build_ssh_argv(session, vps, "true")
    destination = argv[-2]
    argv = argv[:-2]
    cleaned = []
    index = 0
    while index < len(argv):
        if (argv[index] == "-o" and index + 1 < len(argv)
                and argv[index + 1].startswith(("ControlMaster=", "ControlPersist=", "ControlPath="))):
            index += 2
            continue
        cleaned.append(argv[index])
        index += 1
    argv = cleaned
    argv.extend((
        "-N",
        "-o", "ExitOnForwardFailure=yes",
        "-o", "ServerAliveInterval=15",
        "-o", "ServerAliveCountMax=3",
        "-L", f"{REMOTE_LOOPBACK}:{local_port}:{target_domain}:{target_port}",
        destination,
    ))
    return argv


def upload_secret(host, secret, remote_path):
    """Copy a secret only over stdin into one validated 0600 remote file."""
    validate_remote_child(host.root, remote_path)
    require(isinstance(secret, (bytes, bytearray)) and secret,
            "refusing to upload an empty secret")
    argv = host.build_argv(f"umask 077; cat > {shlex.quote(remote_path)}")
    for attempt in range(1, SSH_MAX_ATTEMPTS + 1):
        process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, start_new_session=True)
        try:
            try:
                process.stdin.write(secret)
                process.stdin.close()
                _, stderr = process.communicate(timeout=SSH_QUICK_TIMEOUT)
            except subprocess.TimeoutExpired as exception:
                if attempt == SSH_MAX_ATTEMPTS:
                    raise MigrationError(f"{host.label}: secret upload timed out") from exception
                print(f"{host.label}: secret upload timed out; retrying "
                      f"{attempt + 1}/{SSH_MAX_ATTEMPTS}", flush=True)
                time.sleep(ssh_retry_delay(attempt))
                continue
        finally:
            if process.poll() is None:
                GAMEPLAY.terminate_process_group(process)
        if process.returncode != 0:
            raise MigrationError(f"{host.label}: secret upload failed: "
                                 + GAMEPLAY.tail(stderr.decode("utf-8", "replace")))
        return


def build_local_forward_script(host, vps, local_port):
    """Build an outbound node -> VPS local forward with ASKPASS, never argv secrets."""
    validate_port(local_port, "local forward port")
    askpass = f"{host.root}/vps-askpass"
    validate_remote_child(host.root, askpass)
    inner = (
        f"echo $$ > {shlex.quote(host.root + '/logs/control-forward.pid')}\n"
        "export SSH_ASKPASS=" + shlex.quote(askpass) + "\n"
        "export DISPLAY=none\n"
        "exec ssh -F " + shlex.quote(host.root + '/forward.ssh_config') + " -N -o StrictHostKeyChecking=accept-new -o LogLevel=VERBOSE -o PubkeyAuthentication=no -o PasswordAuthentication=yes -o PreferredAuthentications=password -o IdentitiesOnly=yes -o IdentityAgent=none -o IdentityFile=/dev/null -o NumberOfPasswordPrompts=1 -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 "
        "-o ServerAliveCountMax=3 "
        f"-L 127.0.0.1:{local_port}:127.0.0.1:{local_port} "
        f"-p {vps.ssh_port} {vps.ssh_user}@{vps.ssh_host} "
        f"> {shlex.quote(host.root + '/logs/control-forward.log')} 2>&1")
    return _setsid_wrapper(inner)


def prepare_local_forward(host, session, local_port, vps):
    secret = (session.password_files["vps"].read_bytes()
              if "vps" in session.password_files else os.environ["SSHPASS"].encode())
    upload_secret(host, secret, f"{host.root}/vps-sshpass")
    script = (f"printf '%s\n' '#!/bin/sh' > {host.root}/vps-askpass && "
              f"printf '%s\n' 'cat {host.root}/vps-sshpass' >> {host.root}/vps-askpass && "
              f"chmod 700 {host.root}/vps-askpass")
    host.run(script, timeout=SSH_QUICK_TIMEOUT)
    host.run(f": > {host.root}/forward.ssh_config", timeout=SSH_QUICK_TIMEOUT)
    return build_local_forward_script(host, vps, local_port)


def wait_remote_tcp(host, port, timeout=FORWARD_READY_TIMEOUT):
    deadline = time.monotonic() + timeout
    last = "no attempt"
    code = ("import socket; s=socket.socket(); s.settimeout(2); "
            f"s.connect(('127.0.0.1', {port})); s.close()")
    while time.monotonic() < deadline:
        result = host.run(f"python3 -c {shlex.quote(code)}",
                          timeout=SSH_QUICK_TIMEOUT, check=False)
        if result.returncode == 0:
            return True
        last = result.stderr
        time.sleep(0.3)
    raise MigrationError(f"{host.label}: reverse forward never became reachable: {last}")


# ---------------------------------------------------------------- local tar

def tar_member_limit(name):
    lower = name.lower()
    if lower.endswith(".dat"):
        return 64 << 20
    if lower.endswith(".json"):
        return 16 << 20
    if lower.endswith(".mca"):
        return 64 << 20
    return 8 << 20


def write_tar_stream(directory, target):
    """Stream a local directory as a tar with normalized, validated names."""
    root = Path(directory).resolve()
    require(root.is_dir(), f"tar source is not a directory: {root}")
    with tarfile.open(fileobj=target, mode="w|") as archive:
        for path in sorted(root.rglob("*")):
            relative = path.relative_to(root).as_posix()
            validate_relative_path(relative, "tar entry")
            require(not path.is_symlink(), f"refusing to deploy symlink {path}")
            info = archive.gettarinfo(str(path), arcname=relative)
            if info.isreg():
                with path.open("rb") as source:
                    archive.addfile(info, source)
            elif info.isdir():
                archive.addfile(info)
            else:
                raise MigrationError(f"refusing to deploy special file {path}")


def extract_tar_bytes(data, destination, allowed_names):
    """Extract a pulled tar through a strict allowlist and return the names."""
    require(isinstance(data, (bytes, bytearray)), "pulled tar is not bytes")
    require(len(data) <= MAX_PULL_BYTES, "pulled tar is too large")
    allowed = {validate_relative_path(name, "allowed pulled file") for name in allowed_names}
    require(allowed, "refusing to extract an empty allowlist")
    root = Path(destination).resolve()
    root.mkdir(parents=True, exist_ok=True)
    extracted = set()
    with tarfile.open(fileobj=io.BytesIO(bytes(data)), mode="r:") as archive:
        for member in archive:
            name = validate_relative_path(member.name, "pulled tar member")
            require(name in allowed, f"unexpected pulled tar member: {name!r}")
            require(name not in extracted, f"duplicate pulled tar member: {name!r}")
            require(member.isfile(), f"pulled tar member is not a regular file: {name!r}")
            limit = tar_member_limit(name)
            require(0 <= member.size <= limit,
                    f"pulled tar member {name!r} has an invalid size {member.size}")
            target = root / name
            resolved = target.resolve()
            require(resolved == root or root in resolved.parents,
                    f"pulled tar member escapes the destination: {name!r}")
            target.parent.mkdir(parents=True, exist_ok=True)
            source = archive.extractfile(member)
            require(source is not None, f"cannot read pulled tar member {name!r}")
            written = 0
            with target.open("wb") as output:
                while True:
                    chunk = source.read(1 << 16)
                    if not chunk:
                        break
                    written += len(chunk)
                    require(written <= limit, f"pulled tar member {name!r} is too large")
                    output.write(chunk)
            require(written == member.size,
                    f"pulled tar member {name!r} was truncated ({written}/{member.size})")
            extracted.add(name)
    missing = allowed - extracted
    require(not missing, f"pulled tar is missing required members: {sorted(missing)}")
    return extracted


# -------------------------------------------------------------- remote logs

class RemoteLog:
    """Contiguous local mirror of one append-only remote log file."""

    def __init__(self, host, remote_path, fifo_path, local_path, name):
        self.host = host
        self.remote_path = remote_path
        self.fifo_path = fifo_path
        self.log = Path(local_path)
        self.name = name
        self.log.parent.mkdir(parents=True, exist_ok=True)
        self.log.write_bytes(b"")
        self._size = 0

    def sync(self):
        script = (f"if [ -f {shlex.quote(self.remote_path)} ]; then "
                  f"size=$(wc -c < {shlex.quote(self.remote_path)}); "
                  f"if [ \"$size\" -lt {self._size} ]; then exit 4; fi; "
                  f"tail -c +{self._size + 1} {shlex.quote(self.remote_path)}; fi\n")
        completed = self.host._run_bytes(script, SSH_COMMAND_TIMEOUT, retry_on_timeout=True)
        if completed.returncode == 4:
            raise MigrationError(f"{self.name}: remote log was truncated: {self.remote_path}")
        if completed.returncode != 0:
            raise MigrationError(
                f"{self.name}: cannot read remote log {self.remote_path}: "
                + GAMEPLAY.tail(completed.stderr.decode("utf-8", "replace")))
        data = completed.stdout
        if not data:
            return self._size
        require(self._size + len(data) <= MAX_LOG_BYTES,
                f"{self.name}: remote log exceeds {MAX_LOG_BYTES} bytes")
        with self.log.open("ab") as output:
            output.write(data)
        self._size += len(data)
        return self._size

    def read_from(self, offset):
        require(0 <= offset <= self._size, f"{self.name}: invalid log offset {offset}")
        with self.log.open("rb") as source:
            source.seek(offset)
            return source.read()

    def lines(self, seconds, offset=0):
        deadline = time.monotonic() + seconds
        position = offset
        pending = b""
        while True:
            self.sync()
            data = self.read_from(position)
            position += len(data)
            if data:
                pending += data
                parts = pending.split(b"\n")
                pending = parts.pop()
                for line in parts:
                    yield line.decode("utf-8", "replace") + "\n"
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(LOG_POLL_SECONDS, remaining))

    def text(self):
        self.sync()
        return self.log.read_text(errors="replace")


class RemoteConsole(RemoteLog):
    """Remote log plus a FIFO-backed console for one remote Minecraft JVM."""

    def __init__(self, host, remote_path, fifo_path, local_path, name):
        require(fifo_path, f"{name}: a console FIFO is required")
        super().__init__(host, remote_path, fifo_path, local_path, name)

    def command(self, line):
        require(isinstance(line, str) and "\n" not in line and "\r" not in line,
                f"{self.name}: console command must be one line")
        script = f"printf '%s\\n' {shlex.quote(line)} > {shlex.quote(self.fifo_path)}\n"
        self.host.run(script, timeout=SSH_QUICK_TIMEOUT, retry_quick_timeout=False)


class RemoteProcess:
    """One remote process group started with setsid and tracked by exact PGID."""

    def __init__(self, host, label, pgid, remote_pid, console):
        self.host = host
        self.label = label
        self.pgid = pgid
        self.remote_pid = remote_pid
        self.console = console
        self.log = console.log
        self.stopped = False

    def command(self, line):
        self.console.command(line)

    def lines(self, seconds, offset=0):
        return self.console.lines(seconds, offset)

    def sync(self):
        return self.console.sync()

    def stop(self, grace=GROUP_STOP_GRACE):
        stop_remote_process(self, grace=grace)



# ----------------------------------------------------------- remote process

def pgid_probe_script(pid, marker):
    """Verify PID == PGID == SID and the run marker using only /proc."""
    validate_process_id(pid, "recorded remote PID")
    return (
        f"pid={pid}\n"
        "if [ -r \"/proc/$pid/stat\" ]; then\n"
        "  rest=$(sed 's/^.*) //' \"/proc/$pid/stat\")\n"
        "  set -- $rest\n"
        "  cmd=$(tr '\\0' ' ' < \"/proc/$pid/cmdline\" 2>/dev/null)\n"
        f"  case \"$cmd\" in *{shlex.quote(marker)}*) ok=1 ;; *) ok=0 ;; esac\n"
        "  printf '%s %s %s %s\\n' \"$pid\" \"$3\" \"$4\" \"$ok\"\n"
        "fi\n")


def group_members_script(pgid, marker=None):
    """Print the live members of one PGID, optionally only marker-matching ones."""
    validate_process_id(pgid, "recorded remote PGID")
    lines = [
        f"pgid={pgid}\n",
        "for stat in /proc/[0-9]*/stat; do\n",
        "  [ -r \"$stat\" ] || continue\n",
        "  rest=$(sed 's/^.*) //' \"$stat\")\n",
        "  set -- $rest\n",
        "  [ \"$1\" = \"Z\" ] && continue\n",
        "  [ \"$3\" = \"$pgid\" ] || continue\n",
        '  pid=$(basename "$(dirname "$stat")")\n',
    ]
    if marker is None:
        lines.append("  printf '%s\\n' \"$pid\"\n")
    else:
        lines.append(
            "  cmd=$(tr '\\0' ' ' < \"/proc/$pid/cmdline\" 2>/dev/null)\n"
            f"  case \"$cmd\" in *{shlex.quote(marker)}*) printf '%s\\n' \"$pid\" ;; esac\n")
    lines.append("done\n")
    return "".join(lines)


def group_marker_script(pgid, marker):
    return group_members_script(pgid, marker)


def group_pids_script(pgid):
    return group_members_script(pgid)


def wait_remote_pgid(host, remote_pid, marker, label, timeout=SSH_COMMAND_TIMEOUT):
    """Read the recorded PID and require PID == PGID == SID with our marker."""
    deadline = time.monotonic() + timeout
    while True:
        cat = host.run(f"cat {shlex.quote(remote_pid)} 2>/dev/null || true",
                       timeout=SSH_QUICK_TIMEOUT, check=False).stdout.strip()
        if cat.isdigit() and int(cat) > 1:
            pid = int(cat)
            output = host.run(pgid_probe_script(pid, marker),
                              timeout=SSH_QUICK_TIMEOUT, check=False).stdout
            records = [line for line in output.splitlines() if line.strip()]
            if len(records) == 1:
                fields = records[0].split()
                if len(fields) == 4 and all(field.isdigit() for field in fields[:3]):
                    found_pid, found_pgid, found_sid, marker_ok = (
                        int(fields[0]), int(fields[1]), int(fields[2]), fields[3])
                    if (found_pid == pid and found_pgid == pid and found_sid == pid
                            and marker_ok == "1"):
                        return pid
        require(time.monotonic() < deadline,
                f"{label}: no verified setsid process group via {remote_pid} after {timeout}s")
        time.sleep(0.2)


def remote_group_members(host, pgid, marker):
    return [line for line in host.text(group_marker_script(pgid, marker),
                                       timeout=SSH_QUICK_TIMEOUT).splitlines()
            if line.strip()]


def remote_group_pids(host, pgid):
    output = host.text(group_pids_script(pgid), timeout=SSH_QUICK_TIMEOUT)
    pids = [line.strip() for line in output.splitlines() if line.strip()]
    for pid in pids:
        require(pid.isdigit() and int(pid) > 1,
                f"process group {pgid} reported an invalid PID {pid!r}")
    return sorted({int(pid) for pid in pids})


def verify_remote_group(host, pgid, remote_pid, marker, label):
    require(pgid > 1, f"{label}: refusing to signal PGID {pgid}")
    recorded = host.run(f"cat {shlex.quote(remote_pid)} 2>/dev/null || true",
                        timeout=SSH_QUICK_TIMEOUT, check=False).stdout.strip()
    if recorded:
        require(recorded.isdigit() and int(recorded) == pgid,
                f"{label}: recorded PID {recorded!r} no longer matches PGID {pgid}")
    pids = remote_group_pids(host, pgid)
    if pids:
        members = remote_group_members(host, pgid, marker)
        require(members,
                f"{label}: process group {pgid} lost our marker; refusing to signal")
    return True


def group_exists(host, pgid):
    return bool(remote_group_pids(host, pgid))


def signal_remote_group(host, pgid, signal_name, label):
    """Signal only a currently marked exact PGID, never a recycled individual PID."""
    validate_process_id(pgid, "recorded remote PGID")
    members = remote_group_members(host, pgid, host.root)
    if not members:
        if not group_exists(host, pgid):
            return False
        raise MigrationError(f"{label}: process group {pgid} lost its run marker; refusing to signal")
    host.run(f"kill -{signal_name} -- -{pgid}", timeout=SSH_QUICK_TIMEOUT, check=False)


def wait_group_gone(host, pgid, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not group_exists(host, pgid):
            return True
        time.sleep(0.25)
    return not group_exists(host, pgid)


def stop_remote_process(process, grace=GROUP_STOP_GRACE):
    if process.stopped:
        return
    host = process.host
    verify_remote_group(host, process.pgid, process.remote_pid, host.root, process.label)
    if group_exists(host, process.pgid):
        signal_remote_group(host, process.pgid, "TERM", process.label)
        if not wait_group_gone(host, process.pgid, grace):
            verify_remote_group(host, process.pgid, process.remote_pid, host.root,
                                process.label)
            signal_remote_group(host, process.pgid, "KILL", process.label)
            require(wait_group_gone(host, process.pgid, 15),
                    f"{process.label}: process group {process.pgid} did not terminate")
        print(f"{host.label}: stopped {process.label} PGID={process.pgid}", flush=True)
    process.stopped = True
    process.console.sync()


def crash_remote_process(process):
    """Crash only the verified target JVM group; never touch its sidecar."""
    require(not process.stopped, f"{process.label}: process is already stopped")
    host = process.host
    verify_remote_group(host, process.pgid, process.remote_pid, host.root, process.label)
    require(group_exists(host, process.pgid), f"{process.label}: process group is not running")
    signal_remote_group(host, process.pgid, "KILL", process.label)
    require(wait_group_gone(host, process.pgid, GROUP_STOP_GRACE),
            f"{process.label}: crashed process group {process.pgid} did not disappear")
    try:
        process.console.sync()
    finally:
        process.stopped = True
    print(f"{host.label}: crashed {process.label} PGID={process.pgid} with SIGKILL", flush=True)


def restart_recorded_process(kind, process, launch, register, ready, contract,
                             max_attempts=RESTART_MAX_ATTEMPTS):
    """Stop one verified PGID, then bounded-relaunch a registered replacement."""
    require(kind in RESTART_AFTER_TRANSFER_SENT, f"invalid restart kind: {kind!r}")
    require(isinstance(max_attempts, int) and not isinstance(max_attempts, bool)
            and 1 <= max_attempts <= 10, "restart launch attempts must be in 1..10")
    require(not process.stopped, f"{process.label}: process was already stopped")
    host = process.host
    root = host.root
    require(bool(root), f"{process.label}: disposable root is missing")
    require(isinstance(contract.get("identity"), str) and contract["identity"],
            "restart identity evidence is required")
    require(isinstance(contract.get("authority"), str) and contract["authority"],
            "restart authority evidence is required")
    original = {
        "label": process.label, "pgid": validate_process_id(process.pgid, "restart original PGID"),
        "remote_pid": process.remote_pid,
    }
    process.stop()
    require(process.stopped and host.root == root,
            f"{process.label}: exact original process did not stop in the same root")
    original["stopped"] = True
    attempts = []
    for attempt in range(1, max_attempts + 1):
        replacement = launch(attempt)
        try:
            require(replacement.host is host and replacement.host.root == root,
                    f"{process.label}: restart changed host or disposable root")
            validate_process_id(replacement.pgid, "restart replacement PGID")
        except BaseException:
            replacement.stop()
            raise
        register(replacement)
        record = {
            "attempt": attempt, "label": replacement.label, "pgid": replacement.pgid,
            "remote_pid": replacement.remote_pid,
        }
        try:
            startup = ready(replacement, attempt)
            require(isinstance(startup, dict), "restart readiness evidence must be an object")
            require(not replacement.stopped, "restart readiness stopped the replacement")
        except MigrationError as failure:
            try:
                replacement.stop()
            except BaseException as cleanup_failure:
                failure.add_note(f"restart readiness cleanup also failed: {cleanup_failure}")
                raise
            record["status"] = "stopped-after-readiness-failure"
            attempts.append(record)
            if attempt == max_attempts:
                raise
            print(f"{host.label}: restart readiness attempt {attempt}/{max_attempts} failed; "
                  "retrying after verified cleanup", flush=True)
            continue
        record["status"] = "ready"
        record["startup"] = startup
        attempts.append(record)
        evidence = {
            "restart_kind": kind,
            "actual_process_restart": True,
            "synthetic_response_loss": False,
            "target_jvm_restarted": False,
            "operator_assisted": True,
            "automatic_source_takeover": False,
            "automatic_ha": False,
            "disposable_root": root,
            "identity": contract["identity"],
            "authority": contract["authority"],
            "original": original,
            "replacement": {
                "label": replacement.label, "pgid": replacement.pgid,
                "remote_pid": replacement.remote_pid, "startup": startup,
            },
            "launch_attempts": attempts,
            "max_launch_attempts": max_attempts,
            "target_reprepare": "operator-assisted-idempotent-after-committed-transfer-sent",
        }
        for key in ("listen", "grpc"):
            if key in contract:
                evidence[key] = contract[key]
        return replacement, evidence
    raise AssertionError("unreachable")


def wait_remote_pid_gone(host, remote_pid, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        pid = host.run(f"cat {shlex.quote(remote_pid)} 2>/dev/null || true",
                       timeout=SSH_QUICK_TIMEOUT, check=False).stdout.strip()
        if pid.isdigit():
            alive = host.run(f"kill -0 {pid} 2>/dev/null", timeout=SSH_QUICK_TIMEOUT,
                             check=False).returncode == 0
            if not alive:
                return True
        time.sleep(0.25)
    return False


def stop_remote_server(process, timeout=SERVER_STOP_TIMEOUT):
    """Graceful JVM stop through the FIFO, then TERM/KILL the verified PGID."""
    if process.stopped:
        return
    pid_file = shlex.quote(process.remote_pid)
    alive = process.host.run(
        f"pid=$(cat {pid_file} 2>/dev/null) || exit 1; "
        "kill -0 \"$pid\" 2>/dev/null",
        timeout=SSH_QUICK_TIMEOUT, check=False).returncode == 0
    if alive:
        try:
            process.console.command("stop")
        except MigrationError as exception:
            print(f"{process.label}: graceful stop command failed: {exception}",
                  flush=True)
    else:
        print(f"{process.label}: JVM already exited; stopping the process group",
              flush=True)
    if not wait_remote_pid_gone(process.host, process.remote_pid, timeout):
        print(f"{process.label}: JVM did not stop within {timeout}s; terminating the group",
              flush=True)
    stop_remote_process(process)


# ------------------------------------------------------------ launch scripts

def package_fault_proxy(args, root, destination):
    """Compile the test proxy and stage a self-contained remote test classpath."""
    module = args.loom / "java" / "region-client"
    pom = module / "pom.xml"
    require(pom.is_file(), f"fault-proxy Maven module is missing: {pom}")
    destination = Path(destination)
    require(not destination.exists(), f"fault-proxy staging already exists: {destination}")
    classpath_file = root / "fault-proxy-classpath.txt"
    build_log = root / "logs" / "fault-proxy-package.log"
    build_log.parent.mkdir(parents=True, exist_ok=True)
    argv = [*GAMEPLAY.maven_prefix(), "-f", str(pom), "-q", "-DskipTests", "test-compile",
            "dependency:build-classpath", "-Dmdep.includeScope=test",
            f"-Dmdep.outputFile={classpath_file}"]
    try:
        with build_log.open("wb") as output:
            completed = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=output,
                                       stderr=subprocess.STDOUT, timeout=DEPLOY_TIMEOUT)
    except subprocess.TimeoutExpired as exception:
        raise MigrationError("fault-proxy Maven packaging timed out") from exception
    require(completed.returncode == 0,
            "fault-proxy Maven packaging failed:\n" + GAMEPLAY.tail(build_log.read_text(errors="replace")))
    entries = classpath_file.read_text().strip().split(os.pathsep)
    require(entries and all(entries), "Maven returned an empty fault-proxy classpath")
    destination.mkdir(parents=True)
    shutil.copytree(module / "target" / "classes", destination / "classes")
    shutil.copytree(module / "target" / "test-classes", destination / "test-classes")
    lib = destination / "lib"
    lib.mkdir()
    names = set()
    for entry in entries:
        jar = Path(entry)
        require(jar.is_file(), f"fault-proxy dependency is missing: {jar}")
        require(jar.name not in names, f"duplicate fault-proxy dependency name: {jar.name}")
        names.add(jar.name)
        shutil.copyfile(jar, lib / jar.name)
    proxy_class = destination / "test-classes" / "mc" / "weavery" / "loom" / "region" / "SessionFaultProxy.class"
    require(proxy_class.is_file(), f"compiled fault proxy is missing: {proxy_class}")
    (destination / "SessionAuthorityProbe.java").write_text(AUTHORITY_PROBE_SOURCE)
    return destination


def _setsid_wrapper(inner_script):
    return (
        "set -e\n"
        f"setsid sh -c {shlex.quote(inner_script)} </dev/null >/dev/null 2>&1 &\n"
        "exit 0\n")


def coordinator_script(binary, identity, store, world_store, player_store, listen,
                       allow_workers, log_path, pid_path):
    argv = [binary, "serve-region-authority",
            "--store", store, "--world-store", world_store,
            "--player-session-store", player_store,
            "--identity", identity, "--listen", listen]
    for worker in allow_workers:
        argv.extend(("--allow-worker", worker))
    inner = (f"echo $$ > {shlex.quote(pid_path)}\n"
             f"exec {shlex.join(argv)} > {shlex.quote(log_path)} 2>&1")
    return _setsid_wrapper(inner)


def sidecar_script(binary, identity, node_id, authority, listen, checkpoint_store, grpc,
                   allow_workers, log_path, pid_path):
    argv = [binary, "--identity", identity, "--node-id", node_id,
            "--authority", authority, "--listen", listen,
            "--checkpoint-store", checkpoint_store, "--player-sessions",
            "--grpc", grpc]
    for worker in allow_workers:
        argv.extend(("--allow-worker", worker))
    inner = (f"echo $$ > {shlex.quote(pid_path)}\n"
             f"exec {shlex.join(argv)} > {shlex.quote(log_path)} 2>&1")
    return _setsid_wrapper(inner)


def fault_proxy_script(java, directory, target, spec, log_path, pid_path):
    validate_loopback_address(target, "fault-proxy target")
    classpath = f"{directory}/classes:{directory}/test-classes:{directory}/lib/*"
    argv = [java, "-cp", classpath, FAULT_PROXY_MAIN_CLASS,
            f"--target={target}", f"--rpc={spec['rpc']}",
            f"--mode={spec['mode']}", "--port=0"]
    inner = (f"echo $$ > {shlex.quote(pid_path)}\n"
             f"exec {shlex.join(argv)} > {shlex.quote(log_path)} 2>&1")
    return _setsid_wrapper(inner)


def launch_fault_proxy(args, root, host, spec, target, register_process):
    directory = f"{host.root}/fault-proxy"
    remote_log = f"{host.root}/logs/fault-proxy-{spec['node']}.log"
    remote_pid = f"{host.root}/logs/fault-proxy-{spec['node']}.pid"
    proxy = host.launch_process(
        f"fault-proxy-{spec['node']}",
        fault_proxy_script(args.node_java, directory, target, spec, remote_log, remote_pid),
        remote_log, remote_pid, None, root / "logs" / f"fault-proxy-{spec['node']}.log")
    register_process(proxy)
    for line in proxy.lines(SSH_COMMAND_TIMEOUT, 0):
        if FAULT_PROXY_READY_TOKEN in line:
            address = parse_fault_proxy_ready(line)
            validate_loopback_address(address, "fault-proxy listen")
            print(f"{host.label}: {spec['name']} proxy={address} target={target}", flush=True)
            return proxy, address
    raise MigrationError(f"{proxy.label}: timed out waiting for {FAULT_PROXY_READY_TOKEN}")


def capture_fault_authority(host, java, sidecar_address, player_uuid):
    directory = f"{host.root}/fault-proxy"
    classpath = f"{directory}/classes:{directory}/test-classes:{directory}/lib/*"
    source = f"{directory}/SessionAuthorityProbe.java"
    argv = [java, "--class-path", classpath, source, sidecar_address,
            TARGET_NODE, player_uuid]
    output = host.text(shlex.join(argv), timeout=SSH_COMMAND_TIMEOUT)
    snapshot = parse_authority_snapshot(output)
    print(f"{host.label}: authority {snapshot['state']} owner={snapshot['owner'] or '-'} "
          f"transferSent={snapshot['transferSent']} restoreRequired={snapshot['restoreRequired']}",
          flush=True)
    return snapshot


def server_script(java, paperclip, server_directory, process_directory, name, heap="2g",
                  processors=4, extra_jvm=()):
    fifo = f"{process_directory}/{name}.fifo"
    log = f"{process_directory}/{name}.log"
    pid = f"{process_directory}/{name}.pid"
    java_argv = shlex.join([java, "-Xms256m", f"-Xmx{heap}",
                            f"-XX:ActiveProcessorCount={processors}",
                            *extra_jvm,
                            "-jar", paperclip, "--nogui"])
    inner = "\n".join((f"echo $$ > {shlex.quote(pid)}",
                       f"( while :; do sleep 30; done ) 3>{shlex.quote(fifo)} &",
                       f"exec {java_argv} < {shlex.quote(fifo)} > {shlex.quote(log)} 2>&1"))
    return (
        "set -e\n"
        f"mkdir -p {shlex.quote(server_directory)} {shlex.quote(process_directory)}\n"
        f"[ -p {shlex.quote(fifo)} ] || mkfifo {shlex.quote(fifo)}\n"
        f"cd {shlex.quote(server_directory)}\n"
        f"setsid sh -c {shlex.quote(inner)} </dev/null >/dev/null 2>&1 &\n"
        "exit 0\n")


# -------------------------------------------------------------- misc helpers

def read_remote_startup(console, timeout):
    record = ""
    for line in console.lines(timeout, 0):
        if not record and not line.lstrip().startswith("{"):
            continue
        record += line
        require(len(record) <= 64 << 10, f"{console.name}: oversized startup record")
        try:
            value = json.loads(record)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
        record = ""
    raise MigrationError(f"{console.name}: timed out waiting for the startup record")


def peer_id_of(transport_binary, identity):
    output = subprocess.check_output(
        [transport_binary, "id", "--identity", str(identity)], timeout=30)
    value = json.loads(output)
    return validate_peer_id(value["node_id"], "local identity peer id")


def render_remote_setup_server(directory, node, sidecar_address, owned_region):
    GAMEPLAY.write_server_files(directory, node, 0, sidecar_address, False,
                                owned_region, None)
    rewrite_bind_address(directory / "server.properties")


def render_remote_formal_server(directory, node, port, sidecar_address, owned_region):
    MIGRATION.render_migration_server_files(directory, node, port, sidecar_address,
                                            owned_region, None)
    configuration = directory / "shreddedpaper.yml"
    configuration.write_text(configuration.read_text()
                             .replace("acquisition-timeout-millis: 10000",
                                      "acquisition-timeout-millis: 60000")
                             .replace("renewal-interval-millis: 15000",
                                      "renewal-interval-millis: 15000\n  renewal-margin-millis: 60000")
                             .replace("rpc-timeout-millis: 5000",
                                      "rpc-timeout-millis: 30000"))
    rewrite_bind_address(directory / "server.properties")
    MIGRATION.assert_migration_configuration(directory, node, owned_region[0])


def rewrite_bind_address(path):
    text = path.read_text()
    require("server-ip=127.0.0.1\n" in text,
            f"{path} is missing the loopback bind line the helper writes")
    path.write_text(text.replace("server-ip=127.0.0.1\n", "server-ip=0.0.0.0\n"))


def wait_local_forward(port, timeout=FORWARD_READY_TIMEOUT):
    deadline = time.monotonic() + timeout
    last = "no attempt"
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((REMOTE_LOOPBACK, port), timeout=3):
                return True
        except OSError as exception:
            last = str(exception)
            time.sleep(0.3)
    raise MigrationError(
        f"SSH local forward 127.0.0.1:{port} never became reachable: {last}")


def tail_or_empty(host, remote_path, lines=200):
    return host.run(f"tail -n {lines} {shlex.quote(remote_path)} 2>/dev/null || true",
                    timeout=SSH_QUICK_TIMEOUT, check=False).stdout


# -------------------------------------------------------------------- audit

def region_file_for(chunk):
    return f"r.{chunk[0] >> 5}.{chunk[1] >> 5}.mca"


def player_relative_paths(uuid):
    return (f"world/players/data/{uuid}.dat",
            f"world/players/stats/{uuid}.json",
            f"world/players/advancements/{uuid}.json")


def pull_audit_bundle(host, server_directory, uuid, chunk, destination,
                      require_region=True):
    """Pull only the player triple and the exact Anvil file, then extract safely."""
    region_directory = host.region_directory(server_directory)
    region_name = f"{region_directory}/{region_file_for(chunk)}"
    players = player_relative_paths(uuid)
    candidates = [*players, region_name]
    existing = host.existing_files(server_directory, candidates)
    for required in (players[0], players[1]):
        require(required in existing,
                f"{host.label}: {server_directory} is missing {required}")
    if require_region:
        require(region_name in existing,
                f"{host.label}: {server_directory} is missing {region_name}")
    data = host.pull_files(server_directory, existing)
    destination = Path(destination)
    extract_tar_bytes(data, destination, existing)
    return destination


def pull_player_snapshot(host, server_directory, uuid, destination):
    """Pull just the player triple and return its per-file SHA-256 snapshot."""
    players = player_relative_paths(uuid)
    existing = host.existing_files(server_directory, players)
    data = host.pull_files(server_directory, existing)
    extract_tar_bytes(data, destination, existing)
    return MIGRATION.snapshot_player_files(destination, uuid)


def wait_remote_player_snapshot(host, server_directory, uuid, workspace,
                                timeout=PLAYER_FILE_WAIT_TIMEOUT):
    deadline = time.monotonic() + timeout
    previous = None
    index = 0
    while time.monotonic() < deadline:
        destination = Path(workspace) / f"probe-{index}"
        index += 1
        snapshot = pull_player_snapshot(host, server_directory, uuid, destination)
        ready = (snapshot.get("player_data") is not None
                 and snapshot.get("stats") is not None)
        if ready and snapshot == previous:
            return snapshot
        previous = snapshot if ready else None
        time.sleep(0.5)
    raise MigrationError(
        f"{host.label}: timed out waiting for stable player files for {uuid}: {previous}")


def run_local_audit(gradle, directory, uuid, chunk, target, log_path, label, children,
                    stack):
    process = GAMEPLAY.GradleProcess(
        MIGRATION.audit_command(gradle, directory, uuid, chunk, target), Path(log_path),
        GAMEPLAY.REPO_ROOT)
    children.append(process)
    stack.callback(process.close)
    return GAMEPLAY.finish_audit(process, label)


def run_negative_audit(gradle, directory, uuid, chunk, target, log_path, label,
                       children, stack):
    process = GAMEPLAY.GradleProcess(
        MIGRATION.audit_command(gradle, directory, uuid, chunk, target), Path(log_path),
        GAMEPLAY.REPO_ROOT)
    children.append(process)
    stack.callback(process.close)
    code, text = MIGRATION.finish_negative_audit(process, label)
    MIGRATION.validate_negative_audit(code, text, label)
    return code, text


# ------------------------------------------------------------- local forward

class LocalForward:
    """One local SSH -N -L process; stopped through its own session group."""

    def __init__(self, label, command, log_path):
        self.label = label
        self.log = Path(log_path)
        self._file = self.log.open("wb")
        self.process = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                        stdout=self._file, stderr=subprocess.STDOUT,
                                        start_new_session=True)
        self._closed = False

    def close(self):
        if self._closed:
            return
        GAMEPLAY.terminate_process_group(self.process)
        try:
            self._file.close()
        except OSError:
            pass
        self._closed = True



# -------------------------------------------------------------- orchestration

def remote_command_and_wait(server, side, command, expected_kind, seconds, events):
    server.sync()
    return MIGRATION.command_and_wait(server, side, command, expected_kind, seconds,
                                     events)


def remote_event(server, side, parser, expected_kind, seconds, offset, events):
    server.sync()
    return MIGRATION.wait_event(server, side, parser, expected_kind, seconds, offset,
                                events)


def remote_offset(server):
    server.sync()
    return server.log.stat().st_size


def parse_binary_hashes(values):
    """Parse optional NAME=SHA256 pins for an explicitly reused artifact set."""
    hashes = {}
    for value in values:
        name, separator, digest = value.partition("=")
        require(separator and name in BINARY_NAMES,
                f"binary hash must name one of {', '.join(BINARY_NAMES)}: {value!r}")
        require(re.fullmatch(r"[0-9a-f]{64}", digest) is not None,
                f"binary hash for {name} must be 64 lowercase hexadecimal characters")
        require(name not in hashes, f"duplicate binary hash for {name}")
        hashes[name] = digest
    require(not hashes or set(hashes) == set(BINARY_NAMES),
            "binary hash pinning must cover every required binary")
    return hashes


def hash_binary(path):
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while True:
            block = stream.read(1024 * 1024)
            if not block:
                break
            digest.update(block)
            size += len(block)
    return {"sha256": digest.hexdigest(), "size": size}


def prepare_binaries(args, root):
    """Build as before, or copy a complete explicitly supplied artifact set.

    Reused inputs are hashed before and after copying into the disposable run.
    A missing file or pinned-hash mismatch is fatal and never triggers a build.
    """
    expected = parse_binary_hashes(args.binary_hash)
    destination_root = root / "bin"
    destination_root.mkdir(parents=True, exist_ok=True)
    if args.binary_dir is None:
        print("building disposable Loom coordinator, sidecars, and transport", flush=True)
        built = REGION.build_binaries(args.loom, destination_root)
        source = "local-build"
    else:
        print(f"reusing Loom artifacts from {args.binary_dir}; Go build skipped", flush=True)
        built = {name: args.binary_dir / name for name in BINARY_NAMES}
        source = "explicit-directory"
    binaries = {}
    evidence = {}
    for name in BINARY_NAMES:
        origin = Path(built[name])
        require(origin.is_file(), f"required Loom binary is not a file: {origin}")
        require(origin.stat().st_mode & 0o111, f"required Loom binary is not executable: {origin}")
        origin_evidence = hash_binary(origin)
        require(origin_evidence["size"] > 0, f"required Loom binary is empty: {origin}")
        if expected:
            require(origin_evidence["sha256"] == expected[name],
                    f"{name} SHA-256 does not match the explicit pin; refusing to rebuild")
        destination = destination_root / name
        if origin.resolve() != destination.resolve():
            shutil.copyfile(origin, destination)
        os.chmod(destination, 0o755)
        copied_evidence = hash_binary(destination)
        require(copied_evidence == origin_evidence,
                f"{name} changed while preparing the disposable artifact set")
        binaries[name] = str(destination)
        evidence[name] = copied_evidence
    return binaries, source, evidence


def run(args, root):
    control_only = args.stop_after_control_sidecars
    fault_spec = fault_window_spec(getattr(args, "fault_window", None))
    restart_kind = control_restart_kind(args)
    if not control_only:
        MIGRATION.validate_fixture()
        gradle = GAMEPLAY.gradle_prefix()
        print("Gradle command: " + " ".join(gradle), flush=True)
    else:
        gradle = None

    session = create_ssh_session(root)
    if session.use_password and shutil.which("sshpass") is None:
        raise MigrationError("SSHPASS is set but the sshpass executable is not installed")
    vps = SshHost(session, "vps", args.vps_ssh_host, args.vps_ssh_user,
                  args.vps_ssh_port)
    session.vps = vps
    node_a = SshHost(session, "node-a", args.node_a_ssh_host, args.node_ssh_user,
                     args.node_ssh_port)
    node_b = SshHost(session, "node-b", args.node_b_ssh_host, args.node_ssh_user,
                     args.node_ssh_port)
    hosts = (vps, node_a, node_b)
    children = []
    clients = []
    forwards = []
    remote_processes = []
    events = []

    (root / "keys").mkdir(parents=True, exist_ok=True)
    binaries, artifact_source, artifacts = prepare_binaries(args, root)
    keys = REGION.worker_identities(binaries, root / "keys")[0]
    coordinator_peer = peer_id_of(binaries["loom-transport"], keys["coordinator"])
    expected_peers = {
        SOURCE_NODE: peer_id_of(binaries["loom-transport"], keys[SOURCE_NODE]),
        TARGET_NODE: peer_id_of(binaries["loom-transport"], keys[TARGET_NODE]),
    }
    worker_pairs = [f"{node}={peer}" for node, peer in expected_peers.items()]

    with ExitStack() as stack:
        def register_process(process):
            remote_processes.append(process)
            stack.callback(process.stop)

        for host in hosts:
            stack.callback(_cleanup_remote, host)
            host.create_one_time_root()
            print(f"{host.label}: one-time directory {host.root}", flush=True)

        staging = root / "staging"
        fault_package = (package_fault_proxy(args, root, staging / "fault-proxy")
                         if fault_spec is not None or restart_kind is not None else None)
        deploy_vps = staging / "deploy-vps"
        (deploy_vps / "bin").mkdir(parents=True)
        (deploy_vps / "keys").mkdir(parents=True)
        shutil.copyfile(binaries["loom-coordinator"], deploy_vps / "bin" / "loom-coordinator")
        shutil.copyfile(keys["coordinator"], deploy_vps / "keys" / "coordinator.key")
        os.chmod(deploy_vps / "bin" / "loom-coordinator", 0o755)
        vps.push_tree(deploy_vps, vps.root)
        _make_remote_directories(vps, "logs")

        for host, node in ((node_a, SOURCE_NODE), (node_b, TARGET_NODE)):
            deploy = staging / f"deploy-{node}"
            (deploy / "bin").mkdir(parents=True)
            (deploy / "keys").mkdir(parents=True)
            shutil.copyfile(binaries["loom-sidecar"], deploy / "bin" / "loom-sidecar")
            shutil.copyfile(keys[node], deploy / "keys" / f"{node}.key")
            os.chmod(deploy / "bin" / "loom-sidecar", 0o755)
            if not control_only:
                shutil.copyfile(args.paperclip, deploy / "paperclip.jar")
            if fault_package is not None:
                shutil.copytree(fault_package, deploy / "fault-proxy")
            host.push_tree(deploy, host.root)
            _make_remote_directories(host, "logs", "proc")
            if not control_only:
                host.run(f"test -x {shlex.quote(args.node_java)}",
                         timeout=SSH_QUICK_TIMEOUT)
            host.run("for c in tar setsid mktemp kill awk sleep sed tr tail scp; do "
                     "command -v \"$c\" >/dev/null || { echo missing:$c; exit 9; }; done",
                     timeout=SSH_QUICK_TIMEOUT)
            host.run("test -r /proc/self/stat", timeout=SSH_QUICK_TIMEOUT)

        control_mode = args.control_mode
        control_port = choose_control_port(hosts, args.control_port, control_mode)
        listen = control_listen_address(control_mode, control_port)
        coordinator = vps.launch_process(
            "coordinator",
            coordinator_script(
                f"{vps.root}/bin/loom-coordinator", f"{vps.root}/keys/coordinator.key",
                f"{vps.root}/leases", f"{vps.root}/worldstore",
                f"{vps.root}/player-sessions",
                listen, worker_pairs,
                f"{vps.root}/logs/coordinator.log", f"{vps.root}/logs/coordinator.pid"),
            f"{vps.root}/logs/coordinator.log", f"{vps.root}/logs/coordinator.pid", None,
            root / "logs" / "coordinator.log")
        register_process(coordinator)
        coordinator_record = read_remote_startup(coordinator.console, SSH_COMMAND_TIMEOUT)
        require(coordinator_record.get("node_id") == coordinator_peer,
                "coordinator startup peer does not match the local identity")
        control_port = parse_control_plane_port(coordinator_record, control_mode)
        require(args.control_port == 0 or args.control_port == control_port,
                f"coordinator started on port {control_port}, expected {args.control_port}")
        authority = authority_multiaddr(args.vps_domain, control_port, coordinator_peer, control_mode)
        print(f"authority multiaddr: {authority}", flush=True)

        if control_mode == "ssh":
            for host in (node_a, node_b):
                forward = host.launch_process(
                    f"control-forward-{host.label}",
                    prepare_local_forward(host, session, control_port, vps),
                    f"{host.root}/logs/control-forward.log",
                    f"{host.root}/logs/control-forward.pid", None,
                    root / "logs" / f"control-forward-{host.label}.log")
                register_process(forward)
            for host in (node_a, node_b):
                wait_remote_tcp(host, control_port)
            print("control transport: outbound SSH local forwards to the VPS; not reverse EasyTier/NAT", flush=True)

        grpc_addresses = {}
        sidecars = {}
        for host, node in ((node_a, SOURCE_NODE), (node_b, TARGET_NODE)):
            sidecar = host.launch_process(
                f"{node}-sidecar",
                sidecar_script(
                    f"{host.root}/bin/loom-sidecar", f"{host.root}/keys/{node}.key",
                    node, authority, "/ip4/127.0.0.1/udp/0/quic-v1",
                    f"{host.root}/checkpoints", "127.0.0.1:0", worker_pairs,
                    f"{host.root}/logs/{node}-sidecar.log",
                    f"{host.root}/logs/{node}-sidecar.pid"),
                f"{host.root}/logs/{node}-sidecar.log",
                f"{host.root}/logs/{node}-sidecar.pid", None,
                root / "logs" / f"{node}-sidecar.log")
            register_process(sidecar)
            sidecars[node] = sidecar
            record = read_remote_startup(sidecar.console, SSH_COMMAND_TIMEOUT)
            grpc_addresses[node] = parse_sidecar_startup(record, expected_peers[node])
            print(f"{host.label}: sidecar gRPC={grpc_addresses[node]}", flush=True)

        if control_only:
            print("sidecars are up; stopping before world setup and Minecraft as requested",
                  flush=True)
            summary = {
                "scope": CONTROL_ONLY_SCOPE,
                "control_mode": control_mode,
                "control_port": control_port,
                "authority": authority,
                "coordinator_peer": coordinator_peer,
                "sidecar_grpc": dict(grpc_addresses),
                "lease_probe": {"status": "not_run"},
            }
        else:
            print("sidecars are up; each formal JVM validates its local lease directly", flush=True)

        def restart_control(kind):
            if kind == "coordinator":
                restart_listen = control_listen_address(control_mode, control_port)

                def launch(attempt):
                    label = f"coordinator-restart-{attempt}"
                    remote_log = f"{vps.root}/logs/{label}.log"
                    remote_pid = f"{vps.root}/logs/{label}.pid"
                    return vps.launch_process(
                        label,
                        coordinator_script(
                            f"{vps.root}/bin/loom-coordinator",
                            f"{vps.root}/keys/coordinator.key", f"{vps.root}/leases",
                            f"{vps.root}/worldstore", f"{vps.root}/player-sessions",
                            restart_listen, worker_pairs, remote_log, remote_pid),
                        remote_log, remote_pid, None, root / "logs" / f"{label}.log")

                def ready(process, _attempt):
                    record = read_remote_startup(process.console, SSH_COMMAND_TIMEOUT)
                    require(record.get("node_id") == coordinator_peer,
                            "restarted coordinator peer does not match the original identity")
                    actual_port = parse_control_plane_port(record, control_mode)
                    require(actual_port == control_port,
                            "restarted coordinator did not preserve its listen port")
                    return {"node_id": coordinator_peer,
                            "listen": record["listen_addresses"], "control_port": actual_port}

                return restart_recorded_process(
                    kind, coordinator, launch, register_process, ready,
                    {"identity": coordinator_peer, "authority": authority,
                     "listen": restart_listen})

            require(kind == "sidecar-b", f"unsupported control restart: {kind!r}")
            original = sidecars[TARGET_NODE]
            grpc = grpc_addresses[TARGET_NODE]

            def launch(attempt):
                label = f"{TARGET_NODE}-sidecar-restart-{attempt}"
                remote_log = f"{node_b.root}/logs/{label}.log"
                remote_pid = f"{node_b.root}/logs/{label}.pid"
                return node_b.launch_process(
                    label,
                    sidecar_script(
                        f"{node_b.root}/bin/loom-sidecar",
                        f"{node_b.root}/keys/{TARGET_NODE}.key", TARGET_NODE, authority,
                        "/ip4/127.0.0.1/udp/0/quic-v1", f"{node_b.root}/checkpoints",
                        grpc, worker_pairs, remote_log, remote_pid),
                    remote_log, remote_pid, None, root / "logs" / f"{label}.log")

            def ready(process, _attempt):
                record = read_remote_startup(process.console, SSH_COMMAND_TIMEOUT)
                actual = parse_sidecar_startup(record, expected_peers[TARGET_NODE])
                require(actual == grpc,
                        "restarted sidecar-b did not preserve its loopback gRPC port")
                return {"node_id": expected_peers[TARGET_NODE], "grpc": actual,
                        "authority": authority}

            return restart_recorded_process(
                kind, original, launch, register_process, ready,
                {"identity": expected_peers[TARGET_NODE], "authority": authority,
                 "grpc": grpc})

        if not control_only:
            summary = _run_gameplay(
                args, root, stack, gradle, children, clients, forwards,
                remote_processes, events, hosts, vps, node_a, node_b,
                staging, session, grpc_addresses, control_port, authority,
                coordinator, restart_control=restart_control if restart_kind else None)

    for item in [*children, *clients]:
        process = getattr(item, "process", None)
        if process is not None and process.poll() is None:
            raise MigrationError("a disposable process was not reaped")
    summary.update({
        "schema_version": 1,
        "control_mode": control_mode,
        "coordinator_peer": coordinator_peer,
        "sidecar_grpc": dict(grpc_addresses),
        "stage": (CONTROL_SIDECARS_STAGE if control_only else
                  "target_jvm_recovery" if args.fault_after_transfer_sent
                  else "control_process_restart" if restart_kind is not None
                  else "rpc_fault_window" if fault_spec is not None
                  else "migration_acceptance"),
        **({} if control_only else {
            "scope": ("real-player-multimachine-target-jvm-recovery"
                      if args.fault_after_transfer_sent
                      else "real-player-multimachine-control-process-restart"
                      if restart_kind is not None
                      else "real-player-multimachine-rpc-fault-window"
                      if fault_spec is not None
                      else "real-player-multimachine-migration"),
        }),
        **({"fault_window": fault_spec["name"]} if fault_spec is not None else {}),
        "artifact_source": artifact_source,
        "artifacts": artifacts,
        "minecraft_started": not control_only,
        "world_setup_performed": not control_only,
        "real_client_started": not control_only,
    })
    return summary


def _run_gameplay(args, root, stack, gradle, children, clients, forwards,
                  remote_processes, events, hosts, vps, node_a, node_b,
                  staging, session, grpc_addresses, control_port, authority,
                  coordinator, restart_control=None):
        """Run the unchanged world/JVM/client path after control-plane startup."""
        def register_process(process):
            remote_processes.append(process)
            stack.callback(process.stop)

        fault_spec = fault_window_spec(getattr(args, "fault_window", None))
        fault_proxy = None
        fault_proxy_address = None
        jvm_grpc_addresses = dict(grpc_addresses)
        if fault_spec is not None:
            fault_host = node_a if fault_spec["node"] == SOURCE_NODE else node_b
            fault_proxy, fault_proxy_address = launch_fault_proxy(
                args, root, fault_host, fault_spec, grpc_addresses[fault_spec["node"]],
                register_process)
            jvm_grpc_addresses[fault_spec["node"]] = fault_proxy_address

        setup_plan = (
            (node_a, "a", SOURCE_NODE, SETUP_SPEC_A, SOURCE_REGION, SOURCE_REGION_TEXT),
            (node_b, "b", TARGET_NODE, SETUP_SPEC_B, TARGET_REGION, TARGET_REGION_TEXT),
        )
        if args.vanilla_jar is not None:
            cache_stage = staging / "cache"
            (cache_stage / "cache").mkdir(parents=True)
            shutil.copyfile(args.vanilla_jar, cache_stage / "cache" / "mojang_26.3.jar")

        for host, short, node, spec, region, region_text in setup_plan:
            server_directory = f"{host.root}/server"
            setup_stage = staging / f"setup-{short}"
            render_remote_setup_server(setup_stage, node, jvm_grpc_addresses[node],
                                       [region_text])
            host.push_tree(setup_stage, server_directory)
            if args.vanilla_jar is not None:
                host.push_tree(cache_stage, server_directory)
            setup = host.launch_process(
                f"setup-{short}",
                server_script(args.node_java, f"{host.root}/paperclip.jar",
                              server_directory, f"{host.root}/proc", f"setup-{short}",
                              heap=args.heap),
                f"{host.root}/proc/setup-{short}.log",
                f"{host.root}/proc/setup-{short}.pid",
                f"{host.root}/proc/setup-{short}.fifo",
                root / "logs" / f"setup-{short}.log")
            register_process(setup)
            try:
                for line in setup.lines(SETUP_STARTUP_TIMEOUT, 0):
                    if GAMEPLAY.DONE.search(line):
                        break
                else:
                    raise MigrationError(
                        f"setup-{short}: timed out waiting for server Done")
                GAMEPLAY.prepare_setup_world(setup, spec)
            finally:
                stop_remote_server(setup)
            print(f"setup {short.upper()} completed and stopped normally", flush=True)

        ports = {}
        servers = {}
        epochs = {}
        for host, short, node, spec, region, region_text in setup_plan:
            requested = args.a_port if node == SOURCE_NODE else args.b_port
            if requested:
                ports[short] = validate_port(requested, f"{short} Minecraft port")
            else:
                output = host.text(discover_port_script(args.port_base),
                                   timeout=SSH_QUICK_TIMEOUT).strip()
                require(output.isdigit(),
                        f"{host.label}: port discovery failed: {output!r}")
                ports[short] = validate_port(int(output),
                                             f"{short} Minecraft port")
            server_directory = f"{host.root}/server"
            formal_stage = staging / f"formal-{short}"
            render_remote_formal_server(formal_stage, node, ports[short],
                                        jvm_grpc_addresses[node], [region_text])
            host.push_tree(formal_stage, server_directory)
            server = host.launch_process(
                f"server-{short}",
                server_script(args.node_java, f"{host.root}/paperclip.jar",
                              server_directory, f"{host.root}/proc", f"server-{short}",
                              heap=args.heap),
                f"{host.root}/proc/server-{short}.log",
                f"{host.root}/proc/server-{short}.pid",
                f"{host.root}/proc/server-{short}.fifo",
                root / "logs" / f"server-{short}.log")
            register_process(server)
            try:
                epochs[short] = GAMEPLAY.await_gameplay_startup(server, region, node)
            except BaseException as failure:
                try:
                    print(f"server-{short}: startup failed; log tail:\n"
                          + GAMEPLAY.tail(server.console.text(), 160), flush=True)
                except Exception as log_failure:
                    failure.add_note(f"cannot read startup log: {log_failure}")
                raise
            servers[short] = server
            print(f"gameplay admission: {short.upper()} port={ports[short]} "
                  f"epoch={epochs[short]}", flush=True)

        local_a, local_b = GAMEPLAY.discover_free_tcp_ports(2)
        forward_a = LocalForward(
            "forward-a",
            build_forward_argv(session, vps, local_a, args.node_a_domain, ports["a"]),
            root / "logs" / "forward-a.log")
        forwards.append(forward_a)
        stack.callback(forward_a.close)
        forward_b = LocalForward(
            "forward-b",
            build_forward_argv(session, vps, local_b, args.node_b_domain, ports["b"]),
            root / "logs" / "forward-b.log")
        forwards.append(forward_b)
        stack.callback(forward_b.close)
        wait_local_forward(local_a)
        wait_local_forward(local_b)
        print(f"client traffic: A=127.0.0.1:{local_a} B=127.0.0.1:{local_b} "
              "(via the VPS SSH forwards; not NAT)", flush=True)

        def restart_target():
            server = node_b.launch_process(
                "server-b-recovery",
                server_script(args.node_java, f"{node_b.root}/paperclip.jar",
                              f"{node_b.root}/server", f"{node_b.root}/proc",
                              "server-b-recovery", heap=args.heap),
                f"{node_b.root}/proc/server-b-recovery.log",
                f"{node_b.root}/proc/server-b-recovery.pid",
                f"{node_b.root}/proc/server-b-recovery.fifo",
                root / "logs" / "server-b-recovery.log")
            register_process(server)
            try:
                epochs["b"] = GAMEPLAY.await_gameplay_startup(
                    server, TARGET_REGION, TARGET_NODE)
            except BaseException as failure:
                try:
                    print(f"server-b-recovery: startup failed; log tail:\n"
                          + GAMEPLAY.tail(server.console.text(), 160), flush=True)
                except Exception as log_failure:
                    failure.add_note(f"cannot read recovery startup log: {log_failure}")
                raise
            wait_local_forward(local_b)
            print(f"target JVM restarted after TRANSFER_SENT; epoch={epochs['b']}", flush=True)
            return server

        client_command = (fault_client_command(gradle, local_a, fault_spec)
                          if fault_spec is not None else
                          MIGRATION.client_command(gradle, local_a,
                                                   recovery=(args.fault_after_transfer_sent
                                                             or control_restart_kind(args) is not None)))
        client = GAMEPLAY.ClientProcess(client_command,
                                        GAMEPLAY.REPO_ROOT,
                                        root / "logs" / "client.log", PLAYER_NAME)
        clients.append(client)
        stack.callback(client.close)

        try:
            summary = _handoff(args, root, stack, gradle, children, client, events,
                               servers["a"], servers["b"], node_a, node_b,
                               local_a, local_b, ports, epochs, control_port,
                               authority, coordinator,
                               restart_target=restart_target if args.fault_after_transfer_sent else None,
                               restart_control=restart_control,
                               fault_proxy=fault_proxy,
                               fault_proxy_address=fault_proxy_address,
                               jvm_grpc_addresses=jvm_grpc_addresses)
        except BaseException:
            _print_diagnostics(hosts, remote_processes, children, clients, forwards)
            raise
        return summary


def _make_remote_directories(host, *names):
    command = " && ".join(f"mkdir -p {shlex.quote(host.root + '/' + name)}"
                          for name in names)
    host.run(command, timeout=SSH_QUICK_TIMEOUT)


def _cleanup_remote(host):
    host.remove_one_time_root()


def _handoff(args, root, stack, gradle, children, client, events, server_a,
             server_b, node_a, node_b, local_a, local_b, ports, epochs, control_port,
             authority, coordinator, restart_target=None, restart_control=None, fault_proxy=None,
             fault_proxy_address=None, jvm_grpc_addresses=None):
    workspace = root / "remote-audit"
    server_a_directory = f"{node_a.root}/server"
    server_b_directory = f"{node_b.root}/server"
    fault_spec = fault_window_spec(getattr(args, "fault_window", None))
    restart_kind = control_restart_kind(args)
    target_jvm_recovery = args.fault_after_transfer_sent
    mark_fault = fault_spec is not None and fault_spec["rpc"] == "MarkTransferSent"
    join_fault = fault_spec is not None and fault_spec["rpc"] == "JoinComplete"
    no_replay_login = fault_spec is not None and fault_spec["name"] == "join-after-response-loss"
    fault_before = None
    fault_after = None
    restart_expected = None
    restart_before = None
    restart_after = None
    restart_active = None
    restart_evidence = None
    jvm_grpc_addresses = jvm_grpc_addresses or {}

    ready_line = client.wait_for_text(GAMEPLAY.CLIENT_READY,
                                      GAMEPLAY.CLIENT_READY_TIMEOUT)
    player_uuid = GAMEPLAY.parse_client_ready(ready_line, PLAYER_NAME)
    ready = MIGRATION.parse_client_event("C", ready_line)
    ready.order = len(events) + 1
    events.append(ready)
    print(f"client READY uuid={player_uuid}", flush=True)
    placed_line = client.wait_for_text(GAMEPLAY.CLIENT_PLACED,
                                       GAMEPLAY.CLIENT_PLACED_TIMEOUT)
    placed = MIGRATION.parse_client_event("C", placed_line)
    placed.order = len(events) + 1
    events.append(placed)
    print("client PLACED the first gold block", flush=True)

    expect = MIGRATION.MigrationExpectation(player_uuid=player_uuid,
                                            target_port=local_b)
    MIGRATION.wait_regex_line(
        server_a, re.compile(re.escape(PLAYER_NAME) + r" joined the game"),
        GAMEPLAY.CLIENT_PLACED_TIMEOUT, 0, "the source player join")
    client.assert_alive("the pre-migration hold")
    deadline = time.monotonic() + MIGRATION.HOLD_SECONDS
    while time.monotonic() < deadline:
        client.assert_alive("the pre-migration hold")
        time.sleep(min(0.25, max(0.0, deadline - time.monotonic())))

    save_a = GAMEPLAY.ordinary_save(server_a)
    bundle_a_online = pull_audit_bundle(
        node_a, server_a_directory, player_uuid, FIRST_CHUNK,
        workspace / "audit-a-online")
    play_time_source, _ = run_local_audit(
        gradle, bundle_a_online, player_uuid, FIRST_CHUNK, FIRST_TARGET,
        root / "logs" / "audit-a-online.log", "source online gameplayDiskAudit",
        children, stack)
    client.assert_alive("the source online audit")
    client.assert_no_token(TRANSFER_REQUEST_TOKEN, "the source online audit")
    print(f"source online save audited: play_time={play_time_source}", flush=True)

    sealed = remote_command_and_wait(
        server_a, "A",
        f"loom-player-migration start {PLAYER_NAME} {TARGET_NODE}",
        "migration_sealed", GAMEPLAY.SERVER_READY_TIMEOUT, events)
    require(sealed.fields.get("target") == TARGET_NODE,
            f"SEALED target {sealed.fields.get('target')!r} != {TARGET_NODE!r}")
    require(MIGRATION.require_int(sealed.fields["epoch"], "SEALED epoch")
            == MIGRATION.EXPECTED_SESSION_EPOCH,
            f"SEALED epoch {sealed.fields['epoch']} != "
            f"{MIGRATION.EXPECTED_SESSION_EPOCH}")
    require(MIGRATION.canonical_uuid(sealed.fields["player"], "SEALED player")
            == player_uuid,
            f"SEALED player {sealed.fields['player']} != {player_uuid}")
    source_snapshot = wait_remote_player_snapshot(
        node_a, server_a_directory, player_uuid, workspace / "seal")
    client.assert_alive("the source SEALED barrier")
    client.assert_no_token(TRANSFER_REQUEST_TOKEN, "the source SEALED barrier")
    client.assert_no_token(CLIENT_DISCONNECTED_TOKEN, "the source SEALED barrier")
    print(f"source sealed; snapshot digest={source_snapshot}", flush=True)

    b_join_offset = remote_offset(server_b)
    prepare = (f"loom-player-migration prepare-target {player_uuid} "
               f"{TARGET_SPAWN[0]:.1f} {TARGET_SPAWN[1]:.1f} {TARGET_SPAWN[2]:.1f} "
               f"{MIGRATION.TRANSFER_YAW:.1f} {MIGRATION.TRANSFER_PITCH:.1f}")
    remote_command_and_wait(server_b, "B", prepare, "migration_target_ready",
                            GAMEPLAY.SERVER_READY_TIMEOUT, events)
    client.assert_alive("the target TARGET_READY barrier")
    client.assert_no_token(TRANSFER_REQUEST_TOKEN, "the target TARGET_READY barrier")
    print("target mapped the destination and reported TARGET_READY", flush=True)

    a_release_offset = remote_offset(server_a)
    commit = f"loom-player-migration commit {player_uuid} 127.0.0.1 {local_b}"
    print(f"A console: {commit}", flush=True)
    fault_proxy_offset = remote_offset(fault_proxy) if fault_spec is not None else 0
    server_a.command(commit)
    if mark_fault:
        # The first commit fails after queuing one packet but before its success logs.
        MIGRATION.wait_client_event(client, TRANSFER_REQUEST_TOKEN, "transfer_request",
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events,
                                    parser=parse_fault_client_event)
        MIGRATION.wait_client_event(client, TRANSFER_HOLD_TOKEN, "transfer_hold",
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events,
                                    parser=parse_fault_client_event)
        client.assert_no_token(TRANSFER_CONNECT_TOKEN, "the MarkTransferSent failure")
        remote_event(fault_proxy, "A", parse_fault_proxy_event, "fault_proxy_injected",
                     GAMEPLAY.SERVER_READY_TIMEOUT, fault_proxy_offset, events)
        failed = remote_event(server_a, "A", MIGRATION.parse_server_event, "migration_failed",
                              GAMEPLAY.SERVER_READY_TIMEOUT, a_release_offset, events)
        require(failed.fields.get("operation") == "commit",
                "the injected Mark failure did not fail the source commit")
        # Do not re-read the expected failure while waiting for the retry's success.
        a_release_offset = remote_offset(server_a)
        fault_before = capture_fault_authority(
            node_b, args.node_java, jvm_grpc_addresses[TARGET_NODE], player_uuid)
        print(f"A console exact retry: {commit}", flush=True)
        server_a.command(commit)
    remote_event(server_a, "A", MIGRATION.parse_server_event, "migration_committed",
                 GAMEPLAY.SERVER_READY_TIMEOUT, a_release_offset, events)
    transfer_sent = remote_event(
        server_a, "A", MIGRATION.parse_server_event, "migration_transfer_sent",
        GAMEPLAY.SERVER_READY_TIMEOUT, a_release_offset, events)
    if mark_fault:
        fault_after = capture_fault_authority(
            node_b, args.node_java, jvm_grpc_addresses[TARGET_NODE], player_uuid)
    require(MIGRATION.require_int(transfer_sent.fields["port"], "TRANSFER_SENT port")
            == local_b,
            f"TRANSFER_SENT destination port {transfer_sent.fields['port']} != {local_b}")
    client.assert_alive("the commit/transfer boundary")

    recovery = target_jvm_recovery or restart_kind is not None
    recovery_parser = MIGRATION.parse_recovery_client_event if recovery else None
    previous_server_b_log = (server_b.log if target_jvm_recovery else
                             root / "logs" / f"server-b-before-{restart_kind}-restart.log"
                             if restart_kind is not None else None)
    if not mark_fault:
        MIGRATION.wait_client_event(
            client, TRANSFER_REQUEST_TOKEN, "transfer_request",
            GAMEPLAY.CLIENT_READY_TIMEOUT, events,
            parser=parse_fault_client_event if join_fault else recovery_parser)
    if recovery:
        MIGRATION.wait_client_event(client, TRANSFER_HOLD_TOKEN, "transfer_hold",
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events, parser=recovery_parser)
        client.assert_alive("the pre-admission restart barrier")
        for token in (TRANSFER_CONNECT_TOKEN, LOGIN_CONNECT_TOKEN,
                      RECONNECTED_TOKEN, TRANSFERRED_READY_TOKEN):
            client.assert_no_token(token, "the pre-admission restart barrier")
        old_b_text = server_b.log.read_text(errors="replace")
        require(MIGRATION.ADMITTED_TOKEN not in old_b_text
                and RECOVERY_ADMITTED_TOKEN not in old_b_text,
                "B admitted a player before the injected restart")
        remote_event(server_a, "A", MIGRATION.parse_server_event,
                     "migration_source_released", GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT,
                     a_release_offset, events)
        remote_event(server_a, "A", MIGRATION.parse_player_event, "a_player_left",
                     GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, a_release_offset, events)
        if target_jvm_recovery:
            crash_remote_process(server_b)
            require(restart_target is not None, "fault mode requires a B restart callback")
            server_b = restart_target()
            b_join_offset = 0
        else:
            require(restart_control is not None, "restart mode requires a control restart callback")
            restart_expected = fault_expected_identity(events)
            previous_server_b_log.write_bytes(server_b.log.read_bytes())
            restart_before = capture_fault_authority(
                node_b, args.node_java, jvm_grpc_addresses[TARGET_NODE], player_uuid)
            validate_restart_snapshot(restart_expected, restart_before, "COMMITTED")
            restarted, restart_evidence = restart_control(restart_kind)
            if restart_kind == "coordinator":
                coordinator = restarted
            restart_after, query_attempts = await_restart_authority(
                node_b, args.node_java, jvm_grpc_addresses[TARGET_NODE], player_uuid,
                restart_expected)
            restart_evidence["authority_query_attempts_after_restart"] = query_attempts
            print(f"{restart_kind}: exact process restarted with stable identity/authority; "
                  "operator-assisted exact TargetReady follows", flush=True)
        remote_command_and_wait(server_b, "B", prepare, "migration_target_ready",
                                GAMEPLAY.SERVER_READY_TIMEOUT, events)
        client.send_line("resume-transfer")
        MIGRATION.wait_client_event(client, LOGIN_CONNECT_TOKEN, "login_connect",
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events, parser=recovery_parser)
    else:
        if mark_fault:
            client.send_line("resume-transfer")
        MIGRATION.wait_client_event(
            client, TRANSFER_CONNECT_TOKEN, "transfer_connect",
            GAMEPLAY.CLIENT_READY_TIMEOUT, events,
            parser=parse_fault_client_event if fault_spec is not None else None)
    retry_b_join_offset = b_join_offset
    if join_fault:
        remote_event(server_b, "B", MIGRATION.parse_player_event, "b_player_joined",
                     GAMEPLAY.CLIENT_READY_TIMEOUT, b_join_offset, events)
        remote_event(fault_proxy, "B", parse_fault_proxy_event, "fault_proxy_injected",
                     GAMEPLAY.SERVER_READY_TIMEOUT, fault_proxy_offset, events)
        remote_event(server_b, "B", parse_fault_server_event, "migration_admit_failed",
                     GAMEPLAY.CLIENT_READY_TIMEOUT, b_join_offset, events)
        fault_before = capture_fault_authority(
            node_b, args.node_java, jvm_grpc_addresses[TARGET_NODE], player_uuid)
        # ADMIT_FAILED is observed by the runner; abort the failed client session
        # before asking it to perform the same-process controlled retry.
        client.send_line("abort-join")
        MIGRATION.wait_client_event(client, JOIN_RETRY_WAIT_TOKEN, "join_retry_wait",
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events,
                                    parser=parse_fault_client_event)
        client.send_line("retry-join")
        retry_b_join_offset = remote_offset(server_b)
        retry_token = TRANSFER_CONNECT_TOKEN if fault_spec["retry"] == "transfer" else LOGIN_CONNECT_TOKEN
        retry_kind = "transfer_connect" if fault_spec["retry"] == "transfer" else "login_connect"
        MIGRATION.wait_client_event(client, retry_token, retry_kind,
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events,
                                    parser=parse_fault_client_event)
        # openSession emits the real intent before JOIN_RETRY_CONNECT.
        MIGRATION.wait_client_event(client, JOIN_RETRY_CONNECT_TOKEN, "join_retry_connect",
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events,
                                    parser=parse_fault_client_event)
    admitted = remote_event(server_b, "B", MIGRATION.parse_server_event,
                            "migration_admitted", GAMEPLAY.CLIENT_READY_TIMEOUT,
                            b_join_offset, events)
    require(MIGRATION.require_int(admitted.fields["epoch"], "ADMITTED epoch")
            == MIGRATION.EXPECTED_SESSION_EPOCH,
            f"ADMITTED epoch {admitted.fields['epoch']} != "
            f"{MIGRATION.EXPECTED_SESSION_EPOCH}")
    if recovery:
        remote_event(server_b, "B", parse_recovery_server_event,
                     "recovery_admitted", GAMEPLAY.CLIENT_READY_TIMEOUT,
                     b_join_offset, events)
    if join_fault:
        fault_after = capture_fault_authority(
            node_b, args.node_java, jvm_grpc_addresses[TARGET_NODE], player_uuid)
    remote_event(server_b, "B", MIGRATION.parse_player_event, "b_player_joined",
                 GAMEPLAY.CLIENT_READY_TIMEOUT, retry_b_join_offset, events)
    if fault_spec is not None:
        final_client_session = 2 if mark_fault else 3
        wait_fault_client_session(client, RECONNECTED_TOKEN, "client_reconnected",
                                  final_client_session, GAMEPLAY.CLIENT_READY_TIMEOUT, events)
        transferred_ready = wait_fault_client_session(
            client, TRANSFERRED_READY_TOKEN, "transferred_ready", final_client_session,
            GAMEPLAY.CLIENT_READY_TIMEOUT, events)
    else:
        MIGRATION.wait_client_event(client, RECONNECTED_TOKEN, "client_reconnected",
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events, parser=recovery_parser)
        transferred_ready = MIGRATION.wait_client_event(
            client, TRANSFERRED_READY_TOKEN, "transferred_ready",
            GAMEPLAY.CLIENT_READY_TIMEOUT, events, parser=recovery_parser)
    for axis, expected in zip(("x", "y", "z"), TARGET_SPAWN):
        if no_replay_login:
            MIGRATION.require_float(transferred_ready.fields[axis], "LOGIN retry position " + axis)
            continue
        MIGRATION.require_close(
            MIGRATION.require_float(transferred_ready.fields[axis],
                                    "TRANSFERRED_READY " + axis),
            float(expected), "TRANSFERRED_READY " + axis)
    if not recovery:
        remote_event(server_a, "A", MIGRATION.parse_server_event,
                     "migration_source_released", GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT,
                     a_release_offset, events)
        remote_event(server_a, "A", MIGRATION.parse_player_event, "a_player_left",
                     GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, a_release_offset, events)
    if no_replay_login:
        print("post-ACTIVE ordinary LOGIN resumed without snapshot or placement replay", flush=True)
    elif fault_spec is not None:
        wait_fault_client_session(client, TRANSFERRED_PLACED_TOKEN, "transferred_placed",
                                  final_client_session, GAMEPLAY.CLIENT_PLACED_TIMEOUT, events)
        print("RPC fault retry placed the second gold block on B", flush=True)
    else:
        MIGRATION.wait_client_event(client, TRANSFERRED_PLACED_TOKEN, "transferred_placed",
                                    GAMEPLAY.CLIENT_PLACED_TIMEOUT, events, parser=recovery_parser)
        print((f"player recovered with ordinary LOGIN after {restart_kind} restart and placed "
               if restart_kind is not None else
               "player recovered with ordinary LOGIN after B JVM crash and placed "
               if target_jvm_recovery else "player transferred with TRANSFER intent and placed ")
              + "the second gold block on B", flush=True)

    save_b = GAMEPLAY.ordinary_save(server_b)
    bundle_b_online = pull_audit_bundle(
        node_b, server_b_directory, player_uuid, SECOND_CHUNK,
        workspace / "audit-b-online")
    if no_replay_login:
        play_time_b_online = read_play_time(bundle_b_online, player_uuid)
    else:
        play_time_b_online, _ = run_local_audit(
            gradle, bundle_b_online, player_uuid, SECOND_CHUNK, SECOND_TARGET,
            root / "logs" / "audit-b-online.log", "target online gameplayDiskAudit",
            children, stack)
    client.assert_alive("the target online audit")

    if not no_replay_login:
        negative_directory = pull_audit_bundle(
            node_a, server_a_directory, player_uuid, SECOND_CHUNK,
            workspace / "audit-a-second-block", require_region=False)
        run_negative_audit(
            gradle, negative_directory, player_uuid, SECOND_CHUNK, SECOND_TARGET,
            root / "logs" / "audit-a-second-block.log",
            "source second-block audit", children, stack)
        print("source has no post-migration block; only B wrote it", flush=True)

    if recovery:
        client.send_line("reconnect")
        session_three_login = (f"{LOGIN_CONNECT_TOKEN} name={PLAYER_NAME} "
                               f"uuid={player_uuid} session=3")
        MIGRATION.wait_client_event(client, session_three_login, "login_connect",
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events, parser=recovery_parser)
        session_three_reconnected = (f"{RECONNECTED_TOKEN} name={PLAYER_NAME} "
                                     f"uuid={player_uuid} session=3")
        MIGRATION.wait_client_event(client, session_three_reconnected, "client_reconnected",
                                    GAMEPLAY.CLIENT_READY_TIMEOUT, events, parser=recovery_parser)
        session_three_ready = (f"{TRANSFERRED_READY_TOKEN} name={PLAYER_NAME} "
                               f"uuid={player_uuid} session=3")
        post_recovery_ready = MIGRATION.wait_client_event(
            client, session_three_ready, "transferred_ready",
            GAMEPLAY.CLIENT_READY_TIMEOUT, events, parser=recovery_parser)
        for axis, expected in zip(("x", "y", "z"), MIGRATION.RECOVERY_RECONNECT_POS):
            MIGRATION.require_close(
                MIGRATION.require_float(post_recovery_ready.fields[axis],
                                        "post-JoinComplete TRANSFERRED_READY " + axis),
                float(expected), "post-JoinComplete TRANSFERRED_READY " + axis)
        print("post-JoinComplete ordinary reconnect completed on B", flush=True)
        if restart_kind is not None:
            require(restart_evidence is not None, "missing control restart process evidence")
            restart_active, active_attempts = await_restart_authority(
                node_b, args.node_java, jvm_grpc_addresses[TARGET_NODE], player_uuid,
                restart_expected, state="ACTIVE")
            restart_evidence["authority_query_attempts_after_active"] = active_attempts
            restart_evidence["authority_evidence"] = validate_restart_authority(
                restart_expected, restart_before, restart_after, restart_active)

    b_left_offset = remote_offset(server_b)
    client.send_line("disconnect")
    disconnected = MIGRATION.wait_client_event(
        client, CLIENT_DISCONNECTED_TOKEN, "client_disconnected",
        GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, events,
        parser=parse_fault_client_event if fault_spec is not None else recovery_parser)
    expected_disconnect_session = 3 if recovery or join_fault else 2
    require(MIGRATION.require_int(disconnected.fields.get("session", "1"),
                                  "DISCONNECTED session") == expected_disconnect_session,
            f"the final client disconnect is not from session {expected_disconnect_session}")
    exit_code = client.wait_exit(120)
    if exit_code != 0:
        raise MigrationError(
            f"the client exited with {exit_code} after the real disconnect")
    client.close()
    remote_event(server_b, "B", MIGRATION.parse_player_event, "b_player_left",
                 GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, b_left_offset, events)
    print("the transferred client disconnected and B observed the departure", flush=True)

    stop_remote_server(server_b)
    bundle_b_stopped = pull_audit_bundle(
        node_b, server_b_directory, player_uuid, SECOND_CHUNK,
        workspace / "audit-b-after-stop")
    if no_replay_login:
        play_time_b_stopped = read_play_time(bundle_b_stopped, player_uuid)
    else:
        play_time_b_stopped, _ = run_local_audit(
            gradle, bundle_b_stopped, player_uuid, SECOND_CHUNK, SECOND_TARGET,
            root / "logs" / "audit-b-after-stop.log",
            "target after-stop gameplayDiskAudit", children, stack)
    stats = MIGRATION.validate_stats(play_time_source, play_time_b_online,
                                     play_time_b_stopped)

    source_after_transfer = pull_player_snapshot(
        node_a, server_a_directory, player_uuid, workspace / "source-transfer")
    MIGRATION.validate_source_unchanged(source_snapshot, source_after_transfer,
                                        "source player files after the transfer")
    stop_remote_server(server_a)
    source_final = pull_player_snapshot(
        node_a, server_a_directory, player_uuid, workspace / "source-final")
    MIGRATION.validate_source_unchanged(source_snapshot, source_final,
                                        "source player files after a normal stop")
    bundle_a_stopped = pull_audit_bundle(
        node_a, server_a_directory, player_uuid, FIRST_CHUNK,
        workspace / "audit-a-after-stop")
    run_local_audit(
        gradle, bundle_a_stopped, player_uuid, FIRST_CHUNK, FIRST_TARGET,
        root / "logs" / "audit-a-after-stop.log",
        "source after-stop gameplayDiskAudit", children, stack)

    for process in (coordinator,):
        process.sync()
    for server in (server_a, server_b):
        server.sync()
    if fault_spec is not None:
        fault_proxy.sync()
        proxy_text = fault_proxy.log.read_text(errors="replace")
        require(proxy_text.count(FAULT_PROXY_READY_TOKEN) == 1,
                "fault proxy emitted a missing or duplicate READY record")
        require(proxy_text.count(FAULT_PROXY_INJECTED_TOKEN) == 1,
                "fault proxy did not inject exactly once")
    a_events = (collect_fault_server_log_events(server_a.log, "A") if fault_spec is not None
                else MIGRATION.collect_server_log_events(server_a.log, "A"))
    b_events = (collect_fault_server_log_events(server_b.log, "B") if fault_spec is not None
                else MIGRATION.collect_server_log_events(server_b.log, "B"))
    c_events = (collect_fault_client_log_events(client.log) if fault_spec is not None
                else MIGRATION.collect_recovery_client_log_events(client.log) if recovery
                else MIGRATION.collect_client_log_events(client.log))
    if recovery:
        summary = MIGRATION.validate_recovery_events(events, expect)
        admitted_records = [record for record in [*a_events, *b_events]
                            if record.kind == "migration_admitted"]
        require(len(admitted_records) == 2,
                f"recovery and post-JoinComplete admissions must total 2, got {len(admitted_records)}")
        b_text = server_b.log.read_text(errors="replace")
        require(b_text.count(RECOVERY_ADMITTED_TOKEN) == 1,
                "ordinary post-JoinComplete reconnect replayed the recovery snapshot")
        require(b_text.find(RECOVERY_ADMITTED_TOKEN) < b_text.rfind(MIGRATION.ADMITTED_TOKEN),
                "the second ordinary admission was not after the recovery barrier")
        old_b_text = previous_server_b_log.read_text(errors="replace")
        require(RECOVERY_ADMITTED_TOKEN not in old_b_text,
                "the pre-restart B log contains a recovery record")
        require("LOOM_PLAYER_MIGRATION_ADMIT_FAILED" not in b_text
                and "LOOM_PLAYER_MIGRATION_ADMIT_FAILED" not in old_b_text,
                "recovery or ordinary admission failed")
        expected_client_counts = {
            "client_ready": 1, "client_placed": 1, "transfer_request": 1,
            "transfer_hold": 1, "login_connect": 2, "client_reconnected": 2,
            "transferred_ready": 2, "transferred_placed": 1, "client_disconnected": 1,
        }
        for kind, count in expected_client_counts.items():
            actual = sum(record.kind == kind for record in c_events)
            require(actual == count, f"recovery client log has {actual} {kind}, expected {count}")
        require(not any(record.kind in ("transfer_connect", "client_error", "migration_failed")
                        for record in c_events),
                "recovery client used TRANSFER intent or emitted an error")
        if restart_kind is not None:
            require(restart_evidence is not None
                    and restart_evidence.get("authority_evidence") is not None,
                    "control restart lacks process or queried-authority evidence")
            summary["restart_kind"] = restart_kind
            summary["process_restart"] = restart_evidence
            summary["target_jvm_recovery"] = False
        else:
            summary["target_jvm_recovery"] = True
    elif fault_spec is not None:
        validate_fault_event_sequence(fault_spec, events)
        expected_identity = fault_expected_identity(events)
        authority_evidence = validate_fault_authority(
            fault_spec, expected_identity, fault_before, fault_after)
        validate_fault_full_logs(fault_spec, a_events, b_events, c_events)
        summary = {
            "validated": True, "player": expected_identity["player"],
            "transfer_id": expected_identity["transferId"],
            "checksum": expected_identity["checksum"], "epoch": expected_identity["epoch"],
            "source_node": SOURCE_NODE, "target_node": TARGET_NODE,
            "target_host": "127.0.0.1", "target_port": local_b,
            "timeline": [record.kind for record in events],
            "fault_window": fault_spec["name"],
            "fault_proxy": {
                "node": fault_spec["node"], "address": fault_proxy_address,
                "rpc": fault_spec["rpc"], "mode": fault_spec["mode"],
                "injected_count": 1,
            },
            "jvm_grpc": dict(jvm_grpc_addresses),
            "authority_evidence": authority_evidence,
        }
    else:
        MIGRATION.validate_log_record_counts(a_events, b_events, c_events)
        MIGRATION.validate_log_record_order(a_events, b_events, c_events)
        summary = MIGRATION.validate_migration_events(events, expect)
    summary.update({
        "play_time": stats,
        "source_snapshot": source_snapshot,
        "source_final": source_final,
        "epoch_a": epochs["a"],
        "epoch_b": epochs["b"],
        "port_a": ports["a"],
        "port_b": ports["b"],
        "local_a": local_a,
        "local_b": local_b,
        "control_port": control_port,
        "authority": authority,
        "server_directory_a": server_a_directory,
        "server_directory_b": server_b_directory,
        "save_a": save_a,
        "save_b": save_b,
        "audit_mode": (f"real-player multi-machine {restart_kind} process restart; "
                       "COMMITTED retained-snapshot LOGIN then ACTIVE no-replay"
                       if restart_kind is not None else
                       "real-player multi-machine target-JVM crash recovery"
                       if target_jvm_recovery else
                       "real-player multi-machine post-ACTIVE LOGIN; play_time and no-replay evidence"
                       if no_replay_login else
                       "real-player multi-machine RPC fault-window handoff"
                       if fault_spec is not None else
                       "real-player multi-machine player-only handoff"),
    })
    forbidden_paths = (
        server_a.log, server_b.log,
        *((previous_server_b_log,) if recovery else ()), client.log,
        root / "logs" / "setup-a.log", root / "logs" / "setup-b.log",
        root / "logs" / "audit-a-online.log",
        *((root / "logs" / "audit-b-online.log",
           root / "logs" / "audit-a-second-block.log",
           root / "logs" / "audit-b-after-stop.log") if not no_replay_login else ()),
        root / "logs" / "audit-a-after-stop.log",
    )
    if fault_spec is not None:
        scan_fault_forbidden(fault_spec, forbidden_paths)
    else:
        MIGRATION.scan_migration_forbidden(forbidden_paths)
    print("forbidden migration conditions were absent from every formal log", flush=True)
    return summary


def _print_diagnostics(hosts, remote_processes, children, clients, forwards):
    print("--- multi-machine harness failed; bounded diagnostics follow ---", flush=True)
    for process in remote_processes:
        try:
            process.console.sync()
        except Exception as exception:
            print(f"{process.label}: cannot refresh log: {exception}", flush=True)
    try:
        GAMEPLAY.print_diagnostics(children, clients)
    except Exception as exception:
        print(f"cannot print local diagnostics: {exception}", flush=True)
    for host in hosts:
        if not host.root:
            continue
        candidates = [f"{host.root}/logs/coordinator.log",
                      f"{host.root}/logs/{SOURCE_NODE}-sidecar.log",
                      f"{host.root}/logs/{TARGET_NODE}-sidecar.log",
                      f"{host.root}/proc/setup-a.log", f"{host.root}/proc/setup-b.log",
                      f"{host.root}/proc/server-a.log", f"{host.root}/proc/server-b.log",
                      f"{host.root}/proc/server-b-recovery.log",
                      f"{host.root}/logs/fault-proxy-{SOURCE_NODE}.log",
                      f"{host.root}/logs/fault-proxy-{TARGET_NODE}.log",
                      *(f"{host.root}/logs/coordinator-restart-{attempt}.log"
                        for attempt in range(1, RESTART_MAX_ATTEMPTS + 1)),
                      *(f"{host.root}/logs/{TARGET_NODE}-sidecar-restart-{attempt}.log"
                        for attempt in range(1, RESTART_MAX_ATTEMPTS + 1))]
        for path in candidates:
            try:
                print(f"--- {host.label}:{path} (tail 200) ---", flush=True)
                print(tail_or_empty(host, path), flush=True)
            except Exception as exception:
                print(f"{host.label}: cannot read {path}: {exception}", flush=True)
    for forward in forwards:
        try:
            if forward.log.exists():
                print(f"--- {forward.log} (tail 40) ---", flush=True)
                print(GAMEPLAY.tail(forward.log.read_text(errors="replace"), 40),
                      flush=True)
        except Exception as exception:
            print(f"{forward.label}: cannot read log: {exception}", flush=True)


def print_summary(summary):
    encoded = encode_summary_json(summary)
    if summary["stage"] == CONTROL_SIDECARS_STAGE:
        print("PASS: real multi-machine control-sidecar preflight only", flush=True)
        print(f"  scope: {summary['scope']}; lease probe was not run", flush=True)
        print(f"  control plane: {summary['authority']} mode={summary['control_mode']} "
              f"port={summary['control_port']}", flush=True)
        for node, address in summary["sidecar_grpc"].items():
            print(f"  sidecar: {node} gRPC={address}", flush=True)
        print("  anti-fake: no world setup, Minecraft JVM, real client, lease probe, "
              "or player migration was performed", flush=True)
        for name, evidence in summary["artifacts"].items():
            print(f"  artifact: {name} sha256={evidence['sha256']} "
                  f"size={evidence['size']}", flush=True)
        print("  remote cleanup: one-time directories removed and their absence verified; "
              "recorded process groups stopped", flush=True)
        print_evidence_json(summary, encoded)
        return
    stats = summary["play_time"]
    print("PASS: real multi-machine control-process restart acceptance"
          if summary.get("restart_kind") else
          "PASS: real multi-machine RPC fault-window acceptance"
          if summary.get("fault_window") else
          "PASS: real multi-machine target-JVM crash recovery acceptance"
          if summary.get("recovery") else
          "PASS: real multi-machine player-only A->B migration acceptance", flush=True)
    print(f"  player: {summary['player']} transferId={summary['transfer_id']} "
          f"epoch={summary['epoch']}", flush=True)
    print(f"  checksum: {summary['checksum']}", flush=True)
    print(f"  timeline: {' -> '.join(summary['timeline'])}", flush=True)
    print(f"  control plane: {summary['authority']}", flush=True)
    print(f"  traffic: A=127.0.0.1:{summary['local_a']} -> {summary['port_a']} "
          f"B=127.0.0.1:{summary['local_b']} -> {summary['port_b']} "
          f"(operator SSH local forwards on the VPS; not NAT)", flush=True)
    print(f"  play_time: source_online={stats['play_time_source']} "
          f"target_online={stats['play_time_target_online']} "
          f"target_after_stop={stats['play_time_target_after_stop']} "
          f"(growth={stats['growth']})", flush=True)
    print(f"  source digest: {summary['source_snapshot']}", flush=True)
    print(f"  source final:  {summary['source_final']} "
          "(byte-identical after transfer and stop)", flush=True)
    if summary.get("fault_window") == "join-after-response-loss":
        print("  audits: source first-block audits plus target play_time continuity; "
              "post-ACTIVE LOGIN intentionally has no second-block or replay claim", flush=True)
    else:
        print("  audits: source online + source after-stop (first block), target online "
              "+ target after-stop (second block, inventory, play_time); the source audit "
              "for the second block must fail", flush=True)
    if summary.get("restart_kind"):
        evidence = summary["process_restart"]
        authority_evidence = evidence["authority_evidence"]
        print(f"  restart: {summary['restart_kind']} "
              f"PGID={evidence['original']['pgid']} -> {evidence['replacement']['pgid']} "
              f"root={evidence['disposable_root']}", flush=True)
        print(f"  restart identity: {evidence['identity']}; authority={evidence['authority']}; "
              + (f"listen={evidence['listen']}" if "listen" in evidence
                 else f"grpc={evidence['grpc']}"), flush=True)
        print(f"  authority: before={authority_evidence['before_restart']['state']} "
              f"after={authority_evidence['after_restart']['state']} "
              f"active={authority_evidence['after_active_reconnect']['state']} "
              "restore=true->true->false; owner=B", flush=True)
        print("  anti-fake: exact recorded process stop/relaunch, no RPC response-loss proxy, "
              "no B-JVM restart, source takeover, client restart, or automatic HA claim", flush=True)
        print("  recovery: operator-assisted exact TARGET_READY repeat, ordinary LOGIN, "
              "then post-JoinComplete session 3 with restore=false", flush=True)
    elif summary.get("fault_window"):
        evidence = summary["authority_evidence"]
        print(f"  fault: {summary['fault_window']} proxy={summary['fault_proxy']['address']} "
              f"node={summary['fault_proxy']['node']} injections=1", flush=True)
        print(f"  authority: failure={evidence['after_failure']['state']} "
              f"retry={evidence['after_retry']['state']} owner=B; exact identity retained", flush=True)
        print("  anti-fake: one client process, exact retry/intent, no source fallback, "
              "no unauthorized snapshot or placement replay", flush=True)
    elif summary.get("recovery"):
        print("  anti-fake: one client process, one UUID, ordinary LOGIN recovery, "
              "zero TRANSFER_CONNECT, no client restart", flush=True)
        print("  recovery: two identical TARGET_READY records, one RECOVERY_ADMITTED, "
              "post-JoinComplete session 3 with no snapshot replay", flush=True)
    else:
        print("  anti-fake: one client process, one UUID, TRANSFER intent, "
              "sealed->target-ready->committed->transfer ordering, no ordinary LOGIN, "
              "no client restart", flush=True)
        print("  recovery: reserved B-side recovery token parsed strictly; never accepted "
              "by the normal run", flush=True)
    print("  remote cleanup: one-time mktemp directories under $HOME removed after "
          "verified TERM/KILL of the recorded process groups", flush=True)
    for name, evidence in summary["artifacts"].items():
        print(f"  artifact: {name} sha256={evidence['sha256']} size={evidence['size']}",
              flush=True)
    print_evidence_json(summary, encoded)


def encode_summary_json(summary, indent=None):
    return json.dumps(summary, sort_keys=True, separators=(",", ":"),
                      indent=indent, allow_nan=False)


def print_evidence_json(summary, encoded=None):
    if encoded is None:
        encoded = encode_summary_json(summary)
    print("LOOM_EVIDENCE_JSON: " + encoded, flush=True)


def finalize_summary(summary, root):
    """Record success only after remote cleanup and local temporary removal."""
    require(not root.exists(), f"temporary test files were not removed: {root}")
    summary["status"] = "PASS"
    summary["cleanup"] = {
        "remote_roots_removed": True,
        "process_groups_stopped": True,
    }
    if summary.get("fault_window"):
        summary["cleanup"]["fault_proxy_group_stopped"] = True
    if summary.get("restart_kind"):
        evidence = summary["process_restart"]
        require(evidence["actual_process_restart"] is True
                and evidence["original"]["stopped"] is True,
                "restart evidence does not prove the original process stopped")
        summary["cleanup"]["restart_original_group_stopped"] = True
        summary["cleanup"]["restart_replacement_group_stopped"] = True
    return summary


def write_summary_json(summary, path):
    require(path.parent.is_dir(), f"summary JSON parent is not a directory: {path.parent}")
    require(not path.is_dir(), f"summary JSON path is a directory: {path}")
    encoded = encode_summary_json(summary, indent=2)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=path.parent,
                prefix="." + path.name + ".", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(encoded)
            stream.write("\n")
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def invalidate_summary_json(path):
    """Ensure a failed new run cannot leave an older PASS at the same path."""
    require(path.parent.is_dir(), f"summary JSON parent is not a directory: {path.parent}")
    require(not path.is_dir(), f"summary JSON path is a directory: {path}")
    if path.exists() or path.is_symlink():
        path.unlink()


def build_parser():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--vps-ssh-host", required=True,
                        help="SSH host of the public VPS that runs the coordinator")
    parser.add_argument("--vps-ssh-user", default="root")
    parser.add_argument("--vps-ssh-port", type=int, default=22)
    parser.add_argument("--vps-domain", required=True,
                        help="dns4 magic name of the VPS overlay node")
    parser.add_argument("--node-a-ssh-host", required=True)
    parser.add_argument("--node-b-ssh-host", required=True)
    parser.add_argument("--node-a-domain", required=True,
                        help="dns4 magic name of node A")
    parser.add_argument("--node-b-domain", required=True,
                        help="dns4 magic name of node B")
    parser.add_argument("--node-ssh-user", required=True)
    parser.add_argument("--node-ssh-port", type=int, default=22)
    parser.add_argument("--node-java", default=None,
                        help="absolute JDK 25 java path on A and B")
    parser.add_argument("--paperclip",
                        type=lambda value: Path(value).resolve(strict=True),
                        help="locally built disposable Paperclip jar")
    parser.add_argument("--vanilla-jar",
                        type=lambda value: Path(value).resolve(strict=True),
                        default=None,
                        help="optional local Mojang jar to preseed the remote cache")
    parser.add_argument("--loom",
                        type=lambda value: Path(value).resolve(strict=True),
                        default=SCRIPT_DIR.parent / "loom-control-protocol",
                        help="Loom control-plane repository with the Go commands")
    parser.add_argument("--binary-dir",
                        type=lambda value: Path(value).resolve(strict=True),
                        default=None,
                        help="reuse a directory containing all three Loom binaries; skip Go build")
    parser.add_argument("--binary-hash", action="append", default=[], metavar="NAME=SHA256",
                        help="pin every reused binary hash; repeat once for each required binary")
    parser.add_argument("--a-port", type=int, default=0)
    parser.add_argument("--b-port", type=int, default=0)
    parser.add_argument("--port-base", type=int, default=30000)
    parser.add_argument("--control-port", type=int, default=0)
    parser.add_argument("--control-mode", choices=("quic-v1", "tcp", "ssh"), default="quic-v1")
    fault_group = parser.add_mutually_exclusive_group()
    fault_group.add_argument("--fault-after-transfer-sent", action="store_true",
                             help="crash and restart only the B JVM after durable TRANSFER_SENT")
    fault_group.add_argument("--fault-window", choices=tuple(RPC_FAULT_WINDOWS), default=None,
                             help="inject one test-proxy RPC failure and exercise its exact recovery")
    fault_group.add_argument(
        "--restart-after-transfer-sent", choices=RESTART_AFTER_TRANSFER_SENT, default=None,
        help="really restart coordinator or sidecar-b before admission, preserving identity/ports")
    parser.add_argument("--stop-after-control-sidecars", action="store_true",
                        help="stop after coordinator/relay/sidecar startup; never set up a world "
                             "or start Minecraft or the real client")
    parser.add_argument("--summary-json",
                        type=lambda value: Path(value).resolve(), default=None,
                        help="write final evidence here; any older file is invalidated before the run")
    parser.add_argument("--heap", default="2g")
    return parser


def validate_args(args, parser):
    validate_ssh_host(args.vps_ssh_host, "VPS SSH host")
    validate_ssh_user(args.vps_ssh_user, "VPS SSH user")
    validate_port(args.vps_ssh_port, "VPS SSH port")
    validate_dns_name(args.vps_domain, "VPS dns4 domain")
    validate_ssh_host(args.node_a_ssh_host, "node A SSH host")
    validate_ssh_host(args.node_b_ssh_host, "node B SSH host")
    validate_dns_name(args.node_a_domain, "node A dns4 domain")
    validate_dns_name(args.node_b_domain, "node B dns4 domain")
    validate_ssh_user(args.node_ssh_user, "node SSH user")
    validate_port(args.node_ssh_port, "node SSH port")
    control_only = args.stop_after_control_sidecars
    fault_spec = fault_window_spec(getattr(args, "fault_window", None))
    restart_kind = control_restart_kind(args)
    require(not (args.fault_after_transfer_sent and fault_spec is not None),
            "--fault-window cannot be combined with --fault-after-transfer-sent")
    require(not (control_only and args.fault_after_transfer_sent),
            "--stop-after-control-sidecars cannot be combined with --fault-after-transfer-sent")
    require(not (control_only and fault_spec is not None),
            "--stop-after-control-sidecars cannot be combined with --fault-window")
    require(not (restart_kind is not None and args.fault_after_transfer_sent),
            "--restart-after-transfer-sent cannot be combined with --fault-after-transfer-sent")
    require(not (restart_kind is not None and fault_spec is not None),
            "--restart-after-transfer-sent cannot be combined with --fault-window")
    require(not (control_only and restart_kind is not None),
            "--stop-after-control-sidecars cannot be combined with --restart-after-transfer-sent")
    if fault_spec is not None or restart_kind is not None:
        require((args.loom / "java" / "region-client" / "pom.xml").is_file(),
                f"fault-window/restart requires the region-client Maven module under {args.loom}")
        try:
            GAMEPLAY.maven_prefix()
        except RuntimeError as exception:
            parser.error(str(exception))
    if args.node_java is not None:
        validate_absolute_remote_path(args.node_java, "remote node java")
    elif not control_only:
        parser.error("--node-java is required unless --stop-after-control-sidecars is used")
    if args.paperclip is not None:
        require(args.paperclip.is_file(), f"paperclip jar is not a file: {args.paperclip}")
    elif not control_only:
        parser.error("--paperclip is required unless --stop-after-control-sidecars is used")
    if args.vanilla_jar is not None:
        require(not control_only,
                "--vanilla-jar is unused with --stop-after-control-sidecars")
        require(args.vanilla_jar.is_file(),
                f"vanilla jar is not a file: {args.vanilla_jar}")
    parse_binary_hashes(args.binary_hash)
    require(not args.binary_hash or args.binary_dir is not None,
            "--binary-hash requires --binary-dir")
    if args.binary_dir is not None:
        require(args.binary_dir.is_dir(), f"binary directory is missing: {args.binary_dir}")
    else:
        require((args.loom / "cmd" / "loom-coordinator").is_dir(),
                f"Loom control-plane repository is missing: {args.loom}")
    validate_port(args.a_port, "node A Minecraft port", allow_zero=True)
    validate_port(args.b_port, "node B Minecraft port", allow_zero=True)
    validate_port(args.port_base, "port discovery base")
    validate_port(args.control_port, "coordinator control port", allow_zero=True)
    require(re.fullmatch(r"[A-Za-z0-9]+", str(args.heap)) is not None,
            f"invalid heap value: {args.heap!r}")
    require(len({args.vps_ssh_host, args.node_a_ssh_host, args.node_b_ssh_host}) == 3,
            "the VPS, node A, and node B SSH hosts must be distinct")
    required_tools = ["ssh"] if args.binary_dir is not None else ["ssh", "go"]
    for tool in required_tools:
        if shutil.which(tool) is None:
            parser.error(f"{tool} is required on this host")


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.summary_json is not None:
        invalidate_summary_json(args.summary_json)
    validate_args(args, parser)
    with tempfile.TemporaryDirectory(prefix="loom-multimachine-") as directory:
        root = Path(directory)
        summary = run(args, root)
    finalize_summary(summary, root)
    if args.summary_json is not None:
        write_summary_json(summary, args.summary_json)
        print(f"summary JSON: {args.summary_json}", flush=True)
    print_summary(summary)


if __name__ == "__main__":
    main()
