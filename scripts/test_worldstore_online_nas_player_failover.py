#!/usr/bin/env python3
'''Four-node EasyTier-SSH-managed NAS real-client player-data failover acceptance.

The script runs on the workstation and drives node-a..node-d over SSH (EasyTier
10.126.126.x is only the SSH management network; no Loom authority/relay/libp2p
address is derived from it).  Coordinator and sidecars communicate through a
public Loom static relay (/p2p-circuit); the VPS relay is started/stopped
externally by the captain against the fixed peer IDs recorded in summary.
This update covers JVM PR #42 / Loom PR #49-#51 fencing and relay without
touching the real NAS or VPS; local verification is py_compile, --help and
log-mode parser/assertion tests against archived local evidence.  For strict
watchdog reruns, --paper-io-threads writes chunk-system.io-threads and
worker-threads to config/paper-global.yml on every server, and
--node-b-local-authority optionally points only the node-b (same-host) sidecar
at the coordinator loopback direct address while node-a/node-c/node-d sidecars
stay on the relay circuit and node-b still registers with the relay.

Multi-player extension (t21): --player-count N defaults to 3 (1 keeps the
legacy single-player path; max 4 = server max-players).  Each player has a
unique offline name/UUID, spawn block, saved position and two gold-block
targets (A on node-a, B on node-b).  node-b failover reconnects the same UUIDs
in parallel and checks per-player TAKEOVER/TAKEOVER_START/RESTORED, restored
position, the three data/stats/advancements SHA-256 files and PUBLISHED v2.
--soak-seconds optionally holds all reconnected clients online on node-b after
restore verification and before final disconnect/republish while checking
client/node-b liveness and fencing events (minimal soak path; no extra
reconnect cycles or node-b fault/partition injection).

CommitBatch A/B support (t27): --batch-commit-enabled (default off), --batch-max-entries
(default 32, 1..64) and --batch-max-delay-millis (default 2, 0..100) write the
three loom.world-store-batch-* fields into every server's shreddedpaper.yml;
summary.batch_commit records the requested/written config plus actual startup
logs (READY / batch io-thread warning / io-thread advice) and per-node
LOOM_WORLDSTORE_ONLINE_BATCH_COMMITTED activity (events, entries histogram,
total bytes, region/epoch breakdown) for off/on, io-threads 1/4/8 and optional
node-b-local-authority comparisons.  --node-cd-workload-timeout controls the
node-c/node-d workload save/commit wait (default 240s) and summary records
per-node workload/commit plus stop timings; --skip-node-cd-workload default
behavior is unchanged (workload runs unless the flag is passed).

Long-soak chunk-commit wait (t53): after node-b clients are PLACED, the script
records the node-b log offset and later waits for the target CHUNK_DATA commit
from that offset, not only from the post-disconnect save-all mark.  A long
soak can trigger an autosave that commits the target chunk (and publishes a
newer player-data version) before disconnect/save-all; because the chunk is
unchanged afterwards, save-all legitimately emits no new CHUNK_DATA commit for
it.  The wait accepts such a post-placement commit and records its sequence,
whether it occurred before or after the post-disconnect save-all mark, plus
all node-b PUBLISHED versions after restore (including autosave versions
observed during soak).  Every player's targetB coordinate is checked to map to
the expected chunk before the wait; commits before the placement mark are not
accepted.  Summary records player_chunk_check, node_b_player_chunk_commit and
node_b_player_chunk_commit_offset_basis.

Fault injection (t44, all opt-in; default happy path unchanged):
  * --fault-rpo-online-kill: after the baseline node-a PUBLISHED snapshot,
    reconnect players to node-a, keep them online without save-all and let
    them place an extra unsaved block, then SIGKILL node-a; node-b must restore
    exactly the last PUBLISHED version/sessionEpoch=2 and the normal reconnect
    + PUBLISHED v2 flow continues.  summary.fault_injection.rpo_online_kill
    records the last-published baseline, restored version, unsaved targets,
    client disruption and explicit rpo_zero_claimed=false; this never claims
    RPO=0.  Restored file validation in this mode uses the RESTORED authority
    snapshot identity (version/source/size/checksum vs last PUBLISHED), exact
    three-file structure and local marker authority fields; node-a baseline
    hashes are informational and kill-time node-a live files are never
    compared.  Normal non-RPO mode keeps byte-for-byte file equality unless
    the product logs LOOM_PLAYER_DATA_WORLD_REMAP (PR #54), in which case
    authority snapshot identity + three-file/marker validation is used and the
    remap is recorded in summary file_validation/world_remap.
  * --fault-bad-snapshot [--fault-bad-snapshot-kind marker|data|stats|both]
    [--fault-bad-snapshot-player N]: after normal node-b PUBLISHED v2, tamper
    the selected player's local marker/snapshot artifact on node-b (backed up
    first), attempt a fresh login, and require fail-closed rejection with
    MARKER_MISMATCH/INVALID + LOCAL_AHEAD_OR_CORRUPT/RESTORE_FAILED/other
    fail-closed markers, no RESTORED/PUBLISHED, preserved local artifacts and
    unchanged coordinator sessions.db; original files are restored from the
    backup.  Requires a ShreddedPaper build with restore-safety markers
    (PR #51/8d6670c or newer).  Remote coordinator bbolt snapshot corruption
    needs offline operator steps documented in the fault-injection report
    because sessions.db is locked by the running coordinator.
  * --fault-duplicate-login [--fault-duplicate-login-player N]: after normal
    acceptance, while a fresh real client for the selected UUID is online on
    active node-b, launch a second real client with the same UUID/name; require
    exactly one admitted (vanilla duplicate-login kick or second rejection),
    SESSION_OWNED-only same-owner session reuse (no TAKEOVER/CLAIMED/
    SESSION_ACQUIRED), monotonic PUBLISHED versions, no cross-save/forbidden
    fencing events and clean client cleanup.  Cross-node node-a+node-b
    simultaneous login is prevented by Region placement/lease; item
    duplication is not directly measurable with the headless creative client.

Flow (node-a and node-b own Region 100,100; node-c owns 112,100 and node-d
owns 124,100, all three dimensions; Loom PR #49/#50 a4c2954f + ShreddedPaper
PR #42 JVM fencing):
  1. deploy or verify the M3 ShreddedPaper jar (JVM fencing) and Loom PR #51
     binaries on all nodes; reject a local Loom checkout without Claim/Takeover,
     playerDataFormatVersion=2 or --relay/--hole-punch/--wait-for-relay/
     --authority-timeout/relay_address/authority_timeout_ms; with
     --identity-dir the fixed relay/coordinator/node-a..d
     keys are uploaded (peer IDs are derived with loom-transport id), otherwise
     fresh identities are generated and the summary warns that the VPS relay
     ACL must include relay_acl_peers; coordinator metadata assigns 100,100 to
     node-a (initial, active), 112,100 to node-c and 124,100 to node-d, and
     the script verifies that metadata through `loom-coordinator status` first;
     config/paper-global.yml is written for every server with
     chunk-system.io-threads/worker-threads = --paper-io-threads (default 4);
  2. the legacy player-session store directory is removed and verified absent
     on node-b before startup (clean sessions.db, no format 1 player_data);
     node-b starts the coordinator with --player-session-store,
     --coordinator-metadata, --relay <relay> --hole-punch --wait-for-relay 30s
     while keeping local --listen, and parses/validates relay_address as
     <relay>/p2p-circuit/p2p/<coordinator-peer>; four sidecars use that circuit
     as --authority (unless --node-b-local-authority, which points only the
     node-b same-host sidecar at coordinator /ip4/127.0.0.1/udp/<listen-port>/
     quic-v1/p2p/<coordinator-peer> while keeping node-b --relay/--hole-punch
     relay registration; node-a/node-c/node-d stay on the relay circuit), run
     with --player-sessions --relay --hole-punch --wait-for-relay 30s
     --authority-timeout 30s (>= JVM rpc-timeout-millis 15000), and
     node-a/node-c/node-d start online WorldStore servers; node-b stays standby;
  3. --player-count real LoomRealPlayerClient JVMs (default 3; player 0 keeps
     12806,101,12806; additional players use 5-block-offset zones in the same
     forceloaded chunk/platform) join node-a through one SSH loopback tunnel;
     each new player's world spawn is set before its login, then PLACED
     and DISCONNECTED are awaited in parallel; node-a logs per-player
     LOOM_PLAYER_DATA_SESSION_ACQUIRED epoch=1 node=node-a and
     LOOM_PLAYER_DATA_PUBLISHED version=1 source=node-a owner=node-a
     sessionEpoch=1 region=minecraft:overworld,100,100 with distinct
     checksums/sizes and three player files each;
  4. node-a is killed with SIGKILL; the loom-failover supervisor on node-b
     detects the failed SSH health check, moves the 3x3x3 placement footprint
     to node-b (verified active through status) and starts node-b, which
     ForceHandoffs the leases and becomes READY;
  5. the same offline names/UUIDs reconnect to node-b in parallel; for each
     player node-b logs LOOM_PLAYER_DATA_TAKEOVER_START ... previousOwner=node-a
     previousEpoch=1, LOOM_PLAYER_DATA_TAKEOVER owner=node-b epoch=2,
     LOOM_PLAYER_DATA_RESTORED version=1 source=node-a ... sessionEpoch=2; each
     client verifies its own restored position and its three .dat/stats/
     advancements files match that player's node-a files byte-for-byte;
  6. after optional --soak-seconds hold and parallel disconnect, node-b
     publishes version=2 source=node-b owner=node-b sessionEpoch=2
     region=minecraft:overworld,100,100 for every player; the script asserts no
     LOOM_PLAYER_DATA_FENCED/LOGIN_FENCED/TAKEOVER_FAILED/CLAIM_FAILED/
     CAPTURE_FAILED/PUBLISH_FAILED events, console checks prove the platform
     stone and each player's two player-placed gold blocks survive, and
     node-c/node-d still answer console commands while keeping placement.

Known boundaries (agreed with t1 world-meta and t4 verifier):
  * only player data is replicated: world/players/.../<uuid>.dat plus stats
    and advancements JSON.  level.dat, world UUID/seed, SavedData and server
    configs are not copied; node-b keeps its own level.dat and world spawn and
    the player NBT position is what restores the login position;
  * the headless LoomRealPlayerClient supports loopback TCP only, so the
    script forwards 127.0.0.1:<local-port> to each node loopback server port
    over SSH -L; it is a real separate-JVM Minecraft protocol client, not the
    official Mojang launcher client;
  * player-data login/publication is fenced by the authority's per-player
    session owner/epoch, expected-version CAS and Region placement/lease
    authorization (Loom PR #50 / ShreddedPaper PR #42).  The happy path expects
    the new-player SESSION_ACQUIRED branch (epoch=1); the CLAIMED branch is
    only for an existing player_data record without a session and is reported
    as a clean-sessions.db violation by this acceptance, while explicit
    FENCED/LOGIN_FENCED/TAKEOVER_FAILED/CLAIM_FAILED/PUBLISH_FAILED logs fail
    the test.  Legacy format 1 player_data is rejected by Loom, so the script
    removes the old player-session store before startup.  RPO is still the last
    successfully PUBLISHED snapshot; the script waits for it before kill;
  * node-b uses a fresh level.dat and its own world spawn; the restored NBT
    position is asserted instead of world spawn metadata;
  * this Region journal has only a few chunks; RTO is not a large-journal
    performance baseline.  Watchdog lines are collected after graceful stop as
    well as during startup, play and failover, and become fatal with
    --fail-on-watchdog; per-node graceful stop seconds are recorded in summary;
  * the single public Loom static relay is an external single point managed by
    the captain (the script does not start/stop the VPS relay); NAT DCUtR hole
    punching is requested but its success is not proven by this acceptance
    (fallback is the relay circuit); SSH management/EasyTier hosts remain in
    `nodes`, while the client game-port tunnel continues to use
    --tunnel-relay-host/--tunnel-relay-key on the VPS;
  * --node-b-local-authority is a same-host optimization only (coordinator and
    node-b sidecar share node-b): only that sidecar uses the loopback direct
    authority; node-a/c/d remain on the relay circuit and node-b still
    registers with the relay.  It is independent of relay fallback validation
    and defaults off; summary records node_b_authority_mode=loopback-direct|relay
    and still asserts no_easytier_loom_addresses=true.  --paper-io-threads
    writes a partial paper-global.yml (chunk-system only) that was locally
    validated against ShreddedPaper 26.3 / Paper _version 31: Paper fills the
    missing defaults, rewrites the file and logs "Paper is using N worker
    threads, N I/O threads"; each server's READY path asserts that log line
    matches --paper-io-threads;
  * CommitBatch A/B options write the three loom.world-store-batch-* fields to
    every server's shreddedpaper.yml (defaults false/32/2; product validates
    entries 1..64 and delay 0..100 even when disabled).  Batching only has
    effect with --paper-io-threads >= 2 (4+ recommended); the startup log
    records the batch io-thread warning when enabled with 1 thread.
    ShreddedPaper PR #46 logs LOOM_WORLDSTORE_ONLINE_BATCH_COMMITTED (plus
    per-chunk COMMITTED); summary.batch_commit records requested/written
    config, actual startup lines and parsed per-node activity for separate
    off/on runs (the script does not orchestrate the A/B matrix itself).
    --node-cd-workload-timeout sets the node-c/node-d workload save/commit
    wait (default 240s); summary records per-node workload/save/commit/stop
    timings in node_cd_workload and node_cd_stop;
  * multi-player mode (--player-count 1..4, default 3; 1 = legacy single
    player) is bounded by server max-players=4 and places each player's zone
    at a 5-block offset inside the same forceloaded 16x16 platform/chunk.
    Because LoomRealPlayerClient requires the initial teleport to equal its
    configured spawn, node-a changes setworldspawn (with a say confirmation)
    before each new player's login; READY is awaited sequentially while
    earlier clients stay online, then PLACED and DISCONNECTED are awaited in
    parallel.  node-b reconnects all UUIDs concurrently with parallel READY/
    PLACED/DISCONNECTED.  Per-player checks require unique offline name/UUID,
    distinct target-A/target-B/saved positions, distinct published checksums,
    per-player TAKEOVER/RESTORED/PUBLISHED v2 and exact data/stats/
    advancements three-file SHA-256 sets; --soak-seconds is a minimal
    post-restore hold on node-b (no extra reconnect cycles or node-b fault/
    partition injection yet).  Up to 4 real client JVMs plus 4 Paper servers
    run concurrently, so workstation memory/Gradle resources can bound a
    4-player run; use --player-count 1/2 first if resources are tight.

Usage:
  python3 -B scripts/test_worldstore_online_nas_player_failover.py
      --paperclip shreddedpaper-server/build/libs/shreddedpaper-*.jar
      --loom /path/to/loom
      --relay-multiaddr /ip4/<VPS_PUBLIC_IP>/udp/44001/quic-v1/p2p/<relay-peer-id>
      --identity-dir /path/to/fixed-identities
      --ssh-askpass /tmp/nas-askpass.sh
      [--tunnel-relay-host <VPS_HOST> --tunnel-relay-key <key>]  # VPS game-port tunnel
      [--vanilla-jar /path/to/mojang_26.3.jar]
      [--evidence-dir logs/m2-nas-player-failover-evidence-YYYYMMDD-HHMMSS]
      [--player-count 3] [--soak-seconds 0]
      [--paper-io-threads 4] [--node-b-local-authority]
      [--batch-commit-enabled] [--batch-max-entries 32] [--batch-max-delay-millis 2]
      [--node-cd-workload-timeout 240]
      [--fault-rpo-online-kill] [--fault-bad-snapshot]
      [--fault-bad-snapshot-kind data --fault-bad-snapshot-player 0]
      [--fault-duplicate-login --fault-duplicate-login-player 0]
      [--fault-login-timeout 180]
      [--fail-on-watchdog] [--skip-deploy] [--check-stale-node-a]

Prerequisites: Go (to build Loom PR #49-#51 and loom-transport; or pass
--loom-transport-bin), an SSH login that reaches node-a..node-d, Java 25 at the
remote paths below, sha256sum/find/pkill/pgrep/timeout on the nodes, an existing
node-b -> node-a SSH key at <remote-root>/keys/node-b-supervisor, a pre-started
public VPS Loom static relay (/ip4/... or /dns4/.../udp/<port>/quic-v1/p2p/
<relay-peer-id>) whose --allow-peer ACL includes relay_acl_peers, and ideally
--identity-dir containing the fixed relay.key/coordinator.key/node-a..node-d.key
used to start that relay (otherwise random identities are generated and the
summary warns about the ACL).  --paperclip must be a ShreddedPaper PR #42 JVM
fencing build; --loom must be a Loom checkout at PR #49/#51 (fencing + static
relay support) and is checked for playerDataFormatVersion=2, Claim/Takeover/
QueryPlayerData and --relay/--hole-punch/--wait-for-relay/relay_address.
The sidecar also requires --authority-timeout (configured 30s) and reports
authority_timeout_ms >= 15000 so the proxy timeout cannot undercut the JVM
rpc-timeout-millis (t30 node-d 5s-vs-15s DEADLINE root cause).
--skip-deploy requires pre-deployed M3 fencing+relay binaries at --remote-bin
and the PR #42 paperclip jar at <remote-root>/common/paperclip.jar.  For strict
watchdog reruns pair --paper-io-threads (default 4) with a ShreddedPaper build
containing PR #44 (remove per-write AuthorizeWrite) and --fail-on-watchdog;
--node-b-local-authority is optional and isolates the same-host node-b path
without disabling relay fallback coverage for node-a/node-c/node-d.  Multi-
player runs need enough workstation memory/Gradle capacity for --player-count
client JVMs (default 3, max 4); --player-count 1 preserves the legacy single-
player acceptance, and --soak-seconds 0 leaves the optional soak hold off.
Fault-injection runs keep the existing 2/3/4-player/soak/A-B behavior when
flags are absent; --fault-bad-snapshot requires a ShreddedPaper build with
restore-safety markers/fallback-off semantics (PR #51/8d6670c or newer), and
its automatic test targets local marker/snapshot artifacts on active node-b
(remote bbolt corruption is documented as offline operator steps in
report). --fault-rpo-online-kill explicitly records a non-zero RPO window;
--fault-duplicate-login tests same-UUID duplicate admission on active node-b.
CommitBatch A/B runs need a ShreddedPaper jar containing PR #46 (m3/commit-batch
d45af63 or newer) when --batch-commit-enabled is used; old jars ignore the
three fields and produce no BATCH_COMMITTED logs (summary.batch_commit.warning
will flag the mismatch).  Batch collection only has effect with
--paper-io-threads >= 2 (4+ recommended); with 1 the startup log records the
batch io-thread warning and batches are expected to contain ~1 entry.  Run
off/on variants as separate invocations in separate evidence directories and
compare summary.json batch/timing fields.
'''

import argparse
import concurrent.futures
import hashlib
import importlib.util
import json
import os
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid as uuidlib
from pathlib import Path


def load_module(filename, name):
    path = Path(__file__).resolve().with_name(filename)
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f'cannot load helper module from {path}')
    module = importlib.util.module_from_spec(spec)
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


GAMEPLAY = load_module('test_real_player_gameplay.py', '_loom_nas_player_gameplay')

NODE_NAMES = ('node-a', 'node-b', 'node-c', 'node-d')
DEFAULT_HOSTS = {
    'node-a': '10.126.126.9',
    'node-b': '10.126.126.17',
    'node-c': '10.126.126.8',
    'node-d': '10.126.126.6',
}
DEFAULT_JAVA = {
    'node-a': '/var/services/homes/jimo/loom-jdk25-m4-20261214/bin/java',
    'node-b': '/var/services/homes/jimo/loom-jdk25-m4-20261214/bin/java',
    'node-c': '/var/services/homes/jimo/loom-jdk25/bin/java',
    'node-d': '/var/services/homes/jimo/loom-jdk25/bin/java',
}
WORLDS = ('minecraft:overworld', 'minecraft:the_nether', 'minecraft:the_end')
MAIN_CENTER = (100, 100)
NODE_C_CENTER = (112, 100)
NODE_D_CENTER = (124, 100)
MAX_PLAYERS = 4
PLAYER_NAME = 'LoomOnlinePlayer'
PLAYER_SPAWN_A = (12804.5, 101.0, 12804.5)
PLAYER_TARGET_A = (12806, 101, 12806)
PLAYER_SAVED_POSITION = (12805.5, 101.0, 12805.5)
PLAYER_TARGET_B = (12805, 101, 12806)
PLATFORM_BLOCK = (12804, 100, 12804)
MULTI_ZONE_OFFSETS = ((0, 0), (5, 0), (0, 5), (5, 5))
MULTI_PLATFORM_MIN = 12800
MULTI_PLATFORM_MAX = 12815
RPO_NOTE = 'RPO is the last successfully PUBLISHED snapshot before the node-a kill; login/publication is fenced by session owner/epoch, expected-version CAS and Region placement/lease (Loom PR #50 / ShreddedPaper PR #42)'
NODE_C_BLOCK = (14336, 100, 12800)
NODE_D_BLOCK = (15872, 100, 12800)

READY_RE = re.compile(r'LOOM_WORLDSTORE_ONLINE_READY\b[^\n]*')
FORCE_HANDOFF_RE = re.compile(r'LOOM_WORLDSTORE_ONLINE_FORCE_HANDOFF\b[^\n]*')
PLAYER_REGION = 'minecraft:overworld,100,100'
SESSION_ACQUIRED_MARKER = 'LOOM_PLAYER_DATA_SESSION_ACQUIRED '
SESSION_OWNED_MARKER = 'LOOM_PLAYER_DATA_SESSION_OWNED '
CLAIM_START_MARKER = 'LOOM_PLAYER_DATA_CLAIM_START '
CLAIMED_MARKER = 'LOOM_PLAYER_DATA_CLAIMED '
TAKEOVER_START_MARKER = 'LOOM_PLAYER_DATA_TAKEOVER_START '
TAKEOVER_MARKER = 'LOOM_PLAYER_DATA_TAKEOVER '
RESTORED_MARKER = 'LOOM_PLAYER_DATA_RESTORED '
PUBLISHED_MARKER = 'LOOM_PLAYER_DATA_PUBLISHED '
RESTORE_SKIPPED_MARKER = 'LOOM_PLAYER_DATA_RESTORE_SKIPPED '
WORLD_REMAP_MARKER = 'LOOM_PLAYER_DATA_WORLD_REMAP '
BATCH_COMMITTED_MARKER = 'LOOM_WORLDSTORE_ONLINE_BATCH_COMMITTED '
COMMITTED_MARKER = 'LOOM_WORLDSTORE_ONLINE_COMMITTED '
PLAYER_TARGET_CHUNK = (800, 800)
FAULT_BAD_SNAPSHOT_INVALID_MARKERS = (
    'LOOM_PLAYER_DATA_MARKER_MISMATCH ',
    'LOOM_PLAYER_DATA_MARKER_INVALID ',
)
FAULT_BAD_SNAPSHOT_FAILCLOSED_MARKERS = (
    'LOOM_PLAYER_DATA_LOCAL_AHEAD_OR_CORRUPT ',
    'LOOM_PLAYER_DATA_LOCAL_CONFLICT ',
    'LOOM_PLAYER_DATA_LOCAL_PENDING_CONFLICT ',
    'LOOM_PLAYER_DATA_RESTORE_FAILED ',
    'LOOM_PLAYER_DATA_LOGIN_FENCED ',
    'LOOM_PLAYER_DATA_REMOTE_CORRUPT_LOCAL_CONFLICT ',
)
FAULT_DUPLICATE_ALWAYS_FORBIDDEN_MARKERS = (
    'LOOM_PLAYER_DATA_FENCED ',
    'LOOM_PLAYER_DATA_TAKEOVER_FAILED ',
    'LOOM_PLAYER_DATA_CLAIM_FAILED ',
    'LOOM_PLAYER_DATA_PUBLISH_FAILED ',
    'LOOM_PLAYER_DATA_CAPTURE_FAILED ',
    'LOOM_PLAYER_DATA_RESTORE_ROLLBACK_FAILED ',
)
FORBIDDEN_PLAYER_MARKERS = (
    'LOOM_PLAYER_DATA_FENCED ',
    'LOOM_PLAYER_DATA_LOGIN_FENCED ',
    'LOOM_PLAYER_DATA_TAKEOVER_FAILED ',
    'LOOM_PLAYER_DATA_CLAIM_FAILED ',
    'LOOM_PLAYER_DATA_PUBLISH_FAILED ',
    'LOOM_PLAYER_DATA_CAPTURE_FAILED ',
    'LOOM_PLAYER_DATA_RESTORE_ROLLBACK_FAILED ',
)
CLIENT_READY_RE = re.compile(r'LOOM_REAL_PLAYER READY name=(\S+) uuid=([0-9a-fA-F-]{32,36})')
CLIENT_PLACED_RE = re.compile(r'LOOM_REAL_PLAYER PLACED name=(\S+) x=(-?\d+) y=(-?\d+) z=(-?\d+)')


def parse_fields(line):
    return dict(item.split('=', 1) for item in line.split() if '=' in item)


def int_field(fields, name):
    try:
        return int(fields.get(name, ''))
    except (TypeError, ValueError):
        return -1


def event_fields(line, marker):
    if marker not in line:
        return None
    return parse_fields(line.split(marker, 1)[1])


def player_matches(fields, player):
    return fields.get('player', '').lower() == player.lower()


def parse_marker_events(text, marker, player):
    events = []
    for line in text.splitlines():
        fields = event_fields(line, marker)
        if fields is None or not player_matches(fields, player):
            continue
        events.append({'line': line, 'fields': fields})
    return events


def parse_published(text, player):
    events = []
    for item in parse_marker_events(text, PUBLISHED_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'], 'version': int_field(fields, 'version'),
                       'source': fields.get('source', ''), 'size': int_field(fields, 'size'),
                       'owner': fields.get('owner', ''), 'sessionEpoch': int_field(fields, 'sessionEpoch'),
                       'checksum': fields.get('checksum', ''), 'retry': fields.get('retry', ''),
                       'region': fields.get('region', '')})
    return events


def parse_restored(text, player):
    events = []
    for item in parse_marker_events(text, RESTORED_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'], 'version': int_field(fields, 'version'),
                       'source': fields.get('source', ''), 'size': int_field(fields, 'size'),
                       'checksum': fields.get('checksum', ''), 'sessionEpoch': int_field(fields, 'sessionEpoch')})
    return events


def parse_restore_skipped(text, player):
    events = []
    for item in parse_marker_events(text, RESTORE_SKIPPED_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'], 'reason': fields.get('reason', ''),
                       'sessionEpoch': int_field(fields, 'sessionEpoch'),
                       'appliedVersion': int_field(fields, 'appliedVersion'),
                       'remoteVersion': int_field(fields, 'remoteVersion')})
    return events


def parse_session_acquired(text, player):
    events = []
    for item in parse_marker_events(text, SESSION_ACQUIRED_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'], 'epoch': int_field(fields, 'epoch'), 'node': fields.get('node', '')})
    return events


def parse_session_owned(text, player):
    events = []
    for item in parse_marker_events(text, SESSION_OWNED_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'], 'epoch': int_field(fields, 'epoch'), 'node': fields.get('node', '')})
    return events


def parse_claim_start(text, player):
    events = []
    for item in parse_marker_events(text, CLAIM_START_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'], 'version': int_field(fields, 'version'), 'region': fields.get('region', '')})
    return events


def parse_claimed(text, player):
    events = []
    for item in parse_marker_events(text, CLAIMED_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'], 'owner': fields.get('owner', ''), 'epoch': int_field(fields, 'epoch'),
                       'region': fields.get('region', '')})
    return events


def parse_takeover_start(text, player):
    events = []
    for item in parse_marker_events(text, TAKEOVER_START_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'], 'previousOwner': fields.get('previousOwner', ''),
                       'previousEpoch': int_field(fields, 'previousEpoch'), 'region': fields.get('region', '')})
    return events


def parse_takeover(text, player):
    events = []
    for item in parse_marker_events(text, TAKEOVER_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'], 'owner': fields.get('owner', ''), 'epoch': int_field(fields, 'epoch'),
                       'region': fields.get('region', '')})
    return events


def parse_player_failures(text, player):
    events = []
    for line in text.splitlines():
        match = re.search(r'player=([0-9a-fA-F-]{32,36})', line)
        if not match or match.group(1).lower() != player.lower():
            continue
        if any(marker in line for marker in FORBIDDEN_PLAYER_MARKERS):
            events.append(line)
    return events


def offline_player_uuid(name):
    digest = hashlib.md5(('OfflinePlayer:' + name).encode('utf-8')).digest()
    return str(uuidlib.UUID(bytes=digest, version=3))


def build_player_specs(player_count):
    if not (1 <= player_count <= MAX_PLAYERS):
        raise RuntimeError('--player-count must be between 1 and ' + str(MAX_PLAYERS) + ' (server max-players=' + str(MAX_PLAYERS) + '), got ' + str(player_count))
    specs = []
    for index in range(player_count):
        name = PLAYER_NAME if player_count == 1 else 'LoomOnlineP' + str(index + 1)
        if index == 0:
            spawn = PLAYER_SPAWN_A
            target_a = PLAYER_TARGET_A
            target_b = PLAYER_TARGET_B
            saved_position = PLAYER_SAVED_POSITION
        else:
            offset_x, offset_z = MULTI_ZONE_OFFSETS[index]
            base_x = 12804 + offset_x
            base_z = 12804 + offset_z
            spawn = (base_x + 0.5, 101.0, base_z + 0.5)
            target_a = (base_x + 2, 101, base_z + 2)
            target_b = (base_x + 1, 101, base_z + 2)
            saved_position = (target_a[0] - 0.5, 101.0, target_a[2] - 0.5)
        spawn_block = (int(spawn[0] - 0.5), int(spawn[1]), int(spawn[2] - 0.5))
        rpo_target = (12813 + (index % 2), 101, 12813 + (index // 2))
        for coord in (spawn_block[0], spawn_block[2], target_a[0], target_a[2], target_b[0], target_b[2], rpo_target[0], rpo_target[2]):
            if not (MULTI_PLATFORM_MIN <= coord <= MULTI_PLATFORM_MAX):
                raise RuntimeError('player spec coordinates fall outside the prepared platform for ' + name + ': ' + str(coord))
        specs.append({'index': index, 'name': name, 'uuid': offline_player_uuid(name),
                      'spawn_block': spawn_block, 'spawn': spawn, 'target_a': target_a, 'target_b': target_b,
                      'rpo_target': rpo_target,
                      'saved_position': saved_position, 'support_block': (spawn_block[0], 100, spawn_block[2])})
    if len({spec['name'] for spec in specs}) != len(specs) or len({spec['uuid'] for spec in specs}) != len(specs):
        raise RuntimeError('player names and offline UUIDs must be unique')
    seen = {}
    for spec in specs:
        for key in ('spawn_block', 'spawn', 'target_a', 'target_b', 'rpo_target', 'saved_position', 'support_block'):
            value = spec[key]
            if value in seen:
                raise RuntimeError(f'player coordinates collide at {value}: {seen[value]} vs {spec["name"]}:{key}')
            seen[value] = spec['name'] + ':' + key
    return specs


def prepare_players(args, ctx):
    specs = build_player_specs(args.player_count)
    ctx.player_specs = specs
    ctx.players = []
    for spec in specs:
        ctx.players.append({
            'index': spec['index'], 'name': spec['name'], 'uuid': spec['uuid'],
            'spawn': list(spec['spawn']), 'spawn_block': list(spec['spawn_block']),
            'target_a': list(spec['target_a']), 'target_b': list(spec['target_b']),
            'rpo_target': list(spec['rpo_target']),
            'saved_position': list(spec['saved_position']), 'support_block': list(spec['support_block']),
            'client_a': None, 'client_b': None, 'session_ownership': None,
            'node_a_publish': None, 'node_a_restore_skipped_reasons': [], 'node_a_files': None,
            'takeover_start': None, 'takeover': None, 'restored': None,
            'node_b_files': None, 'files_match': None, 'republished': None,
            'blocks_verified': [], 'world_spawn_set': None,
        })
    ctx.summary['player_count'] = args.player_count
    ctx.summary['max_players'] = MAX_PLAYERS
    ctx.summary['player_plan'] = [
        {key: (list(spec[key]) if isinstance(spec[key], tuple) else spec[key])
         for key in ('index', 'name', 'uuid', 'spawn_block', 'spawn', 'target_a', 'target_b', 'rpo_target', 'saved_position', 'support_block')}
        for spec in specs
    ]
    ctx.summary['players'] = ctx.players
    if args.player_count == 1:
        ctx.player_uuid = specs[0]['uuid']
    return specs


def player_tag(player):
    return player['name'] + ' (' + player['uuid'] + ')'


def validate_player_files(files, player, label):
    expected = {
        'world/players/data/' + player + '.dat',
        'world/players/stats/' + player + '.json',
        'world/players/advancements/' + player + '.json',
    }
    if set(files) != expected:
        raise RuntimeError(f'{label} player files for {player} are not exactly the three expected files (data/stats/advancements): ' + str(sorted(files)))
    if not all(re.fullmatch(r'[0-9a-f]{64}', digest) for digest in files.values()):
        raise RuntimeError(f'{label} player files for {player} contain a non-SHA-256 digest')
    return files


def node_tunnel(ctx, node):
    for tunnel in ctx.tunnels:
        if getattr(tunnel, 'node', None) == node:
            return tunnel
    raise RuntimeError(f'no open SSH tunnel to {node} for fault injection')


def player_artifact_paths(args, directory, player_uuid):
    world = args.remote_root + '/' + directory + '/world/players'
    return {
        'data': world + '/data/' + player_uuid + '.dat',
        'stats': world + '/stats/' + player_uuid + '.json',
        'advancements': world + '/advancements/' + player_uuid + '.json',
        'marker': world + '/data/.loom-player-replication/' + player_uuid + '.properties',
    }


def artifact_hashes(nas, node, paths):
    return {name: nas.remote_sha256(node, path) for name, path in paths.items()}


def marker_lines_for_player(text, markers, player_uuid):
    found = []
    for line in text.splitlines():
        for marker in markers:
            fields = event_fields(line, marker)
            if fields is not None and player_matches(fields, player_uuid):
                found.append(line)
                break
    return found


def wait_for_login_outcome(client, timeout):
    deadline = time.monotonic() + timeout
    text = ''
    while time.monotonic() < deadline:
        text_method = getattr(client, 'text', None)
        try:
            text = text_method() if callable(text_method) else ''
        except Exception:
            text = ''
        if 'LOOM_REAL_PLAYER READY' in text:
            return 'ready', text
        if 'LOOM_REAL_PLAYER ERROR' in text:
            return 'error', text
        process = getattr(client, 'process', None)
        if process is not None and process.poll() is not None:
            return 'exited', text
        time.sleep(0.5)
    return 'timeout', text


def close_fault_client(client, spec=None, graceful=False, timeout=120):
    info = {'graceful': False, 'error': None}
    try:
        if graceful and spec is not None:
            try:
                client_disconnect(client, spec, timeout)
                info['graceful'] = True
            except Exception as exception:
                info['error'] = str(exception)
    finally:
        try:
            client.close()
        except Exception as exception:
            if info['error'] is None:
                info['error'] = str(exception)
    return info


def send_console_confirmed(nas, node, args, directory, command, token, timeout=30):
    log_path = args.remote_root + '/' + directory + '/server.log'
    mark = nas.log_mark(node, log_path)
    send_console(nas, node, args, directory, command)
    send_console(nas, node, args, directory, f'say {token}')
    nas.wait_log(node, log_path, re.compile(re.escape(token) + r'\b'), timeout, f'{token} command confirmation', offset=mark)


def client_log_name(phase, index, name, player_count):
    if player_count == 1:
        return 'client-' + phase + '.log'
    safe = re.sub(r'[^A-Za-z0-9_.-]', '_', name)
    return f'client-{phase}-p{index + 1}-{safe}.log'


def parallel_map(label, function, items):
    items = list(items)
    if not items:
        return []
    if len(items) == 1:
        return [function(items[0])]
    results = [None] * len(items)
    errors = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(items)) as pool:
        future_map = {pool.submit(function, item): index for index, item in enumerate(items)}
        for future in concurrent.futures.as_completed(future_map):
            index = future_map[future]
            try:
                results[index] = future.result()
            except Exception as exception:
                errors.append((index, exception))
    if errors:
        errors.sort(key=lambda item: item[0])
        raise RuntimeError(label + ' failed: ' + '; '.join(f'item {index}: {exception}' for index, exception in errors))
    return results


def validate_node_a_published_event(event, player):
    tag = player_tag(player)
    if event['version'] != 1:
        raise RuntimeError(f'node-a PUBLISHED version={event["version"]}, expected 1 on clean authority for {tag}: {event["line"]}')
    if event['source'] != 'node-a' or event['owner'] != 'node-a':
        raise RuntimeError(f'node-a PUBLISHED source/owner unexpected for {tag}: {event["line"]}')
    if event['sessionEpoch'] != 1:
        raise RuntimeError(f'node-a PUBLISHED sessionEpoch={event["sessionEpoch"]}, expected 1 for {tag}: {event["line"]}')
    if event['region'] != PLAYER_REGION:
        raise RuntimeError(f'node-a PUBLISHED region={event["region"]}, expected {PLAYER_REGION} for {tag}: {event["line"]}')
    if event['retry'] != 'false':
        raise RuntimeError(f'node-a PUBLISHED retry={event["retry"]}, expected false on happy path for {tag}: {event["line"]}')
    if not re.fullmatch(r'[0-9a-f]{64}', event['checksum']):
        raise RuntimeError(f'node-a PUBLISHED checksum is not a SHA-256 hex digest for {tag}: {event["line"]}')
    return event


def collect_takeover_restore(text, player):
    uuid = player['uuid']
    tag = player_tag(player)
    failures = parse_player_failures(text, uuid)
    if failures:
        raise RuntimeError(f'node-b reported a fencing/failure event for {tag} before restore: {failures[-1]}')
    takeovers = [event for event in parse_takeover(text, uuid) if event['owner'] == 'node-b' and event['epoch'] == 2]
    restores = parse_restored(text, uuid)
    if not takeovers or not restores:
        return None
    takeover = takeovers[-1]
    if takeover['region'] != PLAYER_REGION:
        raise RuntimeError(f'node-b TAKEOVER region={takeover["region"]}, expected {PLAYER_REGION} for {tag}: {takeover["line"]}')
    starts = parse_takeover_start(text, uuid)
    if not starts:
        raise RuntimeError(f'node-b TAKEOVER logged without TAKEOVER_START for {tag}: {takeover["line"]}')
    start = starts[-1]
    if start['previousOwner'] != 'node-a' or start['previousEpoch'] != 1 or start['region'] != PLAYER_REGION:
        raise RuntimeError(f'node-b TAKEOVER_START unexpected previous owner/epoch/region for {tag}: {start["line"]}')
    skipped = parse_restore_skipped(text, uuid)
    if skipped:
        raise RuntimeError(f'node-b skipped restoring player data for {tag}: ' + str(skipped[-1]))
    restored = restores[-1]
    published = player['node_a_publish']
    if restored['source'] != published['source']:
        raise RuntimeError(f'node-b restored player data from source {restored["source"]}, expected {published["source"]} for {tag}')
    if restored['version'] != published['version'] or restored['size'] != published['size'] or restored['checksum'] != published['checksum']:
        raise RuntimeError(f'node-b restored a different snapshot for {tag}: restored={restored} published={published}')
    if restored['sessionEpoch'] != 2:
        raise RuntimeError(f'node-b RESTORED sessionEpoch={restored["sessionEpoch"]}, expected 2 for {tag}: {restored["line"]}')
    return start, takeover, restored


def validate_node_b_republished_event(event, player, restored):
    tag = player_tag(player)
    if event['version'] <= restored['version']:
        raise RuntimeError(f'node-b PUBLISHED version={event["version"]}, expected version > restored version {restored["version"]} for {tag}: {event["line"]}')
    if event['source'] != 'node-b' or event['owner'] != 'node-b':
        raise RuntimeError(f'node-b PUBLISHED source/owner unexpected for {tag}: {event["line"]}')
    if event['sessionEpoch'] != 2:
        raise RuntimeError(f'node-b PUBLISHED sessionEpoch={event["sessionEpoch"]}, expected 2 for {tag}: {event["line"]}')
    if event['region'] != PLAYER_REGION:
        raise RuntimeError(f'node-b PUBLISHED region={event["region"]}, expected {PLAYER_REGION} for {tag}: {event["line"]}')
    if event['retry'] != 'false':
        raise RuntimeError(f'node-b PUBLISHED retry={event["retry"]}, expected false on happy path for {tag}: {event["line"]}')
    if not re.fullmatch(r'[0-9a-f]{64}', event['checksum']):
        raise RuntimeError(f'node-b PUBLISHED checksum is not a SHA-256 hex digest for {tag}: {event["line"]}')
    if event['version'] <= restored['version']:
        raise RuntimeError(f'node-b republished version did not advance for {tag}: {event["line"]}')
    return event


def legacy_player_data_summary(player):
    published = player['node_a_publish']
    data = {
        'player': player['uuid'],
        'published_version': published['version'],
        'published_source': published['source'],
        'published_owner': published['owner'],
        'published_session_epoch': published['sessionEpoch'],
        'published_size': published['size'],
        'published_checksum': published['checksum'],
        'published_retry': published['retry'],
        'published_region': published['region'],
        'node_a_restore_skipped_reasons': list(player['node_a_restore_skipped_reasons']),
        'rpo_note': RPO_NOTE,
        'node_a_files': player['node_a_files'],
    }
    if player['takeover_start'] is not None:
        start = player['takeover_start']
        takeover = player['takeover']
        restored = player['restored']
        data.update({
            'takeover_previous_owner': start['previousOwner'],
            'takeover_previous_epoch': start['previousEpoch'],
            'takeover_owner': takeover['owner'],
            'takeover_epoch': takeover['epoch'],
            'takeover_region': takeover['region'],
            'restored_version': restored['version'],
            'restored_source': restored['source'],
            'restored_size': restored['size'],
            'restored_checksum': restored['checksum'],
            'restored_session_epoch': restored['sessionEpoch'],
            'node_b_files': player['node_b_files'],
            'files_match': player['files_match'],
            'files_match_basis': player.get('files_match_basis'),
            'files_byte_equal_to_node_a_baseline': player.get('files_byte_equal_to_node_a_baseline'),
            'world_remap': player.get('world_remap'),
            'file_validation': player.get('file_validation'),
        })
    if player['republished'] is not None:
        event = player['republished']
        data.update({
            'republished_version': event['version'],
            'republished_source': event['source'],
            'republished_owner': event['owner'],
            'republished_session_epoch': event['sessionEpoch'],
            'republished_size': event['size'],
            'republished_checksum': event['checksum'],
            'republished_region': event['region'],
            'republished_retry': event['retry'],
            'published_versions_after_restore': player.get('published_versions_after_restore'),
            'published_events_after_restore': player.get('published_events_after_restore'),
        })
    return data


def update_legacy_single_summary(ctx):
    if len(ctx.players) != 1:
        return
    player = ctx.players[0]
    ctx.player_uuid = player['uuid']
    if player['client_a'] is not None:
        ctx.summary['client_a'] = player['client_a']
    if player['session_ownership'] is not None:
        ctx.summary['session_ownership_node_a'] = player['session_ownership']
        ctx.session_branch = player['session_ownership']['branch']
        ctx.node_a_session_event = player['session_ownership']
    if player['node_a_publish'] is not None:
        ctx.published = player['node_a_publish']
        ctx.player_files_a = player['node_a_files']
    if player['takeover_start'] is not None:
        ctx.takeover_start_event = player['takeover_start']
        ctx.takeover_event = player['takeover']
        ctx.restored_event = player['restored']
    if player['node_b_files'] is not None:
        ctx.player_files_b = player['node_b_files']
    if player['republished'] is not None:
        ctx.republished_event = player['republished']
    if player['client_b'] is not None:
        ctx.summary['client_b'] = player['client_b']
    if player['node_a_publish'] is not None:
        ctx.summary['player_data'] = legacy_player_data_summary(player)


IDENTITY_KEY_NAMES = ('relay', 'coordinator') + NODE_NAMES
SIDECAR_AUTHORITY_TIMEOUT = '30s'
SIDECAR_RPC_TIMEOUT_MIN_MS = 15000


def validate_identity_dir(identity_dir):
    directory = Path(identity_dir)
    if not directory.is_dir():
        raise RuntimeError('--identity-dir must be a directory: ' + str(directory))
    required = [name + '.key' for name in IDENTITY_KEY_NAMES]
    missing = [name for name in required if not (directory / name).is_file()]
    if missing:
        raise RuntimeError('--identity-dir is missing required identity files: ' + ', '.join(missing))
    return directory


def parse_relay_multiaddr(value):
    if not value:
        raise RuntimeError('--relay-multiaddr is required (full public Loom static relay multiaddr including /p2p/<relay-peer-id>)')
    value = value.strip()
    if '10.126.126.' in value:
        raise RuntimeError('--relay-multiaddr must not use the EasyTier management network (10.126.126.x): ' + value)
    if '/p2p-circuit' in value:
        raise RuntimeError('--relay-multiaddr must be the direct relay address, not a /p2p-circuit address: ' + value)
    match = re.search(r'/p2p/([A-Za-z0-9]+)$', value)
    if not match:
        raise RuntimeError('--relay-multiaddr must end with /p2p/<relay-peer-id>: ' + value)
    return value, match.group(1)


def validate_relay_circuit(address, peer_id, relay_multiaddr, label, forbidden_hosts=()):
    suffix = '/p2p-circuit/p2p/' + peer_id
    if suffix not in address:
        raise RuntimeError(label + ' has unexpected circuit/peer ID: ' + address)
    prefix = relay_multiaddr.rstrip('/') + '/p2p-circuit/p2p/'
    if not address.startswith(prefix):
        raise RuntimeError(label + ' does not start with <relay-multiaddr>/p2p-circuit/p2p/: ' + address)
    if '10.126.126.' in address:
        raise RuntimeError(label + ' must not contain an EasyTier management address (10.126.126.x): ' + address)
    for host in forbidden_hosts:
        if host and host in address:
            raise RuntimeError(label + ' must not contain the EasyTier SSH host ' + host + ': ' + address)
    return address


def parse_coordinator_relay_address(text, coordinator_peer, relay_multiaddr, forbidden_hosts=()):
    match = re.search(r'"relay_address"\s*:\s*"([^"]+)"', text)
    if not match:
        raise RuntimeError('coordinator did not report relay_address (startup JSON/log); check the VPS relay, ACL and --wait-for-relay: ' + text[-1500:])
    return validate_relay_circuit(match.group(1), coordinator_peer, relay_multiaddr, 'coordinator relay_address', forbidden_hosts)


def parse_coordinator_listen_addresses(text):
    match = re.search(r'"listen_addresses"\s*:\s*\[(.*?)\]', text, re.S)
    if not match:
        raise RuntimeError('coordinator did not report listen_addresses in startup JSON/log: ' + text[-1500:])
    return re.findall(r'"([^"]+)"', match.group(1))


def parse_coordinator_local_udp_port(text):
    addresses = parse_coordinator_listen_addresses(text)
    ports = []
    for address in addresses:
        if '/p2p-circuit' in address:
            continue
        match = re.search(r'/udp/(\d+)/quic-v1(?:/p2p/[A-Za-z0-9]+)?$', address)
        if match:
            port = int(match.group(1))
            if port > 0 and port not in ports:
                ports.append(port)
    if not ports:
        raise RuntimeError('coordinator listen_addresses contains no local UDP QUIC port: ' + str(addresses))
    if len(ports) > 1:
        raise RuntimeError('coordinator listen_addresses contains multiple local UDP QUIC ports: ' + str(ports))
    return ports[0], addresses


def coordinator_loopback_direct_address(port, coordinator_peer):
    return f'/ip4/127.0.0.1/udp/{port}/quic-v1/p2p/{coordinator_peer}'


def validate_loopback_direct_address(address, port, peer_id, forbidden_hosts=()):
    expected = coordinator_loopback_direct_address(port, peer_id)
    if address != expected:
        raise RuntimeError('loopback direct authority has unexpected form: ' + address)
    if '/p2p-circuit' in address or '10.126.126.' in address:
        raise RuntimeError('loopback direct authority must not use a relay circuit or EasyTier address: ' + address)
    for host in forbidden_hosts:
        if host and host in address:
            raise RuntimeError('loopback direct authority must not contain the EasyTier SSH host ' + host + ': ' + address)
    return address


def parse_sidecar_startup(text, node_peer, relay_multiaddr, forbidden_hosts=()):
    grpc_match = re.search(r'"grpc_address"\s*:\s*"([^"]+)"', text)
    relay_match = re.search(r'"relay_address"\s*:\s*"([^"]+)"', text)
    timeout_match = re.search(r'"authority_timeout_ms"\s*:\s*(\d+)', text)
    if not timeout_match:
        raise RuntimeError('sidecar startup JSON lacks authority_timeout_ms; deploy Loom with configurable --authority-timeout (t35)')
    authority_timeout_ms = int(timeout_match.group(1))
    if authority_timeout_ms < SIDECAR_RPC_TIMEOUT_MIN_MS:
        raise RuntimeError('sidecar authority_timeout_ms ' + str(authority_timeout_ms) + ' is shorter than JVM rpc-timeout-millis ' + str(SIDECAR_RPC_TIMEOUT_MIN_MS))
    relay_address = relay_match.group(1) if relay_match else None
    if relay_address:
        validate_relay_circuit(relay_address, node_peer, relay_multiaddr, 'sidecar relay_address', forbidden_hosts)
    return {'grpc_address': grpc_match.group(1) if grpc_match else None,
            'relay_address': relay_address,
            'relay_registered': relay_address is not None,
            'relay_peer_id': node_peer,
            'authority_timeout_ms': authority_timeout_ms}


def resolve_identity_peers(transport_bin, keys_dir, names):
    peers = {}
    for name in names:
        key_path = Path(keys_dir) / (name + '.key')
        output = subprocess.check_output([str(transport_bin), 'id', '--identity', str(key_path)], timeout=30)
        peers[name] = json.loads(output)['node_id']
    return peers


def prepare_identities(args, ctx, keys_dir, transport_bin):
    identity_names = ('coordinator',) + NODE_NAMES
    if args.identity_dir is not None:
        identity_dir = validate_identity_dir(args.identity_dir)
        staged_names = ('relay',) + identity_names
        for name in staged_names:
            shutil.copyfile(identity_dir / (name + '.key'), keys_dir / (name + '.key'))
            (keys_dir / (name + '.key')).chmod(0o600)
        peers = resolve_identity_peers(transport_bin, keys_dir, staged_names)
        relay_peer_id = peers['relay']
        if relay_peer_id != args.relay_peer_id:
            raise RuntimeError('--relay-multiaddr peer ID ' + args.relay_peer_id + ' does not match relay.key peer ID ' + relay_peer_id + ' from ' + str(identity_dir))
        ctx.summary['identity_source'] = 'identity_dir'
        ctx.summary['identity_dir'] = str(identity_dir)
        print('using fixed Loom identities from --identity-dir (relay.key matches --relay-multiaddr peer ID)', flush=True)
    else:
        peers = resolve_identity_peers(transport_bin, keys_dir, identity_names)
        relay_peer_id = args.relay_peer_id
        ctx.summary['identity_source'] = 'generated'
        ctx.summary['identity_warning'] = 'no --identity-dir: generated random Loom identities; a pre-started VPS relay ACL must allow relay_acl_peers or pass --identity-dir with the fixed keys used to start the relay'
        print('WARNING: no --identity-dir; generated random Loom identities; ensure VPS relay ACL allows the recorded relay_acl_peers', flush=True)
    ctx.peers = {name: peers[name] for name in identity_names}
    ctx.summary['node_ids'] = dict(ctx.peers)
    ctx.summary['relay_peer_id'] = relay_peer_id
    ctx.summary['relay_acl_peers'] = [ctx.peers[name] for name in identity_names]
    ctx.summary['relay_acl_peer_map'] = dict(ctx.peers)
    ctx.summary['relay_acl_note'] = 'VPS static relay is started/stopped externally by captain; --allow-peer must include relay_acl_peers (source and destination peers). The script does not manage the VPS relay.'
    return ctx.peers, relay_peer_id


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as source:
        for block in iter(lambda: source.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def bracket_pattern(literal):
    escaped = re.escape(literal)
    return '[' + re.escape(literal[0]) + ']' + escaped[1:]


def process_match_command(pattern):
    """Use pgrep when present, otherwise fall back to ps+grep-E on NAS nodes."""
    quoted = shlex.quote(pattern)
    return (f'if command -v pgrep >/dev/null 2>&1; then pgrep -f {quoted} 2>/dev/null || true; '
            f'else ps -eo pid,args 2>/dev/null | grep -E {quoted} | grep -v grep || true; fi')


def commit_pattern(center, chunk_x, chunk_z):
    region = f'{center[0]},{center[1]}'
    chunk = f'{chunk_x},{chunk_z}'
    return re.compile(r'LOOM_WORLDSTORE_ONLINE_COMMITTED world=\S+ region=' + re.escape(region)
                      + r' chunk=' + re.escape(chunk) + r' type=CHUNK_DATA\b')


def block_chunk(coord):
    return (coord[0] // 16, coord[2] // 16)


def wait_player_chunk_commit(nas, node, log_path, center, chunk, since_mark, save_mark, timeout, description):
    started = time.monotonic()
    pattern = commit_pattern(center, chunk[0], chunk[1])
    try:
        match, text = nas.wait_log(node, log_path, pattern, timeout, description, offset=since_mark)
    except RuntimeError as exception:
        text = nas.read_log(node, log_path)
        prior = list(pattern.finditer(text[:since_mark])) if since_mark > 0 else []
        prior_lines = [item.group(0) for item in prior[-3:]]
        raise RuntimeError(f'{description} not observed after placement log offset {since_mark} within {timeout}s; '
                           f'prior target-chunk CHUNK_DATA commit(s) before that offset are not accepted as evidence for the post-placement block change: '
                           f'{len(prior)} prior match(es) {prior_lines}; original error: {exception}') from exception
    waited = round(time.monotonic() - started, 1)
    window = text[since_mark:] if len(text) >= since_mark else text
    matches = list(pattern.finditer(window))
    selected = matches[-1] if matches else match
    selected_start = selected.start()
    line_start = window.rfind('\n', 0, selected_start) + 1
    line_end = window.find('\n', selected_start)
    line = window[line_start:] if line_end == -1 else window[line_start:line_end]
    fields = parse_fields(line.split(COMMITTED_MARKER, 1)[1]) if COMMITTED_MARKER in line else {}
    raw_sequence = fields.get('sequence', '')
    sequence = int(raw_sequence) if raw_sequence.isdigit() else raw_sequence
    raw_epoch = fields.get('epoch', '')
    epoch = int(raw_epoch) if raw_epoch.isdigit() else raw_epoch
    absolute_offset = since_mark + selected_start
    prior = list(pattern.finditer(text[:since_mark])) if since_mark > 0 else []
    prior_line = prior[-1].group(0).strip() if prior else None
    return {
        'node': node, 'log': log_path, 'description': description,
        'world': fields.get('world', 'minecraft:overworld'),
        'region': fields.get('region', f'{center[0]},{center[1]}'),
        'chunk': fields.get('chunk', f'{chunk[0]},{chunk[1]}'),
        'type': fields.get('type', 'CHUNK_DATA'),
        'sequence': sequence, 'epoch': epoch,
        'matched': True,
        'match_line': line.strip(),
        'matched_absolute_offset': absolute_offset,
        'wait_offset_basis': 'after all node-b clients PLACED targetB (before soak and post-disconnect save-all)',
        'since_mark': since_mark, 'post_disconnect_save_mark': save_mark,
        'matches_after_placement_mark': len(matches),
        'observed_before_post_disconnect_save': absolute_offset < save_mark,
        'observed_at_or_after_post_disconnect_save': absolute_offset >= save_mark,
        'prior_target_chunk_commits_before_placement_mark': len(prior),
        'prior_target_chunk_commit_line': prior_line,
        'wait_seconds': waited,
        'timeout_seconds': timeout,
        'note': ('target chunk CHUNK_DATA commit searched from the log offset captured after all node-b clients PLACED targetB; '
                 'a commit already made by autosave during a long soak counts, and a new commit after save-all is not required when the chunk is unchanged; '
                 'commits before the placement mark are not accepted'),
    }


def parse_force_handoffs(text):
    events = []
    for line in text.splitlines():
        match = FORCE_HANDOFF_RE.search(line)
        if match:
            fields = parse_fields(line)
            events.append({'world': fields.get('world'), 'region': fields.get('region'),
                           'epoch': int(fields.get('epoch', '0')), 'owner': fields.get('owner')})
    return events


def wait_player_event(nas, node, path, extractor, player, predicate, timeout, description, offset=0):
    deadline = time.monotonic() + timeout
    while True:
        text = nas.read_log(node, path)
        chunk = text[offset:] if len(text) >= offset else text
        events = extractor(chunk, player)
        selected = [event for event in events if predicate(event)]
        if selected:
            return selected[-1], text
        if time.monotonic() >= deadline:
            snippets = [event.get('line', str(event)) for event in events[-3:]]
            raise RuntimeError(f'timed out after {timeout}s waiting for {description} for {player} in {node}:{path}; events={snippets}\n{chunk[-4000:]}')
        time.sleep(0.5)


def expected_placements(main_owner='node-b'):
    expected = {}
    for owner, center in ((main_owner, MAIN_CENTER), ('node-c', NODE_C_CENTER), ('node-d', NODE_D_CENTER)):
        for world in WORLDS:
            for dx in (-1, 0, 1):
                for dz in (-1, 0, 1):
                    expected[(world, center[0] + dx, center[1] + dz)] = owner
    return expected


def assert_placements(document, main_owner='node-b', phase='after failover'):
    placements = document.get('placements')
    if not isinstance(placements, list):
        raise RuntimeError('coordinator status has no placements list: ' + str(document)[:1200])
    actual = {}
    for item in placements:
        if not isinstance(item, dict):
            continue
        try:
            key = (str(item['world']), int(item['x']), int(item['z']))
        except (KeyError, TypeError, ValueError):
            continue
        actual[key] = (item.get('owner_node_id'), item.get('state'))
    problems = []
    for key, owner in expected_placements(main_owner).items():
        value = actual.get(key)
        if value != (owner, 'active'):
            problems.append(f'{key}: expected {owner}/active, got {value}')
    if problems:
        raise RuntimeError(f'unexpected placement ownership ({phase}, main={main_owner}): ' + '; '.join(problems[:12]))


def server_properties(server_port, level_type):
    lines = [
        'server-ip=0.0.0.0',
        f'server-port={server_port}',
        'online-mode=false',
        'white-list=false',
        'enforce-secure-profile=false',
        'gamemode=creative',
        f'max-players={MAX_PLAYERS}',
        'view-distance=2',
        'simulation-distance=2',
        'spawn-protection=0',
        'allow-flight=true',
        'enable-query=false',
        'enable-rcon=false',
        'level-name=world',
        'level-seed=848269240',
    ]
    if level_type:
        lines.append(f'level-type={level_type}')
    return '\n'.join(lines) + '\n'


def paper_global_config(threads):
    return (
        '# Written by the M3 NAS acceptance script for strict watchdog/perf reruns.' + '\n'
        '# Partial global config: Paper fills missing keys with defaults and upgrades _version.' + '\n'
        '# Locally validated with ShreddedPaper 26.3 / Paper global config _version 31;' + '\n'
        '# the server log should show: Paper is using ' + str(threads) + ' worker threads, ' + str(threads) + ' I/O threads' + '\n'
        'chunk-system:' + '\n'
        '  io-threads: ' + str(threads) + '\n'
        '  worker-threads: ' + str(threads) + '\n'
    )


def verify_paper_thread_log(text, threads, label):
    expected = f'Paper is using {threads} worker threads, {threads} I/O threads'
    if expected not in text:
        raise RuntimeError(label + ' did not report expected Paper chunk-system threads (' + expected + '); config/paper-global.yml may not have loaded')
    return expected


def bukkit_config():
    return (
        'settings:\n'
        '  allow-end: true\n'
        '  warn-on-overload: true\n'
        '  permissions-file: permissions.yml\n'
        '  update-folder: update\n'
        '  plugin-profiling: false\n'
        '  connection-throttle: -1\n'
        '  query-plugins: true\n'
        '  deprecated-verbose: default\n'
        '  shutdown-message: Server closed\n'
        '  minimum-api: none\n'
        '  use-map-color-cache: true\n'
        'spawn-limits:\n'
        '  monsters: 70\n'
        '  animals: 10\n'
        '  water-animals: 5\n'
        '  water-ambient: 20\n'
        '  water-underground-creature: 5\n'
        '  axolotls: 5\n'
        '  ambient: 15\n'
        'chunk-gc:\n'
        '  period-in-ticks: 600\n'
        'ticks-per:\n'
        '  animal-spawns: 400\n'
        '  monster-spawns: 1\n'
        '  water-spawns: 1\n'
        '  water-ambient-spawns: 1\n'
        '  water-underground-creature-spawns: 1\n'
        '  axolotl-spawns: 1\n'
        '  ambient-spawns: 1\n'
        '  autosave: 6000\n'
        'aliases: now-in-commands.yml\n'
    )


def shreddedpaper_config(node, owned_region, restore_timeout_ms, batch_commit_enabled=False,
                         batch_max_entries=32, batch_max_delay_millis=2):
    return (
        'loom:\n'
        '  enabled: true\n'
        '  world-store-enabled: true\n'
        '  owned-regions:\n'
        f'    - \'{owned_region}\'\n'
        f'  node-id: \'{node}\'\n'
        '  sidecar-address: \'127.0.0.1:50051\'\n'
        '  lease-duration-millis: 300000\n'
        '  rpc-timeout-millis: 15000\n'
        f'  world-store-auto-restore-timeout-millis: {restore_timeout_ms}\n'
        '  player-data-replication-enabled: true\n'
        '  player-data-restore-fallback-enabled: false\n'
        f'  world-store-batch-commit-enabled: {str(bool(batch_commit_enabled)).lower()}\n'
        f'  world-store-batch-max-entries: {batch_max_entries}\n'
        f'  world-store-batch-max-delay-millis: {batch_max_delay_millis}\n'
        'optimizations:\n'
        '  write-player-saves-async: false\n'
    )


def server_script(java, paperclip, server_dir, foreground):
    launch = f'{shlex.quote(java)} -Xms256m -Xmx2g -XX:ActiveProcessorCount=4 -jar {shlex.quote(paperclip)} --nogui'
    lines = [
        '#!/bin/bash',
        'set -e',
        f'cd {shlex.quote(server_dir)}',
        'rm -f console.in server.log server.pid console-holder.pid',
        'mkfifo console.in',
        'nohup bash -c \'echo $$ > console-holder.pid; exec sleep 7200\' > console.in 2>/dev/null < /dev/null &',
        'sleep 0.2',
    ]
    if foreground:
        lines.extend(['echo $$ > server.pid', f'exec {launch} < console.in > server.log 2>&1'])
    else:
        lines.extend([f'nohup {launch} < console.in > server.log 2>&1 &', 'echo $! > server.pid'])
    return '\n'.join(lines) + '\n'


class Nas:
    def __init__(self, args, local_root):
        self.args = args
        self.local_root = local_root
        self.env = os.environ.copy()
        if args.ssh_askpass:
            self.env['SSH_ASKPASS'] = str(args.ssh_askpass)
            self.env['SSH_ASKPASS_REQUIRE'] = 'force'
            self.env.setdefault('DISPLAY', ':0')

    def ssh_argv(self, node, command=None, extra=None):
        argv = ['ssh']
        if self.args.ssh_askpass:
            options = ['-p', str(self.args.ssh_port), '-o', 'StrictHostKeyChecking=no',
                       '-o', 'UserKnownHostsFile=/dev/null', '-o', 'ConnectTimeout=10',
                       '-o', 'PubkeyAuthentication=no', '-o', 'PasswordAuthentication=yes',
                       '-o', 'PreferredAuthentications=password', '-o', 'IdentitiesOnly=yes',
                       '-o', 'IdentityAgent=none', '-o', 'IdentityFile=/dev/null',
                       '-o', 'NumberOfPasswordPrompts=1', '-o', 'LogLevel=ERROR']
        elif self.args.ssh_key:
            options = ['-i', str(self.args.ssh_key), '-p', str(self.args.ssh_port),
                       '-o', 'BatchMode=yes', '-o', 'IdentitiesOnly=yes',
                       '-o', 'StrictHostKeyChecking=no', '-o', 'UserKnownHostsFile=/dev/null',
                       '-o', 'ConnectTimeout=10', '-o', 'LogLevel=ERROR']
        else:
            options = ['-p', str(self.args.ssh_port), '-o', 'BatchMode=yes',
                       '-o', 'StrictHostKeyChecking=no', '-o', 'UserKnownHostsFile=/dev/null',
                       '-o', 'ConnectTimeout=10', '-o', 'LogLevel=ERROR']
        if extra:
            options = list(extra) + options
        argv.extend(options)
        argv.append(self.args.ssh_user + '@' + self.args.hosts[node])
        if command is not None:
            argv.append(command)
        return argv

    def run(self, node, command, timeout=60, check=True, input_data=None, attempts=None):
        argv = self.ssh_argv(node, command=command)
        retryable = input_data is None and 'nohup ' not in command
        if attempts is None:
            attempts = 3 if retryable else 1
        for attempt in range(attempts):
            process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                       text=True, encoding='utf-8', errors='replace', env=self.env, start_new_session=True)
            try:
                stdout, stderr = process.communicate(input=input_data, timeout=timeout)
            except subprocess.TimeoutExpired as exception:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except OSError:
                    process.kill()
                process.communicate()
                if attempt + 1 < attempts:
                    print(f'ssh {node} timed out; retrying ({attempt + 2}/{attempts})', flush=True)
                    time.sleep(2)
                    continue
                raise RuntimeError(f'ssh {node} timed out after {timeout}s: {command}') from exception
            if process.returncode == 255 and attempt + 1 < attempts:
                print(f'ssh {node} connection failed; retrying ({attempt + 2}/{attempts})', flush=True)
                time.sleep(2)
                continue
            if check and process.returncode != 0:
                raise RuntimeError(f'ssh {node} failed ({process.returncode}): {command}\nSTDOUT:\n{stdout[-4000:]}\nSTDERR:\n{stderr[-4000:]}')
            return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)
        raise RuntimeError(f'ssh {node} failed after retries: {command}')

    def remote_sha256(self, node, path):
        command = f'sha256sum {shlex.quote(path)} 2>/dev/null | cut -d\' \' -f1'
        process = self.run(node, command, timeout=60, check=False)
        digest = process.stdout.strip()
        if re.fullmatch(r'[0-9a-f]{64}', digest):
            return digest
        return None

    def upload(self, node, local_path, remote_path, timeout=900):
        local = Path(local_path)
        digest = sha256_file(local)
        if self.remote_sha256(node, remote_path) == digest:
            return False
        parent = shlex.quote(str(Path(remote_path).parent))
        self.run(node, f'mkdir -p {parent}', timeout=30)
        argv = self.ssh_argv(node, command=f'cat > {shlex.quote(remote_path)}')
        with local.open('rb') as source:
            process = subprocess.Popen(argv, stdin=source, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                       env=self.env, start_new_session=True)
            try:
                _, stderr = process.communicate(timeout=timeout)
            except subprocess.TimeoutExpired as exception:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except OSError:
                    process.kill()
                process.communicate()
                raise RuntimeError(f'upload to {node}:{remote_path} timed out after {timeout}s') from exception
        if process.returncode != 0:
            raise RuntimeError(f'upload to {node}:{remote_path} failed ({process.returncode}): ' + stderr.decode(errors='replace')[-2000:])
        after = self.remote_sha256(node, remote_path)
        if after is not None and after != digest:
            raise RuntimeError(f'uploaded sha256 mismatch on {node}:{remote_path}: {after} != {digest}')
        return True

    def write(self, node, path, content):
        parent = shlex.quote(str(Path(path).parent))
        self.run(node, f'mkdir -p {parent} && cat > {shlex.quote(path)}', input_data=content, timeout=60)

    def read_log(self, node, path):
        return self.run(node, f'cat {shlex.quote(path)} 2>/dev/null || true', timeout=60, check=False).stdout

    def tail_log(self, node, path, size=50000):
        return self.run(node, f'tail -c {int(size)} {shlex.quote(path)} 2>/dev/null || true', timeout=30, check=False).stdout

    def log_mark(self, node, path):
        return len(self.read_log(node, path))

    def wait_log(self, node, path, pattern, timeout, description, offset=0):
        if isinstance(pattern, str):
            pattern = re.compile(pattern)
        deadline = time.monotonic() + timeout
        text = ''
        while True:
            text = self.read_log(node, path)
            chunk = text[offset:] if len(text) >= offset else text
            match = pattern.search(chunk)
            if match:
                return match, text
            if time.monotonic() >= deadline:
                raise RuntimeError(f'timed out after {timeout}s waiting for {description} in {node}:{path}\n--- log tail ---\n{text[-4000:]}')
            time.sleep(0.5)

    def pid_alive(self, node, pid_file):
        command = f'test -f {shlex.quote(pid_file)} && kill -0 $(cat {shlex.quote(pid_file)}) 2>/dev/null'
        return self.run(node, command, timeout=30, check=False).returncode == 0

    def remove(self, node, path):
        self.run(node, f'rm -rf {shlex.quote(path)}', timeout=60)

    def exists(self, node, path):
        return self.run(node, f'test -e {shlex.quote(path)}', timeout=30, check=False).returncode == 0


class Tunnel:
    def __init__(self, nas, node, local_port, remote_port, log_path):
        self.node = node
        self.local_port = local_port
        self.log_path = log_path
        relay_host = getattr(nas.args, 'tunnel_relay_host', None)
        if relay_host:
            forward = f'127.0.0.1:{local_port}:{nas.args.hosts[node]}:{remote_port}'
            ssh_bin = nas.args.tunnel_relay_ssh or shutil.which('ssh') or 'ssh'
            argv = [ssh_bin, '-i', str(nas.args.tunnel_relay_key), '-p', str(nas.args.tunnel_relay_port),
                    '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=no', '-o', 'UserKnownHostsFile=/dev/null',
                    '-o', 'ConnectTimeout=10', '-o', 'ServerAliveInterval=10', '-o', 'ServerAliveCountMax=3',
                    '-o', 'LogLevel=ERROR', '-N', '-L', forward,
                    nas.args.tunnel_relay_user + '@' + relay_host]
        else:
            forward = f'127.0.0.1:{local_port}:127.0.0.1:{remote_port}'
            argv = nas.ssh_argv(node, extra=['-N', '-L', forward])
        with log_path.open('wb') as log:
            self.process = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                            start_new_session=True, env=nas.env)

    def close(self):
        if self.process.poll() is None:
            try:
                os.killpg(self.process.pid, signal.SIGTERM)
            except OSError:
                self.process.terminate()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(self.process.pid, signal.SIGKILL)
                except OSError:
                    self.process.kill()
                self.process.wait(timeout=10)


def wait_tunnel_ready(tunnel, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if tunnel.process.poll() is not None:
            text = tunnel.log_path.read_text(errors='replace') if tunnel.log_path.exists() else ''
            raise RuntimeError(f'SSH tunnel to {tunnel.node} exited with {tunnel.process.returncode}: {text[-2000:]}')
        try:
            with socket.create_connection(('127.0.0.1', tunnel.local_port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f'SSH tunnel to {tunnel.node} did not become reachable on 127.0.0.1:{tunnel.local_port}')


class Context:
    def __init__(self, args, local_root):
        self.args = args
        self.local_root = local_root
        self.started = time.monotonic()
        self.summary = {'started_at': time.strftime('%Y-%m-%dT%H:%M:%S%z'), 'nodes': args.hosts,
                        'server_port': args.server_port, 'remote_root': args.remote_root,
                        'evidence_dir': str(args.evidence_dir), 'timings': {}, 'checks': []}
        self.remote_started = False
        self.peers = {}
        self.clients = []
        self.tunnels = []
        self.saved_logs = {}
        self.stale_checked = False
        self.player_specs = []
        self.players = []
        self.client_logs = []
        self.soak = None
        self.rpo_clients = []
        self.player_uuid = None
        self.published = None
        self.restored_event = None
        self.republished_event = None
        self.player_files_a = None
        self.player_files_b = None
        self.placement_status_text = ''
        self.placement_status_texts = {}
        self.session_branch = None
        self.node_a_session_event = None
        self.takeover_event = None
        self.takeover_start_event = None
        self.authority = None


def wait_pid_dead(nas, node, pid_file, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not nas.pid_alive(node, pid_file):
            return True
        time.sleep(0.5)
    return not nas.pid_alive(node, pid_file)


def kill_pid_file(nas, node, pid_file, signal_number='9'):
    command = f'test -f {shlex.quote(pid_file)} && kill -{signal_number} $(cat {shlex.quote(pid_file)}) 2>/dev/null || true'
    nas.run(node, command, check=False, timeout=30)


def stop_process(nas, node, pid_file, timeout, problems, label):
    if not nas.pid_alive(node, pid_file):
        return
    nas.run(node, f'kill -TERM $(cat {shlex.quote(pid_file)}) 2>/dev/null || true', check=False, timeout=30)
    if not wait_pid_dead(nas, node, pid_file, timeout):
        problems.append(f'{label} on {node} did not exit within {timeout}s after SIGTERM')
        kill_pid_file(nas, node, pid_file, '9')
        wait_pid_dead(nas, node, pid_file, 10)


def attempt(problems, label, function):
    try:
        return function()
    except Exception as exception:
        problems.append(f'{label}: {exception}')
        return None


def send_console(nas, node, args, directory, command):
    fifo = args.remote_root + '/' + directory + '/console.in'
    quoted = shlex.quote(fifo)
    nas.run(node, f"timeout 10 sh -c 'cat > {quoted}'", input_data=command + '\n', timeout=30)


def start_detached(nas, node, args, command, log_path, pid_path):
    quoted_log = shlex.quote(log_path)
    quoted_pid = shlex.quote(pid_path)
    remote = (f'cd {shlex.quote(args.remote_root)} && rm -f {quoted_log} {quoted_pid} && '
              f'( nohup {command} > {quoted_log} 2>&1 < /dev/null & echo $! > {quoted_pid} )')
    nas.run(node, remote, timeout=90)


def wait_server_ready(args, nas, node, directory, name, timeout):
    log_path = args.remote_root + '/' + directory + '/server.log'
    match, text = nas.wait_log(node, log_path, READY_RE, timeout, f'{node} WorldStore READY', offset=0)
    fields = parse_fields(match.group(0))
    targets = fields.get('targets')
    if targets != '27':
        raise RuntimeError(f'{node} READY reported targets={targets}, expected 27: {match.group(0)}')
    failed = re.search(r'LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED[^\n]*', text)
    if failed:
        raise RuntimeError(f'{node} logged startup failure while becoming READY: {failed.group(0)}')
    replication = re.compile(r'LOOM_PLAYER_DATA_REPLICATION_ENABLED node=' + re.escape(name) + r'\b')
    nas.wait_log(node, log_path, replication, 60, f'{node} player-data replication enablement', offset=0)
    _, text = nas.wait_log(node, log_path, re.compile(r'Done \('), 180, f'{node} server Done', offset=0)
    verify_paper_thread_log(text, getattr(args, 'paper_io_threads', 4), node)
    pid_file = args.remote_root + '/' + directory + '/server.pid'
    if not nas.pid_alive(node, pid_file):
        raise RuntimeError(f'{node} server exited right after READY: ' + nas.tail_log(node, log_path, 3000))
    return text


def hash_player_files(nas, node, args, directory, player):
    server_dir = shlex.quote(args.remote_root + '/' + directory)
    dat = shlex.quote(player + '.dat')
    json_file = shlex.quote(player + '.json')
    command = (f'cd {server_dir} && find world -type f \\( -name {dat} -o -name {json_file} \\) '
               '2>/dev/null | sort | while IFS= read -r f; do sha256sum $f; done')
    process = nas.run(node, command, timeout=60)
    files = {}
    for line in process.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 1)
        digest = parts[0]
        if len(parts) != 2 or not re.fullmatch(r'[0-9a-f]{64}', digest):
            raise RuntimeError(f'unexpected sha256sum output on {node}: {line}')
        files[parts[1].strip()] = digest
    if not any(path.endswith('.dat') for path in files):
        raise RuntimeError(f'player data file for {player} not found on {node}: {files}')
    return files


def assert_player_files_match(source_files, restored_files, player):
    if source_files == restored_files:
        return
    details = []
    for path in sorted(set(source_files) | set(restored_files)):
        left = source_files.get(path)
        right = restored_files.get(path)
        if left != right:
            details.append(f'{path}: node-a={left} node-b={right}')
    raise RuntimeError(f'restored player files differ for {player}: ' + '; '.join(details[:10]))


def parse_world_remap_events(text, player):
    events = []
    for item in parse_marker_events(text, WORLD_REMAP_MARKER, player):
        fields = item['fields']
        events.append({'line': item['line'],
                       'sourceWorld': fields.get('sourceWorld', ''),
                       'sourceDimension': fields.get('sourceDimension', ''),
                       'targetWorld': fields.get('targetWorld', ''),
                       'targetDimension': fields.get('targetDimension', '')})
    return events


def read_player_marker(nas, node, args, directory, player_uuid):
    path = player_artifact_paths(args, directory, player_uuid)['marker']
    if not nas.exists(node, path):
        return {'present': False, 'path': path, 'properties': {}}
    text = nas.read_log(node, path)
    properties = {}
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith('#') or '=' not in stripped:
            continue
        key, value = stripped.split('=', 1)
        properties[key.strip()] = value.strip()
    return {'present': True, 'path': path, 'properties': properties}


def validate_restored_player_files(args, player, restored_files, remap, marker):
    tag = player_tag(player)
    baseline = player['node_a_publish']
    restored = player['restored']
    if (restored['version'] != baseline['version'] or restored['checksum'] != baseline['checksum']
            or restored['source'] != baseline['source'] or restored['size'] != baseline['size']):
        raise RuntimeError(f'restored authority snapshot differs from last PUBLISHED for {tag}: restored={restored} last_published={baseline}')
    rpo_mode = bool(getattr(args, 'fault_rpo_online_kill', False))
    byte_equal = player['node_a_files'] == restored_files
    marker_present = bool(marker and marker.get('present'))
    marker_properties = dict(marker.get('properties', {})) if marker_present else {}
    marker_match = None
    if marker_present:
        checks = {
            'version': marker_properties.get('version') == str(restored['version']),
            'checksum': marker_properties.get('checksum') == restored['checksum'],
            'sourceNodeId': marker_properties.get('sourceNodeId') == restored['source'],
            'pending': marker_properties.get('pending', 'false').lower() == 'false',
        }
        marker_match = all(checks.values())
        marker['authority_field_checks'] = checks
        if not marker_match:
            raise RuntimeError(f'node-b local marker authority fields do not match RESTORED snapshot for {tag}: marker={marker_properties} restored={restored}')
    if rpo_mode:
        mode = 'authority-published-snapshot'
        note = ('RPO online-kill mode: restored files are validated against the last PUBLISHED/authority snapshot identity '
                '(RESTORED version/source/size/checksum), the exact three-file player set and local marker authority fields; '
                'node-a baseline hashes are informational only and kill-time node-a live files are never compared')
    elif remap:
        mode = 'authority-published-snapshot+world-remap'
        note = ('world identity remap logged for this player; byte-for-byte equality with node-a baseline is not expected; '
                'validation uses the RESTORED authority snapshot identity (vs last PUBLISHED), the exact three-file set and marker authority fields')
    else:
        mode = 'node-a-published-baseline-sha256'
        assert_player_files_match(player['node_a_files'], restored_files, player['uuid'])
        note = 'normal non-RPO/no-remap mode: restored files match the node-a published baseline file SHA-256 byte-for-byte'
    return {
        'basis': mode,
        'authority_snapshot_identity_matches': True,
        'last_published': {'version': baseline['version'], 'checksum': baseline['checksum'],
                           'source': baseline['source'], 'size': baseline['size'], 'line': baseline.get('line', '')},
        'restored': {'version': restored['version'], 'checksum': restored['checksum'],
                     'source': restored['source'], 'size': restored['size'],
                     'sessionEpoch': restored['sessionEpoch']},
        'node_a_baseline_hashes': player['node_a_files'],
        'node_b_files': restored_files,
        'byte_equal_to_node_a_baseline': byte_equal,
        'byte_equality_asserted': mode == 'node-a-published-baseline-sha256',
        'world_remap': remap,
        'marker': marker if marker is not None else {'present': False},
        'marker_authority_fields_match': marker_match,
        'rpo_mode': rpo_mode,
        'rpo_zero_claimed': False if rpo_mode else None,
        'node_a_baseline_hashes_informational_only': bool(rpo_mode),
        'note': note,
    }


def preflight(args, nas, ctx):
    required = 'sha256sum find pkill ps timeout tail cat wc ssh'
    root = args.remote_root
    common = root + '/common'
    keys = root + '/keys'
    for node in NODE_NAMES:
        nas.run(node, 'true', timeout=30)
        nas.run(node, f'test -x {shlex.quote(args.javas[node])}', timeout=30)
        probe = f'for tool in {required}; do command -v $tool >/dev/null 2>&1 || {{ echo missing:$tool; exit 1; }}; done'
        nas.run(node, probe, timeout=30)
        nas.run(node, f'mkdir -p {shlex.quote(root)} {shlex.quote(common)} {shlex.quote(keys)} {shlex.quote(args.remote_bin)}', timeout=30)
    supervisor_key = args.supervisor_key
    nas.run('node-b', f'test -f {shlex.quote(supervisor_key)} && test -r {shlex.quote(supervisor_key)}', timeout=30)
    target_a = args.ssh_user + '@' + args.hosts['node-a']
    nested = (f'ssh -i {shlex.quote(supervisor_key)} -p {args.ssh_port} -o BatchMode=yes '
              f'-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8 '
              f'{shlex.quote(target_a)} true')
    nas.run('node-b', nested, timeout=30)
    ctx.summary['required_tools'] = required
    print('preflight OK: SSH, Java, tools and the node-b -> node-a supervisor key are reachable', flush=True)


def reset_remote(args, nas, ctx):
    root = args.remote_root
    patterns = [bracket_pattern(args.remote_bin + '/loom-'),
                bracket_pattern(root + '/common/paperclip.jar'),
                r'[s]leep 7200']
    kills = '; '.join(f'pkill -9 -f {shlex.quote(pattern)} 2>/dev/null || true' for pattern in patterns)
    for node in NODE_NAMES:
        nas.run(node, kills, check=False, timeout=30)
    time.sleep(1)
    server_paths = ['server-a', 'server-b', 'server-c', 'server-d', 'start-a.sh', 'start-b.sh',
                    'start-c.sh', 'start-d.sh', 'sidecar.log', 'sidecar.pid']
    coordinator_paths = ['coordinator.log', 'coordinator.pid', 'failover.log', 'failover.pid',
                         'failover.json', 'metadata.json', 'leases', 'journal', 'player-sessions']
    for node in NODE_NAMES:
        targets = [root + '/' + name for name in server_paths]
        if node == 'node-b':
            targets.extend(root + '/' + name for name in coordinator_paths)
        nas.run(node, 'rm -rf ' + ' '.join(shlex.quote(path) for path in targets), timeout=60)
    print('old test processes and per-run directories removed from all four nodes', flush=True)


def deploy(args, nas, ctx):
    go = shutil.which('go')
    if not args.skip_deploy and not go:
        raise RuntimeError('Go is required to build Loom binaries')
    if not args.skip_deploy and not args.loom_transport_bin and not go:
        raise RuntimeError('Go is required to build Loom binaries and loom-transport')
    build_dir = ctx.local_root / 'bin'
    build_dir.mkdir()
    target_env = os.environ.copy()
    target_env['GOOS'] = 'linux'
    target_env['GOARCH'] = args.goarch
    binaries = ('loom-coordinator', 'loom-sidecar', 'loom-failover')
    if not args.skip_deploy:
        for name in binaries:
            subprocess.run([go, '-C', str(args.loom), 'build', '-o', str(build_dir / name), f'./cmd/{name}'],
                           check=True, timeout=300, env=target_env)
    if args.loom_transport_bin:
        shutil.copy2(args.loom_transport_bin, build_dir / 'loom-transport')
        (build_dir / 'loom-transport').chmod(0o700)
    else:
        if not go:
            raise RuntimeError('Go is required to build loom-transport; pass --loom-transport-bin to use a prebuilt binary')
        subprocess.run([go, '-C', str(args.loom), 'build', '-o', str(build_dir / 'loom-transport'), './cmd/loom-transport'],
                       check=True, timeout=300)
    built_hashes = {'loom-transport': sha256_file(build_dir / 'loom-transport')}
    if not args.skip_deploy:
        for name in binaries:
            built_hashes[name] = sha256_file(build_dir / name)
    ctx.summary['loom_binaries_sha256'] = built_hashes
    keys_dir = ctx.local_root / 'keys'
    keys_dir.mkdir()
    prepare_identities(args, ctx, keys_dir, build_dir / 'loom-transport')
    root = args.remote_root
    common = root + '/common'
    keys = root + '/keys'
    if args.skip_deploy:
        for node in NODE_NAMES:
            for name in binaries:
                nas.run(node, f'test -x {shlex.quote(args.remote_bin + "/" + name)}', timeout=30)
            nas.run(node, f'test -f {shlex.quote(common + "/paperclip.jar")}', timeout=30)
        if args.vanilla_jar:
            for node in NODE_NAMES:
                nas.upload(node, args.vanilla_jar, common + '/mojang_26.3.jar')
        else:
            for node in NODE_NAMES:
                nas.run(node, f'test -f {shlex.quote(common + "/mojang_26.3.jar")}', timeout=30)
    else:
        deployed = []
        for name in binaries:
            for node in NODE_NAMES:
                changed = nas.upload(node, build_dir / name, args.remote_bin + '/' + name)
                nas.run(node, f'chmod 700 {shlex.quote(args.remote_bin + "/" + name)}', timeout=30)
                state = 'uploaded' if changed else 'unchanged'
                deployed.append(f'{node}:{name}:{state}')
        for node in NODE_NAMES:
            changed = nas.upload(node, args.paperclip, common + '/paperclip.jar')
            state = 'uploaded' if changed else 'unchanged'
            deployed.append(f'{node}:paperclip:{state}')
            if args.vanilla_jar:
                changed = nas.upload(node, args.vanilla_jar, common + '/mojang_26.3.jar')
                state = 'uploaded' if changed else 'unchanged'
                deployed.append(f'{node}:mojang_26.3.jar:{state}')
            else:
                nas.run(node, f'test -f {shlex.quote(common + "/mojang_26.3.jar")}', timeout=30)
        ctx.summary['deployed'] = deployed
    coordinator_bin = shlex.quote(args.remote_bin + '/loom-coordinator')
    sidecar_bin = shlex.quote(args.remote_bin + '/loom-sidecar')
    coordinator_help = nas.run('node-b', f'{coordinator_bin} serve-region-authority --help 2>&1 || true', check=False, timeout=30).stdout
    if 'player-session-store' not in coordinator_help or 'coordinator-metadata' not in coordinator_help:
        raise RuntimeError('deployed loom-coordinator lacks --player-session-store/--coordinator-metadata; deploy Loom PR #50 (a4c2954f) or newer')
    if 'wait-for-relay' not in coordinator_help or 'hole-punch' not in coordinator_help or 'relay' not in coordinator_help:
        raise RuntimeError('deployed loom-coordinator lacks PR #51 relay flags (--relay/--hole-punch/--wait-for-relay)')
    sidecar_help = nas.run('node-b', f'{sidecar_bin} --help 2>&1 || true', check=False, timeout=30).stdout
    if 'player-sessions' not in sidecar_help:
        raise RuntimeError('deployed loom-sidecar lacks --player-sessions; deploy Loom PR #50 (a4c2954f) or newer')
    if 'wait-for-relay' not in sidecar_help or 'hole-punch' not in sidecar_help or 'relay' not in sidecar_help:
        raise RuntimeError('deployed loom-sidecar lacks PR #51 relay flags (--relay/--hole-punch/--wait-for-relay)')
    if 'authority-timeout' not in sidecar_help:
        raise RuntimeError('deployed loom-sidecar lacks --authority-timeout (t35); deploy the sidecar timeout/observability build')
    ctx.summary['coordinator_flags_verified'] = ['player-session-store', 'coordinator-metadata', 'relay', 'hole-punch', 'wait-for-relay']
    ctx.summary['sidecar_flags_verified'] = ['player-sessions', 'relay', 'hole-punch', 'wait-for-relay', 'authority-timeout']
    for node in NODE_NAMES:
        key_remote = keys + '/' + node + '.key'
        nas.upload(node, keys_dir / (node + '.key'), key_remote)
        nas.run(node, f'chmod 600 {shlex.quote(key_remote)}', timeout=30)
    coordinator_key = keys + '/coordinator.key'
    nas.upload('node-b', keys_dir / 'coordinator.key', coordinator_key)
    nas.run('node-b', f'chmod 600 {shlex.quote(coordinator_key)}', timeout=30)
    print('binaries, jars and Loom identities are in place (' + str(ctx.summary.get('identity_source')) + ')', flush=True)


def prepare_metadata(args, nas, ctx):
    root = args.remote_root
    metadata = root + '/metadata.json'
    coordinator = shlex.quote(args.remote_bin + '/loom-coordinator')
    placements = []
    for owner, center in (('node-a', MAIN_CENTER), ('node-c', NODE_C_CENTER), ('node-d', NODE_D_CENTER)):
        for world in WORLDS:
            for dx in (-1, 0, 1):
                for dz in (-1, 0, 1):
                    placements.append((owner, world, center[0] + dx, center[1] + dz))
    if args.local_coordinator_bin:
        local_metadata = ctx.local_root / 'metadata.json'
        local_bin = str(args.local_coordinator_bin)
        subprocess.run([local_bin, 'init', '--node-id', 'coordinator', '--store', str(local_metadata)],
                       check=True, timeout=60)
        for owner, world, x, z in placements:
            subprocess.run([local_bin, 'set-placement', '--node-id', 'coordinator', '--store', str(local_metadata),
                            '--world', world, '--x', str(x), '--z', str(z), '--owner', owner,
                            '--generation', '1', '--state', 'active'], check=True, timeout=60)
        nas.upload('node-b', local_metadata, metadata)
        print('coordinator placement metadata generated locally and uploaded (3 Regions x 3 dimensions x 3x3)', flush=True)
        return
    commands = [f'{coordinator} init --node-id coordinator --store {shlex.quote(metadata)}']
    for owner, world, x, z in placements:
        commands.append(f'{coordinator} set-placement --node-id coordinator --store {shlex.quote(metadata)} --world {world} --x {x} --z {z} --owner {owner} --generation 1 --state active')
    nas.run('node-b', 'set -e; ' + '; '.join(commands), timeout=300)
    print('coordinator placement metadata initialized for 3 Regions x 3 dimensions x 3x3', flush=True)


def prepare_server_configs(args, nas, ctx):
    root = args.remote_root
    common = root + '/common'
    specs = (
        ('node-a', 'server-a', 'node-a', '100,100', 'flat', True),
        ('node-b', 'server-b', 'node-b', '100,100', 'flat', False),
        ('node-c', 'server-c', 'node-c', '112,100', None, True),
        ('node-d', 'server-d', 'node-d', '124,100', None, True),
    )
    paper_written = {}
    shredded_written = {}
    for node, directory, name, region, level_type, foreground in specs:
        server_dir = root + '/' + directory
        cache = server_dir + '/cache'
        vanilla_link = cache + '/mojang_26.3.jar'
        vanilla_source = common + '/mojang_26.3.jar'
        nas.run(node, f'rm -rf {shlex.quote(server_dir)} && mkdir -p {shlex.quote(cache)}', timeout=60)
        nas.write(node, server_dir + '/eula.txt', 'eula=true' + chr(10))
        nas.write(node, server_dir + '/server.properties', server_properties(args.server_port, level_type))
        shredded_path = server_dir + '/shreddedpaper.yml'
        nas.write(node, shredded_path, shreddedpaper_config(name, region, args.restore_timeout_ms,
                                                            args.batch_commit_enabled, args.batch_max_entries,
                                                            args.batch_max_delay_millis))
        if not nas.exists(node, shredded_path):
            raise RuntimeError(f'{node} shreddedpaper.yml was not created at {shredded_path}')
        shredded_written[node] = shredded_path
        nas.write(node, server_dir + '/bukkit.yml', bukkit_config())
        paper_global_path = server_dir + '/config/paper-global.yml'
        nas.write(node, paper_global_path, paper_global_config(args.paper_io_threads))
        if not nas.exists(node, paper_global_path):
            raise RuntimeError(f'{node} paper-global.yml was not created at {paper_global_path}')
        paper_written[node] = paper_global_path
        nas.run(node, f'ln -sf {shlex.quote(vanilla_source)} {shlex.quote(vanilla_link)}', timeout=30)
        script_name = 'start-' + directory.split('-')[1] + '.sh'
        script_path = root + '/' + script_name
        nas.write(node, script_path, server_script(args.javas[node], common + '/paperclip.jar', server_dir, foreground))
        nas.run(node, f'chmod 700 {shlex.quote(script_path)}', timeout=30)
    ctx.summary['io_threads'] = args.paper_io_threads
    ctx.summary['worker_threads'] = args.paper_io_threads
    ctx.summary['paper_global_config_written'] = {node: {'path': path, 'status': 'written'} for node, path in paper_written.items()}
    ctx.summary['paper_global_config_written_all'] = len(paper_written) == len(NODE_NAMES)
    ctx.summary['paper_global_config'] = {
        'path': 'config/paper-global.yml',
        'io_threads': args.paper_io_threads,
        'worker_threads': args.paper_io_threads,
        'written': dict(paper_written),
        'written_nodes': list(paper_written),
        'all_written': len(paper_written) == len(NODE_NAMES),
        'partial_yaml': True,
        'content_note': 'only chunk-system io-threads/worker-threads are written; Paper fills missing defaults and upgrades _version (validated locally with ShreddedPaper 26.3 / Paper _version 31)',
        'expected_log_line': f'[MoonriseCommon] Paper is using {args.paper_io_threads} worker threads, {args.paper_io_threads} I/O threads',
        'runtime_assertion': 'wait_server_ready asserts every server log contains expected_log_line before READY completes',
    }
    batch = ctx.summary.setdefault('batch_commit', {})
    batch.update({
        'enabled': bool(args.batch_commit_enabled),
        'max_entries': args.batch_max_entries,
        'max_delay_millis': args.batch_max_delay_millis,
        'fields': {
            'world-store-batch-commit-enabled': bool(args.batch_commit_enabled),
            'world-store-batch-max-entries': args.batch_max_entries,
            'world-store-batch-max-delay-millis': args.batch_max_delay_millis,
        },
        'section': 'loom (shreddedpaper.yml)',
        'path': 'shreddedpaper.yml',
        'config_written': {node: {'path': path, 'status': 'written'} for node, path in shredded_written.items()},
        'config_written_all': len(shredded_written) == len(NODE_NAMES),
        'validation': 'ShreddedPaper PR #46 validates world-store-batch-max-entries 1..64 and world-store-batch-max-delay-millis 0..100 even when batch commit is disabled',
        'product_reference': 'logs/m3-jvm-commitbatch-report.md (m3/commit-batch d45af63 / PR #46)',
    })
    ctx.summary['batch_commit_enabled'] = bool(args.batch_commit_enabled)
    ctx.summary['batch_max_entries'] = args.batch_max_entries
    ctx.summary['batch_max_delay_millis'] = args.batch_max_delay_millis
    print(f'server directories, properties, shreddedpaper.yml (batch-commit={bool(args.batch_commit_enabled)} max-entries={args.batch_max_entries} max-delay-ms={args.batch_max_delay_millis}), config/paper-global.yml (io-threads={args.paper_io_threads}, worker-threads={args.paper_io_threads}) and start scripts are written', flush=True)


def start_authority(args, nas, ctx):
    root = args.remote_root
    coordinator = shlex.quote(args.remote_bin + '/loom-coordinator')
    sessions_dir = root + '/player-sessions'
    nas.run('node-b', f'rm -rf {shlex.quote(sessions_dir)}', timeout=60)
    if nas.exists('node-b', sessions_dir):
        raise RuntimeError('failed to remove the old player-session store; legacy format 1 player_data may survive at ' + sessions_dir)
    ctx.summary['player_session_store'] = {
        'path': sessions_dir,
        'clean_before_start': True,
        'format_note': 'directory removed before coordinator startup; legacy format 1 player_data is rejected by Loom PR #50 and must not be present',
    }
    print('node-b player-session store removed and verified absent before coordinator startup (clean sessions.db)', flush=True)
    allow = []
    for node in NODE_NAMES:
        allow.append('--allow-worker')
        allow.append(node + '=' + ctx.peers[node])
    command = ' '.join([coordinator, 'serve-region-authority',
                        '--store', shlex.quote(root + '/leases'),
                        '--world-store', shlex.quote(root + '/journal'),
                        '--player-session-store', shlex.quote(root + '/player-sessions'),
                        '--coordinator-metadata', shlex.quote(root + '/metadata.json'),
                        '--identity', shlex.quote(root + '/keys/coordinator.key'),
                        '--listen', '/ip4/0.0.0.0/udp/0/quic-v1',
                        '--relay', shlex.quote(args.relay_multiaddr),
                        '--hole-punch',
                        '--wait-for-relay', '30s'] + allow)
    log_path = root + '/coordinator.log'
    start_detached(nas, 'node-b', args, command, log_path, root + '/coordinator.pid')
    _, text = nas.wait_log('node-b', log_path, re.compile(r'"relay_address"\s*:\s*"[^"]+"'), 90, 'coordinator relay registration (--wait-for-relay 30s)', offset=0)
    authority = parse_coordinator_relay_address(text, ctx.peers['coordinator'], args.relay_multiaddr, forbidden_hosts=(args.hosts['node-b'],))
    local_udp_port, listen_addresses = parse_coordinator_local_udp_port(text)
    if not nas.pid_alive('node-b', root + '/coordinator.pid'):
        raise RuntimeError('coordinator exited during startup: ' + nas.tail_log('node-b', log_path, 4000))
    sessions_db = sessions_dir + '/sessions.db'
    if not nas.exists('node-b', sessions_db):
        raise RuntimeError('coordinator did not create fresh player-session sessions.db at ' + sessions_db)
    ctx.summary['player_session_store']['sessions_db_created'] = True
    ctx.summary['coordinator_flags'] = {'player_session_store': True, 'coordinator_metadata': True, 'relay': True, 'hole_punch': True, 'wait_for_relay': '30s', 'listen': '/ip4/0.0.0.0/udp/0/quic-v1'}
    ctx.summary['coordinator_listen_addresses'] = listen_addresses
    ctx.summary['coordinator_local_udp_port'] = local_udp_port
    ctx.coordinator_local_udp_port = local_udp_port
    ctx.authority = authority
    ctx.summary['authority'] = authority
    ctx.summary['authority_transport'] = 'loom-relay-circuit'
    ctx.summary['coordinator_relay_address'] = authority
    local_authority = bool(getattr(args, 'node_b_local_authority', False))
    if local_authority:
        loopback_authority = coordinator_loopback_direct_address(local_udp_port, ctx.peers['coordinator'])
        validate_loopback_direct_address(loopback_authority, local_udp_port, ctx.peers['coordinator'], forbidden_hosts=tuple(args.hosts.values()))
        ctx.node_b_loopback_authority = loopback_authority
        ctx.summary['node_b_authority_mode'] = 'loopback-direct'
        ctx.summary['node_b_authority'] = loopback_authority
        ctx.summary['node_b_authority_transport'] = 'loopback-direct'
        ctx.summary['coordinator_loopback_direct_address'] = loopback_authority
        ctx.summary['coordinator_direct_authority_used'] = True
        ctx.summary['coordinator_direct_authority_used_by'] = ['node-b']
        ctx.summary['node_b_local_authority_note'] = ('same-host optimization only: node-b sidecar dials coordinator loopback direct address; '
                                                       'node-a/node-c/node-d sidecars still use the coordinator relay circuit; node-b sidecar keeps '
                                                       '--relay/--hole-punch and still registers with the relay; independent of relay fallback verification')
        print(f'node-b sidecar authority mode: loopback-direct ({loopback_authority})', flush=True)
    else:
        loopback_authority = None
        ctx.node_b_loopback_authority = None
        ctx.summary['node_b_authority_mode'] = 'relay'
        ctx.summary['node_b_authority'] = authority
        ctx.summary['node_b_authority_transport'] = 'loom-relay-circuit'
        ctx.summary['coordinator_direct_authority_used'] = False
        ctx.summary['coordinator_direct_authority_used_by'] = []
        ctx.summary['node_b_local_authority_note'] = 'disabled; all four sidecars use the coordinator relay circuit'
    no_easytier = '10.126.126.' not in authority and args.hosts['node-b'] not in authority
    if loopback_authority:
        no_easytier = no_easytier and '10.126.126.' not in loopback_authority and not any(host in loopback_authority for host in args.hosts.values())
    if not no_easytier:
        raise RuntimeError('a Loom authority address contains an EasyTier management host')
    ctx.summary['no_easytier_loom_addresses'] = True
    print(f'coordinator authority (loom relay circuit): {authority}', flush=True)


def start_sidecars(args, nas, ctx):
    root = args.remote_root
    sidecar = shlex.quote(args.remote_bin + '/loom-sidecar')
    local_authority = bool(getattr(args, 'node_b_local_authority', False))
    if local_authority:
        loopback_authority = getattr(ctx, 'node_b_loopback_authority', None)
        if not loopback_authority:
            raise RuntimeError('--node-b-local-authority requested but the coordinator loopback direct authority was not prepared')
        local_udp_port = getattr(ctx, 'coordinator_local_udp_port', None) or ctx.summary.get('coordinator_local_udp_port')
        if not local_udp_port:
            raise RuntimeError('--node-b-local-authority requires the parsed coordinator local UDP port')
        validate_loopback_direct_address(loopback_authority, local_udp_port, ctx.peers['coordinator'], forbidden_hosts=tuple(args.hosts.values()))
    else:
        loopback_authority = None
    sidecar_authorities = {}
    for node in NODE_NAMES:
        authority = loopback_authority if (local_authority and node == 'node-b') else ctx.authority
        sidecar_authorities[node] = authority
        identity = shlex.quote(root + '/keys/' + node + '.key')
        command = ' '.join([sidecar, '--identity', identity, '--node-id', node,
                            '--authority', shlex.quote(authority), '--player-sessions',
                            '--relay', shlex.quote(args.relay_multiaddr), '--hole-punch',
                            '--wait-for-relay', '30s', '--authority-timeout', SIDECAR_AUTHORITY_TIMEOUT,
                            '--listen', '/ip4/0.0.0.0/udp/0/quic-v1', '--grpc', '127.0.0.1:50051'])
        start_detached(nas, node, args, command, root + '/sidecar.log', root + '/sidecar.pid')
    sidecar_relay = {}
    sidecar_missing = []
    for node in NODE_NAMES:
        log_path = root + '/sidecar.log'
        nas.wait_log(node, log_path, re.compile(r'grpc_address'), 90, f'{node} sidecar startup (--wait-for-relay 30s)', offset=0)
        if not nas.pid_alive(node, root + '/sidecar.pid'):
            raise RuntimeError(f'{node} sidecar exited during startup: ' + nas.tail_log(node, log_path, 3000))
        text = nas.read_log(node, log_path)
        info = parse_sidecar_startup(text, ctx.peers[node], args.relay_multiaddr, forbidden_hosts=(args.hosts[node],))
        if info['relay_address'] is None:
            sidecar_missing.append(node)
        sidecar_relay[node] = info
    ctx.summary['sidecar_relay_addresses'] = sidecar_relay
    ctx.summary['sidecars_relay_registered'] = [node for node in NODE_NAMES if sidecar_relay[node]['relay_registered']]
    ctx.summary['sidecars_relay_missing'] = sidecar_missing
    ctx.summary['sidecar_authorities'] = sidecar_authorities
    ctx.summary['sidecar_authority'] = ctx.authority
    ctx.summary['sidecar_relay_authority_nodes'] = [node for node in NODE_NAMES if sidecar_authorities[node] == ctx.authority]
    ctx.summary['sidecar_authority_matches_coordinator_relay'] = all(sidecar_authorities[node] == ctx.authority for node in NODE_NAMES)
    ctx.summary['node_b_authority_mode'] = 'loopback-direct' if local_authority else 'relay'
    ctx.summary['node_b_authority'] = sidecar_authorities['node-b']
    ctx.summary['node_b_relay_registration_preserved'] = True
    ctx.summary['node_b_relay_registered'] = bool(sidecar_relay['node-b']['relay_registered'])
    ctx.summary['sidecar_flags_runtime'] = {'authority': ctx.authority, 'authorities': sidecar_authorities,
                                             'relay': args.relay_multiaddr, 'hole_punch': True, 'wait_for_relay': '30s',
                                             'authority_timeout': SIDECAR_AUTHORITY_TIMEOUT,
                                             'node_b_authority_mode': ctx.summary['node_b_authority_mode']}
    no_easytier = True
    checked_addresses = [ctx.authority] + list(sidecar_authorities.values())
    for info in sidecar_relay.values():
        if info['relay_address']:
            checked_addresses.append(info['relay_address'])
    for address in checked_addresses:
        if '10.126.126.' in address or any(host and host != '127.0.0.1' and host in address for host in args.hosts.values()):
            no_easytier = False
    if not no_easytier:
        raise RuntimeError('a Loom authority or relay address contains an EasyTier management host: ' + json.dumps(checked_addresses))
    ctx.summary['no_easytier_loom_addresses'] = True
    if sidecar_missing:
        ctx.summary['sidecar_relay_warning'] = 'sidecar startup JSON lacked relay_address for: ' + ', '.join(sidecar_missing)
        print('WARNING: sidecar startup JSON lacked relay_address for: ' + ', '.join(sidecar_missing), flush=True)
    print('four sidecars are ready with player-session authority proxy (node_b_authority_mode=' + ctx.summary['node_b_authority_mode'] + ')', flush=True)


def start_initial_servers(args, nas, ctx):
    root = args.remote_root
    started = time.monotonic()
    specs = (('node-a', 'server-a', 'start-a.sh'), ('node-c', 'server-c', 'start-c.sh'), ('node-d', 'server-d', 'start-d.sh'))
    for node, directory, script in specs:
        script_path = root + '/' + script
        server_dir = root + '/' + directory
        start_detached(nas, node, args, f'bash {shlex.quote(script_path)}', server_dir + '/launcher.log', server_dir + '/launcher.pid')
    for node, directory, script in specs:
        wait_server_ready(args, nas, node, directory, node, 300)
        ctx.summary['timings'][node + '_ready_seconds'] = round(time.monotonic() - started, 1)
        ctx.summary['checks'].append(node + ':READY:27targets')
    print('node-a, node-c and node-d servers are READY', flush=True)


def set_world_spawn_point(nas, args, node, directory, spawn_block, token):
    log_path = args.remote_root + '/' + directory + '/server.log'
    mark = nas.log_mark(node, log_path)
    send_console(nas, node, args, directory,
                 f'execute in minecraft:overworld run setworldspawn {spawn_block[0]} {spawn_block[1]} {spawn_block[2]}')
    send_console(nas, node, args, directory, f'say {token}')
    nas.wait_log(node, log_path, re.compile(re.escape(token) + r'\b'), 30, f'{token} world spawn confirmation', offset=mark)


def setup_node_a_world(args, nas, ctx):
    root = args.remote_root
    log_path = root + '/server-a/server.log'
    if args.player_count > 1:
        platform_commands = (
            'execute in minecraft:overworld run fill 12800 100 12800 12815 100 12815 minecraft:stone',
            'execute in minecraft:overworld run fill 12800 101 12800 12815 103 12815 minecraft:air',
        )
    else:
        platform_commands = (
            'execute in minecraft:overworld run fill 12802 100 12802 12806 100 12806 minecraft:stone',
            'execute in minecraft:overworld run fill 12802 101 12802 12806 103 12806 minecraft:air',
        )
    commands = (
        'execute in minecraft:overworld run gamerule respawn_radius 0',
        'execute in minecraft:overworld run forceload add 12800 12800 12815 12815',
        'execute in minecraft:overworld run setworldspawn 12804 101 12804',
    ) + platform_commands
    for command in commands:
        send_console(nas, 'node-a', args, 'server-a', command)
        time.sleep(0.8)
    mark = nas.log_mark('node-a', log_path)
    started = time.monotonic()
    send_console(nas, 'node-a', args, 'server-a', 'save-all flush')
    nas.wait_log('node-a', log_path, re.compile(r'Saved the game'), 180, 'node-a platform save completion', offset=mark)
    nas.wait_log('node-a', log_path, commit_pattern(MAIN_CENTER, 800, 800), 120, 'node-a platform CHUNK_DATA commit', offset=mark)
    ctx.summary['timings']['node_a_platform_save_seconds'] = round(time.monotonic() - started, 1)
    print('node-a platform ready and committed', flush=True)


def record_node_cd_stop(ctx, stop_report):
    workload = ctx.summary.get('node_cd_workload')
    if isinstance(workload, dict) and isinstance(workload.get('nodes'), dict):
        for node in ('node-c', 'node-d'):
            if node in workload['nodes']:
                workload['nodes'][node]['stop'] = stop_report.get(node)
    ctx.summary['node_cd_stop'] = {node: stop_report.get(node) for node in ('node-c', 'node-d')}


def setup_node_cd(args, nas, ctx):
    timeout = args.node_cd_workload_timeout
    if args.skip_node_cd_workload:
        ctx.summary['node_cd_workload_skipped'] = True
        ctx.summary['node_cd_workload'] = {
            'skipped': True, 'timeout_seconds': timeout,
            'note': '--skip-node-cd-workload; node-c/node-d still start, must stay alive, and placement/cleanup checks remain active',
        }
        print('node-c/node-d write workload skipped by flag; liveness and placement checks remain active', flush=True)
        return
    root = args.remote_root
    specs = (
        ('node-c', 'server-c', NODE_C_BLOCK, NODE_C_CENTER, (896, 800)),
        ('node-d', 'server-d', NODE_D_BLOCK, NODE_D_CENTER, (992, 800)),
    )
    started = time.monotonic()
    node_results = {}
    for node, directory, block, center, chunk in specs:
        node_started = time.monotonic()
        log_path = root + '/' + directory + '/server.log'
        prepare_started = time.monotonic()
        send_console(nas, node, args, directory, f'forceload add {block[0]} {block[2]}')
        time.sleep(2)
        send_console(nas, node, args, directory, f'setblock {block[0]} {block[1]} {block[2]} stone')
        time.sleep(1)
        prepare_seconds = round(time.monotonic() - prepare_started, 1)
        save_mark = nas.log_mark(node, log_path)
        save_started = time.monotonic()
        send_console(nas, node, args, directory, 'save-all flush')
        nas.wait_log(node, log_path, re.compile(r'Saved the game'), timeout, f'{node} workload save completion', offset=save_mark)
        saved_seconds = round(time.monotonic() - save_started, 1)
        nas.wait_log(node, log_path, commit_pattern(center, chunk[0], chunk[1]), timeout, f'{node} CHUNK_DATA commit', offset=save_mark)
        commit_seconds = round(time.monotonic() - save_started, 1)
        total_seconds = round(time.monotonic() - node_started, 1)
        node_results[node] = {
            'block': list(block),
            'region': f'{center[0]},{center[1]}',
            'chunk': list(chunk),
            'timeout_seconds': timeout,
            'prepare_seconds': prepare_seconds,
            'save_all_to_saved_seconds': saved_seconds,
            'save_all_to_commit_seconds': commit_seconds,
            'commit_marker_wait_seconds': round(max(0.0, commit_seconds - saved_seconds), 1),
            'total_seconds': total_seconds,
        }
        ctx.summary['timings'][node + '_workload_seconds'] = total_seconds
        ctx.summary['timings'][node + '_workload_save_seconds'] = saved_seconds
        ctx.summary['timings'][node + '_workload_commit_seconds'] = commit_seconds
        print(f'{node} workload committed region={center[0]},{center[1]} save_all_to_commit={commit_seconds}s total={total_seconds}s', flush=True)
    total = round(time.monotonic() - started, 1)
    ctx.summary['timings']['node_cd_workload_seconds'] = total
    ctx.summary['node_cd_workload'] = {
        'skipped': False,
        'timeout_seconds': timeout,
        'total_seconds': total,
        'nodes': node_results,
        'note': 'each node-c/node-d places one stone block, runs save-all flush, and waits for Saved the game + its CHUNK_DATA commit marker using --node-cd-workload-timeout; stop timing is attached by cleanup as node_cd_workload.nodes[*].stop and summary.node_cd_stop',
    }
    print(f'node-c and node-d committed their own Regions (timeout={timeout}s total={total}s)', flush=True)


def create_client(args, ctx, name, port, spawn, target, log_name):
    gradle = GAMEPLAY.gradle_prefix()
    log_path = ctx.local_root / log_name
    client = GAMEPLAY.ClientProcess(GAMEPLAY.client_command(gradle, port, name, spawn, target),
                                    GAMEPLAY.REPO_ROOT, log_path, name)
    ctx.clients.append(client)
    ctx.client_logs.append(log_name)
    return client


def client_wait_ready(client, spec, timeout=900):
    line = client.wait_for_text('LOOM_REAL_PLAYER READY', timeout)
    match = CLIENT_READY_RE.search(line)
    if not match:
        raise RuntimeError(f'{spec["name"]}: could not parse client READY line: ' + line.strip())
    name = match.group(1)
    uuid = match.group(2)
    if name != spec['name']:
        raise RuntimeError(f'client READY name {name!r} != expected {spec["name"]!r}: ' + line.strip())
    if uuid.lower() != spec['uuid'].lower():
        raise RuntimeError(f'client {name} READY UUID {uuid} != expected offline UUID {spec["uuid"]}: ' + line.strip())
    return {'line': line, 'name': name, 'uuid': uuid}


def client_wait_placed(client, spec, target, timeout=300):
    line = client.wait_for_text('LOOM_REAL_PLAYER PLACED', timeout)
    print('client: ' + line.strip(), flush=True)
    match = CLIENT_PLACED_RE.search(line)
    if not match:
        raise RuntimeError(f'{spec["name"]}: could not parse client PLACED line: ' + line.strip())
    name = match.group(1)
    placed = (int(match.group(2)), int(match.group(3)), int(match.group(4)))
    if name != spec['name']:
        raise RuntimeError(f'client {spec["name"]} PLACED with unexpected name {name}: ' + line.strip())
    if placed != tuple(target):
        raise RuntimeError(f'client {name} placed {placed} != {tuple(target)}')
    return {'line': line, 'placed': placed, 'name': name}


def client_disconnect(client, spec, timeout=120):
    client.assert_no_token('LOOM_REAL_PLAYER ERROR', 'active session')
    client.send_line('')
    line = client.wait_for_text('LOOM_REAL_PLAYER DISCONNECTED', timeout)
    print('client: ' + line.strip(), flush=True)
    match = re.search(r'LOOM_REAL_PLAYER DISCONNECTED\b.*?\bname=(\S+)', line)
    if not match or match.group(1) != spec['name']:
        raise RuntimeError(f'client {spec["name"]} DISCONNECTED with unexpected name: ' + line.strip())
    code = client.wait_exit(timeout)
    if code != 0:
        raise RuntimeError(f'client {spec["name"]} failed with exit code {code}')
    client.assert_no_token('LOOM_REAL_PLAYER ERROR', 'completed session')
    return {'line': line, 'name': spec['name']}


def run_client_a(args, nas, ctx):
    if not ctx.players:
        prepare_players(args, ctx)
    tunnel = Tunnel(nas, 'node-a', free_port(), args.server_port, ctx.local_root / 'tunnel-node-a.log')
    ctx.tunnels.append(tunnel)
    wait_tunnel_ready(tunnel)
    started = time.monotonic()
    clients = []
    if args.player_count == 1:
        ctx.players[0]['world_spawn_set'] = True
    for spec, player in zip(ctx.player_specs, ctx.players):
        if args.player_count > 1:
            token = f'NAS_MULTI_WORLD_SPAWN_P{spec["index"] + 1}'
            set_world_spawn_point(nas, args, 'node-a', 'server-a', spec['spawn_block'], token)
            player['world_spawn_set'] = True
        log_name = client_log_name('a', spec['index'], spec['name'], args.player_count)
        client = create_client(args, ctx, spec['name'], tunnel.local_port, spec['spawn'], spec['target_a'], log_name)
        ready = client_wait_ready(client, spec, 900)
        print('client: ' + ready['line'].strip(), flush=True)
        clients.append(client)
    placed_results = parallel_map(
        'node-a client PLACED',
        lambda pair: client_wait_placed(pair[0], pair[1], pair[2]['target_a'], 300),
        list(zip(clients, ctx.player_specs, ctx.players)),
    )
    for spec, player, result in zip(ctx.player_specs, ctx.players, placed_results):
        player['client_a'] = {'name': spec['name'], 'uuid': spec['uuid'],
                              'placed': list(result['placed']), 'expected_spawn': list(spec['spawn'])}
    parallel_map(
        'node-a client DISCONNECTED',
        lambda pair: client_disconnect(pair[0], pair[1], 120),
        list(zip(clients, ctx.player_specs)),
    )
    ctx.summary['timings']['client_a_seconds'] = round(time.monotonic() - started, 1)
    update_legacy_single_summary(ctx)
    for player in ctx.players:
        placed = tuple(player['client_a']['placed'])
        if args.player_count == 1:
            print(f'client A uuid={player["uuid"]} placed={placed}', flush=True)
        else:
            print(f'client A {player["name"]} uuid={player["uuid"]} placed={placed}', flush=True)


def verify_node_a_session_ownership(args, nas, ctx):
    root = args.remote_root
    log_path = root + '/server-a/server.log'
    deadline = time.monotonic() + 60
    pending = {player['uuid']: player for player in ctx.players}
    while pending:
        text = nas.read_log('node-a', log_path)
        for uuid, player in list(pending.items()):
            tag = player_tag(player)
            failures = parse_player_failures(text, uuid)
            if failures:
                raise RuntimeError(f'node-a reported a fencing/failure event for {tag}: {failures[-1]}')
            owned = parse_session_owned(text, uuid)
            if owned:
                raise RuntimeError(f'node-a logged SESSION_OWNED for {tag} although the authority was supposed to be clean; player session pre-existed: ' + owned[-1]['line'])
            claimed = parse_claimed(text, uuid)
            if claimed:
                raise RuntimeError(f'node-a logged LOOM_PLAYER_DATA_CLAIMED for {tag} instead of SESSION_ACQUIRED. CLAIMED is only the branch for an existing player_data record without a session; a clean sessions.db acceptance must produce SESSION_ACQUIRED epoch=1: ' + claimed[-1]['line'])
            acquired = parse_session_acquired(text, uuid)
            if not acquired:
                continue
            event = acquired[-1]
            if event['epoch'] != 1 or event['node'] != 'node-a':
                raise RuntimeError(f'node-a SESSION_ACQUIRED has unexpected epoch/node for {tag}: ' + event['line'])
            player['session_ownership'] = {
                'branch': 'acquired',
                'epoch': event['epoch'],
                'node': event['node'],
                'line': event['line'],
                'note': 'new player on clean sessions.db: Query NOT_FOUND -> QueryPlayerData NOT_FOUND -> Acquire(epoch=1); CLAIMED is the stale-data branch and is rejected for this clean-run acceptance',
            }
            pending.pop(uuid)
        if pending:
            if time.monotonic() >= deadline:
                names = ', '.join(player['name'] for player in pending.values())
                raise RuntimeError(f'timed out waiting for node-a SESSION_ACQUIRED for: {names}; log tail:\n' + text[-4000:])
            time.sleep(0.5)
    text = nas.read_log('node-a', log_path)
    for player in ctx.players:
        tag = player_tag(player)
        owned = parse_session_owned(text, player['uuid'])
        if owned:
            raise RuntimeError(f'node-a logged SESSION_OWNED for {tag} despite a clean sessions.db: ' + owned[-1]['line'])
        claimed = parse_claimed(text, player['uuid'])
        if claimed:
            raise RuntimeError(f'node-a logged CLAIMED for {tag} despite a clean sessions.db: ' + claimed[-1]['line'])
    update_legacy_single_summary(ctx)
    if len(ctx.players) == 1:
        ctx.summary['checks'].append('node-a:session:acquired:epoch=1')
        print('node-a session ownership acquired epoch=1 node=node-a for ' + player_tag(ctx.players[0]), flush=True)
    else:
        for player in ctx.players:
            ctx.summary['checks'].append('node-a:session:acquired:epoch=1:' + player['name'])
        print(f'node-a session ownership acquired epoch=1 node=node-a for {len(ctx.players)} players', flush=True)


def wait_player_data_published(args, nas, ctx):
    root = args.remote_root
    log_path = root + '/server-a/server.log'
    mark = nas.log_mark('node-a', log_path)
    started = time.monotonic()
    send_console(nas, 'node-a', args, 'server-a', 'save-all flush')
    nas.wait_log('node-a', log_path, re.compile(r'Saved the game'), 180, 'node-a player save completion', offset=mark)
    nas.wait_log('node-a', log_path, commit_pattern(MAIN_CENTER, 800, 800), 120, 'node-a player chunk commit', offset=mark)
    deadline = time.monotonic() + 120
    pending = {player['uuid']: player for player in ctx.players}
    while pending:
        text = nas.read_log('node-a', log_path)
        for uuid, player in list(pending.items()):
            tag = player_tag(player)
            failures = parse_player_failures(text, uuid)
            if failures:
                raise RuntimeError(f'node-a reported a fencing/failure event for {tag}: {failures[-1]}')
            events = [event for event in parse_published(text, uuid) if event['source'] == 'node-a']
            if not events:
                continue
            event = validate_node_a_published_event(events[0], player)
            skips = parse_restore_skipped(text, uuid)
            player['node_a_publish'] = event
            player['node_a_restore_skipped_reasons'] = [skip['reason'] for skip in skips]
            player.update({
                'published_version': event['version'],
                'published_source': event['source'],
                'published_owner': event['owner'],
                'published_session_epoch': event['sessionEpoch'],
                'published_size': event['size'],
                'published_checksum': event['checksum'],
                'published_retry': event['retry'],
                'published_region': event['region'],
            })
            pending.pop(uuid)
        if pending:
            if time.monotonic() >= deadline:
                names = ', '.join(player['name'] for player in pending.values())
                raise RuntimeError(f'timed out waiting for node-a player-data publication for: {names}; log tail:\n' + text[-4000:])
            time.sleep(0.5)
    text = nas.read_log('node-a', log_path)
    checksums = [player['node_a_publish']['checksum'] for player in ctx.players]
    if len(set(checksums)) != len(checksums):
        raise RuntimeError('two players published the same node-a snapshot checksum; player snapshots are not independent: ' + str(checksums))
    for player in ctx.players:
        tag = player_tag(player)
        failures = parse_player_failures(text, player['uuid'])
        if failures:
            raise RuntimeError(f'node-a reported a fencing/failure event for {tag}: {failures[-1]}')
        files = hash_player_files(nas, 'node-a', args, 'server-a', player['uuid'])
        validate_player_files(files, player['uuid'], 'node-a')
        player['node_a_files'] = files
    file_key_sets = [(player['name'], set(player['node_a_files'])) for player in ctx.players]
    for left in range(len(file_key_sets)):
        for right in range(left + 1, len(file_key_sets)):
            overlap = file_key_sets[left][1] & file_key_sets[right][1]
            if overlap:
                raise RuntimeError(f'player file sets overlap between {file_key_sets[left][0]} and {file_key_sets[right][0]}: ' + str(sorted(overlap)))
    ctx.summary['timings']['node_a_save_publish_seconds'] = round(time.monotonic() - started, 1)
    update_legacy_single_summary(ctx)
    for player in ctx.players:
        event = player['node_a_publish']
        print(f'node-a published player {player["name"]} snapshot version={event["version"]} source={event["source"]} owner={event["owner"]} sessionEpoch={event["sessionEpoch"]} region={event["region"]} checksum={event["checksum"]}', flush=True)


def start_supervisor(args, nas, ctx):
    root = args.remote_root
    start_b = root + '/start-b.sh'
    server_b_log = root + '/server-b/server.log'
    key = args.supervisor_key
    target_a = args.ssh_user + '@' + args.hosts['node-a']
    pid_a = shlex.quote(root + '/server-a/server.pid')
    check_a = ['ssh', '-i', key, '-p', str(args.ssh_port), '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=no',
               '-o', 'UserKnownHostsFile=/dev/null', '-o', 'ConnectTimeout=5', target_a,
               f'kill -0 $(cat {pid_a})']
    check_b = ['sh', '-c', f'grep -q LOOM_WORLDSTORE_ONLINE_READY {shlex.quote(server_b_log)}']
    config = {
        'metadata_path': root + '/metadata.json',
        'coordinator_node_id': 'coordinator',
        'check_interval_millis': 1000,
        'failure_threshold': 2,
        'ready_timeout_millis': 180000,
        'command_timeout_millis': 15000,
        'units': [{
            'name': 'main-region',
            'worlds': list(WORLDS),
            'x': MAIN_CENTER[0],
            'z': MAIN_CENTER[1],
            'nodes': [
                {'id': 'node-a', 'check': check_a},
                {'id': 'node-b', 'check': check_b, 'start': ['bash', start_b]},
            ],
        }],
    }
    nas.write('node-b', root + '/failover.json', json.dumps(config, indent=2) + '\n')
    failover_bin = shlex.quote(args.remote_bin + '/loom-failover')
    config_path = shlex.quote(root + '/failover.json')
    start_detached(nas, 'node-b', args, f'{failover_bin} --config {config_path}', root + '/failover.log', root + '/failover.pid')
    time.sleep(2)
    if not nas.pid_alive('node-b', root + '/failover.pid'):
        raise RuntimeError('loom-failover supervisor exited immediately: ' + nas.tail_log('node-b', root + '/failover.log', 4000))
    print('loom-failover supervisor started on node-b', flush=True)


def start_rpo_online_clients(args, nas, ctx):
    if not args.fault_rpo_online_kill:
        return
    tunnel = node_tunnel(ctx, 'node-a')
    root = args.remote_root
    log_path = root + '/server-a/server.log'
    clients = []
    log_names = []
    for spec, player in zip(ctx.player_specs, ctx.players):
        log_name = client_log_name('a-rpo', spec['index'], spec['name'], args.player_count)
        log_names.append(log_name)
        client = create_client(args, ctx, spec['name'], tunnel.local_port, spec['saved_position'], spec['rpo_target'], log_name)
        clients.append(client)
    ready_results = parallel_map('rpo-online client READY', lambda pair: client_wait_ready(pair[0], pair[1], 900), list(zip(clients, ctx.player_specs)))
    for result in ready_results:
        print('client: ' + result['line'].strip(), flush=True)
    placed_results = parallel_map('rpo-online client PLACED', lambda pair: client_wait_placed(pair[0], pair[1], pair[1]['rpo_target'], 300), list(zip(clients, ctx.player_specs)))
    records = []
    for spec, player, client, result, log_name in zip(ctx.player_specs, ctx.players, clients, placed_results, log_names):
        process = getattr(client, 'process', None)
        if process is not None and process.poll() is not None:
            raise RuntimeError(f'rpo client {spec["name"]} exited before SIGKILL')
        client.assert_no_token('LOOM_REAL_PLAYER ERROR', 'rpo online hold')
        records.append({'client': client, 'spec': spec, 'player': player, 'log': log_name,
                        'placed': list(result['placed']),
                        'expected_spawn': list(spec['saved_position']),
                        'rpo_position': [spec['rpo_target'][0] - 0.5, 101.0, spec['rpo_target'][2] - 0.5]})
    ctx.rpo_clients = records
    text = nas.read_log('node-a', log_path)
    baseline = {}
    for record in records:
        spec = record['spec']
        player = record['player']
        uuid = player['uuid']
        failures = parse_player_failures(text, uuid)
        if failures:
            raise RuntimeError(f'node-a reported fencing/failure during RPO online hold for {player_tag(player)}: {failures[-1]}')
        events = [event for event in parse_published(text, uuid) if event['source'] == 'node-a']
        if not events:
            raise RuntimeError(f'no baseline node-a PUBLISHED event for {player_tag(player)} before RPO SIGKILL')
        latest = events[-1]
        base = player['node_a_publish']
        if latest['version'] != base['version'] or latest['checksum'] != base['checksum']:
            raise RuntimeError(f'node-a published new player data while RPO client remained online for {player_tag(player)}; latest={latest} baseline={base}')
        baseline[spec['name']] = {'version': latest['version'], 'checksum': latest['checksum'], 'size': latest['size'], 'line': latest['line']}
    fi = ctx.summary.setdefault('fault_injection', {}).setdefault('rpo_online_kill', {})
    fi.update({
        'enabled': True,
        'verified': False,
        'mode': 'players-online-without-save-all-then-sigkill',
        'kill_signal': 'SIGKILL',
        'target_node': 'node-a',
        'rpo_zero_claimed': False,
        'online_unsaved_clients': [{
            'name': record['spec']['name'],
            'uuid': record['player']['uuid'],
            'log': record['log'],
            'rpo_target': list(record['spec']['rpo_target']),
            'rpo_position_after_place': record['rpo_position'],
            'baseline_published': baseline[record['spec']['name']],
        } for record in records],
        'baseline_published': baseline,
        'note': 'players stayed online after the last successful PUBLISHED snapshot without save-all; node-a is SIGKILLed so unsaved in-memory player progress is expected to be lost (RPO is non-zero); node-b must restore the last PUBLISHED snapshot; this run does not claim RPO=0',
    })
    ctx.summary['checks'].append(f'fault:rpo-online-kill:online-before-kill:players={len(records)}')
    print(f'fault rpo: {len(records)} player(s) online and unsaved after last PUBLISHED; ready for SIGKILL', flush=True)


def verify_rpo_online_kill(args, nas, ctx):
    if not args.fault_rpo_online_kill:
        return
    fi = ctx.summary.setdefault('fault_injection', {}).setdefault('rpo_online_kill', {})
    records = getattr(ctx, 'rpo_clients', None) or []
    if not records:
        raise RuntimeError('fault rpo-online-kill requested but no online RPO clients were recorded')
    log_path = args.remote_root + '/server-b/server.log'
    per_player = {}
    for record in records:
        spec = record['spec']
        player = record['player']
        uuid = player['uuid']
        baseline = player['node_a_publish']
        restored = player['restored']
        republished = player['republished']
        if restored['version'] != baseline['version'] or restored['checksum'] != baseline['checksum'] or restored['source'] != baseline['source']:
            raise RuntimeError(f'RPO boundary violated for {player_tag(player)}: restored={restored} last_published={baseline}')
        if restored['sessionEpoch'] != 2:
            raise RuntimeError(f'RPO restored sessionEpoch unexpected for {player_tag(player)}: {restored}')
        token_air = f'NAS_FAULT_RPO_AIR_P{spec["index"] + 1}'
        token_nonair = f'NAS_FAULT_RPO_NONAIR_P{spec["index"] + 1}'
        mark = nas.log_mark('node-b', log_path)
        x, y, z = spec['rpo_target']
        send_console(nas, 'node-b', args, 'server-b', f'execute in minecraft:overworld if block {x} {y} {z} minecraft:air run say {token_air}')
        send_console(nas, 'node-b', args, 'server-b', f'execute in minecraft:overworld unless block {x} {y} {z} minecraft:air run say {token_nonair}')
        match, segment = nas.wait_log('node-b', log_path, re.compile(r'(' + re.escape(token_air) + r'|' + re.escape(token_nonair) + r')\b'), 60, f'RPO unsaved block status {spec["name"]}', offset=mark)
        status = 'air' if token_air in match.group(1) else 'non_air'
        rpo_position = record['rpo_position']
        restored_spawn = list(spec['saved_position'])
        position_changed = any(abs(rpo_position[i] - restored_spawn[i]) > 0.01 for i in range(3))
        per_player[spec['name']] = {
            'name': spec['name'], 'uuid': uuid,
            'last_published_version_before_kill': baseline['version'],
            'last_published_checksum_before_kill': baseline['checksum'],
            'last_published_source_before_kill': baseline['source'],
            'last_published_size_before_kill': baseline['size'],
            'restored_version': restored['version'],
            'restored_checksum': restored['checksum'],
            'restored_source': restored['source'],
            'restored_size': restored['size'],
            'restored_session_epoch': restored['sessionEpoch'],
            'republished_version': republished['version'],
            'last_published_equals_restored': True,
            'authority_snapshot_identity_matches': True,
            'file_validation_basis': player.get('files_match_basis'),
            'file_validation': player.get('file_validation'),
            'node_a_baseline_files_informational': player.get('node_a_files'),
            'node_b_restored_files': player.get('node_b_files'),
            'files_byte_equal_to_node_a_baseline': player.get('files_byte_equal_to_node_a_baseline'),
            'byte_equality_asserted': bool((player.get('file_validation') or {}).get('byte_equality_asserted', False)),
            'world_remap': player.get('world_remap'),
            'kill_time_node_a_files_compared': False,
            'unsaved_rpo_target': list(spec['rpo_target']),
            'rpo_client_position_after_place': rpo_position,
            'restored_client_expected_spawn': restored_spawn,
            'unsaved_player_position_lost': bool(position_changed),
            'unsaved_block_status_on_node_b': status,
            'unsaved_block_observed_lost': status == 'air',
            'rpo_zero_claimed': False,
            'rpo_boundary_note': (f"RPO is the last successfully PUBLISHED snapshot (version {baseline['version']} source {baseline['source']} checksum {baseline['checksum']}); "
                                  'node-b RESTORED metadata matches it, while player progress while online after that publish and before SIGKILL is not durable and may be lost; '
                                  'restored files are validated by authority snapshot identity + three-file/marker checks, not by byte equality with kill-time node-a files; this run does not claim RPO=0'),
        }
    fi.update({
        'enabled': True, 'verified': True, 'players': per_player,
        'rpo_zero_claimed': False,
        'note': 'SIGKILL while players were online without save-all; node-b restored the last PUBLISHED version and client reconnects were verified against it; restored files are validated against the last PUBLISHED/authority snapshot identity + three files + local marker (byte equality with node-a baseline is informational only; kill-time node-a live files are never compared); unsaved progress is not claimed durable (RPO non-zero)',
    })
    update_legacy_single_summary(ctx)
    ctx.summary['checks'].append(f'fault:rpo-online-kill:restored-last-published:players={len(per_player)}')
    print(f'fault rpo verified: {len(per_player)} player(s) restored to last PUBLISHED snapshot; RPO non-zero', flush=True)


def disrupt_rpo_clients(ctx):
    rpo_clients = getattr(ctx, 'rpo_clients', None) or []
    if not rpo_clients:
        return []
    time.sleep(1.0)
    disrupted = []
    for record in rpo_clients:
        client = record['client']
        process = getattr(client, 'process', None)
        code_before = process.poll() if process is not None else None
        alive_before_close = code_before is None
        text_tail = ''
        try:
            text_method = getattr(client, 'text', None)
            if callable(text_method):
                text_tail = text_method()[-500:]
        except Exception:
            pass
        close_error = None
        try:
            client.close()
        except Exception as exception:
            close_error = str(exception)
        code_after = process.poll() if process is not None else None
        exit_code = code_before if code_before is not None else code_after
        disrupted.append({'name': record['spec']['name'], 'uuid': record['player']['uuid'],
                          'log': record['log'], 'exit_code_after_kill': exit_code,
                          'alive_after_kill_before_close': alive_before_close,
                          'close_error': close_error, 'client_error_tail': text_tail})
    fi = ctx.summary.setdefault('fault_injection', {}).setdefault('rpo_online_kill', {})
    fi['disrupted_clients'] = disrupted
    fi['kill_observed_at'] = time.strftime('%Y-%m-%dT%H:%M:%S%z')
    print(f'fault rpo: closed/disrupted {len(disrupted)} online client(s) after SIGKILL', flush=True)
    return disrupted


def kill_node_a_and_wait_failover(args, nas, ctx):
    root = args.remote_root
    server_a_log = root + '/server-a/server.log'
    server_b_log = root + '/server-b/server.log'
    pid_a = shlex.quote(root + '/server-a/server.pid')
    kill_started = time.monotonic()
    nas.run('node-a', f'kill -9 $(cat {pid_a})', timeout=30)
    disrupt_rpo_clients(ctx)
    nas.wait_log('node-b', root + '/failover.log', re.compile(r'failed over from node-a to node-b\b'), 300,
                 'supervisor failover to node-b', offset=0)
    failover_seconds = round(time.monotonic() - kill_started, 1)
    ctx.summary['timings']['failover_seconds'] = failover_seconds
    print(f'node-b took over in {failover_seconds}s', flush=True)
    nas.wait_log('node-b', server_b_log, FORCE_HANDOFF_RE, 120, 'node-b ForceHandoff', offset=0)
    text = wait_server_ready(args, nas, 'node-b', 'server-b', 'node-b', 300)
    ctx.summary['timings']['node_b_ready_after_kill_seconds'] = round(time.monotonic() - kill_started, 1)
    handoffs = parse_force_handoffs(text)
    if not handoffs:
        raise RuntimeError('node-b logged no ForceHandoff records')
    bad_owners = [event for event in handoffs if event['owner'] != 'node-b']
    if bad_owners:
        raise RuntimeError('node-b ForceHandoff has unexpected owner: ' + str(bad_owners[0]))
    invalid = [event for event in handoffs if event['epoch'] <= 0]
    if invalid:
        raise RuntimeError('node-b ForceHandoff has invalid epoch: ' + str(invalid[0]))
    if 'LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED' in text:
        raise RuntimeError('node-b logged STARTUP_FAILED while becoming READY')
    epochs = sorted({event['epoch'] for event in handoffs})
    regions = len({(event['world'], event['region']) for event in handoffs})
    ctx.summary['force_handoff'] = {'count': len(handoffs), 'epochs': epochs, 'regions': regions}
    if not wait_pid_dead(nas, 'node-a', root + '/server-a/server.pid', 30):
        raise RuntimeError('node-a server process survived kill -9')
    print(f'node-b READY with {len(handoffs)} ForceHandoff records', flush=True)


def run_bad_snapshot_fault(args, nas, ctx):
    if not args.fault_bad_snapshot:
        return
    index = args.fault_bad_snapshot_player
    spec = ctx.player_specs[index]
    player = ctx.players[index]
    node = 'node-b'
    directory = 'server-b'
    tunnel = node_tunnel(ctx, node)
    log_path = args.remote_root + '/' + directory + '/server.log'
    paths = player_artifact_paths(args, directory, spec['uuid'])
    if not nas.pid_alive(node, args.remote_root + '/server-b/server.pid'):
        raise RuntimeError('node-b server is not alive for bad-snapshot fault injection')
    nas.run(node, 'command -v cp >/dev/null && command -v dd >/dev/null && command -v mv >/dev/null', timeout=30)
    for name in ('data', 'stats', 'advancements', 'marker'):
        if not nas.exists(node, paths[name]):
            raise RuntimeError(f'bad-snapshot injection requires {name} artifact at {paths[name]} for {player_tag(player)}; deploy a ShreddedPaper build with .loom-player-replication markers/restore-safety (PR #51/8d6670c or newer)')
    other_players = [candidate for i, candidate in enumerate(ctx.players) if i != index]
    def other_hashes():
        result = {}
        for candidate in other_players:
            candidate_paths = player_artifact_paths(args, directory, candidate['uuid'])
            result[candidate['name']] = artifact_hashes(nas, node, candidate_paths)
        return result
    others_before = other_hashes()
    selected_before = artifact_hashes(nas, node, paths)
    sessions_db = args.remote_root + '/player-sessions/sessions.db'
    sessions_before = nas.remote_sha256(node, sessions_db)
    if sessions_before is None:
        raise RuntimeError('bad-snapshot injection cannot hash coordinator player-session store at ' + sessions_db)
    kinds = ['marker', 'data'] if args.fault_bad_snapshot_kind == 'both' else [args.fault_bad_snapshot_kind]
    spawn = (spec['target_b'][0] - 0.5, 101.0, spec['target_b'][2] - 0.5)
    cases = []
    for kind in kinds:
        path = paths[kind]
        backup = path + '.fault-injection-bak'
        nas.run(node, f'rm -f {shlex.quote(backup)} && cp -p {shlex.quote(path)} {shlex.quote(backup)}', timeout=30)
        if not nas.exists(node, backup):
            raise RuntimeError(f'bad-snapshot backup was not created at {backup}')
        original_hash = nas.remote_sha256(node, path)
        if original_hash is None:
            raise RuntimeError(f'bad-snapshot artifact missing before tamper: {path}')
        case = {'kind': kind, 'artifact_path': path, 'backup_path': backup,
                'original_sha256': original_hash, 'tampered_sha256': None,
                'hashes_before': dict(selected_before), 'login_outcome': None,
                'login_ready': False, 'verified': False, 'restored': False}
        if kind == 'marker':
            original_text = nas.read_log(node, path)
            version_match = re.search(r'(?m)^version=([0-9]+)\s*$', original_text)
            source_match = re.search(r'(?m)^sourceNodeId=(.*?)\s*$', original_text)
            version = version_match.group(1) if version_match else str(player['republished']['version'])
            source = source_match.group(1) if source_match and source_match.group(1) else 'node-b'
            tampered_text = (f'version={version}\nchecksum={"0" * 64}\nsourceNodeId={source}\n'
                             'statsPresent=true\nadvancementsPresent=true\npending=false\n')
            nas.write(node, path, tampered_text)
            case['marker_before'] = original_text
            case['marker_tampered'] = tampered_text
        else:
            marker = 'LOOM_FAULT_BAD_SNAPSHOT_' + kind.upper()
            nas.run(node, f"printf {shlex.quote(marker)} | dd of={shlex.quote(path)} bs=1 seek=0 conv=notrunc 2>/dev/null", timeout=30)
        tampered_hash = nas.remote_sha256(node, path)
        if tampered_hash is None or tampered_hash == original_hash:
            nas.run(node, f'mv -f {shlex.quote(backup)} {shlex.quote(path)}', timeout=30)
            raise RuntimeError(f'bad-snapshot tamper did not change {path} ({kind})')
        case['tampered_sha256'] = tampered_hash
        log_mark = nas.log_mark(node, log_path)
        client = None
        failure = None
        restore_error = None
        try:
            log_name = client_log_name('fault-bad-' + kind, index, spec['name'], args.player_count)
            client = create_client(args, ctx, spec['name'], tunnel.local_port, spawn, spec['target_b'], log_name)
            outcome, client_text = wait_for_login_outcome(client, args.fault_login_timeout)
            case['login_outcome'] = outcome
            case['login_ready'] = outcome == 'ready'
            case['client_log'] = log_name
            if outcome == 'ready':
                raise RuntimeError(f'bad-snapshot injection ({kind}) was not fail-closed: client {spec["name"]} reached READY')
            if outcome == 'timeout':
                raise RuntimeError(f'bad-snapshot injection ({kind}) login attempt timed out without rejection for {spec["name"]}')
            deadline = time.monotonic() + 30
            invalid_lines = []
            fail_lines = []
            restored_lines = []
            published_lines = []
            while True:
                segment = nas.read_log(node, log_path)[log_mark:]
                invalid_lines = marker_lines_for_player(segment, FAULT_BAD_SNAPSHOT_INVALID_MARKERS, spec['uuid'])
                fail_lines = marker_lines_for_player(segment, FAULT_BAD_SNAPSHOT_FAILCLOSED_MARKERS, spec['uuid'])
                restored_lines = parse_restored(segment, spec['uuid'])
                published_lines = parse_published(segment, spec['uuid'])
                if (invalid_lines and fail_lines) or time.monotonic() >= deadline:
                    break
                time.sleep(0.5)
            case['invalid_marker_lines'] = invalid_lines[-5:]
            case['fail_closed_lines'] = fail_lines[-5:]
            case['restored_events_during_attempt'] = len(restored_lines)
            case['published_events_during_attempt'] = len(published_lines)
            if not invalid_lines:
                raise RuntimeError(f'bad-snapshot injection ({kind}) produced no MARKER_MISMATCH/MARKER_INVALID log for {player_tag(player)}')
            if not fail_lines:
                raise RuntimeError(f'bad-snapshot injection ({kind}) produced no fail-closed log marker for {player_tag(player)}')
            if restored_lines or published_lines:
                raise RuntimeError(f'bad-snapshot injection ({kind}) restored or published player data instead of failing closed for {player_tag(player)}')
            after = artifact_hashes(nas, node, paths)
            case['hashes_after_attempt'] = after
            local_preserved = (after.get(kind) == tampered_hash
                               and all(after[name] == selected_before[name] for name in selected_before if name != kind))
            case['local_preserved'] = local_preserved
            if not local_preserved:
                raise RuntimeError(f'bad-snapshot injection ({kind}) silently modified local artifacts for {player_tag(player)}: before={selected_before} after={after}')
            sessions_after = nas.remote_sha256(node, sessions_db)
            case['sessions_db_sha256_before'] = sessions_before
            case['sessions_db_sha256_after'] = sessions_after
            case['sessions_db_unchanged'] = sessions_before == sessions_after
            if sessions_before != sessions_after:
                raise RuntimeError(f'bad-snapshot injection ({kind}) changed coordinator sessions.db although login was rejected')
            case['verified'] = True
        except Exception as exception:
            failure = exception
        finally:
            if client is not None:
                try:
                    case['cleanup'] = close_fault_client(client, graceful=False)
                except Exception as exception:
                    case['cleanup_error'] = str(exception)
            try:
                nas.run(node, f'mv -f {shlex.quote(backup)} {shlex.quote(path)}', timeout=30)
                restored_hash = nas.remote_sha256(node, path)
                case['restored_sha256'] = restored_hash
                case['restored'] = restored_hash == original_hash
                if not case['restored']:
                    restore_error = f'restored sha256 {restored_hash} != original {original_hash}'
            except Exception as exception:
                restore_error = str(exception)
                case['restored'] = False
            if restore_error:
                case['restore_error'] = restore_error
            cases.append(case)
        if restore_error is not None:
            raise RuntimeError(f'failed to restore bad-snapshot artifact {path}: {restore_error}')
        if failure is not None:
            raise failure
    others_after = other_hashes()
    sessions_after_all = nas.remote_sha256(node, sessions_db)
    node_b_alive = nas.pid_alive(node, args.remote_root + '/server-b/server.pid')
    isolation = {
        'other_players_artifacts_unchanged': others_before == others_after,
        'other_players_before': others_before,
        'other_players_after': others_after,
        'node_b_alive': node_b_alive,
        'sessions_db_sha256_initial': sessions_before,
        'sessions_db_sha256_final': sessions_after_all,
        'sessions_db_unchanged': sessions_before == sessions_after_all,
    }
    if not isolation['other_players_artifacts_unchanged']:
        raise RuntimeError('bad-snapshot injection isolation violation: other player artifacts changed')
    if not node_b_alive:
        raise RuntimeError('node-b server died during bad-snapshot injection')
    if sessions_before != sessions_after_all:
        raise RuntimeError('bad-snapshot injection changed coordinator sessions.db')
    fi = ctx.summary.setdefault('fault_injection', {}).setdefault('bad_snapshot', {})
    fi.update({
        'enabled': True,
        'verified': True,
        'target_node': node,
        'player': {'name': spec['name'], 'uuid': spec['uuid'], 'index': index},
        'kind': args.fault_bad_snapshot_kind,
        'kinds_tested': kinds,
        'cases': cases,
        'isolation': isolation,
        'fail_closed_verified': True,
        'local_overwrite_observed': False,
        'restore_fallback_config': False,
        'remote_authority_note': 'Coordinator player-session sessions.db (player_data_snapshots bucket) is locked by the running coordinator; automatic in-run corruption is unsafe. Remote bad-snapshot injection requires the offline operator steps in logs/m3-nas-fault-injection-update.md (backup sessions.db, mutate one snapshot while preserving/changing checksum, restart authority, expect SNAPSHOT_BAD/QUARANTINED + fail-closed and quarantine files under world/players/data/.loom-player-quarantine).',
        'note': 'local marker/snapshot artifact on the active owner node-b was tampered after PUBLISHED v2; a fresh login attempt was rejected with MARKER_MISMATCH/INVALID + fail-closed LOCAL_AHEAD_OR_CORRUPT/other marker, no RESTORED/PUBLISHED occurred, local artifacts and coordinator sessions.db stayed unchanged, and original artifacts were restored from backup. Remote coordinator bbolt snapshot corruption requires offline operator steps (see logs/m3-nas-fault-injection-update.md) because sessions.db is locked by the running coordinator.',
    })
    ctx.summary['checks'].append(f'fault:bad-snapshot:{args.fault_bad_snapshot_kind}:fail-closed')
    print(f'fault bad-snapshot verified: {len(cases)} case(s) failed closed and preserved local artifacts; restored original files', flush=True)


def run_duplicate_login_fault(args, nas, ctx):
    if not args.fault_duplicate_login:
        return
    index = args.fault_duplicate_login_player
    spec = ctx.player_specs[index]
    player = ctx.players[index]
    node = 'node-b'
    directory = 'server-b'
    tunnel = node_tunnel(ctx, node)
    log_path = args.remote_root + '/' + directory + '/server.log'
    if not nas.pid_alive(node, args.remote_root + '/server-b/server.pid'):
        raise RuntimeError('node-b server is not alive for duplicate-login fault injection')
    paths = player_artifact_paths(args, directory, spec['uuid'])
    other_players = [candidate for i, candidate in enumerate(ctx.players) if i != index]
    def hashes_for(paths_map):
        return artifact_hashes(nas, node, paths_map)
    hashes_before = hashes_for(paths)
    others_before = {candidate['name']: hashes_for(player_artifact_paths(args, directory, candidate['uuid'])) for candidate in other_players}
    sessions_db = args.remote_root + '/player-sessions/sessions.db'
    sessions_before = nas.remote_sha256(node, sessions_db)
    duplicate_spawn = (spec['target_b'][0] - 0.5, 101.0, spec['target_b'][2] - 0.5)
    reset_token = f'NAS_FAULT_DUP_RESET_P{spec["index"] + 1}'
    x, y, z = spec['target_b']
    send_console_confirmed(nas, node, args, directory,
                           f'execute in minecraft:overworld run setblock {x} {y} {z} minecraft:air',
                           reset_token, timeout=30)
    login_mark = nas.log_mark(node, log_path)
    c1 = None
    c2 = None
    first_step = {}
    second_step = {}
    outcome = None
    failure = None
    try:
        log1 = client_log_name('fault-dup1', index, spec['name'], args.player_count)
        c1 = create_client(args, ctx, spec['name'], tunnel.local_port, duplicate_spawn, spec['target_b'], log1)
        ready1 = client_wait_ready(c1, spec, 900)
        print('client: ' + ready1['line'].strip(), flush=True)
        placed1 = client_wait_placed(c1, spec, spec['target_b'], 300)
        first_step = {'log': log1, 'ready': True, 'placed': list(placed1['placed']),
                      'expected_spawn': list(duplicate_spawn), 'target': list(spec['target_b'])}
        log2 = client_log_name('fault-dup2', index, spec['name'], args.player_count)
        second_target = (12815, 101, 12813)
        c2 = create_client(args, ctx, spec['name'], tunnel.local_port, duplicate_spawn, second_target, log2)
        deadline = time.monotonic() + args.fault_login_timeout
        second_ready = False
        second_failed = False
        first_failed = False
        first_text = ''
        second_text = ''
        while time.monotonic() < deadline:
            try:
                first_text = c1.text() if callable(getattr(c1, 'text', None)) else ''
            except Exception:
                first_text = ''
            try:
                second_text = c2.text() if callable(getattr(c2, 'text', None)) else ''
            except Exception:
                second_text = ''
            proc1 = getattr(c1, 'process', None)
            proc2 = getattr(c2, 'process', None)
            first_failed = ('LOOM_REAL_PLAYER ERROR' in first_text) or (proc1 is not None and proc1.poll() is not None)
            second_ready = 'LOOM_REAL_PLAYER READY' in second_text
            second_failed = ('LOOM_REAL_PLAYER ERROR' in second_text) or (proc2 is not None and proc2.poll() is not None)
            if second_ready or second_failed:
                break
            time.sleep(0.5)
        if second_ready:
            kick_deadline = time.monotonic() + 30
            while time.monotonic() < kick_deadline:
                try:
                    first_text = c1.text() if callable(getattr(c1, 'text', None)) else ''
                except Exception:
                    first_text = ''
                proc1 = getattr(c1, 'process', None)
                first_failed = ('LOOM_REAL_PLAYER ERROR' in first_text) or (proc1 is not None and proc1.poll() is not None)
                if first_failed:
                    break
                time.sleep(0.5)
            if not first_failed:
                raise RuntimeError(f'duplicate login admitted second client {spec["name"]} while first client stayed active; simultaneous admission detected')
            outcome = 'second_admitted_old_kicked'
        else:
            # No READY for the second client: the first must still be the only admitted client.
            if first_failed:
                raise RuntimeError(f'duplicate login lost both clients for {spec["name"]}: second was not admitted and first was also disconnected')
            if second_failed or 'LOOM_REAL_PLAYER ERROR' in second_text:
                outcome = 'second_rejected_first_kept'
            else:
                raise RuntimeError(f'duplicate login attempt for {spec["name"]} timed out without READY or rejection')
        second_step = {'log': log2, 'ready': second_ready, 'outcome': outcome,
                       'expected_spawn': list(duplicate_spawn), 'target': list(second_target)}
    except Exception as exception:
        failure = exception
    finally:
        first_graceful = False
        second_graceful = False
        if c1 is not None:
            proc1 = getattr(c1, 'process', None)
            first_text = ''
            try:
                first_text = c1.text() if callable(getattr(c1, 'text', None)) else ''
            except Exception:
                pass
            first_dead = ('LOOM_REAL_PLAYER ERROR' in first_text) or (proc1 is not None and proc1.poll() is not None)
            first_step['cleanup'] = close_fault_client(c1, spec, graceful=not first_dead, timeout=120)
            first_graceful = first_step['cleanup'].get('graceful', False)
        if c2 is not None:
            proc2 = getattr(c2, 'process', None)
            second_text = ''
            try:
                second_text = c2.text() if callable(getattr(c2, 'text', None)) else ''
            except Exception:
                pass
            second_dead = ('LOOM_REAL_PLAYER ERROR' in second_text) or (proc2 is not None and proc2.poll() is not None)
            second_step['cleanup'] = close_fault_client(c2, spec, graceful=(second_step.get('ready', False) and not second_dead), timeout=120)
            second_graceful = second_step['cleanup'].get('graceful', False)
        first_step['graceful_cleanup'] = first_graceful
        second_step['graceful_cleanup'] = second_graceful
    if failure is not None:
        raise failure
    segment = nas.read_log(node, log_path)[login_mark:]
    session_owned = parse_session_owned(segment, spec['uuid'])
    session_acquired = parse_session_acquired(segment, spec['uuid'])
    takeover = parse_takeover(segment, spec['uuid'])
    claimed = parse_claimed(segment, spec['uuid'])
    published = parse_published(segment, spec['uuid'])
    always_forbidden = marker_lines_for_player(segment, FAULT_DUPLICATE_ALWAYS_FORBIDDEN_MARKERS, spec['uuid'])
    login_fenced = marker_lines_for_player(segment, ('LOOM_PLAYER_DATA_LOGIN_FENCED ',), spec['uuid'])
    if not session_owned:
        raise RuntimeError(f'duplicate login produced no SESSION_OWNED log for {player_tag(player)}; expected same-owner session reuse')
    if session_acquired or takeover or claimed:
        raise RuntimeError(f'duplicate login unexpectedly changed player-session ownership for {player_tag(player)}: acquired={len(session_acquired)} takeover={len(takeover)} claimed={len(claimed)}')
    if always_forbidden:
        raise RuntimeError(f'duplicate login produced forbidden fencing/failure events for {player_tag(player)}: ' + always_forbidden[-1])
    if login_fenced and outcome != 'second_rejected_first_kept':
        raise RuntimeError(f'duplicate login produced LOGIN_FENCED while second client was admitted for {player_tag(player)}: ' + login_fenced[-1])
    versions = [event['version'] for event in published]
    if versions != sorted(set(versions)):
        raise RuntimeError(f'duplicate login produced non-monotonic or duplicate PUBLISHED versions for {player_tag(player)}: {versions}')
    hashes_after = hashes_for(paths)
    player_files_after = hash_player_files(nas, node, args, directory, spec['uuid'])
    validate_player_files(player_files_after, spec['uuid'], 'node-b duplicate-login after')
    others_after = {candidate['name']: hashes_for(player_artifact_paths(args, directory, candidate['uuid'])) for candidate in other_players}
    if others_before != others_after:
        raise RuntimeError('duplicate login isolation violation: other player artifacts changed')
    if not nas.pid_alive(node, args.remote_root + '/server-b/server.pid'):
        raise RuntimeError('node-b server died during duplicate-login fault injection')
    sessions_after = nas.remote_sha256(node, sessions_db)
    fi = ctx.summary.setdefault('fault_injection', {}).setdefault('duplicate_login', {})
    fi.update({
        'enabled': True,
        'verified': True,
        'target_node': node,
        'player': {'name': spec['name'], 'uuid': spec['uuid'], 'index': index},
        'outcome': outcome,
        'first_client': first_step,
        'second_client': second_step,
        'exactly_one_admitted': True,
        'old_client_kicked': outcome == 'second_admitted_old_kicked',
        'second_client_rejected': outcome == 'second_rejected_first_kept',
        'session_owned_events': len(session_owned),
        'session_acquired_events': len(session_acquired),
        'takeover_events': len(takeover),
        'claimed_events': len(claimed),
        'login_fenced_events': len(login_fenced),
        'published_versions_during_probe': versions,
        'local_artifact_hashes_before': hashes_before,
        'local_artifact_hashes_after': hashes_after,
        'player_files_after': player_files_after,
        'other_players_artifacts_unchanged': others_before == others_after,
        'sessions_db_sha256_before': sessions_before,
        'sessions_db_sha256_after': sessions_after,
        'cross_save_observed': False,
        'note': 'same-UUID duplicate login attempted on active owner node-b while the first real client remained online; exactly one client stayed admitted (vanilla duplicate-login kick or second rejection), no TAKEOVER/CLAIMED/SESSION_ACQUIRED epoch change, monotonic PUBLISHED versions, no cross-save/forbidden fencing events; item duplication is not directly measurable because the headless client uses creative placement with no inventory transfer. Cross-node node-a+node-b simultaneous login is structurally prevented by Region placement/lease (stale node-a cannot become READY).',
    })
    update_legacy_single_summary(ctx)
    ctx.summary['checks'].append('fault:duplicate-login:at-most-one-admitted')
    print(f'fault duplicate-login verified: outcome={outcome}; one admitted, no epoch change or cross-save', flush=True)


def run_soak_hold(args, nas, ctx, clients_by_uuid):
    requested = float(getattr(args, 'soak_seconds', 0.0) or 0.0)
    ctx.soak_log_window = None
    if requested <= 0:
        ctx.summary['soak'] = {'enabled': False, 'requested_seconds': 0.0,
                               'phase': 'node-b post-restore pre-disconnect',
                               'note': '--soak-seconds 0; optional soak hold skipped'}
        return
    root = args.remote_root
    log_path = root + '/server-b/server.log'
    pid_file = root + '/server-b/server.pid'
    started = time.monotonic()
    deadline = started + requested
    window_start = nas.log_mark('node-b', log_path)
    checks = 0
    print(f'soak: holding {len(ctx.players)} player(s) online on node-b for {requested:g}s before disconnect/republish', flush=True)
    while True:
        for player in ctx.players:
            clients_by_uuid[player['uuid']].assert_alive('soak hold on node-b')
        if not nas.pid_alive('node-b', pid_file):
            raise RuntimeError('node-b server died during soak hold')
        text = nas.read_log('node-b', log_path)
        if 'LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED' in text:
            raise RuntimeError('node-b logged STARTUP_FAILED during soak hold')
        if 'Stopping server' in text:
            raise RuntimeError('node-b logged Stopping server during soak hold')
        for player in ctx.players:
            failures = parse_player_failures(text, player['uuid'])
            if failures:
                raise RuntimeError(f'node-b reported a fencing/failure event during soak for {player_tag(player)}: {failures[-1]}')
        checks += 1
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(5.0, remaining))
    elapsed = round(time.monotonic() - started, 1)
    window_end = nas.log_mark('node-b', log_path)
    ctx.soak_log_window = (window_start, window_end)
    ctx.summary['soak'] = {
        'enabled': True, 'requested_seconds': requested, 'elapsed_seconds': elapsed,
        'checks': checks, 'players': len(ctx.players), 'node': 'node-b',
        'phase': 'node-b post-restore pre-disconnect',
        'log_window': {'start': window_start, 'end': window_end},
        'note': 'clients held online after takeover/restore verification and before disconnect/republish; minimal soak path only (no extra reconnect cycles or node-b fault/partition injection)',
    }
    ctx.summary['checks'].append(f'soak:node-b:{elapsed}s:players={len(ctx.players)}')
    print(f'soak completed: elapsed={elapsed}s checks={checks}', flush=True)


def run_client_b_and_verify(args, nas, ctx):
    root = args.remote_root
    server_b_log = root + '/server-b/server.log'
    chunk_checks = {}
    for spec in ctx.player_specs:
        actual_chunk = block_chunk(spec['target_b'])
        chunk_checks[spec['name']] = {'target_b': list(spec['target_b']),
                                      'chunk': list(actual_chunk),
                                      'expected_chunk': list(PLAYER_TARGET_CHUNK)}
        if actual_chunk != PLAYER_TARGET_CHUNK:
            raise RuntimeError(f'node-b targetB for {spec["name"]} is in chunk {actual_chunk}, expected {PLAYER_TARGET_CHUNK}; '
                               'the player chunk commit wait would check the wrong chunk')
    ctx.summary['player_chunk_check'] = {
        'target_chunk': list(PLAYER_TARGET_CHUNK),
        'all_target_b_in_expected_chunk': True,
        'players': chunk_checks,
        'note': 'every player targetB block coordinate is mapped to its chunk and must equal the fixed player region chunk used by the CHUNK_DATA commit wait',
    }
    tunnel = Tunnel(nas, 'node-b', free_port(), args.server_port, ctx.local_root / 'tunnel-node-b.log')
    ctx.tunnels.append(tunnel)
    wait_tunnel_ready(tunnel)
    started = time.monotonic()
    clients = []
    for spec, player in zip(ctx.player_specs, ctx.players):
        log_name = client_log_name('b', spec['index'], spec['name'], args.player_count)
        client = create_client(args, ctx, spec['name'], tunnel.local_port, spec['saved_position'], spec['target_b'], log_name)
        clients.append(client)
    ready_results = parallel_map(
        'node-b client READY',
        lambda pair: client_wait_ready(pair[0], pair[1], 900),
        list(zip(clients, ctx.player_specs)),
    )
    for result in ready_results:
        print('client: ' + result['line'].strip(), flush=True)
    placed_results = parallel_map(
        'node-b client PLACED',
        lambda pair: client_wait_placed(pair[0], pair[1], pair[1]['target_b'], 300),
        list(zip(clients, ctx.player_specs)),
    )
    for spec, player, result in zip(ctx.player_specs, ctx.players, placed_results):
        player['client_b'] = {'name': spec['name'], 'uuid': spec['uuid'],
                              'placed': list(result['placed']), 'expected_spawn': list(spec['saved_position'])}
    chunk_wait_mark = nas.log_mark('node-b', server_b_log)
    ctx.summary['node_b_player_chunk_commit_offset_basis'] = {
        'mark': chunk_wait_mark,
        'basis': 'after all node-b clients PLACED targetB and before takeover/file verification, soak, disconnect and save-all',
        'note': 'target chunk commit wait starts at this mark, not at the post-disconnect save-all mark; a commit already made during a long soak/autosave is accepted',
    }
    deadline = time.monotonic() + 60
    pending = {player['uuid']: player for player in ctx.players}
    while pending:
        text = nas.read_log('node-b', server_b_log)
        for uuid, player in list(pending.items()):
            result = collect_takeover_restore(text, player)
            if result is None:
                continue
            start, takeover, restored = result
            player['takeover_start'] = start
            player['takeover'] = takeover
            player['restored'] = restored
            pending.pop(uuid)
        if pending:
            if time.monotonic() >= deadline:
                names = ', '.join(player['name'] for player in pending.values())
                raise RuntimeError(f'timed out waiting for node-b TAKEOVER/RESTORED for: {names}; log tail:\n' + text[-4000:])
            time.sleep(0.5)
    text = nas.read_log('node-b', server_b_log)
    for player in ctx.players:
        tag = player_tag(player)
        failures = parse_player_failures(text, player['uuid'])
        if failures:
            raise RuntimeError(f'node-b reported a fencing/failure event before restore for {tag}: {failures[-1]}')
        files_b = hash_player_files(nas, 'node-b', args, 'server-b', player['uuid'])
        validate_player_files(files_b, player['uuid'], 'node-b')
        remaps = parse_world_remap_events(text, player['uuid'])
        remap = remaps[-1] if remaps else None
        rpo_mode = bool(getattr(args, 'fault_rpo_online_kill', False))
        marker = read_player_marker(nas, 'node-b', args, 'server-b', player['uuid']) if (rpo_mode or remap) else None
        file_validation = validate_restored_player_files(args, player, files_b, remap, marker)
        player['node_b_files'] = files_b
        player['files_match'] = True
        player['files_match_basis'] = file_validation['basis']
        player['files_byte_equal_to_node_a_baseline'] = file_validation['byte_equal_to_node_a_baseline']
        player['file_validation'] = file_validation
        player['world_remap'] = remap
        start = player['takeover_start']
        takeover = player['takeover']
        restored = player['restored']
        player.update({
            'takeover_previous_owner': start['previousOwner'],
            'takeover_previous_epoch': start['previousEpoch'],
            'takeover_owner': takeover['owner'],
            'takeover_epoch': takeover['epoch'],
            'takeover_region': takeover['region'],
            'restored_version': restored['version'],
            'restored_source': restored['source'],
            'restored_size': restored['size'],
            'restored_checksum': restored['checksum'],
            'restored_session_epoch': restored['sessionEpoch'],
            'files_match_basis': file_validation['basis'],
            'files_byte_equal_to_node_a_baseline': file_validation['byte_equal_to_node_a_baseline'],
            'world_remap': remap,
        })
        if file_validation['byte_equality_asserted']:
            file_note = 'files match node-a published baseline SHA-256'
        elif remap:
            file_note = (f'authority snapshot verified; world remap {remap["sourceWorld"]}->{remap["targetWorld"]}; '
                         f'byte-equal-to-baseline={file_validation["byte_equal_to_node_a_baseline"]}')
        else:
            file_note = (f'authority snapshot verified (RPO mode, no node-a byte equality assertion); '
                         f'byte-equal-to-baseline={file_validation["byte_equal_to_node_a_baseline"]}')
        print(f'node-b restored player {player["name"]} snapshot version={restored["version"]} source={restored["source"]} sessionEpoch={restored["sessionEpoch"]} and {file_note}', flush=True)
    update_legacy_single_summary(ctx)
    run_soak_hold(args, nas, ctx, {player['uuid']: client for player, client in zip(ctx.players, clients)})
    parallel_map(
        'node-b client DISCONNECTED',
        lambda pair: client_disconnect(pair[0], pair[1], 120),
        list(zip(clients, ctx.player_specs)),
    )
    ctx.summary['timings']['client_b_seconds'] = round(time.monotonic() - started, 1)
    update_legacy_single_summary(ctx)
    mark = nas.log_mark('node-b', server_b_log)
    save_started = time.monotonic()
    send_console(nas, 'node-b', args, 'server-b', 'save-all flush')
    nas.wait_log('node-b', server_b_log, re.compile(r'Saved the game'), 180, 'node-b player save completion', offset=mark)
    ctx.summary['timings']['node_b_save_all_seconds'] = round(time.monotonic() - save_started, 1)
    commit_started = time.monotonic()
    chunk_commit = wait_player_chunk_commit(nas, 'node-b', server_b_log, MAIN_CENTER, PLAYER_TARGET_CHUNK,
                                            chunk_wait_mark, mark, 120, 'node-b player chunk commit')
    ctx.summary['timings']['node_b_player_chunk_commit_seconds'] = round(time.monotonic() - commit_started, 1)
    ctx.summary['node_b_player_chunk_commit'] = chunk_commit
    ctx.summary['checks'].append(f"node-b:player-chunk-commit:chunk={PLAYER_TARGET_CHUNK[0]},{PLAYER_TARGET_CHUNK[1]}:sequence={chunk_commit['sequence']}")
    if chunk_commit['observed_before_post_disconnect_save']:
        print(f"node-b player chunk commit verified from an earlier post-placement commit (chunk={PLAYER_TARGET_CHUNK[0]},{PLAYER_TARGET_CHUNK[1]} "
              f"sequence={chunk_commit['sequence']} epoch={chunk_commit['epoch']}); it was already committed before the post-disconnect save-all, "
              'consistent with autosave during a long soak; chunk was unchanged so no new commit after save-all is required', flush=True)
    else:
        print(f"node-b player chunk commit verified after save-all (chunk={PLAYER_TARGET_CHUNK[0]},{PLAYER_TARGET_CHUNK[1]} "
              f"sequence={chunk_commit['sequence']} epoch={chunk_commit['epoch']})", flush=True)
    deadline = time.monotonic() + 120
    pending = {player['uuid']: player for player in ctx.players}
    while pending:
        text = nas.read_log('node-b', server_b_log)
        if 'LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED' in text:
            raise RuntimeError('node-b logged STARTUP_FAILED')
        for uuid, player in list(pending.items()):
            tag = player_tag(player)
            failures = parse_player_failures(text, uuid)
            if failures:
                raise RuntimeError(f'node-b reported a fencing/failure event for {tag}: {failures[-1]}')
            restored = player['restored']
            events = [event for event in parse_published(text, uuid)
                      if event['source'] == 'node-b' and event['version'] > restored['version']]
            if not events:
                continue
            versions = [candidate['version'] for candidate in events]
            if versions != sorted(set(versions)):
                raise RuntimeError(f'node-b PUBLISHED versions after restore were not strictly increasing for {tag}: {versions}')
            for candidate in events:
                validate_node_b_republished_event(candidate, player, restored)
            event = events[-1]
            soak_window = getattr(ctx, 'soak_log_window', None)
            published_after_restore = []
            for candidate in events:
                candidate_line = candidate.get('line', '')
                candidate_offset = text.find(candidate_line) if candidate_line else -1
                observed_during_soak = None
                if soak_window and candidate_offset >= 0:
                    observed_during_soak = soak_window[0] <= candidate_offset <= soak_window[1]
                published_after_restore.append({
                    'version': candidate['version'],
                    'checksum': candidate['checksum'],
                    'source': candidate['source'],
                    'owner': candidate['owner'],
                    'sessionEpoch': candidate['sessionEpoch'],
                    'size': candidate['size'],
                    'log_offset': candidate_offset if candidate_offset >= 0 else None,
                    'observed_during_soak': observed_during_soak,
                    'line': candidate_line,
                })
            player['republished'] = event
            player['published_events_after_restore'] = published_after_restore
            player['published_versions_after_restore'] = [item['version'] for item in published_after_restore]
            player.update({
                'republished_version': event['version'],
                'republished_source': event['source'],
                'republished_owner': event['owner'],
                'republished_session_epoch': event['sessionEpoch'],
                'republished_size': event['size'],
                'republished_checksum': event['checksum'],
                'republished_region': event['region'],
                'republished_retry': event['retry'],
                'published_versions_after_restore': [item['version'] for item in published_after_restore],
                'published_events_after_restore': published_after_restore,
            })
            pending.pop(uuid)
        if pending:
            if time.monotonic() >= deadline:
                names = ', '.join(player['name'] for player in pending.values())
                raise RuntimeError(f'timed out waiting for node-b player-data republish for: {names}; log tail:\n' + text[-4000:])
            time.sleep(0.5)
    republished_checksums = [player['republished']['checksum'] for player in ctx.players]
    if len(set(republished_checksums)) != len(republished_checksums):
        raise RuntimeError('two players republished the same node-b snapshot checksum; player snapshots are not independent: ' + str(republished_checksums))
    text = nas.read_log('node-b', server_b_log)
    ready_pos = text.find('LOOM_WORLDSTORE_ONLINE_READY')
    for player in ctx.players:
        tag = player_tag(player)
        event = player['republished']
        start = player['takeover_start']
        takeover = player['takeover']
        restored = player['restored']
        positions = [ready_pos, text.find(start['line']), text.find(takeover['line']),
                     text.find(restored['line']), text.find(event['line'])]
        if min(positions) < 0:
            raise RuntimeError(f'node-b log is missing READY, TAKEOVER or player-data lines for {tag}')
        if not (positions[0] < positions[1] < positions[2] < positions[3] < positions[4]):
            raise RuntimeError(f'node-b ordering invalid for {tag}: ready={positions[0]} takeover_start={positions[1]} takeover={positions[2]} restored={positions[3]} published={positions[4]}')
        print(f'node-b republished player {player["name"]} snapshot version={event["version"]} source={event["source"]} owner={event["owner"]} sessionEpoch={event["sessionEpoch"]} region={event["region"]}', flush=True)
    update_legacy_single_summary(ctx)


def verify_fencing_invariants(args, nas, ctx):
    root = args.remote_root
    texts = {node: nas.read_log(node, root + '/' + relative)
             for node, relative in (('node-a', 'server-a/server.log'), ('node-b', 'server-b/server.log'))}
    violations = []
    for player in ctx.players:
        tag = player_tag(player)
        for node, text in texts.items():
            for line in parse_player_failures(text, player['uuid']):
                violations.append(f'{node}:{tag}: {line}')
        skipped = parse_restore_skipped(texts['node-b'], player['uuid'])
        if skipped:
            raise RuntimeError(f'node-b logged RESTORE_SKIPPED for {tag} on the happy path: ' + str(skipped[-1]))
    if violations:
        raise RuntimeError('fencing/failure events on the happy path: ' + ' | '.join(violations[:5]))
    per_player_checks = []
    for player in ctx.players:
        tag = player_tag(player)
        if not player['takeover'] or not player['restored'] or not player['republished']:
            raise RuntimeError(f'fencing invariants require completed takeover/restore/republish for {tag}')
        if player['republished']['version'] <= player['restored']['version']:
            raise RuntimeError(f'node-b republished version did not advance for {tag}: ' + str(player['republished']))
        per_player_checks.append({
            'name': player['name'], 'uuid': player['uuid'],
            'node_a_session_acquired_epoch': player['session_ownership']['epoch'],
            'node_b_takeover_epoch': player['takeover']['epoch'],
            'node_b_restored_session_epoch': player['restored']['sessionEpoch'],
            'node_b_republished_version': player['republished']['version'],
        })
    ctx.summary['forbidden_player_events'] = []
    fencing = {
        'session_owner_epoch_fenced': True,
        'expected_version_cas': True,
        'region_authorized': True,
        'forbidden_events_absent_on': ['node-a', 'node-b'],
        'players': per_player_checks,
    }
    if len(ctx.players) == 1:
        only = per_player_checks[0]
        fencing.update({
            'node_a_session_acquired_epoch': only['node_a_session_acquired_epoch'],
            'node_b_takeover_epoch': only['node_b_takeover_epoch'],
            'node_b_restored_session_epoch': only['node_b_restored_session_epoch'],
            'node_b_republished_version': only['node_b_republished_version'],
        })
    ctx.summary['fencing_checks'] = fencing
    ctx.summary['checks'].append('fencing:no-forbidden-events')
    if len(ctx.players) > 1:
        for player in ctx.players:
            ctx.summary['checks'].append('fencing:no-forbidden-events:' + player['name'])
    update_legacy_single_summary(ctx)
    print(f'no LOOM_PLAYER_DATA_FENCED/LOGIN_FENCED/TAKEOVER_FAILED/CLAIM_FAILED/PUBLISH_FAILED events on the happy path ({len(ctx.players)} players)', flush=True)


def verify_blocks_on_node_b(args, nas, ctx):
    log_path = args.remote_root + '/server-b/server.log'
    send_console(nas, 'node-b', args, 'server-b', 'forceload add 12800 12800')
    time.sleep(1)
    verified = []
    platform_token = 'NAS_PLAYER_FAILOVER_PLATFORM_STONE'
    mark = nas.log_mark('node-b', log_path)
    command = (f'execute in minecraft:overworld if block {PLATFORM_BLOCK[0]} {PLATFORM_BLOCK[1]} {PLATFORM_BLOCK[2]} '
               f'minecraft:stone run say {platform_token}')
    send_console(nas, 'node-b', args, 'server-b', command)
    nas.wait_log('node-b', log_path, re.compile(re.escape(platform_token) + r'\b'), 60, f'node-b block check {platform_token}', offset=mark)
    verified.append(platform_token)
    for spec, player in zip(ctx.player_specs, ctx.players):
        if len(ctx.players) == 1:
            token_a = 'NAS_PLAYER_FAILOVER_GOLD_A'
            token_b = 'NAS_PLAYER_FAILOVER_GOLD_B'
        else:
            token_a = f'NAS_PLAYER_FAILOVER_GOLD_A_P{spec["index"] + 1}'
            token_b = f'NAS_PLAYER_FAILOVER_GOLD_B_P{spec["index"] + 1}'
        tokens = []
        for token, coord in ((token_a, spec['target_a']), (token_b, spec['target_b'])):
            mark = nas.log_mark('node-b', log_path)
            command = (f'execute in minecraft:overworld if block {coord[0]} {coord[1]} {coord[2]} '
                       f'minecraft:gold_block run say {token}')
            send_console(nas, 'node-b', args, 'server-b', command)
            nas.wait_log('node-b', log_path, re.compile(re.escape(token) + r'\b'), 60, f'node-b block check {token}', offset=mark)
            verified.append(token)
            tokens.append(token)
        player['blocks_verified'] = tokens
    ctx.summary['blocks_verified'] = verified
    update_legacy_single_summary(ctx)
    print(f'node-b verified platform stone and {2 * len(ctx.players)} gold block(s) for {len(ctx.players)} player(s)', flush=True)


def verify_node_cd_alive(args, nas, ctx):
    root = args.remote_root
    for node, directory, token in (('node-c', 'server-c', 'NAS_NODE_C_STILL_ALIVE'),
                                   ('node-d', 'server-d', 'NAS_NODE_D_STILL_ALIVE')):
        log_path = root + '/' + directory + '/server.log'
        pid_file = root + '/' + directory + '/server.pid'
        if not nas.pid_alive(node, pid_file):
            raise RuntimeError(f'{node} server is no longer alive after failover')
        text = nas.read_log(node, log_path)
        if 'LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED' in text:
            raise RuntimeError(f'{node} logged STARTUP_FAILED')
        if 'Stopping server' in text:
            raise RuntimeError(f'{node} logged Stopping server during the test')
        mark = nas.log_mark(node, log_path)
        send_console(nas, node, args, directory, f'say {token}')
        nas.wait_log(node, log_path, re.compile(re.escape(token) + r'\b'), 60, f'{node} liveness reply', offset=mark)
    ctx.summary['node_c_alive'] = True
    ctx.summary['node_d_alive'] = True
    ctx.summary['checks'].append('node-c:alive')
    ctx.summary['checks'].append('node-d:alive')
    print('node-c and node-d answered console commands after failover', flush=True)


def verify_placements(args, nas, ctx, main_owner='node-b', phase='final'):
    root = args.remote_root
    coordinator = shlex.quote(args.remote_bin + '/loom-coordinator')
    metadata = shlex.quote(root + '/metadata.json')
    process = nas.run('node-b', f'{coordinator} status --node-id coordinator --store {metadata}', timeout=60)
    text = process.stdout
    ctx.placement_status_texts[phase] = text
    ctx.placement_status_text = text
    try:
        document = json.loads(text)
    except json.JSONDecodeError as exception:
        raise RuntimeError('coordinator status did not return JSON: ' + text[-2000:]) from exception
    assert_placements(document, main_owner, phase)
    owners = {'main': [main_owner], 'node_c': ['node-c'], 'node_d': ['node-d']}
    ctx.summary.setdefault('placement_checks', {})[phase] = {'main_owner': main_owner,
                                                              'regions_verified': len(expected_placements(main_owner))}
    if phase == 'initial':
        ctx.summary['placement_initial'] = owners
    else:
        ctx.summary['placement_owners'] = owners
        ctx.summary['placement_regions_verified'] = len(expected_placements(main_owner))
    ctx.summary['checks'].append(f'placement:{phase}:main={main_owner}')
    print(f'placement ownership verified ({phase}): main={main_owner}, node-c=node-c, node-d=node-d', flush=True)


def collect_watchdog(args, nas, ctx):
    root = args.remote_root
    events = {node: list(lines) for node, lines in ctx.summary.get('watchdog_events', {}).items()}
    for node, directory in (('node-a', 'server-a'), ('node-b', 'server-b'), ('node-c', 'server-c'), ('node-d', 'server-d')):
        saved_name = node + '-' + directory + '-server.log'
        if saved_name in ctx.saved_logs:
            text = ctx.saved_logs[saved_name]
        else:
            try:
                text = nas.read_log(node, root + '/' + directory + '/server.log')
            except Exception:
                continue
        lines = [line for line in text.splitlines() if 'The server has not responded for' in line or 'Creating thread dump' in line]
        if not lines:
            continue
        existing = events.setdefault(node, [])
        for line in lines:
            if line not in existing:
                existing.append(line)
    if ctx.stale_checked:
        try:
            stale_text = nas.read_log('node-a', root + '/server-a/server.log')
        except Exception:
            stale_text = ''
        stale_lines = [line for line in stale_text.splitlines() if 'The server has not responded for' in line or 'Creating thread dump' in line]
        if stale_lines:
            existing = events.setdefault('node-a-stale', [])
            for line in stale_lines:
                if line not in existing:
                    existing.append(line)
    events = {node: lines for node, lines in events.items() if lines}
    count = sum(len(lines) for lines in events.values())
    ctx.summary['watchdog_events'] = events
    ctx.summary['watchdog_event_count'] = count
    ctx.summary['watchdog_policy'] = 'recorded as warnings; pass --fail-on-watchdog to fail the run'
    if count:
        print(f'WARNING: {count} server watchdog lines recorded in the test and stop window: ' + json.dumps(events)[:500], flush=True)
    return count


def collect_batch_observations(args, nas, ctx):
    batch = ctx.summary.setdefault('batch_commit', {})
    batch.setdefault('enabled', bool(args.batch_commit_enabled))
    batch.setdefault('max_entries', args.batch_max_entries)
    batch.setdefault('max_delay_millis', args.batch_max_delay_millis)
    startup_logs = {}
    activity = {}
    errors = []
    saved_logs = getattr(ctx, 'saved_logs', {})
    totals = {'batch_committed_events': 0, 'batch_entries_total': 0, 'batch_bytes_total': 0,
              'online_committed_events': 0}
    for node, directory in (('node-a', 'server-a'), ('node-b', 'server-b'),
                            ('node-c', 'server-c'), ('node-d', 'server-d')):
        relative = directory + '/server.log'
        saved_name = node + '-' + directory + '-server.log'
        if saved_name in saved_logs:
            text = saved_logs[saved_name]
        else:
            try:
                text = nas.read_log(node, args.remote_root + '/' + relative)
            except Exception as exception:
                error = f'{node}:{relative}: {exception}'
                errors.append(error)
                startup_logs[node] = {'log': relative, 'error': str(exception)}
                activity[node] = {'error': str(exception)}
                continue
        lines = text.splitlines()
        ready_lines = [line.strip() for line in lines if 'LOOM_WORLDSTORE_ONLINE_READY' in line]
        failed_lines = [line.strip() for line in lines if 'LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED' in line]
        batch_warnings = [line.strip() for line in lines if 'Loom WorldStore batch commit is enabled' in line]
        io_advice = [line.strip() for line in lines if 'Loom online WorldStore is using' in line]
        startup_logs[node] = {
            'log': relative,
            'ready_line': ready_lines[-1] if ready_lines else None,
            'ready_events': len(ready_lines),
            'startup_failed_lines': failed_lines[-5:],
            'batch_warning_lines': batch_warnings[-5:],
            'batch_warning_observed': bool(batch_warnings),
            'io_thread_advice_lines': io_advice[-5:],
            'io_thread_advice_observed': bool(io_advice),
            'line_count': len(lines),
        }
        batch_events = []
        committed_events = 0
        for line in lines:
            if COMMITTED_MARKER in line:
                committed_events += 1
            if BATCH_COMMITTED_MARKER not in line:
                continue
            fields = parse_fields(line.split(BATCH_COMMITTED_MARKER, 1)[1])
            batch_events.append({
                'entries': max(0, int_field(fields, 'entries')),
                'bytes': max(0, int_field(fields, 'bytes')),
                'world': fields.get('world', ''),
                'region': fields.get('region', ''),
                'epoch': int_field(fields, 'epoch'),
            })
        entries = [event['entries'] for event in batch_events]
        histogram = {}
        for value in entries:
            key = str(value)
            histogram[key] = histogram.get(key, 0) + 1
        histogram = {key: histogram[key] for key in sorted(histogram, key=lambda item: int(item) if item.isdigit() else 0)}
        by_region = {}
        for event in batch_events:
            key = f"{event['world']}:{event['region']}:epoch={event['epoch']}"
            aggregate = by_region.setdefault(key, {'events': 0, 'entries': 0, 'bytes': 0})
            aggregate['events'] += 1
            aggregate['entries'] += event['entries']
            aggregate['bytes'] += event['bytes']
        node_activity = {
            'batch_committed_events': len(batch_events),
            'batch_entries_total': sum(entries),
            'batch_bytes_total': sum(event['bytes'] for event in batch_events),
            'batch_entries_min': min(entries) if entries else 0,
            'batch_entries_max': max(entries) if entries else 0,
            'batch_entries_avg': round(sum(entries) / len(entries), 2) if entries else 0.0,
            'batch_entries_histogram': histogram,
            'batch_by_region_epoch': by_region,
            'online_committed_events': committed_events,
        }
        activity[node] = node_activity
        totals['batch_committed_events'] += node_activity['batch_committed_events']
        totals['batch_entries_total'] += node_activity['batch_entries_total']
        totals['batch_bytes_total'] += node_activity['batch_bytes_total']
        totals['online_committed_events'] += committed_events
    totals['batch_entries_avg'] = (round(totals['batch_entries_total'] / totals['batch_committed_events'], 2)
                                   if totals['batch_committed_events'] else 0.0)
    batch.update({
        'startup_logs': startup_logs,
        'activity': activity,
        'totals': totals,
        'observation_errors': errors,
        'observed_batch_committed_events': totals['batch_committed_events'],
        'observed_online_committed_events': totals['online_committed_events'],
        'batch_io_thread_warning_nodes': [node for node, info in startup_logs.items() if info.get('batch_warning_observed')],
        'ab': {
            'batch_commit_enabled': bool(args.batch_commit_enabled),
            'batch_max_entries': args.batch_max_entries,
            'batch_max_delay_millis': args.batch_max_delay_millis,
            'paper_io_threads': ctx.summary.get('io_threads'),
            'worker_threads': ctx.summary.get('worker_threads'),
            'node_b_authority_mode': ctx.summary.get('node_b_authority_mode'),
            'player_count': ctx.summary.get('player_count'),
            'soak_seconds_requested': ctx.summary.get('soak_seconds_requested'),
            'skip_node_cd_workload': bool(args.skip_node_cd_workload),
            'node_cd_workload_timeout_seconds': args.node_cd_workload_timeout,
        },
    })
    if args.batch_commit_enabled and totals['batch_committed_events'] == 0:
        batch['warning'] = ('--batch-commit-enabled requested but no LOOM_WORLDSTORE_ONLINE_BATCH_COMMITTED lines were observed; '
                            'verify the deployed ShreddedPaper jar includes PR #46 CommitBatch and shreddedpaper.yml loaded the fields')
        print('WARNING: ' + batch['warning'], flush=True)
    elif not args.batch_commit_enabled and totals['batch_committed_events'] > 0:
        batch['warning'] = ('LOOM_WORLDSTORE_ONLINE_BATCH_COMMITTED lines were observed although --batch-commit-enabled was not requested; '
                            'verify the run config/binary')
        print('WARNING: ' + batch['warning'], flush=True)
    else:
        batch.pop('warning', None)
    print(f"batch observations: enabled={bool(args.batch_commit_enabled)} batch_events={totals['batch_committed_events']} "
          f"entries={totals['batch_entries_total']} avg_entries={totals['batch_entries_avg']} "
          f"online_committed={totals['online_committed_events']}", flush=True)
    return batch


def maybe_check_stale_node_a(args, nas, ctx):
    if not args.check_stale_node_a:
        return
    root = args.remote_root
    log_path = root + '/server-a/server.log'
    ctx.saved_logs['node-a-server-a-server.log'] = nas.read_log('node-a', log_path)
    kill_pid_file(nas, 'node-a', root + '/server-a/console-holder.pid', '9')
    script_path = root + '/start-a.sh'
    started = time.monotonic()
    start_detached(nas, 'node-a', args, f'bash {shlex.quote(script_path)}', root + '/server-a/launcher.log', root + '/server-a/launcher.pid')
    deadline = time.monotonic() + 300
    outcome = None
    while time.monotonic() < deadline:
        text = nas.read_log('node-a', log_path)
        if 'LOOM_WORLDSTORE_ONLINE_READY' in text:
            raise RuntimeError('stale node-a became READY after placement moved to node-b')
        if 'LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED' in text:
            outcome = text
            break
        time.sleep(0.5)
    if outcome is None:
        raise RuntimeError('stale node-a did not fail startup within 300s: ' + nas.tail_log('node-a', log_path, 3000))
    stale_published = []
    for player in ctx.players:
        events = parse_published(outcome, player['uuid'])
        for event in events:
            stale_published.append((player, event))
    if stale_published:
        player, event = stale_published[0]
        raise RuntimeError(f'stale node-a published player data for {player_tag(player)} after failover: {event}')
    seconds = round(time.monotonic() - started, 1)
    ctx.stale_checked = True
    ctx.summary['stale_node_a'] = {
        'rejected': True,
        'ready': False,
        'seconds': seconds,
        'players_checked': [player['name'] for player in ctx.players],
        'note': 'startup failed before READY; placement and lease rejection are implicit in the authority retry loop, no explicit denial log line is emitted; player-data publication is additionally session-owner/epoch and Region fenced by PR #42/#50',
    }
    print(f'stale node-a was not READY and failed startup in {seconds}s', flush=True)


def record_versions(args, ctx):
    ctx.summary['paperclip_path'] = str(args.paperclip)
    ctx.summary['loom_path'] = str(args.loom)
    ctx.summary['paperclip_sha256'] = sha256_file(args.paperclip)
    ctx.summary['relay_multiaddr'] = args.relay_multiaddr
    ctx.summary['relay_peer_id'] = args.relay_peer_id
    ctx.summary['player_count'] = args.player_count
    ctx.summary['max_players'] = MAX_PLAYERS
    ctx.summary['soak_seconds_requested'] = args.soak_seconds
    ctx.summary['paper_io_threads_requested'] = args.paper_io_threads
    ctx.summary['node_b_local_authority_requested'] = args.node_b_local_authority
    ctx.summary['fail_on_watchdog_requested'] = args.fail_on_watchdog
    ctx.summary['batch_commit_enabled'] = bool(args.batch_commit_enabled)
    ctx.summary['batch_max_entries'] = args.batch_max_entries
    ctx.summary['batch_max_delay_millis'] = args.batch_max_delay_millis
    ctx.summary['node_cd_workload_timeout_seconds'] = args.node_cd_workload_timeout
    ctx.summary['batch_commit'] = {
        'enabled': bool(args.batch_commit_enabled),
        'max_entries': args.batch_max_entries,
        'max_delay_millis': args.batch_max_delay_millis,
        'fields': {
            'world-store-batch-commit-enabled': bool(args.batch_commit_enabled),
            'world-store-batch-max-entries': args.batch_max_entries,
            'world-store-batch-max-delay-millis': args.batch_max_delay_millis,
        },
        'config_written': {},
        'config_written_all': False,
    }
    ctx.summary['fault_injection'] = {
        'bad_snapshot': {'requested': bool(args.fault_bad_snapshot), 'enabled': bool(args.fault_bad_snapshot),
                         'kind': args.fault_bad_snapshot_kind, 'player_index': args.fault_bad_snapshot_player},
        'duplicate_login': {'requested': bool(args.fault_duplicate_login), 'enabled': bool(args.fault_duplicate_login),
                            'player_index': args.fault_duplicate_login_player},
        'rpo_online_kill': {'requested': bool(args.fault_rpo_online_kill), 'enabled': bool(args.fault_rpo_online_kill)},
        'restore_fallback_config': False,
        'login_timeout_seconds': args.fault_login_timeout,
    }
    ctx.summary['identity_source'] = 'identity_dir' if args.identity_dir is not None else 'generated'
    if args.identity_dir is not None:
        ctx.summary['identity_dir'] = str(args.identity_dir)
    ctx.summary['easytier_role'] = 'ssh-management-and-client-tunnel-target-only; no Loom data plane'
    ctx.summary['client_game_tunnel'] = {'relay_host': args.tunnel_relay_host,
                                         'mode': 'vps-tcp-relay' if args.tunnel_relay_host else 'direct-ssh-target'}
    repo_root = Path(__file__).resolve().parent.parent
    for label, directory in (('shreddedpaper_commit', repo_root), ('loom_commit', args.loom)):
        try:
            head = subprocess.check_output(['git', '-c', 'safe.directory=*', '-C', str(directory), 'rev-parse', 'HEAD'],
                                           timeout=20, text=True).strip()
            ctx.summary[label] = head
        except Exception as exception:
            ctx.summary[label + '_error'] = str(exception)


def validate_loom_fencing_source(args, ctx):
    session_go = args.loom / 'internal' / 'session' / 'session.go'
    proto = args.loom / 'proto' / 'loom' / 'player' / 'v1' / 'player.proto'
    if not session_go.is_file() or not proto.is_file():
        raise RuntimeError('--loom must be a Loom source checkout containing internal/session/session.go and proto/loom/player/v1/player.proto: ' + str(args.loom))
    source = session_go.read_text(errors='replace')
    proto_text = proto.read_text(errors='replace')
    missing = []
    for marker in ('playerDataFormatVersion = 2', 'func (store *Store) Takeover', 'func (store *Store) Claim', 'func (store *Store) QueryPlayerData'):
        if marker not in source:
            missing.append(marker)
    for marker in ('rpc Takeover(', 'rpc Claim(', 'rpc QueryPlayerData('):
        if marker not in proto_text:
            missing.append(marker)
    coordinator_go = args.loom / 'cmd' / 'loom-coordinator' / 'region_authority.go'
    sidecar_go = args.loom / 'cmd' / 'loom-sidecar' / 'main.go'
    relay_missing = []
    if not coordinator_go.is_file() or not sidecar_go.is_file():
        relay_missing.append('cmd/loom-coordinator/region_authority.go and cmd/loom-sidecar/main.go')
    else:
        coordinator_source = coordinator_go.read_text(errors='replace')
        sidecar_source = sidecar_go.read_text(errors='replace')
        for label, text in (('coordinator', coordinator_source), ('sidecar', sidecar_source)):
            markers = ('"wait-for-relay"', '"hole-punch"', '"relay"', 'relay_address')
            if label == 'sidecar':
                markers += ('"authority-timeout"', 'authority_timeout_ms')
            for marker in markers:
                if marker not in text:
                    relay_missing.append(label + ':' + marker)
    if missing:
        raise RuntimeError('--loom lacks Loom PR #49/#50 player-data fencing (build from a4c2954f or newer); missing: ' + ', '.join(missing))
    if relay_missing:
        raise RuntimeError('--loom lacks Loom PR #51 relay / t35 authority-timeout support (--relay/--hole-punch/--wait-for-relay/relay_address/--authority-timeout/authority_timeout_ms); missing: ' + ', '.join(relay_missing))
    ctx.summary['loom_fencing_source_verified'] = True
    ctx.summary['loom_relay_source_verified'] = True
    ctx.summary['loom_fencing_markers'] = ['playerDataFormatVersion=2', 'Claim', 'Takeover', 'QueryPlayerData']
    ctx.summary['loom_relay_markers'] = ['relay', 'hole-punch', 'wait-for-relay', 'relay_address', 'authority-timeout', 'authority_timeout_ms']
    ctx.summary['loom_fencing_reference'] = 'Loom PR #50 a4c2954f (Claim/Takeover/expected-version/Region fencing)'
    ctx.summary['loom_relay_reference'] = 'Loom PR #51 2778894 + t35 authority-timeout/observability (configurable sidecar proxy timeout)'
    ctx.summary['jvm_fencing_required'] = 'ShreddedPaper PR #42 (JVM claim/takeover, owner/sessionEpoch/expectedVersion/region)'
    print('local Loom source has PR #49/#50 fencing and PR #51 static relay markers', flush=True)


def run(args, nas, ctx):
    prepare_players(args, ctx)
    record_versions(args, ctx)
    validate_loom_fencing_source(args, ctx)
    preflight(args, nas, ctx)
    reset_remote(args, nas, ctx)
    ctx.remote_started = True
    deploy(args, nas, ctx)
    prepare_metadata(args, nas, ctx)
    verify_placements(args, nas, ctx, main_owner='node-a', phase='initial')
    prepare_server_configs(args, nas, ctx)
    start_authority(args, nas, ctx)
    start_sidecars(args, nas, ctx)
    start_initial_servers(args, nas, ctx)
    setup_node_a_world(args, nas, ctx)
    setup_node_cd(args, nas, ctx)
    run_client_a(args, nas, ctx)
    verify_node_a_session_ownership(args, nas, ctx)
    wait_player_data_published(args, nas, ctx)
    start_supervisor(args, nas, ctx)
    if args.fault_rpo_online_kill:
        start_rpo_online_clients(args, nas, ctx)
    kill_node_a_and_wait_failover(args, nas, ctx)
    verify_placements(args, nas, ctx, main_owner='node-b', phase='post-failover')
    run_client_b_and_verify(args, nas, ctx)
    verify_fencing_invariants(args, nas, ctx)
    verify_blocks_on_node_b(args, nas, ctx)
    if args.fault_rpo_online_kill:
        verify_rpo_online_kill(args, nas, ctx)
    verify_node_cd_alive(args, nas, ctx)
    verify_placements(args, nas, ctx, main_owner='node-b', phase='final')
    maybe_check_stale_node_a(args, nas, ctx)
    if ctx.stale_checked:
        verify_placements(args, nas, ctx, main_owner='node-b', phase='after-stale')
    if args.fault_bad_snapshot:
        run_bad_snapshot_fault(args, nas, ctx)
    if args.fault_duplicate_login:
        run_duplicate_login_fault(args, nas, ctx)


def cleanup(args, nas, ctx):
    problems = []
    for client in ctx.clients:
        attempt(problems, 'client close', client.close)
    for tunnel in ctx.tunnels:
        attempt(problems, 'tunnel close', tunnel.close)
    if not ctx.remote_started:
        return problems
    root = args.remote_root
    attempt(problems, 'stop supervisor', lambda: stop_process(nas, 'node-b', root + '/failover.pid', 20, problems, 'loom-failover supervisor'))
    servers = (('node-a', 'server-a'), ('node-b', 'server-b'), ('node-c', 'server-c'), ('node-d', 'server-d'))
    live = []
    marks = {}
    stop_report = {node: {'status': 'not_running'} for node, directory in servers}
    for node, directory in servers:
        pid_file = root + '/' + directory + '/server.pid'
        try:
            alive = nas.pid_alive(node, pid_file)
        except Exception as exception:
            problems.append(f'cannot check {node}/{directory} pid: {exception}')
            stop_report[node] = {'status': 'check_failed'}
            continue
        if not alive:
            continue
        live.append((node, directory, pid_file))
        marks[node] = time.monotonic()
        try:
            send_console(nas, node, args, directory, 'stop')
        except Exception as exception:
            problems.append(f'failed to send stop to {node}/{directory}: {exception}')
    stop_timeout = 180
    deadline = time.monotonic() + stop_timeout
    pending = list(live)
    finished = {}
    while pending and time.monotonic() < deadline:
        remaining = []
        now = time.monotonic()
        for node, directory, pid_file in pending:
            try:
                if nas.pid_alive(node, pid_file):
                    remaining.append((node, directory, pid_file))
                else:
                    finished[node] = round(now - marks[node], 1)
            except Exception as exception:
                problems.append(f'cannot poll {node}/{directory} pid: {exception}')
                remaining.append((node, directory, pid_file))
        pending = remaining
        if pending:
            time.sleep(0.5)
    timed_out = []
    for node, directory, pid_file in pending:
        timed_out.append(node)
        finished[node] = round(time.monotonic() - marks[node], 1)
        problems.append(f'{node}/{directory} server did not exit within {stop_timeout}s after console stop')
        attempt(problems, f'kill {node}/{directory}', lambda node=node, pid_file=pid_file: kill_pid_file(nas, node, pid_file, '9'))
        attempt(problems, f'wait {node}/{directory}', lambda node=node, pid_file=pid_file: wait_pid_dead(nas, node, pid_file, 10))
    for node, directory, pid_file in live:
        seconds = finished.get(node)
        if node in timed_out:
            stop_report[node] = {'status': 'timeout', 'seconds': seconds, 'timed_out': True}
        else:
            stop_report[node] = {'status': 'stopped', 'seconds': seconds, 'timed_out': False}
        if seconds is not None:
            ctx.summary['timings'][node + '_stop_seconds'] = seconds
    ctx.summary['stop'] = stop_report
    ctx.summary['stop_timeout_seconds'] = stop_timeout
    record_node_cd_stop(ctx, stop_report)
    for node, directory in servers:
        holder = root + '/' + directory + '/console-holder.pid'
        attempt(problems, f'kill {node} console holder', lambda node=node, holder=holder: kill_pid_file(nas, node, holder, '9'))
    for node in NODE_NAMES:
        attempt(problems, f'stop {node} sidecar', lambda node=node: stop_process(nas, node, root + '/sidecar.pid', 20, problems, node + ' sidecar'))
    attempt(problems, 'stop coordinator', lambda: stop_process(nas, 'node-b', root + '/coordinator.pid', 20, problems, 'coordinator'))
    patterns = [bracket_pattern(args.remote_bin + '/loom-'),
                bracket_pattern(root + '/common/paperclip.jar'),
                r'[s]leep 7200']
    for node in NODE_NAMES:
        for pattern in patterns:
            command = process_match_command(pattern)
            output = attempt(problems, f'pgrep {node}', lambda node=node, command=command: nas.run(node, command, check=False, timeout=30).stdout.strip())
            if output:
                problems.append(f'residual process on {node} matching {pattern}: ' + ' | '.join(output.splitlines()[:5]))
                kill_command = f'pkill -9 -f {shlex.quote(pattern)} 2>/dev/null || true'
                attempt(problems, f'pkill {node}', lambda node=node, kill_command=kill_command: nas.run(node, kill_command, check=False, timeout=30))
    time.sleep(1)
    for node in NODE_NAMES:
        for pattern in patterns:
            command = process_match_command(pattern)
            output = attempt(problems, f'pgrep after cleanup {node}', lambda node=node, command=command: nas.run(node, command, check=False, timeout=30).stdout.strip())
            if output:
                problems.append(f'residual process remained on {node} matching {pattern}: ' + ' | '.join(output.splitlines()[:5]))
    return problems


def collect_evidence(args, nas, ctx):
    errors = []
    evidence = args.evidence_dir
    evidence.mkdir(parents=True, exist_ok=True)
    local_names = []
    for name in list(getattr(ctx, 'client_logs', [])) + [tunnel.log_path.name for tunnel in ctx.tunnels] + ['tunnel-node-a.log', 'tunnel-node-b.log']:
        if name and name not in local_names:
            local_names.append(name)
    for name in local_names:
        source = ctx.local_root / name
        if source.exists():
            try:
                (evidence / name).write_bytes(source.read_bytes())
            except Exception as exception:
                errors.append(f'{name}: {exception}')
    for name, text in ctx.saved_logs.items():
        try:
            (evidence / name).write_text(text)
        except Exception as exception:
            errors.append(f'{name}: {exception}')
    remote = {
        'node-a': [('server-a/server.log', 'node-a-server-a-server.log'), ('sidecar.log', 'node-a-sidecar.log')],
        'node-b': [('server-b/server.log', 'node-b-server-b-server.log'), ('failover.log', 'node-b-failover.log'),
                   ('coordinator.log', 'node-b-coordinator.log'), ('sidecar.log', 'node-b-sidecar.log')],
        'node-c': [('server-c/server.log', 'node-c-server-c-server.log'), ('sidecar.log', 'node-c-sidecar.log')],
        'node-d': [('server-d/server.log', 'node-d-server-d-server.log'), ('sidecar.log', 'node-d-sidecar.log')],
    }
    if ctx.stale_checked:
        remote['node-a'].append(('server-a/server.log', 'node-a-stale-server.log'))
    if not ctx.remote_started:
        return errors
    for node, entries in remote.items():
        for relative, name in entries:
            if name in ctx.saved_logs:
                continue
            try:
                text = nas.read_log(node, args.remote_root + '/' + relative)
                if text:
                    (evidence / name).write_text(text)
            except Exception as exception:
                errors.append(f'{node}:{relative}: {exception}')
    for phase, status_text in ctx.placement_status_texts.items():
        try:
            (evidence / ('node-b-placement-' + phase + '.json')).write_text(status_text)
        except Exception as exception:
            errors.append(f'placement status {phase}: {exception}')
    if ctx.placement_status_text:
        try:
            (evidence / 'node-b-placement-status.json').write_text(ctx.placement_status_text)
        except Exception as exception:
            errors.append(f'placement status: {exception}')
    return errors


def write_summary(args, ctx):
    ctx.summary['total_seconds'] = round(time.monotonic() - ctx.started, 1)
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    (args.evidence_dir / 'summary.json').write_text(json.dumps(ctx.summary, indent=2, ensure_ascii=False) + '\n')


def print_diagnostics(args, nas, ctx):
    local_names = []
    for name in list(getattr(ctx, 'client_logs', [])) + [tunnel.log_path.name for tunnel in ctx.tunnels] + ['tunnel-node-a.log', 'tunnel-node-b.log']:
        if name and name not in local_names:
            local_names.append(name)
    for name in local_names:
        path = ctx.local_root / name
        if path.exists():
            lines = path.read_text(errors='replace').splitlines()
            print(f'--- {name} (tail) ---', flush=True)
            print('\n'.join(lines[-120:]), flush=True)
    if not ctx.remote_started:
        return
    for node, relative in (('node-b', 'failover.log'), ('node-b', 'coordinator.log'),
                           ('node-b', 'server-b/server.log'), ('node-a', 'server-a/server.log'),
                           ('node-c', 'server-c/server.log'), ('node-d', 'server-d/server.log')):
        try:
            text = nas.tail_log(node, args.remote_root + '/' + relative, 12000)
        except Exception as exception:
            print(f'--- {node}:{relative} unavailable: {exception} ---', flush=True)
            continue
        if text:
            print(f'--- {node}:{relative} (tail) ---', flush=True)
            print('\n'.join(text.splitlines()[-120:]), flush=True)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('paperclip', type=lambda value: Path(value).resolve(strict=True),
                        help='local ShreddedPaper PR #42 JVM-fencing server jar')
    parser.add_argument('loom', type=lambda value: Path(value).resolve(strict=True),
                        help='local Loom checkout at PR #49/#51 (fencing + static relay, relay branch 2778894 or newer) with player-session authority')
    parser.add_argument('--vanilla-jar', type=lambda value: Path(value).resolve(strict=True),
                        help='optional local mojang_26.3.jar uploaded to <remote-root>/common/')
    parser.add_argument('--ssh-user', default='jimo')
    parser.add_argument('--ssh-port', type=int, default=22)
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--ssh-key', type=lambda value: Path(value).resolve(strict=True))
    group.add_argument('--ssh-askpass', type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument('--node-a-host', default=DEFAULT_HOSTS['node-a'])
    parser.add_argument('--node-b-host', default=DEFAULT_HOSTS['node-b'])
    parser.add_argument('--node-c-host', default=DEFAULT_HOSTS['node-c'])
    parser.add_argument('--node-d-host', default=DEFAULT_HOSTS['node-d'])
    parser.add_argument('--node-a-java', default=DEFAULT_JAVA['node-a'])
    parser.add_argument('--node-b-java', default=DEFAULT_JAVA['node-b'])
    parser.add_argument('--node-c-java', default=DEFAULT_JAVA['node-c'])
    parser.add_argument('--node-d-java', default=DEFAULT_JAVA['node-d'])
    parser.add_argument('--remote-root', default='/tmp/loom-nas-m5a')
    parser.add_argument('--remote-bin', default='/var/services/homes/jimo/loom-nas-m5a/bin')
    parser.add_argument('--supervisor-key', default=None,
                        help='remote path on node-b of the SSH key used by loom-failover; default <remote-root>/keys/node-b-supervisor')
    parser.add_argument('--server-port', type=int, default=25575)
    parser.add_argument('--player-count', type=int, default=3,
                        help=f'number of concurrent real client players (default: 3; 1 keeps the legacy single-player flow; max: {MAX_PLAYERS}, matching server max-players)')
    parser.add_argument('--soak-seconds', type=float, default=0.0,
                        help='optional soak hold: after all players reconnect/restore on node-b and before disconnect/republish, hold clients online this many seconds while checking node-b/client liveness and fencing (default: 0 = off)')
    parser.add_argument('--paper-io-threads', type=int, default=4,
                        help='write config/paper-global.yml chunk-system.io-threads and worker-threads for every server before startup (default: 4)')
    parser.add_argument('--node-b-local-authority', action='store_true',
                        help='same-host optimization: point only the node-b sidecar --authority at coordinator /ip4/127.0.0.1/udp/<listen-port>/quic-v1/p2p/<coordinator-peer>; node-a/c/d stay on relay circuit; node-b still registers with the relay')
    parser.add_argument('--batch-commit-enabled', action='store_true',
                        help='enable JVM online WorldStore CommitBatch by writing loom.world-store-batch-commit-enabled: true to every server shreddedpaper.yml (default: off)')
    parser.add_argument('--batch-max-entries', type=int, default=32,
                        help='loom.world-store-batch-max-entries written to shreddedpaper.yml (1..64, default: 32; validated by ShreddedPaper even when batch commit is disabled)')
    parser.add_argument('--batch-max-delay-millis', type=int, default=2,
                        help='loom.world-store-batch-max-delay-millis written to shreddedpaper.yml (0..100, default: 2)')
    parser.add_argument('--node-cd-workload-timeout', type=int, default=240,
                        help='seconds to wait for each node-c/node-d workload Saved-the-game and CHUNK_DATA commit marker (default: 240; raise for high-RTT nodes)')
    parser.add_argument('--restore-timeout-ms', type=int, default=60000)
    parser.add_argument('--goarch', default='amd64', help='GOARCH for Loom binaries built for the NAS nodes')
    parser.add_argument('--loom-transport-bin', type=lambda value: Path(value).resolve(strict=True), default=None,
                        help='prebuilt linux loom-transport (for runners without Go; use with --skip-deploy)')
    parser.add_argument('--relay-multiaddr', default=os.environ.get('LOOM_RELAY_MULTIADDR'),
                        help='required full public Loom static relay multiaddr including /p2p/<relay-peer-id> (or env LOOM_RELAY_MULTIADDR); the VPS relay must already be running')
    parser.add_argument('--identity-dir', type=lambda value: Path(value).expanduser().resolve(strict=True), default=None,
                        help='pre-generated fixed identity directory with relay.key, coordinator.key and node-a..node-d.key (or env LOOM_IDENTITY_DIR); the VPS relay ACL must include these peer IDs')
    parser.add_argument('--local-coordinator-bin', type=lambda value: Path(value).resolve(strict=True), default=None,
                        help='local linux loom-coordinator binary used to generate metadata.json quickly before upload')
    parser.add_argument('--tunnel-relay-host', default=None,
                        help='optional TCP relay host for client game tunnels (e.g. a VPS that reaches the NAS game ports)')
    parser.add_argument('--tunnel-relay-port', type=int, default=22)
    parser.add_argument('--tunnel-relay-user', default='root')
    parser.add_argument('--tunnel-relay-key', type=lambda value: Path(value).resolve(strict=True), default=None)
    parser.add_argument('--tunnel-relay-ssh', default=None,
                        help='real ssh binary for the relay tunnel (bypasses PATH wrappers)')
    parser.add_argument('--evidence-dir', type=lambda value: Path(value).expanduser().resolve(), default=None)
    parser.add_argument('--skip-deploy', action='store_true',
                        help='reuse pre-deployed M3 fencing+relay Loom binaries and PR #42 server jar; still builds/copies loom-transport and uploads identities (fixed when --identity-dir is set)')
    parser.add_argument('--skip-node-cd-workload', action='store_true',
                        help='skip node-c/node-d forceload/save workload for player-fencing acceptance; '
                             'node-c/d still start, must stay alive, and placement/cleanup checks remain active')
    parser.add_argument('--check-stale-node-a', action='store_true',
                        help='after the acceptance, restart node-a and require that it cannot become READY')
    parser.add_argument('--fault-rpo-online-kill', action='store_true',
                        help='fault injection: after the baseline PUBLISHED snapshot, reconnect players to node-a, keep them online unsaved (place an extra gold block), SIGKILL node-a, and verify node-b restores only the last PUBLISHED snapshot (records explicit non-zero RPO boundary)')
    parser.add_argument('--fault-bad-snapshot', action='store_true',
                        help='fault injection: after node-b PUBLISHED v2, tamper a local player marker/snapshot artifact on node-b, attempt a fresh login, and require fail-closed rejection without overwriting local files; original artifacts are restored from backup')
    parser.add_argument('--fault-bad-snapshot-kind', choices=('marker', 'data', 'stats', 'both'), default='data',
                        help='which node-b local artifact to tamper for --fault-bad-snapshot (default: data; both = marker then data)')
    parser.add_argument('--fault-bad-snapshot-player', type=int, default=0,
                        help='0-based player index targeted by --fault-bad-snapshot (default: 0)')
    parser.add_argument('--fault-duplicate-login', action='store_true',
                        help='fault injection: after normal acceptance, log the same UUID in twice on active node-b while the first real client stays online; require exactly one admitted and no ownership/epoch change or cross-save')
    parser.add_argument('--fault-duplicate-login-player', type=int, default=0,
                        help='0-based player index targeted by --fault-duplicate-login (default: 0)')
    parser.add_argument('--fault-login-timeout', type=int, default=180,
                        help='seconds to wait for fault-injection login attempts (READY vs rejection; default: 180)')
    parser.add_argument('--fail-on-watchdog', action='store_true',
                        help='treat server watchdog thread-dump lines in the start, play, failover and stop window as a failure')
    args = parser.parse_args()
    relay_raw = args.relay_multiaddr or os.environ.get('LOOM_RELAY_MULTIADDR')
    try:
        args.relay_multiaddr, args.relay_peer_id = parse_relay_multiaddr(relay_raw)
    except RuntimeError as exception:
        parser.error(str(exception))
    if args.identity_dir is None:
        env_identity = os.environ.get('LOOM_IDENTITY_DIR')
        if env_identity:
            try:
                args.identity_dir = Path(env_identity).expanduser().resolve(strict=True)
            except OSError as exception:
                parser.error('--identity-dir: ' + str(exception))
    if args.identity_dir is not None:
        try:
            validate_identity_dir(args.identity_dir)
        except RuntimeError as exception:
            parser.error(str(exception))
    if not (1 <= args.ssh_port <= 65535):
        parser.error('--ssh-port must be between 1 and 65535')
    if not (1 <= args.server_port <= 65535):
        parser.error('--server-port must be between 1 and 65535')
    if not (1 <= args.player_count <= MAX_PLAYERS):
        parser.error(f'--player-count must be between 1 and {MAX_PLAYERS} (server max-players={MAX_PLAYERS})')
    if args.soak_seconds < 0:
        parser.error('--soak-seconds must be non-negative')
    if args.paper_io_threads <= 0:
        parser.error('--paper-io-threads must be positive')
    if not (1 <= args.batch_max_entries <= 64):
        parser.error('--batch-max-entries must be between 1 and 64')
    if not (0 <= args.batch_max_delay_millis <= 100):
        parser.error('--batch-max-delay-millis must be between 0 and 100')
    if args.node_cd_workload_timeout <= 0:
        parser.error('--node-cd-workload-timeout must be positive')
    if not (0 <= args.fault_bad_snapshot_player < args.player_count):
        parser.error('--fault-bad-snapshot-player must be a 0-based index below --player-count')
    if not (0 <= args.fault_duplicate_login_player < args.player_count):
        parser.error('--fault-duplicate-login-player must be a 0-based index below --player-count')
    if args.fault_login_timeout <= 0:
        parser.error('--fault-login-timeout must be positive')
    if args.restore_timeout_ms <= 0:
        parser.error('--restore-timeout-ms must be positive')
    for name in ('remote_root', 'remote_bin'):
        value = getattr(args, name)
        if not value.startswith('/'):
            parser.error('--' + name.replace('_', '-') + ' must be absolute')
        setattr(args, name, value.rstrip('/') or '/')
    args.hosts = {'node-a': args.node_a_host, 'node-b': args.node_b_host, 'node-c': args.node_c_host, 'node-d': args.node_d_host}
    args.javas = {'node-a': args.node_a_java, 'node-b': args.node_b_java, 'node-c': args.node_c_java, 'node-d': args.node_d_java}
    if args.supervisor_key is None:
        args.supervisor_key = args.remote_root + '/keys/node-b-supervisor'
    if len(set(args.hosts.values())) != 4:
        parser.error('node-a..node-d hosts must be four distinct hosts')
    return args


def main():
    args = parse_args()
    if args.evidence_dir is None:
        stamp = time.strftime('%Y%m%d-%H%M%S')
        args.evidence_dir = (Path.cwd() / 'logs' / ('m2-nas-player-failover-evidence-' + stamp)).resolve()
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    local_root = Path(tempfile.mkdtemp(prefix='loom-nas-player-failover-'))
    ctx = Context(args, local_root)
    nas = Nas(args, local_root)
    print(f'evidence directory: {args.evidence_dir}', flush=True)
    print('nodes: ' + json.dumps(args.hosts), flush=True)
    error = None
    cleanup_problems = []
    evidence_errors = []
    try:
        run(args, nas, ctx)
    except BaseException as exception:
        error = exception
        print(f'--- test failed: {exception} ---', file=sys.stderr, flush=True)
    try:
        cleanup_problems = cleanup(args, nas, ctx)
    except BaseException as exception:
        cleanup_problems = [f'cleanup crashed: {exception}']
        print(f'--- cleanup crashed: {exception} ---', file=sys.stderr, flush=True)
    batch_errors = []
    if ctx.remote_started:
        try:
            collect_batch_observations(args, nas, ctx)
        except BaseException as exception:
            batch_errors = [f'batch observation collection crashed: {exception}']
            ctx.summary.setdefault('batch_commit', {})['observation_error'] = str(exception)
            print(f'WARNING: batch observation collection crashed: {exception}', flush=True)
    watchdog_errors = []
    if ctx.remote_started:
        try:
            collect_watchdog(args, nas, ctx)
        except BaseException as exception:
            watchdog_errors = [f'watchdog collection crashed: {exception}']
    watchdog_count = ctx.summary.get('watchdog_event_count', 0)
    if args.fail_on_watchdog and watchdog_count:
        ctx.summary['watchdog_gate'] = 'fail'
    elif watchdog_count:
        ctx.summary['watchdog_gate'] = 'warn'
    else:
        ctx.summary['watchdog_gate'] = 'clean'
    if error is None and args.fail_on_watchdog and watchdog_count:
        error = RuntimeError('server watchdog detected in the test and stop window: ' + str(watchdog_count) + ' lines; see summary.watchdog_events')
    try:
        evidence_errors = collect_evidence(args, nas, ctx)
    except BaseException as exception:
        evidence_errors = [f'evidence collection crashed: {exception}']
    evidence_errors = watchdog_errors + batch_errors + evidence_errors
    ctx.summary['cleanup_problems'] = cleanup_problems
    ctx.summary['evidence_errors'] = evidence_errors
    ctx.summary['finished_at'] = time.strftime('%Y-%m-%dT%H:%M:%S%z')
    if error is None and not cleanup_problems and not evidence_errors:
        ctx.summary['result'] = 'PASS'
        write_summary(args, ctx)
        suffix = ''
        if watchdog_count:
            suffix = f'; WARNING: {watchdog_count} watchdog lines recorded in the test and stop window, strict M3 gate requires --fail-on-watchdog'
        print(f'PASS: 4-node NAS real-client player-data fencing failover and reconnect verified over loom relay circuit (players={args.player_count}); evidence={args.evidence_dir}{suffix}', flush=True)
        shutil.rmtree(local_root, ignore_errors=True)
        return
    ctx.summary['result'] = 'FAIL'
    if error is not None:
        ctx.summary['error'] = str(error)
    elif cleanup_problems:
        ctx.summary['error'] = 'cleanup problems: ' + '; '.join(cleanup_problems)
    else:
        ctx.summary['error'] = 'evidence errors: ' + '; '.join(evidence_errors)
    write_summary(args, ctx)
    print_diagnostics(args, nas, ctx)
    print(f'evidence directory retained for inspection: {args.evidence_dir}', file=sys.stderr, flush=True)
    if error is not None:
        raise error
    if cleanup_problems:
        raise RuntimeError('cleanup left problems: ' + '; '.join(cleanup_problems))
    raise RuntimeError('evidence collection failed: ' + '; '.join(evidence_errors))


if __name__ == '__main__':
    main()
