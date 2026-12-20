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

Flow (node-a and node-b own Region 100,100; node-c owns 112,100 and node-d
owns 124,100, all three dimensions; Loom PR #49/#50 a4c2954f + ShreddedPaper
PR #42 JVM fencing):
  1. deploy or verify the M3 ShreddedPaper jar (JVM fencing) and Loom PR #51
     binaries on all nodes; reject a local Loom checkout without Claim/Takeover,
     playerDataFormatVersion=2 or --relay/--hole-punch/--wait-for-relay/
     relay_address; with --identity-dir the fixed relay/coordinator/node-a..d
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
     with --player-sessions --relay --hole-punch --wait-for-relay 30s, and
     node-a/node-c/node-d start online WorldStore servers; node-b stays standby;
  3. a real LoomRealPlayerClient JVM joins node-a through an SSH loopback
     tunnel, places a gold block at 12806,101,12806 and disconnects; node-a logs
     LOOM_PLAYER_DATA_SESSION_ACQUIRED epoch=1 node=node-a and
     LOOM_PLAYER_DATA_PUBLISHED version=1 source=node-a owner=node-a
     sessionEpoch=1 region=minecraft:overworld,100,100;
  4. node-a is killed with SIGKILL; the loom-failover supervisor on node-b
     detects the failed SSH health check, moves the 3x3x3 placement footprint
     to node-b (verified active through status) and starts node-b, which
     ForceHandoffs the leases and becomes READY;
  5. the same offline UUID joins node-b; node-b logs
     LOOM_PLAYER_DATA_TAKEOVER_START ... previousOwner=node-a previousEpoch=1,
     LOOM_PLAYER_DATA_TAKEOVER owner=node-b epoch=2,
     LOOM_PLAYER_DATA_RESTORED version=1 source=node-a ... sessionEpoch=2; the
     client verifies its restored position and the .dat/stats/advancements
     files match node-a byte-for-byte;
  6. after disconnect node-b publishes version=2 source=node-b owner=node-b
     sessionEpoch=2 region=minecraft:overworld,100,100; the script asserts no
     LOOM_PLAYER_DATA_FENCED/LOGIN_FENCED/TAKEOVER_FAILED/CLAIM_FAILED/
     CAPTURE_FAILED/PUBLISH_FAILED events, console checks prove the platform
     stone and both player-placed gold blocks survive, and node-c/node-d still
     answer console commands while keeping their placement ownership.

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
    matches --paper-io-threads.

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
      [--paper-io-threads 4] [--node-b-local-authority]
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
--skip-deploy requires pre-deployed M3 fencing+relay binaries at --remote-bin
and the PR #42 paperclip jar at <remote-root>/common/paperclip.jar.  For strict
watchdog reruns pair --paper-io-threads (default 4) with a ShreddedPaper build
containing PR #44 (remove per-write AuthorizeWrite) and --fail-on-watchdog;
--node-b-local-authority is optional and isolates the same-host node-b path
without disabling relay fallback coverage for node-a/node-c/node-d.
'''

import argparse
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
PLAYER_NAME = 'LoomOnlinePlayer'
PLAYER_SPAWN_A = (12804.5, 101.0, 12804.5)
PLAYER_TARGET_A = (12806, 101, 12806)
PLAYER_SAVED_POSITION = (12805.5, 101.0, 12805.5)
PLAYER_TARGET_B = (12805, 101, 12806)
PLATFORM_BLOCK = (12804, 100, 12804)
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


IDENTITY_KEY_NAMES = ('relay', 'coordinator') + NODE_NAMES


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
    relay_address = relay_match.group(1) if relay_match else None
    if relay_address:
        validate_relay_circuit(relay_address, node_peer, relay_multiaddr, 'sidecar relay_address', forbidden_hosts)
    return {'grpc_address': grpc_match.group(1) if grpc_match else None,
            'relay_address': relay_address,
            'relay_registered': relay_address is not None,
            'relay_peer_id': node_peer}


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
        'max-players=4',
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


def shreddedpaper_config(node, owned_region, restore_timeout_ms):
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
    ctx.summary['coordinator_flags_verified'] = ['player-session-store', 'coordinator-metadata', 'relay', 'hole-punch', 'wait-for-relay']
    ctx.summary['sidecar_flags_verified'] = ['player-sessions', 'relay', 'hole-punch', 'wait-for-relay']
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
    for node, directory, name, region, level_type, foreground in specs:
        server_dir = root + '/' + directory
        cache = server_dir + '/cache'
        vanilla_link = cache + '/mojang_26.3.jar'
        vanilla_source = common + '/mojang_26.3.jar'
        nas.run(node, f'rm -rf {shlex.quote(server_dir)} && mkdir -p {shlex.quote(cache)}', timeout=60)
        nas.write(node, server_dir + '/eula.txt', 'eula=true' + chr(10))
        nas.write(node, server_dir + '/server.properties', server_properties(args.server_port, level_type))
        nas.write(node, server_dir + '/shreddedpaper.yml', shreddedpaper_config(name, region, args.restore_timeout_ms))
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
    print(f'server directories, properties, shreddedpaper.yml, config/paper-global.yml (io-threads={args.paper_io_threads}, worker-threads={args.paper_io_threads}) and start scripts are written', flush=True)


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
                            '--wait-for-relay', '30s',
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


def setup_node_a_world(args, nas, ctx):
    root = args.remote_root
    log_path = root + '/server-a/server.log'
    commands = (
        'execute in minecraft:overworld run gamerule respawn_radius 0',
        'execute in minecraft:overworld run forceload add 12800 12800 12815 12815',
        'execute in minecraft:overworld run setworldspawn 12804 101 12804',
        'execute in minecraft:overworld run fill 12802 100 12802 12806 100 12806 minecraft:stone',
        'execute in minecraft:overworld run fill 12802 101 12802 12806 103 12806 minecraft:air',
    )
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


def setup_node_cd(args, nas, ctx):
    if args.skip_node_cd_workload:
        print('node-c/node-d write workload skipped by flag; liveness and placement checks remain active', flush=True)
        ctx.summary['node_cd_workload_skipped'] = True
        return
    root = args.remote_root
    specs = (
        ('node-c', 'server-c', NODE_C_BLOCK, NODE_C_CENTER, (896, 800)),
        ('node-d', 'server-d', NODE_D_BLOCK, NODE_D_CENTER, (992, 800)),
    )
    started = time.monotonic()
    for node, directory, block, center, chunk in specs:
        log_path = root + '/' + directory + '/server.log'
        mark = nas.log_mark(node, log_path)
        send_console(nas, node, args, directory, f'forceload add {block[0]} {block[2]}')
        time.sleep(2)
        send_console(nas, node, args, directory, f'setblock {block[0]} {block[1]} {block[2]} stone')
        time.sleep(1)
        send_console(nas, node, args, directory, 'save-all flush')
        nas.wait_log(node, log_path, re.compile(r'Saved the game'), 240, f'{node} workload save completion', offset=mark)
        nas.wait_log(node, log_path, commit_pattern(center, chunk[0], chunk[1]), 60, f'{node} CHUNK_DATA commit', offset=mark)
    ctx.summary['timings']['node_cd_workload_seconds'] = round(time.monotonic() - started, 1)
    print('node-c and node-d committed their own Regions', flush=True)


def run_client(args, ctx, name, port, spawn, target, log_name, on_placed=None):
    gradle = GAMEPLAY.gradle_prefix()
    log_path = ctx.local_root / log_name
    client = GAMEPLAY.ClientProcess(GAMEPLAY.client_command(gradle, port, name, spawn, target),
                                    GAMEPLAY.REPO_ROOT, log_path, name)
    ctx.clients.append(client)
    info = {'name': name}
    ready_line = client.wait_for_text('LOOM_REAL_PLAYER READY', 900)
    print('client: ' + ready_line.strip(), flush=True)
    match = CLIENT_READY_RE.search(ready_line)
    if not match:
        raise RuntimeError('could not parse client READY line: ' + ready_line.strip())
    info['name'] = match.group(1)
    info['uuid'] = match.group(2)
    placed_line = client.wait_for_text('LOOM_REAL_PLAYER PLACED', 300)
    print('client: ' + placed_line.strip(), flush=True)
    match = CLIENT_PLACED_RE.search(placed_line)
    if not match:
        raise RuntimeError('could not parse client PLACED line: ' + placed_line.strip())
    info['placed'] = (int(match.group(2)), int(match.group(3)), int(match.group(4)))
    if on_placed is not None:
        on_placed(info)
    client.assert_no_token('LOOM_REAL_PLAYER ERROR', 'active session')
    client.send_line('')
    disconnected_line = client.wait_for_text('LOOM_REAL_PLAYER DISCONNECTED', 120)
    print('client: ' + disconnected_line.strip(), flush=True)
    code = client.wait_exit(120)
    if code != 0:
        raise RuntimeError(f'client {name} failed with exit code {code}')
    client.assert_no_token('LOOM_REAL_PLAYER ERROR', 'completed session')
    return info


def run_client_a(args, nas, ctx):
    tunnel = Tunnel(nas, 'node-a', free_port(), args.server_port, ctx.local_root / 'tunnel-node-a.log')
    ctx.tunnels.append(tunnel)
    wait_tunnel_ready(tunnel)
    started = time.monotonic()
    info = run_client(args, ctx, PLAYER_NAME, tunnel.local_port, PLAYER_SPAWN_A, PLAYER_TARGET_A, 'client-a.log')
    ctx.summary['timings']['client_a_seconds'] = round(time.monotonic() - started, 1)
    if info.get('name') != PLAYER_NAME:
        raise RuntimeError('client A joined with unexpected name: ' + str(info))
    placed = info.get('placed')
    if placed != PLAYER_TARGET_A:
        raise RuntimeError(f'client A placed {placed} != {PLAYER_TARGET_A}')
    ctx.player_uuid = info['uuid']
    ctx.summary['client_a'] = {'name': info['name'], 'uuid': info['uuid'], 'placed': list(placed),
                               'expected_spawn': list(PLAYER_SPAWN_A)}
    print(f'client A uuid={info["uuid"]} placed={placed}', flush=True)


def verify_node_a_session_ownership(args, nas, ctx):
    root = args.remote_root
    log_path = root + '/server-a/server.log'
    player = ctx.player_uuid
    deadline = time.monotonic() + 60
    while True:
        text = nas.read_log('node-a', log_path)
        owned = parse_session_owned(text, player)
        if owned:
            raise RuntimeError('node-a logged SESSION_OWNED although the authority was supposed to be clean; player session pre-existed: ' + owned[-1]['line'])
        acquired = parse_session_acquired(text, player)
        if acquired:
            event = acquired[-1]
            if event['epoch'] != 1 or event['node'] != 'node-a':
                raise RuntimeError('node-a SESSION_ACQUIRED has unexpected epoch/node: ' + event['line'])
            break
        claimed = parse_claimed(text, player)
        if claimed:
            raise RuntimeError('node-a logged LOOM_PLAYER_DATA_CLAIMED instead of SESSION_ACQUIRED. CLAIMED is only the branch for an existing player_data record without a session; a clean sessions.db acceptance must produce SESSION_ACQUIRED epoch=1: ' + claimed[-1]['line'])
        if time.monotonic() >= deadline:
            raise RuntimeError('timed out waiting for node-a SESSION_ACQUIRED (or CLAIMED diagnostics); log tail:\n' + text[-4000:])
        time.sleep(0.5)
    ctx.session_branch = 'acquired'
    ctx.node_a_session_event = event
    ctx.summary['session_ownership_node_a'] = {
        'branch': 'acquired',
        'epoch': event['epoch'],
        'node': event['node'],
        'line': event['line'],
        'note': 'new player on clean sessions.db: Query NOT_FOUND -> QueryPlayerData NOT_FOUND -> Acquire(epoch=1); CLAIMED is the stale-data branch and is rejected for this clean-run acceptance',
    }
    ctx.summary['checks'].append('node-a:session:acquired:epoch=1')
    print('node-a session ownership acquired epoch=1 node=node-a', flush=True)


def wait_player_data_published(args, nas, ctx):
    root = args.remote_root
    log_path = root + '/server-a/server.log'
    player = ctx.player_uuid
    mark = nas.log_mark('node-a', log_path)
    started = time.monotonic()
    send_console(nas, 'node-a', args, 'server-a', 'save-all flush')
    nas.wait_log('node-a', log_path, re.compile(r'Saved the game'), 180, 'node-a player save completion', offset=mark)
    nas.wait_log('node-a', log_path, commit_pattern(MAIN_CENTER, 800, 800), 120, 'node-a player chunk commit', offset=mark)
    event, text = wait_player_event(nas, 'node-a', log_path, parse_published, player,
                                    lambda item: item['source'] == 'node-a', 120, 'node-a player-data publication')
    failures = parse_player_failures(text, player)
    if failures:
        raise RuntimeError('node-a reported a fencing/failure event: ' + failures[-1])
    version = event['version']
    size = event['size']
    source = event['source']
    owner = event['owner']
    epoch = event['sessionEpoch']
    region = event['region']
    checksum = event['checksum']
    retry = event['retry']
    if version != 1:
        raise RuntimeError('node-a PUBLISHED version=' + str(version) + ', expected 1 on clean authority: ' + event['line'])
    if source != 'node-a' or owner != 'node-a':
        raise RuntimeError('node-a PUBLISHED source/owner unexpected: ' + event['line'])
    if epoch != 1:
        raise RuntimeError('node-a PUBLISHED sessionEpoch=' + str(epoch) + ', expected 1: ' + event['line'])
    if region != PLAYER_REGION:
        raise RuntimeError('node-a PUBLISHED region=' + str(region) + ', expected ' + PLAYER_REGION + ': ' + event['line'])
    if retry != 'false':
        raise RuntimeError('node-a PUBLISHED retry=' + str(retry) + ', expected false on happy path: ' + event['line'])
    if not re.fullmatch(r'[0-9a-f]{64}', checksum):
        raise RuntimeError('node-a PUBLISHED checksum is not a SHA-256 hex digest: ' + event['line'])
    skips = parse_restore_skipped(text, player)
    ctx.published = event
    ctx.summary['player_data'] = {
        'player': player,
        'published_version': version,
        'published_source': source,
        'published_owner': owner,
        'published_session_epoch': epoch,
        'published_size': size,
        'published_checksum': checksum,
        'published_retry': retry,
        'published_region': region,
        'node_a_restore_skipped_reasons': [skip['reason'] for skip in skips],
        'rpo_note': 'RPO is the last successfully PUBLISHED snapshot before the node-a kill; login/publication is fenced by session owner/epoch, expected-version CAS and Region placement/lease (Loom PR #50 / ShreddedPaper PR #42)',
    }
    files = hash_player_files(nas, 'node-a', args, 'server-a', player)
    ctx.player_files_a = files
    ctx.summary['player_data']['node_a_files'] = files
    ctx.summary['timings']['node_a_save_publish_seconds'] = round(time.monotonic() - started, 1)
    print(f'node-a published player snapshot version={version} source={source} owner={owner} sessionEpoch={epoch} region={region}', flush=True)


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


def kill_node_a_and_wait_failover(args, nas, ctx):
    root = args.remote_root
    server_a_log = root + '/server-a/server.log'
    server_b_log = root + '/server-b/server.log'
    pid_a = shlex.quote(root + '/server-a/server.pid')
    kill_started = time.monotonic()
    nas.run('node-a', f'kill -9 $(cat {pid_a})', timeout=30)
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


def run_client_b_and_verify(args, nas, ctx):
    root = args.remote_root
    server_b_log = root + '/server-b/server.log'
    player = ctx.player_uuid
    published = ctx.published
    tunnel = Tunnel(nas, 'node-b', free_port(), args.server_port, ctx.local_root / 'tunnel-node-b.log')
    ctx.tunnels.append(tunnel)
    wait_tunnel_ready(tunnel)
    def on_placed(info):
        takeover, text = wait_player_event(nas, 'node-b', server_b_log, parse_takeover, player,
                                           lambda item: item['owner'] == 'node-b' and item['epoch'] == 2,
                                           60, 'node-b player-session takeover')
        if takeover['region'] != PLAYER_REGION:
            raise RuntimeError('node-b TAKEOVER region=' + str(takeover['region']) + ', expected ' + PLAYER_REGION + ': ' + takeover['line'])
        starts = parse_takeover_start(text, player)
        if not starts:
            raise RuntimeError('node-b TAKEOVER logged without TAKEOVER_START: ' + takeover['line'])
        start = starts[-1]
        if start['previousOwner'] != 'node-a' or start['previousEpoch'] != 1 or start['region'] != PLAYER_REGION:
            raise RuntimeError('node-b TAKEOVER_START unexpected previous owner/epoch/region: ' + start['line'])
        failures = parse_player_failures(text, player)
        if failures:
            raise RuntimeError('node-b reported a fencing/failure event before restore: ' + failures[-1])
        event, text = wait_player_event(nas, 'node-b', server_b_log, parse_restored, player,
                                        lambda item: True, 60, 'node-b player-data restore')
        skipped = parse_restore_skipped(text, player)
        if skipped:
            raise RuntimeError('node-b skipped restoring player data: ' + str(skipped[-1]))
        if event['source'] != published['source']:
            raise RuntimeError('node-b restored player data from source ' + str(event['source']) + ', expected ' + str(published['source']))
        if (event['version'] != published['version'] or event['size'] != published['size']
                or event['checksum'] != published['checksum']):
            raise RuntimeError('node-b restored a different snapshot: restored=' + str(event) + ' published=' + str(published))
        if event['sessionEpoch'] != 2:
            raise RuntimeError('node-b RESTORED sessionEpoch=' + str(event['sessionEpoch']) + ', expected 2: ' + event['line'])
        ctx.takeover_start_event = start
        ctx.takeover_event = takeover
        ctx.restored_event = event
        files_b = hash_player_files(nas, 'node-b', args, 'server-b', player)
        assert_player_files_match(ctx.player_files_a, files_b, player)
        ctx.player_files_b = files_b
        restored_version = event['version']
        restored_source = event['source']
        restored_epoch = event['sessionEpoch']
        print(f'node-b restored player snapshot version={restored_version} source={restored_source} sessionEpoch={restored_epoch} and files match node-a', flush=True)
    started = time.monotonic()
    info = run_client(args, ctx, PLAYER_NAME, tunnel.local_port, PLAYER_SAVED_POSITION, PLAYER_TARGET_B,
                      'client-b.log', on_placed=on_placed)
    ctx.summary['timings']['client_b_seconds'] = round(time.monotonic() - started, 1)
    uuid_b = info.get('uuid', '')
    if uuid_b.lower() != player.lower():
        raise RuntimeError(f'client B UUID {uuid_b} != client A UUID {player}')
    placed_b = info.get('placed')
    if placed_b != PLAYER_TARGET_B:
        raise RuntimeError(f'client B placed {placed_b} != {PLAYER_TARGET_B}')
    if ctx.restored_event is None or ctx.takeover_event is None or ctx.takeover_start_event is None:
        raise RuntimeError('client B did not verify restored player data and takeover')
    ctx.summary['client_b'] = {'name': info['name'], 'uuid': info['uuid'], 'placed': list(placed_b),
                               'expected_spawn': list(PLAYER_SAVED_POSITION)}
    mark = nas.log_mark('node-b', server_b_log)
    started = time.monotonic()
    send_console(nas, 'node-b', args, 'server-b', 'save-all flush')
    nas.wait_log('node-b', server_b_log, re.compile(r'Saved the game'), 180, 'node-b player save completion', offset=mark)
    ctx.summary['timings']['node_b_save_all_seconds'] = round(time.monotonic() - started, 1)
    nas.wait_log('node-b', server_b_log, commit_pattern(MAIN_CENTER, 800, 800), 120, 'node-b player chunk commit', offset=mark)
    restored = ctx.restored_event
    restored_version = restored['version']
    new_event, text = wait_player_event(nas, 'node-b', server_b_log, parse_published, player,
                                        lambda item: item['source'] == 'node-b' and item['version'] > restored_version,
                                        120, 'node-b player-data republish')
    failures = parse_player_failures(text, player)
    if failures:
        raise RuntimeError('node-b reported a fencing/failure event: ' + failures[-1])
    if 'LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED' in text:
        raise RuntimeError('node-b logged STARTUP_FAILED')
    new_version = new_event['version']
    new_source = new_event['source']
    new_owner = new_event['owner']
    new_epoch = new_event['sessionEpoch']
    new_size = new_event['size']
    new_checksum = new_event['checksum']
    new_region = new_event['region']
    new_retry = new_event['retry']
    if new_version != 2:
        raise RuntimeError('node-b PUBLISHED version=' + str(new_version) + ', expected 2: ' + new_event['line'])
    if new_source != 'node-b' or new_owner != 'node-b':
        raise RuntimeError('node-b PUBLISHED source/owner unexpected: ' + new_event['line'])
    if new_epoch != 2:
        raise RuntimeError('node-b PUBLISHED sessionEpoch=' + str(new_epoch) + ', expected 2: ' + new_event['line'])
    if new_region != PLAYER_REGION:
        raise RuntimeError('node-b PUBLISHED region=' + str(new_region) + ', expected ' + PLAYER_REGION + ': ' + new_event['line'])
    if new_retry != 'false':
        raise RuntimeError('node-b PUBLISHED retry=' + str(new_retry) + ', expected false on happy path: ' + new_event['line'])
    if not re.fullmatch(r'[0-9a-f]{64}', new_checksum):
        raise RuntimeError('node-b PUBLISHED checksum is not a SHA-256 hex digest: ' + new_event['line'])
    ready_pos = text.find('LOOM_WORLDSTORE_ONLINE_READY')
    takeover_start_pos = text.find(ctx.takeover_start_event['line'])
    takeover_pos = text.find(ctx.takeover_event['line'])
    restored_pos = text.find(restored['line'])
    published_pos = text.find(new_event['line'])
    if min(ready_pos, takeover_start_pos, takeover_pos, restored_pos, published_pos) < 0:
        raise RuntimeError('node-b log is missing READY, TAKEOVER or player-data lines')
    if not (ready_pos < takeover_start_pos < takeover_pos < restored_pos < published_pos):
        raise RuntimeError('node-b ordering invalid: ready=' + str(ready_pos) + ' takeover_start=' + str(takeover_start_pos)
                           + ' takeover=' + str(takeover_pos) + ' restored=' + str(restored_pos) + ' published=' + str(published_pos))
    data = ctx.summary['player_data']
    start = ctx.takeover_start_event
    takeover = ctx.takeover_event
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
        'node_b_files': ctx.player_files_b,
        'files_match': True,
        'republished_version': new_version,
        'republished_source': new_source,
        'republished_owner': new_owner,
        'republished_session_epoch': new_epoch,
        'republished_size': new_size,
        'republished_checksum': new_checksum,
        'republished_region': new_region,
        'republished_retry': new_retry,
    })
    ctx.republished_event = new_event
    print(f'node-b republished snapshot version={new_version} source={new_source} owner={new_owner} sessionEpoch={new_epoch} region={new_region}', flush=True)


def verify_fencing_invariants(args, nas, ctx):
    root = args.remote_root
    player = ctx.player_uuid
    violations = []
    for node, relative in (('node-a', 'server-a/server.log'), ('node-b', 'server-b/server.log')):
        text = nas.read_log(node, root + '/' + relative)
        for line in parse_player_failures(text, player):
            violations.append(node + ': ' + line)
    if violations:
        raise RuntimeError('fencing/failure events on the happy path: ' + ' | '.join(violations[:5]))
    node_b_text = nas.read_log('node-b', root + '/server-b/server.log')
    skipped = parse_restore_skipped(node_b_text, player)
    if skipped:
        raise RuntimeError('node-b logged RESTORE_SKIPPED for the reconnected player on the happy path: ' + str(skipped[-1]))
    if not ctx.republished_event or not ctx.restored_event or not ctx.takeover_event:
        raise RuntimeError('fencing invariants require completed takeover/restore/republish')
    if ctx.republished_event['version'] <= ctx.restored_event['version']:
        raise RuntimeError('node-b republished version did not advance: ' + str(ctx.republished_event))
    ctx.summary['forbidden_player_events'] = []
    ctx.summary['fencing_checks'] = {
        'session_owner_epoch_fenced': True,
        'expected_version_cas': True,
        'region_authorized': True,
        'node_a_session_acquired_epoch': ctx.node_a_session_event['epoch'],
        'node_b_takeover_epoch': ctx.takeover_event['epoch'],
        'node_b_restored_session_epoch': ctx.restored_event['sessionEpoch'],
        'node_b_republished_version': ctx.republished_event['version'],
        'forbidden_events_absent_on': ['node-a', 'node-b'],
    }
    ctx.summary['checks'].append('fencing:no-forbidden-events')
    print('no LOOM_PLAYER_DATA_FENCED/LOGIN_FENCED/TAKEOVER_FAILED/CLAIM_FAILED/PUBLISH_FAILED events on the happy path', flush=True)


def verify_blocks_on_node_b(args, nas, ctx):
    log_path = args.remote_root + '/server-b/server.log'
    send_console(nas, 'node-b', args, 'server-b', 'forceload add 12800 12800')
    time.sleep(1)
    checks = (
        ('NAS_PLAYER_FAILOVER_PLATFORM_STONE', f'execute in minecraft:overworld if block {PLATFORM_BLOCK[0]} {PLATFORM_BLOCK[1]} {PLATFORM_BLOCK[2]} minecraft:stone run say NAS_PLAYER_FAILOVER_PLATFORM_STONE'),
        ('NAS_PLAYER_FAILOVER_GOLD_A', f'execute in minecraft:overworld if block {PLAYER_TARGET_A[0]} {PLAYER_TARGET_A[1]} {PLAYER_TARGET_A[2]} minecraft:gold_block run say NAS_PLAYER_FAILOVER_GOLD_A'),
        ('NAS_PLAYER_FAILOVER_GOLD_B', f'execute in minecraft:overworld if block {PLAYER_TARGET_B[0]} {PLAYER_TARGET_B[1]} {PLAYER_TARGET_B[2]} minecraft:gold_block run say NAS_PLAYER_FAILOVER_GOLD_B'),
    )
    verified = []
    for token, command in checks:
        mark = nas.log_mark('node-b', log_path)
        send_console(nas, 'node-b', args, 'server-b', command)
        nas.wait_log('node-b', log_path, re.compile(re.escape(token) + r'\b'), 60, f'node-b block check {token}', offset=mark)
        verified.append(token)
    ctx.summary['blocks_verified'] = verified
    print('node-b verified platform stone, gold block A and gold block B', flush=True)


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
    stale_published = parse_published(outcome, ctx.player_uuid) if ctx.player_uuid else []
    if stale_published:
        raise RuntimeError('stale node-a published player data after failover: ' + str(stale_published[-1]))
    seconds = round(time.monotonic() - started, 1)
    ctx.stale_checked = True
    ctx.summary['stale_node_a'] = {
        'rejected': True,
        'ready': False,
        'seconds': seconds,
        'note': 'startup failed before READY; placement and lease rejection are implicit in the authority retry loop, no explicit denial log line is emitted; player-data publication is additionally session-owner/epoch and Region fenced by PR #42/#50',
    }
    print(f'stale node-a was not READY and failed startup in {seconds}s', flush=True)


def record_versions(args, ctx):
    ctx.summary['paperclip_path'] = str(args.paperclip)
    ctx.summary['loom_path'] = str(args.loom)
    ctx.summary['paperclip_sha256'] = sha256_file(args.paperclip)
    ctx.summary['relay_multiaddr'] = args.relay_multiaddr
    ctx.summary['relay_peer_id'] = args.relay_peer_id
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
            for marker in ('"wait-for-relay"', '"hole-punch"', '"relay"', 'relay_address'):
                if marker not in text:
                    relay_missing.append(label + ':' + marker)
    if missing:
        raise RuntimeError('--loom lacks Loom PR #49/#50 player-data fencing (build from a4c2954f or newer); missing: ' + ', '.join(missing))
    if relay_missing:
        raise RuntimeError('--loom lacks Loom PR #51 static relay support (--relay/--hole-punch/--wait-for-relay/relay_address); missing: ' + ', '.join(relay_missing))
    ctx.summary['loom_fencing_source_verified'] = True
    ctx.summary['loom_relay_source_verified'] = True
    ctx.summary['loom_fencing_markers'] = ['playerDataFormatVersion=2', 'Claim', 'Takeover', 'QueryPlayerData']
    ctx.summary['loom_relay_markers'] = ['relay', 'hole-punch', 'wait-for-relay', 'relay_address']
    ctx.summary['loom_fencing_reference'] = 'Loom PR #50 a4c2954f (Claim/Takeover/expected-version/Region fencing)'
    ctx.summary['loom_relay_reference'] = 'Loom PR #51 2778894 (static relay/DCUtR/wait-for-relay/relay_address)'
    ctx.summary['jvm_fencing_required'] = 'ShreddedPaper PR #42 (JVM claim/takeover, owner/sessionEpoch/expectedVersion/region)'
    print('local Loom source has PR #49/#50 fencing and PR #51 static relay markers', flush=True)


def run(args, nas, ctx):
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
    kill_node_a_and_wait_failover(args, nas, ctx)
    verify_placements(args, nas, ctx, main_owner='node-b', phase='post-failover')
    run_client_b_and_verify(args, nas, ctx)
    verify_fencing_invariants(args, nas, ctx)
    verify_blocks_on_node_b(args, nas, ctx)
    verify_node_cd_alive(args, nas, ctx)
    verify_placements(args, nas, ctx, main_owner='node-b', phase='final')
    maybe_check_stale_node_a(args, nas, ctx)
    if ctx.stale_checked:
        verify_placements(args, nas, ctx, main_owner='node-b', phase='after-stale')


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
    for name in ('client-a.log', 'client-b.log', 'tunnel-node-a.log', 'tunnel-node-b.log'):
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
    for name in ('client-a.log', 'client-b.log', 'tunnel-node-a.log', 'tunnel-node-b.log'):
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
    parser.add_argument('--paper-io-threads', type=int, default=4,
                        help='write config/paper-global.yml chunk-system.io-threads and worker-threads for every server before startup (default: 4)')
    parser.add_argument('--node-b-local-authority', action='store_true',
                        help='same-host optimization: point only the node-b sidecar --authority at coordinator /ip4/127.0.0.1/udp/<listen-port>/quic-v1/p2p/<coordinator-peer>; node-a/c/d stay on relay circuit; node-b still registers with the relay')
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
    if args.paper_io_threads <= 0:
        parser.error('--paper-io-threads must be positive')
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
    evidence_errors = watchdog_errors + evidence_errors
    ctx.summary['cleanup_problems'] = cleanup_problems
    ctx.summary['evidence_errors'] = evidence_errors
    ctx.summary['finished_at'] = time.strftime('%Y-%m-%dT%H:%M:%S%z')
    if error is None and not cleanup_problems and not evidence_errors:
        ctx.summary['result'] = 'PASS'
        write_summary(args, ctx)
        suffix = ''
        if watchdog_count:
            suffix = f'; WARNING: {watchdog_count} watchdog lines recorded in the test and stop window, strict M3 gate requires --fail-on-watchdog'
        print(f'PASS: 4-node NAS real-client player-data fencing failover and reconnect verified over loom relay circuit; evidence={args.evidence_dir}{suffix}', flush=True)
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
