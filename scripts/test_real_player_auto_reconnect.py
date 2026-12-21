#!/usr/bin/env python3
"""Local real-player auto-reconnect acceptance (B route, 1-3s reconnect).

One real LoomRealPlayerClient JVM connects to a disposable loopback
ShreddedPaper server in --auto-reconnect mode, reaches READY/PLACED, keeps
playing, and is then interrupted by SIGKILL of the server.  The client must:
  * print KICKED shortly after the server dies;
  * keep retrying a stable entry endpoint every --reconnect-interval-ms while
    the replacement server is not ready, printing RECONNECT_ATTEMPT_FAILED;
  * reconnect as soon as the replacement server is ready, printing RECONNECTED/
    JOINED, and place its block again (RECONNECTED_PLACED);
  * keep the restored spawn position (--reconnect-spawn) and stay alive until
    stdout/stdin drive a clean DISCONNECTED/exit 0.

Three entry modes model the production entry and acceptance options:
  same-port   - the replacement server listens on the same host:port (stable
                entry address / fixed forwarder);
  target-file - the replacement server listens on a new port and the harness
                atomically rewrites --reconnect-target-file after it is ready;
  forwarder   - a stable local TCP entry forwarder (fixed address) switches its
                upstream to the replacement server once it is ready.

Additional modes cover the reconnect state machine edges:
  multi-cycle     - two consecutive kill/restart cycles in one client JVM
                    (session 1 -> 2 -> 3, unique markers);
  cancel          - empty stdin line while waiting to reconnect exits 0 with
                    RECONNECT_CANCELLED/DISCONNECTED and no duplicate markers;
  timeout         - --reconnect-timeout 2 with no replacement emits
                    RECONNECT_TIMEOUT + ERROR and exits 1;
  post-join-abort - disconnect after JOINED while --reconnect-place is pending
                    emits KICKED for that session and never duplicates JOINED.

Client process: by default the repository Gradle task
:shreddedpaper-server:realPlayerClient is used (same contract as the other
real-player harnesses).  --client-classpath runs the main class directly for
fast local verification against prebuilt classes.

The script never touches a NAS or production service; all worlds/logs live in
a temporary directory and the server is stopped in finally blocks.
"""

import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time


REPO_ROOT = Path(__file__).resolve().parent.parent
CLIENT_MAIN = 'io.multipaper.shreddedpaper.loom.LoomRealPlayerClient'
MARKER = 'LOOM_REAL_PLAYER '
KICKED = MARKER + 'KICKED'
RECONNECT_ATTEMPT = MARKER + 'RECONNECT_ATTEMPT '
RECONNECT_ATTEMPT_FAILED = MARKER + 'RECONNECT_ATTEMPT_FAILED'
RECONNECTED = MARKER + 'RECONNECTED '
JOINED = MARKER + 'JOINED '
RECONNECTED_PLACED = MARKER + 'RECONNECTED_PLACED'
READY = MARKER + 'READY'
PLACED = MARKER + 'PLACED '
DISCONNECTED = MARKER + 'DISCONNECTED'
ERROR = MARKER + 'ERROR'
RECONNECT_TIMEOUT = MARKER + 'RECONNECT_TIMEOUT'
RECONNECT_TARGET = MARKER + 'RECONNECT_TARGET'
RECONNECT_CANCELLED = MARKER + 'RECONNECT_CANCELLED'
RECONNECT_TIMING = MARKER + 'RECONNECT_TIMING'
DIMENSION = MARKER + 'DIMENSION '
TELEPORTED = MARKER + 'TELEPORTED '
DONE_RE = re.compile(r'Done \([^)]*\)!')
T_MS_RE = re.compile(r'\bt_ms=(\d+)')
ATTEMPT_RE = re.compile(r'\battempt=(\d+)')


def load_module(filename, name):
    path = Path(__file__).resolve().with_name(filename)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def read_text(path):
    try:
        return path.read_text(encoding='utf-8', errors='replace')
    except OSError:
        return ''


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def field_from_line(line, key):
    match = re.search(r'\b' + re.escape(key) + r'=([^\s]+)', line)
    return match.group(1) if match else None


def t_ms_from_line(line):
    match = T_MS_RE.search(line)
    return int(match.group(1)) if match else None


class EntryForwarder:
    """Fixed local TCP entry whose upstream can switch between node ports."""

    def __init__(self, upstream_port):
        self.upstream_port = upstream_port
        self.lock = threading.Lock()
        self.running = True
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(('127.0.0.1', 0))
        self.port = self.listener.getsockname()[1]
        self.listener.listen(128)
        self.thread = threading.Thread(target=self._accept, name='entry-forwarder', daemon=True)
        self.thread.start()

    def set_upstream(self, port):
        with self.lock:
            self.upstream_port = port

    def _accept(self):
        while self.running:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._handle, args=(client,), daemon=True).start()

    def _handle(self, client):
        with self.lock:
            port = self.upstream_port
        try:
            upstream = socket.create_connection(('127.0.0.1', port), timeout=2)
        except OSError:
            client.close()
            return
        def pipe(source, sink):
            try:
                while True:
                    data = source.recv(65536)
                    if not data:
                        break
                    sink.sendall(data)
            except OSError:
                pass
            finally:
                try:
                    sink.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
        sender = threading.Thread(target=pipe, args=(client, upstream), daemon=True)
        sender.start()
        try:
            pipe(upstream, client)
            sender.join(timeout=5)
        finally:
            client.close()
            upstream.close()

    def close(self):
        self.running = False
        try:
            self.listener.close()
        except OSError:
            pass


class StaleEntry:
    """Accepts TCP connections on the dead node's port but never speaks Minecraft.

    This models a stale entry/forwarder that keeps accepting while the old
    target is gone.  An attempt to it stays in the login wait until
    --reconnect-attempt-timeout-ms, so it exercises the mid-attempt
    target-file re-read/abort path without relying on timing luck.
    """

    def __init__(self, port):
        self.port = port
        self.running = True
        self.connections = []
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        deadline = time.time() + 5
        while True:
            try:
                self.listener.bind(('127.0.0.1', port))
                break
            except OSError:
                if time.time() >= deadline:
                    self.listener.close()
                    raise
                time.sleep(0.05)
        self.listener.listen(128)
        self.thread = threading.Thread(target=self._accept, name='stale-entry', daemon=True)
        self.thread.start()

    def _accept(self):
        while self.running:
            try:
                connection, _ = self.listener.accept()
            except OSError:
                return
            self.connections.append(connection)

    def close(self):
        self.running = False
        try:
            self.listener.close()
        except OSError:
            pass
        for connection in self.connections:
            try:
                connection.close()
            except OSError:
                pass


class Server:
    """Disposable loopback ShreddedPaper server with a stdin console."""

    def __init__(self, java, server_jar, directory, port, log_name, vanilla_jar=None):
        self.java = java
        self.server_jar = server_jar
        self.directory = directory
        self.port = port
        self.log_path = directory / log_name
        if vanilla_jar is not None:
            cache = directory / 'cache'
            cache.mkdir(parents=True, exist_ok=True)
            target = cache / 'mojang_26.3.jar'
            if not target.exists():
                shutil.copyfile(vanilla_jar, target)
        self.process = None
        self.log_handle = None

    def write_config(self):
        self.directory.mkdir(parents=True, exist_ok=True)
        (self.directory / 'eula.txt').write_text('eula=true\n')
        (self.directory / 'server.properties').write_text(
            'server-ip=127.0.0.1\n'
            f'server-port={self.port}\n'
            'online-mode=false\n'
            'white-list=false\n'
            'enforce-secure-profile=false\n'
            'gamemode=creative\n'
            'max-players=4\n'
            'view-distance=2\n'
            'simulation-distance=2\n'
            'spawn-protection=0\n'
            'allow-flight=true\n'
            'enable-query=false\n'
            'enable-rcon=false\n'
            'level-name=world\n'
            'level-seed=848269240\n'
            'level-type=minecraft:flat\n')
        # Auto-reconnect must not be hidden by the vanilla per-IP login throttle.
        (self.directory / 'bukkit.yml').write_text('settings:\n  connection-throttle: -1\n')
        (self.directory / 'shreddedpaper.yml').write_text('loom:\n  enabled: false\n')

    def start(self, timeout=120):
        self.log_handle = self.log_path.open('wb')
        self.process = subprocess.Popen(
            [self.java, '-Xms256m', '-Xmx1G', '-jar', str(self.server_jar), '--nogui'],
            cwd=self.directory, stdin=subprocess.PIPE, stdout=self.log_handle,
            stderr=subprocess.STDOUT, start_new_session=True)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            text = read_text(self.log_path)
            if DONE_RE.search(text):
                return time.time() * 1000.0
            if self.process.poll() is not None:
                raise RuntimeError(f'server exited with {self.process.returncode}: {text[-2000:]}')
            time.sleep(0.05)
        raise RuntimeError(f'server did not reach Done within {timeout}s: {read_text(self.log_path)[-2000:]}')

    def command(self, command):
        require(self.process is not None and self.process.poll() is None, 'server is not running')
        self.process.stdin.write((command + '\n').encode('utf-8'))
        self.process.stdin.flush()

    def save_all(self, timeout=30):
        mark = len(read_text(self.log_path))
        self.command('save-all flush')
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if 'Saved the game' in read_text(self.log_path)[mark:]:
                return
            time.sleep(0.1)
        raise RuntimeError('server did not acknowledge save-all flush')

    def kill(self):
        if self.process is None:
            return
        if self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGKILL)
        self.process.wait(timeout=15)
        self._close_log()

    def stop(self):
        if self.process is None:
            return
        if self.process.poll() is None:
            try:
                self.command('stop')
                self.process.wait(timeout=30)
            except Exception:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait(timeout=15)
        self._close_log()

    def _close_log(self):
        if self.log_handle is not None:
            try:
                self.log_handle.close()
            except OSError:
                pass
            self.log_handle = None


def build_client_command(args, host, port, mode, reconnect_spawn, reconnect_timeout=None,
                         reconnect_place='1 -60 0'):
    timeout = args.reconnect_timeout if reconnect_timeout is None else reconnect_timeout
    arguments = (
        f'{host} {port} {args.player_name} 0.5 -60.0 0.5 0 -60 0 '
        f'--auto-reconnect --reconnect-timeout {timeout} '
        f'--reconnect-interval-ms {args.reconnect_interval_ms} '
        f'--reconnect-attempt-timeout-ms {args.reconnect_attempt_timeout_ms} '
        f'--reconnect-connect-timeout-ms {args.reconnect_connect_timeout_ms}')
    if reconnect_place is not None:
        arguments += f' --reconnect-place {reconnect_place}'
    if reconnect_spawn is not None:
        arguments += ' --reconnect-spawn ' + ' '.join(str(v) for v in reconnect_spawn)
    if args.target_file is not None:
        arguments += f' --reconnect-target-file {args.target_file}'
    if args.client_classpath:
        command = [args.client_java, '--enable-native-access=ALL-UNNAMED', '-cp', args.client_classpath, CLIENT_MAIN]
        command.extend(arguments.split())
        return command
    gradle = args.gameplay.gradle_prefix()
    return gradle + [
        ':shreddedpaper-server:realPlayerClient',
        *args.gameplay.gradle_disposable_flags(gradle),
        f'--args={arguments}',
    ]


def write_target_file(path, host, port):
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(f'{host} {port}\n', encoding='utf-8')
    os.replace(temporary, path)


def wait_client_marker(client, marker, timeout):
    line = client.wait_for_text(marker, timeout)
    return line.strip()


def client_marker_lines(client, marker):
    return [line.strip() for line in client.text().splitlines() if marker in line]


def wait_new_attempt(client, previous_count, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        lines = client_marker_lines(client, RECONNECT_ATTEMPT)
        if len(lines) > previous_count:
            return lines
        client.assert_alive('waiting for a new reconnect attempt to the stale target')
        time.sleep(0.02)
    raise RuntimeError('timed out waiting for a new reconnect attempt to the stale target: ' + str(previous_count))


FIELD_RE = re.compile(r'\b([A-Za-z_][A-Za-z0-9_]*)=([^\s]+)')


def marker_fields(line):
    return {match.group(1): match.group(2) for match in FIELD_RE.finditer(line)}


def require_close(actual, expected, label, tolerance=0.001):
    require(abs(actual - expected) <= tolerance,
            f'{label} mismatch: expected {expected}, got {actual}')


def wait_log_token(path, token, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if token in read_text(path):
            return True
        time.sleep(0.05)
    return False


def client_cwd(args, work_root, mode):
    if args.client_classpath:
        cwd = work_root / mode / 'client-cwd'
        cwd.mkdir(parents=True, exist_ok=True)
        return cwd
    return REPO_ROOT


def start_client(args, mode_dir, work_root, mode, port, reconnect_spawn, reconnect_timeout=None,
                 reconnect_place='1 -60 0'):
    command = build_client_command(args, '127.0.0.1', port, mode, reconnect_spawn, reconnect_timeout, reconnect_place)
    return args.gameplay.ClientProcess(command, client_cwd(args, work_root, mode),
                                       mode_dir / 'client.log', args.player_name)


def build_dimension_client_command(args, host, port, spawn, target):
    arguments = (f'{host} {port} {args.player_name} {spawn[0]} {spawn[1]} {spawn[2]} '
                 f'{target[0]} {target[1]} {target[2]} --accept-dimension-changes')
    if args.client_classpath:
        command = [args.client_java, '--enable-native-access=ALL-UNNAMED', '-cp', args.client_classpath, CLIENT_MAIN]
        command.extend(arguments.split())
        return command
    gradle = args.gameplay.gradle_prefix()
    return gradle + [
        ':shreddedpaper-server:realPlayerClient',
        *args.gameplay.gradle_disposable_flags(gradle),
        f'--args={arguments}',
    ]


def require_close(actual, expected, label, tolerance=0.001):
    require(abs(actual - expected) <= tolerance,
            f'{label}: expected {expected}, got {actual}')


def wait_dimension_marker(client, dimension, previous, coordinates, timeout=20):
    line = client.wait_for_text(DIMENSION, timeout)
    fields = marker_fields(line)
    require(fields.get('dimension') == dimension,
            f'DIMENSION marker has wrong dimension: {line}')
    if previous is not None:
        require(fields.get('previous_dimension') == previous,
                f'DIMENSION marker has wrong previous_dimension: {line}')
    for axis, expected in zip(('x', 'y', 'z'), coordinates):
        require(axis in fields, f'DIMENSION marker missing {axis}=: {line}')
        require_close(float(fields[axis]), expected, f'DIMENSION {axis}')
    require(int(fields.get('respawn_to_position_ms', '-1')) >= 0,
            f'DIMENSION marker missing non-negative respawn_to_position_ms: {line}')
    require('t_ms' in fields, f'DIMENSION marker missing t_ms: {line}')
    teleported = client.wait_for_text(TELEPORTED, 5)
    teleported_fields = marker_fields(teleported)
    require(teleported_fields.get('dimension') == dimension,
            f'TELEPORTED marker has wrong dimension: {teleported}')
    require(teleported_fields.get('cause') == 'dimension_change',
            f'TELEPORTED marker has unexpected cause: {teleported}')
    for axis, expected in zip(('x', 'y', 'z'), coordinates):
        require(axis in teleported_fields, f'TELEPORTED marker missing {axis}=: {teleported}')
        require_close(float(teleported_fields[axis]), expected, f'TELEPORTED {axis}')
    return line, teleported


def start_initial_server(args, server_dir, port, log_name='server-a.log'):
    server = Server(args.java, args.server_jar, server_dir, port, log_name, args.vanilla_jar)
    server.write_config()
    ready_ms = server.start()
    server.command('execute in minecraft:overworld run gamerule respawn_radius 0')
    time.sleep(0.4)
    server.command('execute in minecraft:overworld run setworldspawn 0 -60 0')
    time.sleep(0.6)
    return server, ready_ms


def verify_gold_block(args, server):
    token = 'AUTO_RECONNECT_GOLD_OK_' + str(int(time.time() * 1000))
    server.command('execute if block 1 -60 0 minecraft:gold_block run say ' + token)
    return wait_log_token(server.log_path, token, 10)


def copy_server_logs(server_dir, mode_dir, names):
    for name in names:
        source = server_dir / name
        if source.exists():
            shutil.copyfile(source, mode_dir / name)


def require_single_success_markers(client, expected_session, expected_attempt=None):
    kicked = client_marker_lines(client, KICKED)
    reconnected = client_marker_lines(client, RECONNECTED)
    joined = client_marker_lines(client, JOINED)
    placed = client_marker_lines(client, RECONNECTED_PLACED)
    require(len(kicked) == 1, f'expected exactly 1 KICKED, got {len(kicked)}: {kicked}')
    require(len(reconnected) == 1, f'expected exactly 1 RECONNECTED, got {len(reconnected)}: {reconnected}')
    require(len(joined) == 1, f'expected exactly 1 JOINED, got {len(joined)}: {joined}')
    require(len(placed) == 1, f'expected exactly 1 RECONNECTED_PLACED, got {len(placed)}: {placed}')
    kicked_fields = marker_fields(kicked[0])
    reconnected_fields = marker_fields(reconnected[0])
    joined_fields = marker_fields(joined[0])
    require(int(kicked_fields.get('session', '-1')) == expected_session - 1,
            f'KICKED session mismatch: {kicked[0]}')
    require(int(reconnected_fields.get('session', '-1')) == expected_session,
            f'RECONNECTED session mismatch: {reconnected[0]}')
    require(int(joined_fields.get('session', '-1')) == expected_session,
            f'JOINED session mismatch: {joined[0]}')
    require(reconnected_fields.get('attempt') == joined_fields.get('attempt'),
            f'RECONNECTED/JOINED attempt mismatch: {reconnected[0]} vs {joined[0]}')
    if expected_attempt is not None:
        require(int(joined_fields.get('attempt', '-1')) == expected_attempt,
                f'JOINED attempt mismatch: {joined[0]}')
    order = [client.text().find(line) for line in (kicked[0], reconnected[0], joined[0], placed[0])]
    require(all(position >= 0 for position in order) and order == sorted(order),
            f'marker order is not KICKED < RECONNECTED < JOINED < RECONNECTED_PLACED: {order}')
    return kicked[0], reconnected[0], joined[0], placed[0]


def run_mode(args, mode, work_root, evidence_root):
    gameplay = args.gameplay
    mode_dir = evidence_root / mode
    mode_dir.mkdir(parents=True, exist_ok=True)
    server_dir = work_root / mode
    host = '127.0.0.1'
    port_a = free_port()
    port_b = port_a
    if mode in ('target-file', 'forwarder', 'target-file-stale'):
        port_b = free_port()
    client_port = port_a
    entry = None
    stale_entry = None
    if mode == 'forwarder':
        entry = EntryForwarder(port_a)
        client_port = entry.port
    target_file = None
    if mode in ('target-file', 'target-file-stale'):
        target_file = work_root / 'auto-reconnect-target.txt'
        write_target_file(target_file, host, port_a)
    reconnect_spawn = None
    if args.expect_reconnect_spawn:
        reconnect_spawn = (-0.5, -60.0, -0.5)
    server_a = Server(args.java, args.server_jar, server_dir, port_a, 'server-a.log', args.vanilla_jar)
    server_b = Server(args.java, args.server_jar, server_dir, port_b, 'server-b.log', args.vanilla_jar)
    client = None
    clients = []
    servers = [server_a, server_b]
    result = {'mode': mode, 'port_initial': port_a, 'port_replacement': port_b, 'client_port': client_port}
    try:
        server_a.write_config()
        ready_a = server_a.start()
        server_a.command('execute in minecraft:overworld run gamerule respawn_radius 0')
        time.sleep(0.4)
        server_a.command('execute in minecraft:overworld run setworldspawn 0 -60 0')
        time.sleep(0.6)
        result['server_a_ready_ms'] = round(ready_a)
        command = build_client_command(args, host, client_port, mode, reconnect_spawn)
        client_cwd = REPO_ROOT
        if args.client_classpath:
            client_cwd = work_root / mode / 'client-cwd'
            client_cwd.mkdir(parents=True, exist_ok=True)
        client = gameplay.ClientProcess(command, client_cwd, mode_dir / 'client.log', args.player_name)
        clients.append(client)
        ready_line = wait_client_marker(client, READY, 120)
        placed_line = wait_client_marker(client, PLACED, 120)
        result['initial_ready'] = ready_line
        result['initial_placed'] = placed_line
        time.sleep(args.hold_ms / 1000.0)
        server_a.save_all()
        time.sleep(0.5)
        kill_at = time.time() * 1000.0
        server_a.kill()
        if mode == 'target-file-stale':
            stale_entry = StaleEntry(port_a)
        result['kill_at_ms'] = round(kill_at)
        kicked_line = wait_client_marker(client, KICKED, 15)
        kicked_ms = t_ms_from_line(kicked_line)
        require(kicked_ms is not None, f'KICKED marker has no t_ms: {kicked_line}')
        result['kicked_line'] = kicked_line
        result['kick_detect_ms'] = kicked_ms - kill_at
        require(result['kick_detect_ms'] <= args.max_kick_detect_ms,
                f"KICKED detection took {result['kick_detect_ms']:.0f}ms (> {args.max_kick_detect_ms}ms)")
        time.sleep(args.down_window_ms / 1000.0)
        client.assert_alive('down window')
        attempts_during_down = client_marker_lines(client, RECONNECT_ATTEMPT)
        failures_during_down = client_marker_lines(client, RECONNECT_ATTEMPT_FAILED)
        result['attempts_before_replacement_ready'] = len(attempts_during_down)
        result['failed_attempts_before_replacement_ready'] = len(failures_during_down)
        if mode == 'target-file-stale':
            require(len(attempts_during_down) >= 1,
                    'client did not start a reconnect attempt against the stale target: '
                    + str(attempts_during_down[-3:]))
        else:
            require(len(attempts_during_down) >= 2,
                    'client did not retry repeatedly during the down window: ' + str(attempts_during_down[-3:]))
            require(len(failures_during_down) >= 1,
                    'client did not record failed attempts while the replacement node was not ready')
        server_b.write_config()
        ready_b = server_b.start()
        switch_ms = ready_b
        switch_anchor = 'replacement_server_done_observed'
        if mode == 'target-file':
            write_target_file(target_file, host, port_b)
            switch_ms = time.time() * 1000.0
            switch_anchor = 'target_file_write'
        elif mode == 'target-file-stale':
            # Wait for a fresh attempt against the stale entry, then atomically
            # switch the target file while that attempt is in its login wait.
            attempts_before_switch = len(client_marker_lines(client, RECONNECT_ATTEMPT))
            wait_new_attempt(client, attempts_before_switch, args.reconnect_attempt_timeout_ms / 1000.0 + 10.0)
            write_target_file(target_file, host, port_b)
            switch_ms = time.time() * 1000.0
            switch_anchor = 'target_file_write_mid_attempt'
        elif mode == 'forwarder':
            entry.set_upstream(port_b)
            switch_ms = time.time() * 1000.0
            switch_anchor = 'forwarder_upstream_switch'
        result['replacement_ready_ms'] = round(ready_b)
        result['entry_switch_ms'] = round(switch_ms)
        result['entry_switch_anchor'] = switch_anchor
        # RECONNECT_TIMING is emitted just before RECONNECTED/JOINED; wait for it first so
        # the line is not consumed by the JOINED wait in the harness output reader.
        timing_line = wait_client_marker(client, RECONNECT_TIMING, 10)
        timing_fields = marker_fields(timing_line)
        joined_line = wait_client_marker(client, JOINED, args.reconnect_timeout + 15)
        joined_ms = t_ms_from_line(joined_line)
        require(joined_ms is not None, f'JOINED marker has no t_ms: {joined_line}')
        result['joined_line'] = joined_line
        require(timing_fields.get('attempt') == marker_fields(joined_line).get('attempt'),
                f'RECONNECT_TIMING attempt does not match JOINED: {timing_line} vs {joined_line}')
        for field_name in ('connect_ms', 'login_ms', 'config_ms', 'play_ms', 'teleport_ms', 'total_ms'):
            require(field_name in timing_fields, f'RECONNECT_TIMING missing {field_name}=: {timing_line}')
            require(int(timing_fields[field_name]) >= 0,
                    f'RECONNECT_TIMING has negative {field_name}=: {timing_line}')
        require(int(timing_fields['total_ms']) >= int(timing_fields['connect_ms']),
                f'RECONNECT_TIMING total_ms < connect_ms: {timing_line}')
        result['reconnect_timing_line'] = timing_line
        result['reconnect_timing'] = {name: int(timing_fields[name]) for name in
                                      ('connect_ms', 'login_ms', 'config_ms', 'play_ms', 'teleport_ms', 'total_ms')}
        result['reconnect_ms_from_kick'] = joined_ms - kicked_ms
        result['reconnect_ms_from_ready'] = joined_ms - switch_ms
        result['reconnect_ms_from_replacement_done'] = joined_ms - ready_b
        # Same-port: the replacement server may bind/listen slightly before Done
        # is observed, so allow the 50 ms observation window; explicit entry
        # switches (target file/forwarder) happen strictly before reconnection.
        switch_tolerance_ms = -250.0 if mode == 'same-port' else -5.0
        require(result['reconnect_ms_from_ready'] >= switch_tolerance_ms,
                f'JOINED t_ms {joined_ms} precedes the entry switch anchor {switch_ms:.0f}')
        require(result['reconnect_ms_from_ready'] <= args.max_reconnect_ms,
                f"reconnect after ready took {result['reconnect_ms_from_ready']:.0f}ms (> {args.max_reconnect_ms}ms)")
        result['reconnect_attempt'] = int(ATTEMPT_RE.search(joined_line).group(1)) if ATTEMPT_RE.search(joined_line) else None
        down_attempts = [int(marker_fields(line).get('n', '-1')) for line in attempts_during_down]
        require(down_attempts and (result['reconnect_attempt'] or 0) > max(down_attempts),
                'JOINED did not happen on a retry attempt after the down window: '
                + str(down_attempts[-3:]) + ' vs ' + str(result['reconnect_attempt']))
        placed_after_line = wait_client_marker(client, RECONNECTED_PLACED, 30)
        result['reconnected_placed_line'] = placed_after_line
        kicked_line, reconnected_line, joined_line, placed_after_line = require_single_success_markers(
            client, 2, result['reconnect_attempt'])
        result['kicked_line'] = kicked_line
        result['reconnected_line'] = reconnected_line
        result['joined_line'] = joined_line
        result['reconnected_placed_line'] = placed_after_line
        joined_fields = marker_fields(joined_line)
        if reconnect_spawn is not None:
            for axis, expected in zip(('x', 'y', 'z'), reconnect_spawn):
                require(axis in joined_fields, f'JOINED marker missing {axis}=: {joined_line}')
                require_close(float(joined_fields[axis]), expected, f'JOINED restored spawn {axis}')
            result['joined_spawn'] = [float(joined_fields[axis]) for axis in ('x', 'y', 'z')]
        if mode == 'target-file':
            targets = client_marker_lines(client, RECONNECT_TARGET)
            result['target_switch_lines'] = targets
            require(any(f'port={port_b}' in line for line in targets),
                    'client did not log RECONNECT_TARGET for the replacement port')
        if mode == 'target-file-stale':
            target_changes = [line for line in client_marker_lines(client, RECONNECT_ATTEMPT_FAILED)
                              if 'cause=target_changed' in line]
            result['target_changed_lines'] = target_changes
            require(target_changes, 'stale-target attempt was not aborted by the target-file change')
            changed_elapsed = int(marker_fields(target_changes[-1]).get('elapsed_ms', '-1'))
            require(0 <= changed_elapsed < args.reconnect_attempt_timeout_ms,
                    f'target_changed abort waited for the attempt timeout: {target_changes[-1]}')
        text = client.text()
        require(RECONNECT_TIMEOUT not in text, 'client emitted RECONNECT_TIMEOUT')
        client.assert_alive('after reconnect')
        client.assert_no_token(ERROR, 'auto-reconnect run')
        server_b_log = read_text(server_b.log_path)
        require(f'{args.player_name} joined the game' in server_b_log,
                'replacement server did not log the reconnected player joining')
        require('moved too quickly' not in server_b_log,
                'replacement server logged a movement correction for the reconnected player')
        result['gold_block_verified'] = verify_gold_block(args, server_b)
        require(result['gold_block_verified'], 'replacement server did not confirm the gold block at 1 -60 0')
        client.send_line('')
        disconnected_line = wait_client_marker(client, DISCONNECTED, 30)
        result['disconnected_line'] = disconnected_line
        code = client.wait_exit(30)
        require(code == 0, f'client exited with {code} after final disconnect')
        client.assert_no_token(ERROR, 'completed auto-reconnect run')
        result['result'] = 'PASS'
    except Exception as exception:
        result['result'] = 'FAIL'
        result['error'] = str(exception)
        raise
    finally:
        if stale_entry is not None:
            stale_entry.close()
        if entry is not None:
            entry.close()
        for client in clients:
            try:
                client.close()
            except Exception:
                pass
        for server in servers:
            try:
                server.stop()
            except Exception:
                pass
        (mode_dir / 'summary.json').write_text(json.dumps(result, indent=2, ensure_ascii=False) + '\n')
        for name in ('server-a.log', 'server-b.log'):
            source = server_dir / name
            if source.exists():
                shutil.copyfile(source, mode_dir / name)
    return result



def run_cancel_mode(args, work_root, evidence_root):
    mode = 'cancel'
    mode_dir = evidence_root / mode
    mode_dir.mkdir(parents=True, exist_ok=True)
    server_dir = work_root / mode
    port = free_port()
    server, ready_a = start_initial_server(args, server_dir, port)
    clients = []
    result = {'mode': mode, 'port': port, 'server_a_ready_ms': round(ready_a)}
    try:
        reconnect_spawn = (-0.5, -60.0, -0.5) if args.expect_reconnect_spawn else None
        client = start_client(args, mode_dir, work_root, mode, port, reconnect_spawn)
        clients.append(client)
        wait_client_marker(client, READY, 120)
        wait_client_marker(client, PLACED, 120)
        time.sleep(args.hold_ms / 1000.0)
        server.save_all()
        time.sleep(0.5)
        server.kill()
        kicked_line = wait_client_marker(client, KICKED, 15)
        result['kicked_line'] = kicked_line
        time.sleep(args.down_window_ms / 1000.0)
        client.assert_alive('down window before cancel')
        attempts = client_marker_lines(client, RECONNECT_ATTEMPT)
        result['attempts_before_cancel'] = len(attempts)
        require(len(attempts) >= 1, 'client did not start reconnect attempts before cancellation')
        client.send_line('')
        cancelled_line = wait_client_marker(client, RECONNECT_CANCELLED, 15)
        disconnected_line = wait_client_marker(client, DISCONNECTED, 15)
        result['cancelled_line'] = cancelled_line
        result['disconnected_line'] = disconnected_line
        code = client.wait_exit(20)
        require(code == 0, f'client exited with {code} after reconnect cancel (expected 0)')
        time.sleep(0.3)
        text = client.text()
        require(len(client_marker_lines(client, KICKED)) == 1,
                'cancelled client emitted duplicate KICKED markers')
        require(len(client_marker_lines(client, RECONNECT_CANCELLED)) == 1,
                'cancelled client emitted duplicate RECONNECT_CANCELLED markers')
        require(len(client_marker_lines(client, DISCONNECTED)) == 1,
                'cancelled client emitted duplicate DISCONNECTED markers')
        require(RECONNECT_TIMEOUT not in text, 'cancelled client emitted RECONNECT_TIMEOUT')
        require(not client_marker_lines(client, RECONNECTED), 'cancelled client emitted RECONNECTED')
        require(not client_marker_lines(client, JOINED), 'cancelled client emitted JOINED')
        client.assert_no_token(ERROR, 'cancelled auto-reconnect run')
        result['result'] = 'PASS'
    except Exception as exception:
        result['result'] = 'FAIL'
        result['error'] = str(exception)
        raise
    finally:
        for client in clients:
            try:
                client.close()
            except Exception:
                pass
        try:
            server.stop()
        except Exception:
            pass
        (mode_dir / 'summary.json').write_text(json.dumps(result, indent=2, ensure_ascii=False) + '\n')
        copy_server_logs(server_dir, mode_dir, ('server-a.log',))
    return result


def run_dimension_mode(args, work_root, evidence_root):
    mode = 'dimension'
    mode_dir = evidence_root / mode
    mode_dir.mkdir(parents=True, exist_ok=True)
    server_dir = work_root / mode
    port = free_port()
    server, ready_a = start_initial_server(args, server_dir, port)
    clients = []
    result = {'mode': mode, 'port': port, 'server_a_ready_ms': round(ready_a)}
    try:
        spawn_a = (0.5, -60.0, 0.5)
        target_a = (0, -60, 0)
        command_a = build_dimension_client_command(args, '127.0.0.1', port, spawn_a, target_a)
        client_a = args.gameplay.ClientProcess(command_a, client_cwd(args, work_root, mode),
                                               mode_dir / 'client-a.log', args.player_name)
        clients.append(client_a)
        ready_a_line = wait_client_marker(client_a, READY, 120)
        placed_a_line = wait_client_marker(client_a, PLACED, 120)
        ready_a_fields = marker_fields(ready_a_line)
        placed_a_fields = marker_fields(placed_a_line)
        require(ready_a_fields.get('dimension') == 'minecraft:overworld',
                f'initial READY missing overworld dimension: {ready_a_line}')
        require(placed_a_fields.get('dimension') == 'minecraft:overworld',
                f'initial PLACED missing overworld dimension: {placed_a_line}')
        result['initial_ready'] = ready_a_line
        result['initial_placed'] = placed_a_line

        server.command(f'execute in minecraft:the_nether run tp {args.player_name} 1.5 64.0 1.5')
        nether_dimension = wait_dimension_marker(client_a, 'minecraft:the_nether',
                                                 'minecraft:overworld', (1.5, 64.0, 1.5))
        result['nether_dimension'] = nether_dimension[0]
        result['nether_teleported'] = nether_dimension[1]

        server.command(f'execute in minecraft:the_end run tp {args.player_name} 2.5 64.0 2.5')
        end_dimension = wait_dimension_marker(client_a, 'minecraft:the_end',
                                              'minecraft:the_nether', (2.5, 64.0, 2.5))
        result['end_dimension'] = end_dimension[0]
        result['end_teleported'] = end_dimension[1]
        require(len(client_marker_lines(client_a, DIMENSION)) == 2,
                'expected exactly 2 DIMENSION markers: ' + str(client_marker_lines(client_a, DIMENSION)))
        require(len(client_marker_lines(client_a, TELEPORTED)) == 2,
                'expected exactly 2 TELEPORTED markers: ' + str(client_marker_lines(client_a, TELEPORTED)))
        client_a.assert_no_token(ERROR, 'dimension client A')

        server.command('save-all flush')
        time.sleep(0.5)
        client_a.send_line('')
        wait_client_marker(client_a, DISCONNECTED, 15)
        require(client_a.wait_exit(20) == 0, 'dimension client A exited non-zero after disconnect')
        server.command('save-all flush')
        time.sleep(0.5)

        server.command('execute in minecraft:the_end run forceload add 2 2')
        time.sleep(0.5)
        server.command('execute in minecraft:the_end run setblock 2 63 2 minecraft:stone')
        time.sleep(0.3)
        spawn_b = (2.5, 64.0, 2.5)
        target_b = (2, 64, 2)
        command_b = build_dimension_client_command(args, '127.0.0.1', port, spawn_b, target_b)
        client_b = args.gameplay.ClientProcess(command_b, client_cwd(args, work_root, mode),
                                               mode_dir / 'client-b-end.log', args.player_name)
        clients.append(client_b)
        ready_b_line = wait_client_marker(client_b, READY, 120)
        placed_b_line = wait_client_marker(client_b, PLACED, 120)
        ready_b_fields = marker_fields(ready_b_line)
        placed_b_fields = marker_fields(placed_b_line)
        require(ready_b_fields.get('dimension') == 'minecraft:the_end',
                f'new login in the end has wrong READY dimension: {ready_b_line}')
        require(placed_b_fields.get('dimension') == 'minecraft:the_end',
                f'new login in the end has wrong PLACED dimension: {placed_b_line}')
        for axis, expected in zip(('x', 'y', 'z'), spawn_b):
            require_close(float(ready_b_fields.get(axis, 'nan')), expected, f'client B READY spawn {axis}')
        result['client_b_ready'] = ready_b_line
        result['client_b_placed'] = placed_b_line

        token = 'T60_END_GOLD_OK_' + str(int(time.time() * 1000))
        server.command(f'execute in minecraft:the_end if block 2 64 2 minecraft:gold_block run say {token}')
        require(wait_log_token(server.log_path, token, 10), 'client B did not place gold block in the_end')
        client_b.assert_no_token(ERROR, 'dimension client B')
        client_b.send_line('')
        wait_client_marker(client_b, DISCONNECTED, 15)
        require(client_b.wait_exit(20) == 0, 'dimension client B exited non-zero after disconnect')
        result['result'] = 'PASS'
    except Exception as exception:
        result['result'] = 'FAIL'
        result['error'] = str(exception)
        raise
    finally:
        for client in clients:
            try:
                client.close()
            except Exception:
                pass
        try:
            server.stop()
        except Exception:
            pass
        (mode_dir / 'summary.json').write_text(json.dumps(result, indent=2, ensure_ascii=False) + '\n')
        copy_server_logs(server_dir, mode_dir, ('server-a.log',))
    return result


def run_timeout_mode(args, work_root, evidence_root):
    mode = 'timeout'
    mode_dir = evidence_root / mode
    mode_dir.mkdir(parents=True, exist_ok=True)
    server_dir = work_root / mode
    port = free_port()
    server, ready_a = start_initial_server(args, server_dir, port)
    clients = []
    timeout_seconds = 2
    result = {'mode': mode, 'port': port, 'server_a_ready_ms': round(ready_a),
              'reconnect_timeout_seconds': timeout_seconds}
    try:
        reconnect_spawn = (-0.5, -60.0, -0.5) if args.expect_reconnect_spawn else None
        client = start_client(args, mode_dir, work_root, mode, port, reconnect_spawn, timeout_seconds)
        clients.append(client)
        wait_client_marker(client, READY, 120)
        wait_client_marker(client, PLACED, 120)
        time.sleep(args.hold_ms / 1000.0)
        server.save_all()
        time.sleep(0.5)
        server.kill()
        kicked_line = wait_client_marker(client, KICKED, 15)
        result['kicked_line'] = kicked_line
        code = client.wait_exit(20)
        require(code == 1, f'client exited with {code} after reconnect timeout (expected 1)')
        text = client.text()
        timeout_lines = client_marker_lines(client, RECONNECT_TIMEOUT)
        require(len(timeout_lines) == 1, f'expected exactly 1 RECONNECT_TIMEOUT, got {len(timeout_lines)}')
        timeout_fields = marker_fields(timeout_lines[0])
        require(int(timeout_fields.get('attempts', '0')) >= 1,
                f'RECONNECT_TIMEOUT reports no attempts: {timeout_lines[0]}')
        require(ERROR in text, 'timed-out client did not emit ERROR')
        require(len(client_marker_lines(client, KICKED)) == 1,
                'timed-out client emitted duplicate KICKED markers')
        require(not client_marker_lines(client, RECONNECTED), 'timed-out client emitted RECONNECTED')
        require(not client_marker_lines(client, JOINED), 'timed-out client emitted JOINED')
        result['timeout_line'] = timeout_lines[0]
        result['timeout_attempts'] = int(timeout_fields.get('attempts', '0'))
        result['result'] = 'PASS'
    except Exception as exception:
        result['result'] = 'FAIL'
        result['error'] = str(exception)
        raise
    finally:
        for client in clients:
            try:
                client.close()
            except Exception:
                pass
        try:
            server.stop()
        except Exception:
            pass
        (mode_dir / 'summary.json').write_text(json.dumps(result, indent=2, ensure_ascii=False) + '\n')
        copy_server_logs(server_dir, mode_dir, ('server-a.log',))
    return result


def run_multi_cycle_mode(args, work_root, evidence_root):
    mode = 'multi-cycle'
    mode_dir = evidence_root / mode
    mode_dir.mkdir(parents=True, exist_ok=True)
    server_dir = work_root / mode
    port = free_port()
    server_a, ready_a = start_initial_server(args, server_dir, port)
    server_b = Server(args.java, args.server_jar, server_dir, port, 'server-b.log', args.vanilla_jar)
    server_c = Server(args.java, args.server_jar, server_dir, port, 'server-c.log', args.vanilla_jar)
    servers = [server_a, server_b, server_c]
    clients = []
    result = {'mode': mode, 'port': port, 'server_a_ready_ms': round(ready_a)}
    try:
        # No --reconnect-spawn in multi-cycle mode: the second reconnect restores
        # the position saved after the first reconnect and must not be pinned to
        # the initial spawn. No --reconnect-place either: the same world already
        # contains the gold block from the first reconnect placement.
        client = start_client(args, mode_dir, work_root, mode, port, None, reconnect_place=None)
        clients.append(client)
        wait_client_marker(client, READY, 120)
        wait_client_marker(client, PLACED, 120)
        time.sleep(args.hold_ms / 1000.0)
        server_a.save_all()
        time.sleep(0.5)
        kill_a = time.time() * 1000.0
        server_a.kill()
        kicked_a = wait_client_marker(client, KICKED, 15)
        result['first_kicked_line'] = kicked_a
        time.sleep(args.down_window_ms / 1000.0)
        client.assert_alive('first down window')
        server_b.write_config()
        ready_b = server_b.start()
        joined_b = wait_client_marker(client, JOINED, args.reconnect_timeout + 15)
        result['first_joined_line'] = joined_b
        fields_b = marker_fields(joined_b)
        require(int(fields_b.get('session', '-1')) == 2, f'first reconnect session != 2: {joined_b}')
        require_close(float(fields_b['x']), -0.5, 'first reconnect spawn x')
        require_close(float(fields_b['y']), -60.0, 'first reconnect spawn y')
        require_close(float(fields_b['z']), -0.5, 'first reconnect spawn z')
        time.sleep(0.5)
        server_b.save_all()
        time.sleep(0.5)
        kill_b = time.time() * 1000.0
        server_b.kill()
        kicked_b = wait_client_marker(client, KICKED, 15)
        result['second_kicked_line'] = kicked_b
        kicked_fields_b = marker_fields(kicked_b)
        require(int(kicked_fields_b.get('session', '-1')) == 2,
                f'second KICKED must be for session=2: {kicked_b}')
        time.sleep(args.down_window_ms / 1000.0)
        client.assert_alive('second down window')
        server_c.write_config()
        ready_c = server_c.start()
        joined_c = wait_client_marker(client, JOINED, args.reconnect_timeout + 15)
        result['second_joined_line'] = joined_c
        fields_c = marker_fields(joined_c)
        require(int(fields_c.get('session', '-1')) == 3, f'second reconnect session != 3: {joined_c}')
        require_close(float(fields_c['x']), -0.5, 'second reconnect spawn x')
        require_close(float(fields_c['y']), -60.0, 'second reconnect spawn y')
        require_close(float(fields_c['z']), -0.5, 'second reconnect spawn z')
        reconnects = client_marker_lines(client, RECONNECTED)
        joined_lines = client_marker_lines(client, JOINED)
        kicked_lines = client_marker_lines(client, KICKED)
        require(len(reconnects) == 2, f'expected 2 RECONNECTED, got {len(reconnects)}')
        require(len(joined_lines) == 2, f'expected 2 JOINED, got {len(joined_lines)}')
        require(len(kicked_lines) == 2, f'expected 2 KICKED, got {len(kicked_lines)}')
        require(not client_marker_lines(client, RECONNECTED_PLACED),
                'RECONNECTED_PLACED was emitted although --reconnect-place was omitted')
        text = client.text()
        require(RECONNECT_TIMEOUT not in text, 'multi-cycle client emitted RECONNECT_TIMEOUT')
        client.assert_alive('after second reconnect')
        client.assert_no_token(ERROR, 'multi-cycle auto-reconnect run')
        client.send_line('')
        wait_client_marker(client, DISCONNECTED, 30)
        code = client.wait_exit(30)
        require(code == 0, f'client exited with {code} after multi-cycle disconnect')
        result['kill_a_ms'] = round(kill_a)
        result['kill_b_ms'] = round(kill_b)
        result['result'] = 'PASS'
    except Exception as exception:
        result['result'] = 'FAIL'
        result['error'] = str(exception)
        raise
    finally:
        for client in clients:
            try:
                client.close()
            except Exception:
                pass
        for server in servers:
            try:
                server.stop()
            except Exception:
                pass
        (mode_dir / 'summary.json').write_text(json.dumps(result, indent=2, ensure_ascii=False) + '\n')
        copy_server_logs(server_dir, mode_dir, ('server-a.log', 'server-b.log', 'server-c.log'))
    return result


def run_post_join_abort_mode(args, work_root, evidence_root):
    mode = 'post-join-abort'
    mode_dir = evidence_root / mode
    mode_dir.mkdir(parents=True, exist_ok=True)
    server_dir = work_root / mode
    port = free_port()
    server_a, ready_a = start_initial_server(args, server_dir, port)
    server_b = Server(args.java, args.server_jar, server_dir, port, 'server-b.log', args.vanilla_jar)
    servers = [server_a, server_b]
    clients = []
    result = {'mode': mode, 'port': port, 'server_a_ready_ms': round(ready_a)}
    try:
        reconnect_spawn = (-0.5, -60.0, -0.5) if args.expect_reconnect_spawn else None
        client = start_client(args, mode_dir, work_root, mode, port, reconnect_spawn)
        clients.append(client)
        wait_client_marker(client, READY, 120)
        wait_client_marker(client, PLACED, 120)
        time.sleep(args.hold_ms / 1000.0)
        # Remove the support below the reconnect placement target so the session-2
        # placement stays pending; killing the server then disconnects an already
        # JOINED session (F2) instead of failing a pre-JOINED attempt.
        server_a.command('setblock 1 -61 0 minecraft:air')
        time.sleep(0.3)
        server_a.save_all()
        time.sleep(0.5)
        server_a.kill()
        kicked_a = wait_client_marker(client, KICKED, 15)
        result['first_kicked_line'] = kicked_a
        time.sleep(args.down_window_ms / 1000.0)
        server_b.write_config()
        server_b.start()
        joined_b = wait_client_marker(client, JOINED, args.reconnect_timeout + 15)
        result['joined_line'] = joined_b
        fields_b = marker_fields(joined_b)
        require(int(fields_b.get('session', '-1')) == 2, f'JOINED session != 2: {joined_b}')
        time.sleep(0.5)
        require(not client_marker_lines(client, RECONNECTED_PLACED),
                'placement unexpectedly completed without a support block')
        kill_b = time.time() * 1000.0
        server_b.kill()
        kicked_b = wait_client_marker(client, KICKED, 15)
        result['second_kicked_line'] = kicked_b
        kicked_fields_b = marker_fields(kicked_b)
        require(int(kicked_fields_b.get('session', '-1')) == 2,
                f'post-JOINED disconnect must be KICKED for session=2: {kicked_b}')
        time.sleep(0.4)
        client.assert_alive('after post-JOINED disconnect')
        client.send_line('')
        cancelled_line = wait_client_marker(client, RECONNECT_CANCELLED, 15)
        disconnected_line = wait_client_marker(client, DISCONNECTED, 15)
        code = client.wait_exit(20)
        require(code == 0, f'client exited with {code} after post-JOINED disconnect cancel')
        time.sleep(0.3)
        kicked_lines = client_marker_lines(client, KICKED)
        joined_lines = client_marker_lines(client, JOINED)
        reconnected_lines = client_marker_lines(client, RECONNECTED)
        text = client.text()
        require(len(kicked_lines) == 2, f'expected 2 KICKED, got {len(kicked_lines)}: {kicked_lines}')
        require(len(joined_lines) == 1, f'JOINED was duplicated after post-JOINED disconnect: {joined_lines}')
        require(len(reconnected_lines) == 1,
                f'RECONNECTED was duplicated after post-JOINED disconnect: {reconnected_lines}')
        require(int(marker_fields(kicked_lines[0]).get('session', '-1')) == 1,
                f'first KICKED must be session=1: {kicked_lines[0]}')
        require(int(marker_fields(kicked_lines[1]).get('session', '-1')) == 2,
                f'second KICKED must be session=2: {kicked_lines[1]}')
        require(not client_marker_lines(client, RECONNECTED_PLACED),
                'post-JOINED abort unexpectedly emitted RECONNECTED_PLACED')
        require(len(client_marker_lines(client, RECONNECT_CANCELLED)) == 1,
                'expected exactly 1 RECONNECT_CANCELLED')
        require(len(client_marker_lines(client, DISCONNECTED)) == 1,
                'expected exactly 1 DISCONNECTED')
        require(RECONNECT_TIMEOUT not in text, 'post-JOINED abort emitted RECONNECT_TIMEOUT')
        client.assert_no_token(ERROR, 'post-JOINED abort run')
        order = [text.find(kicked_lines[0]), text.find(reconnected_lines[0]),
                 text.find(kicked_lines[1]), text.find(cancelled_line)]
        require(all(position >= 0 for position in order) and order == sorted(order),
                f'post-JOINED abort marker order invalid: {order}')
        result['cancelled_line'] = cancelled_line
        result['disconnected_line'] = disconnected_line
        result['kill_b_ms'] = round(kill_b)
        result['result'] = 'PASS'
    except Exception as exception:
        result['result'] = 'FAIL'
        result['error'] = str(exception)
        raise
    finally:
        for client in clients:
            try:
                client.close()
            except Exception:
                pass
        for server in servers:
            try:
                server.stop()
            except Exception:
                pass
        (mode_dir / 'summary.json').write_text(json.dumps(result, indent=2, ensure_ascii=False) + '\n')
        copy_server_logs(server_dir, mode_dir, ('server-a.log', 'server-b.log'))
    return result


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--server-jar', required=True, type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument('--java', required=True)
    parser.add_argument('--vanilla-jar', type=lambda value: Path(value).resolve(strict=True), default=None,
                        help='optional cache/mojang_26.3.jar seed to avoid a paperclip download')
    parser.add_argument('--player-name', default='AutoReconP1')
    parser.add_argument('--mode', choices=('same-port', 'target-file', 'target-file-stale', 'forwarder',
                                         'multi-cycle', 'cancel', 'timeout', 'post-join-abort', 'dimension', 'all'),
                        default='same-port')
    parser.add_argument('--evidence-dir', type=lambda value: Path(value).expanduser().resolve(), default=None)
    parser.add_argument('--reconnect-timeout', type=int, default=120)
    parser.add_argument('--reconnect-interval-ms', type=int, default=250)
    parser.add_argument('--reconnect-attempt-timeout-ms', type=int, default=5000)
    parser.add_argument('--reconnect-connect-timeout-ms', type=int, default=1000)
    parser.add_argument('--down-window-ms', type=int, default=1500)
    parser.add_argument('--hold-ms', type=int, default=1000)
    parser.add_argument('--max-kick-detect-ms', type=int, default=5000)
    parser.add_argument('--max-reconnect-ms', type=int, default=3000)
    parser.add_argument('--expect-reconnect-spawn', action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument('--client-classpath', default=None,
                        help='direct-JVM mode: prebuilt :shreddedpaper-server test runtime classpath')
    parser.add_argument('--client-java', default=None, help='java binary for direct-JVM mode')
    args = parser.parse_args()
    if args.client_classpath and not args.client_java:
        parser.error('--client-classpath requires --client-java')
    args.target_file = None
    args.gameplay = load_module('test_real_player_gameplay.py', '_loom_auto_reconnect_gameplay')
    return args


def main():
    args = parse_args()
    stamp = time.strftime('%Y%m%d-%H%M%S')
    evidence_root = args.evidence_dir or (Path.cwd() / 'logs' / ('m3-auto-reconnect-evidence-' + stamp))
    if args.mode == 'all':
        modes = ['same-port', 'target-file', 'target-file-stale', 'forwarder', 'multi-cycle', 'cancel',
                 'timeout', 'post-join-abort', 'dimension']
    else:
        modes = [args.mode]
    evidence_root.mkdir(parents=True, exist_ok=True)
    work_root = Path(tempfile.mkdtemp(prefix='loom-auto-reconnect-'))
    summaries = []
    failure = None
    try:
        for mode in modes:
            target_file = None
            if args.mode == 'all':
                args.target_file = None
            if mode in ('target-file', 'target-file-stale'):
                args.target_file = work_root / 'auto-reconnect-target.txt'
            else:
                args.target_file = None
            print(f'== mode {mode} ==', flush=True)
            try:
                if mode in ('same-port', 'target-file', 'target-file-stale', 'forwarder'):
                    summary = run_mode(args, mode, work_root, evidence_root)
                elif mode == 'multi-cycle':
                    summary = run_multi_cycle_mode(args, work_root, evidence_root)
                elif mode == 'cancel':
                    summary = run_cancel_mode(args, work_root, evidence_root)
                elif mode == 'timeout':
                    summary = run_timeout_mode(args, work_root, evidence_root)
                elif mode == 'post-join-abort':
                    summary = run_post_join_abort_mode(args, work_root, evidence_root)
                elif mode == 'dimension':
                    summary = run_dimension_mode(args, work_root, evidence_root)
                else:
                    raise RuntimeError('unknown mode ' + mode)
                summaries.append(summary)
                if 'kick_detect_ms' in summary:
                    print(
                        f"PASS mode={mode}: kick_detect={summary['kick_detect_ms']:.0f}ms "
                        f"reconnect_after_ready={summary['reconnect_ms_from_ready']:.0f}ms "
                        f"attempt={summary.get('reconnect_attempt')} "
                        f"failed_before_ready={summary['failed_attempts_before_replacement_ready']}",
                        flush=True)
                else:
                    print(f"PASS mode={mode}: result={summary.get('result')}", flush=True)
            except Exception as exception:
                failure = exception
                summary = {'mode': mode, 'result': 'FAIL', 'error': str(exception)}
                summaries.append(summary)
                print(f'FAIL mode={mode}: {exception}', file=sys.stderr, flush=True)
                if args.mode == 'all':
                    break
    finally:
        shutil.rmtree(work_root, ignore_errors=True)
    report = {'evidence_dir': str(evidence_root), 'modes': summaries,
              'result': 'PASS' if failure is None and all(s.get('result') == 'PASS' for s in summaries) else 'FAIL'}
    (evidence_root / 'summary.json').write_text(json.dumps(report, indent=2, ensure_ascii=False) + '\n')
    if failure is not None:
        raise failure
    print(f"PASS: real-player auto-reconnect verified ({len(summaries)} mode(s)); evidence={evidence_root}", flush=True)


if __name__ == '__main__':
    main()
