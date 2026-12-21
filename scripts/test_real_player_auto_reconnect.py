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


def build_client_command(args, host, port, mode, reconnect_spawn):
    arguments = (
        f'{host} {port} {args.player_name} 0.5 -60.0 0.5 0 -60 0 '
        f'--auto-reconnect --reconnect-timeout {args.reconnect_timeout} '
        f'--reconnect-interval-ms {args.reconnect_interval_ms} '
        f'--reconnect-attempt-timeout-ms {args.reconnect_attempt_timeout_ms} '
        f'--reconnect-place 1 -60 0')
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


def run_mode(args, mode, work_root, evidence_root):
    gameplay = args.gameplay
    mode_dir = evidence_root / mode
    mode_dir.mkdir(parents=True, exist_ok=True)
    server_dir = work_root / mode
    host = '127.0.0.1'
    port_a = free_port()
    port_b = port_a
    if mode in ('target-file', 'forwarder'):
        port_b = free_port()
    client_port = port_a
    entry = None
    if mode == 'forwarder':
        entry = EntryForwarder(port_a)
        client_port = entry.port
    target_file = None
    if mode == 'target-file':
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
        require(len(attempts_during_down) >= 2,
                'client did not retry repeatedly during the down window: ' + str(attempts_during_down[-3:]))
        require(len(failures_during_down) >= 1,
                'client did not record failed attempts while the replacement node was not ready')
        server_b.write_config()
        ready_b = server_b.start()
        switch_ms = time.time() * 1000.0
        if mode == 'target-file':
            write_target_file(target_file, host, port_b)
            switch_ms = time.time() * 1000.0
        elif mode == 'forwarder':
            entry.set_upstream(port_b)
            switch_ms = time.time() * 1000.0
        result['replacement_ready_ms'] = round(ready_b)
        result['entry_switch_ms'] = round(switch_ms)
        joined_line = wait_client_marker(client, JOINED, args.reconnect_timeout + 15)
        joined_ms = t_ms_from_line(joined_line)
        require(joined_ms is not None, f'JOINED marker has no t_ms: {joined_line}')
        result['joined_line'] = joined_line
        result['reconnect_ms_from_kick'] = joined_ms - kicked_ms
        result['reconnect_ms_from_ready'] = joined_ms - switch_ms
        result['reconnect_ms_from_replacement_done'] = joined_ms - ready_b
        require(result['reconnect_ms_from_ready'] >= -5,
                f'JOINED t_ms {joined_ms} precedes the entry switch {switch_ms:.0f}')
        require(result['reconnect_ms_from_ready'] <= args.max_reconnect_ms,
                f"reconnect after ready took {result['reconnect_ms_from_ready']:.0f}ms (> {args.max_reconnect_ms}ms)")
        result['reconnect_attempt'] = int(ATTEMPT_RE.search(joined_line).group(1)) if ATTEMPT_RE.search(joined_line) else None
        require((result['reconnect_attempt'] or 0) >= len(attempts_during_down) + 1,
                'JOINED did not happen on a retry attempt after the down window')
        placed_after_line = wait_client_marker(client, RECONNECTED_PLACED, 30)
        result['reconnected_placed_line'] = placed_after_line
        if reconnect_spawn is not None:
            require(f'x={reconnect_spawn[0]}' in joined_line and f'z={reconnect_spawn[2]}' in joined_line,
                    f'JOINED restored spawn mismatch: expected {reconnect_spawn}, line: {joined_line}')
        if mode == 'target-file':
            targets = client_marker_lines(client, RECONNECT_TARGET)
            result['target_switch_lines'] = targets
            require(any(f'port={port_b}' in line for line in targets),
                    'client did not log RECONNECT_TARGET for the replacement port')
        text = client.text()
        require(RECONNECT_TIMEOUT not in text, 'client emitted RECONNECT_TIMEOUT')
        client.assert_alive('after reconnect')
        client.assert_no_token(ERROR, 'auto-reconnect run')
        server_b_log = read_text(server_b.log_path)
        require(f'{args.player_name} joined the game' in server_b_log,
                'replacement server did not log the reconnected player joining')
        require('moved too quickly' not in server_b_log,
                'replacement server logged a movement correction for the reconnected player')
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


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--server-jar', required=True, type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument('--java', required=True)
    parser.add_argument('--vanilla-jar', type=lambda value: Path(value).resolve(strict=True), default=None,
                        help='optional cache/mojang_26.3.jar seed to avoid a paperclip download')
    parser.add_argument('--player-name', default='AutoReconP1')
    parser.add_argument('--mode', choices=('same-port', 'target-file', 'forwarder', 'all'), default='same-port')
    parser.add_argument('--evidence-dir', type=lambda value: Path(value).expanduser().resolve(), default=None)
    parser.add_argument('--reconnect-timeout', type=int, default=120)
    parser.add_argument('--reconnect-interval-ms', type=int, default=250)
    parser.add_argument('--reconnect-attempt-timeout-ms', type=int, default=2000)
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
        modes = ['same-port', 'target-file', 'forwarder']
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
            if mode == 'target-file':
                args.target_file = work_root / 'auto-reconnect-target.txt'
            else:
                args.target_file = None
            print(f'== mode {mode} ==', flush=True)
            try:
                summary = run_mode(args, mode, work_root, evidence_root)
                summaries.append(summary)
                print(
                    f"PASS mode={mode}: kick_detect={summary['kick_detect_ms']:.0f}ms "
                    f"reconnect_after_ready={summary['reconnect_ms_from_ready']:.0f}ms "
                    f"attempt={summary.get('reconnect_attempt')} "
                    f"failed_before_ready={summary['failed_attempts_before_replacement_ready']}",
                    flush=True)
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
