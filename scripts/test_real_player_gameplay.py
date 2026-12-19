#!/usr/bin/env python3
"""Dual-JVM real-player gameplay acceptance on disposable loopback worlds.

Two independent Minecraft servers own disjoint Loom Regions (100,100 on node A
and 104,100 on node B).  Each server starts from a freshly generated world, a
setup JVM prepares a small stone platform and an exact gold placement target,
and then the formal JVMs run with Loom enabled and ordinary ticking only.

Two real clients are launched concurrently through the repository Gradle task
:shreddedpaper-server:realPlayerClient.  The harness waits for both PLACED
records, keeps both players online for at least five seconds, issues an ordinary
save-all flush on each server, and runs :shreddedpaper-server:gameplayDiskAudit
concurrently against both server directories while the players remain online.
The clients are then disconnected, both servers stop normally, and the disk
audit is repeated.

The audit, not the log, is the authority for play_time, playerdata position and
gold inventory, and the exact target block.  The save log is used only to
synchronize the audit.  No public/NAT, player migration, cross-Region
consistency, or recovery behavior is exercised.

Set LOOM_GRADLE_CMD to override the Gradle command.  It defaults to the
Gradle wrapper at the repository root.  Client and audit builds use
--no-daemon so a reusable Gradle daemon cannot keep the real client JVM alive
outside the disposable process group.  Every JVM, sidecar, identity, binary,
listener, server directory, and temporary file is disposable and removed on
exit.
"""

import argparse
from collections import deque
from contextlib import ExitStack
import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid as uuidlib


REPO_ROOT = Path(__file__).resolve().parent.parent
REGION_A = (100, 100)
REGION_B = (104, 100)
REGION_TEXT_A = "100,100"
REGION_TEXT_B = "104,100"
OWNER_A = "node-a"
OWNER_B = "node-b"
PLAYER_NAME_A = "LoomGameplayA"
PLAYER_NAME_B = "LoomGameplayB"
SPAWN_A = (12804.5, 101.0, 12804.5)
SPAWN_B = (13316.5, 101.0, 12804.5)
SPAWN_BLOCK_A = (12804, 101, 12804)
SPAWN_BLOCK_B = (13316, 101, 12804)
TARGET_A = (12806, 101, 12806)
TARGET_B = (13318, 101, 12806)
CHUNK_A = (800, 800)
CHUNK_B = (832, 800)
AUDIT_MIN_PLAY_TIME = 40
HOLD_SECONDS = 5.0
DONE = re.compile(r"Done \(")
SAVED = re.compile(r"Saved the game")
GAMEPLAY_READY = "LOOM_GAMEPLAY_READY"
CLIENT_READY = "LOOM_REAL_PLAYER READY"
CLIENT_PLACED = "LOOM_REAL_PLAYER PLACED"
CLIENT_DISCONNECTED = "LOOM_REAL_PLAYER DISCONNECTED"
SERVER_READY_TIMEOUT = 360
SETUP_TIMEOUT = 300
CLIENT_READY_TIMEOUT = 600
CLIENT_PLACED_TIMEOUT = 300
CLIENT_DISCONNECT_TIMEOUT = 180
GRADLE_TIMEOUT = 600
SERVER_STOP_TIMEOUT = 180
SETUP_COMMAND_FAILURE = re.compile(
    r"Unknown or incomplete command|Incorrect argument for command|"
    r"Expected whitespace to end one argument|That position is not loaded|"
    r"An unexpected error occurred|Unable to (?:set|place|fill|load)|"
    r"commands\.(?:forceload|setblock|fill|setworldspawn)\.failed",
    re.IGNORECASE)
CLIENT_READY_LINE = re.compile(
    r"LOOM_REAL_PLAYER READY\b.*?\bname=([^\s,]+)\b.*?\buuid=([0-9a-fA-F-]{32,36})\b")
FORBIDDEN_LITERALS = (
    "AUTHORIZATION_FAILED",
    "STALE_DISCARDED",
    "REGION_CLOSED",
    "UNFENCED_WRITE",
    "LOOM_TICK_PROBE",
    "LOOM_WORLDSTORE_",
)
FORBIDDEN_PATTERNS = (
    re.compile(r"\boff[-_ ]?main\b", re.IGNORECASE),
    re.compile(r"Ticking thread crash while ticking region", re.IGNORECASE),
    re.compile(r"Chunk system crash propagated|unrecoverableChunkSystemFailure", re.IGNORECASE),
)
PLAY_TIME_PATTERNS = (
    re.compile(
        r"[\"']?\bplay[_ ]?time(?:[_ ]?(?:ticks?|seconds?))?[\"']?\s*"
        r"(?:=|:|\bis\b|\s)\s*(\d+)",
        re.IGNORECASE),
    re.compile(r"[\"']?\bplayTime(?:Ticks)?[\"']?\s*[=:]\s*(\d+)", re.IGNORECASE),
)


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


STARTUP = load_module("test_worldstore_startup_restore.py", "_loom_real_player_startup")
REGION = STARTUP.REGION
PROBE = REGION.PROBE


def gradle_prefix():
    configured = os.environ.get("LOOM_GRADLE_CMD")
    if configured:
        command = shlex.split(configured)
        if not command:
            raise RuntimeError("LOOM_GRADLE_CMD is empty")
        # Concurrent clients and audits must not race on the optional root-level
        # problems-report.html. Compilation, tests, and exit codes are unaffected.
        return [*command, "--no-problems-report"]
    wrapper = REPO_ROOT / "gradlew"
    if not wrapper.is_file():
        raise RuntimeError(f"the Gradle wrapper is missing: {wrapper}")
    if not os.access(wrapper, os.X_OK):
        raise RuntimeError(f"the Gradle wrapper is not executable: {wrapper}")
    return [str(wrapper), "--no-problems-report"]


def maven_prefix():
    configured = os.environ.get("LOOM_MVN_CMD")
    if configured:
        command = shlex.split(configured)
        if not command:
            raise RuntimeError("LOOM_MVN_CMD is empty")
        return command
    executable = shutil.which("mvn")
    if executable is None:
        raise RuntimeError("Maven is required for the control-plane preflight; set LOOM_MVN_CMD")
    return [executable]


def discover_free_tcp_ports(count=2):
    """Keep distinct loopback ports reserved until both are known free."""
    sockets = []
    ports = []
    try:
        for _ in range(count):
            candidate = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            candidate.bind(("127.0.0.1", 0))
            sockets.append(candidate)
            ports.append(candidate.getsockname()[1])
        if len(set(ports)) != count or any(port <= 0 for port in ports):
            raise RuntimeError(f"could not discover {count} distinct loopback TCP ports: {ports}")
        return ports
    finally:
        for candidate in sockets:
            candidate.close()


def process_group_exists(group):
    try:
        os.killpg(group, 0)
    except ProcessLookupError:
        return False
    return True


def wait_process_group(process, group, timeout):
    deadline = time.monotonic() + timeout
    while process_group_exists(group):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        if process.poll() is None:
            try:
                process.wait(timeout=min(remaining, 0.1))
            except subprocess.TimeoutExpired:
                pass
        else:
            time.sleep(min(remaining, 0.1))
    return True


def terminate_process_group(process, grace=10):
    """Kill a start_new_session group even after its launcher has exited."""
    # start_new_session makes the launcher PID the process-group ID. Retaining
    # that integer still works after poll/wait reaps the launcher itself.
    group = process.pid
    if process_group_exists(group):
        try:
            os.killpg(group, signal.SIGTERM)
        except ProcessLookupError:
            pass
        if not wait_process_group(process, group, grace):
            try:
                os.killpg(group, signal.SIGKILL)
            except ProcessLookupError:
                pass
            if not wait_process_group(process, group, 10):
                raise RuntimeError(f"process group {group} did not terminate")
    if process.poll() is None:
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired as exception:
            raise RuntimeError(f"process launcher {process.pid} did not terminate") from exception


def tail(text, lines=120):
    return "".join(deque(text.splitlines(keepends=True), maxlen=lines))


class GradleProcess:
    """A concurrent Gradle invocation whose output is captured to a log file."""

    def __init__(self, command, log, cwd):
        self.log = log
        self._file = log.open("wb")
        self.process = subprocess.Popen(
            command, cwd=cwd, stdin=subprocess.DEVNULL, stdout=self._file,
            stderr=subprocess.STDOUT, start_new_session=True)
        self._closed = False

    def wait(self, timeout):
        try:
            return self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.close()
            raise

    def close(self):
        if self._closed:
            return
        terminate_process_group(self.process)
        try:
            self._file.close()
        except OSError:
            pass
        self._closed = True


class ClientProcess:
    """A real client process with a continuously drained stdout/stderr pipe."""

    def __init__(self, command, cwd, log, name):
        self.log = log
        self.name = name
        self._lines = []
        self._next_line = 0
        self._eof = False
        self._closed = False
        self._condition = threading.Condition(threading.Lock())
        self._file = log.open("w", encoding="utf-8", errors="replace")
        self.process = subprocess.Popen(
            command, cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, encoding="utf-8",
            errors="replace", bufsize=1, start_new_session=True)
        self._thread = threading.Thread(
            target=self._pump, name=f"loom-real-player-{name}", daemon=True)
        self._thread.start()

    def _pump(self):
        try:
            for line in self.process.stdout:
                with self._condition:
                    self._lines.append(line)
                    self._file.write(line)
                    self._file.flush()
                    self._condition.notify_all()
        except Exception as exception:  # Keep an unexpected reader failure visible.
            with self._condition:
                self._lines.append(f"[reader error: {exception}]\n")
                self._condition.notify_all()
        finally:
            with self._condition:
                self._eof = True
                self._condition.notify_all()

    def _tail_locked(self, lines=120):
        return "".join(self._lines[-lines:])

    def _wait_line(self, predicate, description, seconds):
        deadline = time.monotonic() + seconds
        index = self._next_line
        with self._condition:
            while True:
                while index < len(self._lines):
                    line = self._lines[index]
                    index += 1
                    if predicate(line):
                        self._next_line = index
                        return line
                if self._eof:
                    code = self.process.poll()
                    raise RuntimeError(
                        f"{self.name} exited with {code} before {description}; "
                        f"output tail:\n{self._tail_locked()}")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        f"timed out after {seconds}s waiting for {description} in "
                        f"{self.name}; output tail:\n{self._tail_locked()}")
                self._condition.wait(min(remaining, 0.2))

    def wait_for_text(self, needle, seconds):
        return self._wait_line(lambda line: needle in line, repr(needle), seconds)

    def send_line(self, line):
        if self.process.poll() is not None:
            raise RuntimeError(
                f"{self.name} exited with {self.process.returncode} before stdin input")
        try:
            self.process.stdin.write(line + "\n")
            self.process.stdin.flush()
        except BrokenPipeError as exception:
            raise RuntimeError(
                f"{self.name} closed stdin before the disconnect line; "
                f"output tail:\n{self._tail_locked()}") from exception

    def assert_alive(self, phase):
        code = self.process.poll()
        if code is not None:
            raise RuntimeError(
                f"{self.name} exited with {code} during {phase}; "
                f"output tail:\n{self._tail_locked()}")

    def assert_no_token(self, token, phase):
        with self._condition:
            for line in self._lines:
                if token in line:
                    raise RuntimeError(
                        f"{self.name} emitted {token!r} during {phase}: {line.strip()}")

    def wait_exit(self, seconds):
        try:
            return self.process.wait(timeout=seconds)
        except subprocess.TimeoutExpired as exception:
            raise RuntimeError(
                f"{self.name} did not exit within {seconds}s after disconnect; "
                f"output tail:\n{self._tail_locked()}") from exception

    def text(self):
        with self._condition:
            return "".join(self._lines)

    def close(self):
        if self._closed:
            return
        terminate_process_group(self.process)
        try:
            if self.process.stdin is not None:
                self.process.stdin.close()
        except OSError:
            pass
        self._thread.join(timeout=10)
        try:
            if self.process.stdout is not None:
                self.process.stdout.close()
        except OSError:
            pass
        try:
            self._file.close()
        except OSError:
            pass
        self._closed = True


def render_owned_regions(owned_region):
    """Return the configured Region centers as YAML quoted strings.

    A single string is the historical form, None disables the allowlist, and a
    list or tuple enables several centers while preserving their order.
    """
    if owned_region is None:
        return []
    if isinstance(owned_region, str):
        return [owned_region]
    if isinstance(owned_region, (list, tuple)):
        entries = []
        for entry in owned_region:
            if not isinstance(entry, str):
                raise TypeError(
                    "each owned_region list/tuple entry must be a string, got "
                    f"{type(entry).__name__}")
            if '"' in entry or "\n" in entry or "\r" in entry:
                raise ValueError(
                    f"owned_region entry {entry!r} cannot be represented as a YAML string")
            entries.append(entry)
        return entries
    raise TypeError(
        "owned_region must be None, a string, or a list/tuple of strings, got "
        f"{type(owned_region).__name__}")


def write_server_files(directory, node, port, sidecar_address, enabled, owned_region, vanilla_jar=None):
    """Write one disposable server directory and its Loom configuration."""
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
        f"max-players=2\n"
        "view-distance=2\n"
        "simulation-distance=2\n"
        "spawn-protection=0\n"
        "allow-flight=true\n"
        "enable-query=false\n"
        "enable-rcon=false\n"
        "level-name=world\n"
        # Both disposable worlds represent disjoint partitions of the same seed.
        "level-seed=848269240\n")
    owned = ", ".join(f'"{entry}"' for entry in render_owned_regions(owned_region))
    (directory / "shreddedpaper.yml").write_text(
        "loom:\n"
        f"  enabled: {'true' if enabled else 'false'}\n"
        "  tick-probe-enabled: false\n"
        "  checkpoint-probe-enabled: false\n"
        "  migration-probe-enabled: false\n"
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
        "  rpc-timeout-millis: 5000\n")


def read_log_since(child, offset):
    with child.log.open("rb") as source:
        source.seek(offset)
        return source.read().decode(errors="replace")


def parse_gameplay_ready_line(line):
    if GAMEPLAY_READY not in line:
        raise RuntimeError(f"not a gameplay readiness line: {line.strip()}")
    world = re.search(r"\bworld=([^\s]+)", line)
    region = re.search(r"\bregion=(-?\d+),(-?\d+)\b", line)
    owner = re.search(r"\bowner=([^\s,]+)", line)
    epoch = re.search(r"\bepoch=(\d+)\b", line)
    if world is None or region is None or owner is None or epoch is None:
        raise RuntimeError(
            f"malformed {GAMEPLAY_READY} line (world/region/owner/epoch required): {line.strip()}")
    return world.group(1), (int(region.group(1)), int(region.group(2))), owner.group(1), int(epoch.group(1))


def await_gameplay_startup(child, expected_region, expected_owner, seconds=SERVER_READY_TIMEOUT):
    """Require Overworld admission before the server announces Done."""
    records = []
    for line in child.lines(seconds, 0):
        text = line.rstrip("\r\n")
        if GAMEPLAY_READY in text:
            world, region, owner, epoch = parse_gameplay_ready_line(text)
            if world != "minecraft:overworld":
                continue
            if region != expected_region:
                raise RuntimeError(
                    f"{child.log.name}: readiness Region {region} does not match "
                    f"expected {expected_region}: {text.strip()}")
            if owner != expected_owner:
                raise RuntimeError(
                    f"{child.log.name}: readiness owner {owner!r} does not match "
                    f"expected {expected_owner!r}: {text.strip()}")
            if epoch <= 0:
                raise RuntimeError(f"{child.log.name}: readiness epoch is not positive: {text.strip()}")
            records.append((text, epoch))
        if DONE.search(text):
            if not records:
                raise RuntimeError(
                    f"{child.log.name} reached Done before Overworld {GAMEPLAY_READY}")
            epochs = {epoch for _, epoch in records}
            if len(epochs) != 1:
                raise RuntimeError(
                    f"{child.log.name}: readiness reported multiple epochs: {sorted(epochs)}")
            epoch = epochs.pop()
            print(f"{child.log.name}: {GAMEPLAY_READY} region={expected_region[0]},{expected_region[1]} "
                  f"owner={expected_owner} epoch={epoch} preceded Done", flush=True)
            return epoch
    raise RuntimeError(
        f"timed out after {seconds}s waiting for ordered Overworld admission and Done in {child.log.name}")


def ordinary_save(server, seconds=180):
    """Issue the ordinary save and use only its acknowledgement as a sync point."""
    offset = server.log.stat().st_size
    server.command("save-all flush")
    match = REGION.wait_message(server, SAVED, seconds, offset, tolerate_failures=True)
    return match.group(0)


def parse_client_ready(line, expected_name):
    match = CLIENT_READY_LINE.search(line)
    if match is None:
        raise RuntimeError(f"malformed real-player READY record: {line.strip()}")
    name, raw_uuid = match.group(1), match.group(2)
    if name != expected_name:
        raise RuntimeError(
            f"real-player READY name {name!r} does not match expected {expected_name!r}")
    try:
        identifier = str(uuidlib.UUID(raw_uuid))
    except ValueError as exception:
        raise RuntimeError(f"real-player READY reported an invalid UUID: {raw_uuid}") from exception
    return identifier


def await_client_ready_and_placed(client, expected_name):
    ready = client.wait_for_text(CLIENT_READY, CLIENT_READY_TIMEOUT)
    identifier = parse_client_ready(ready, expected_name)
    client.wait_for_text(CLIENT_PLACED, CLIENT_PLACED_TIMEOUT)
    placed_at = time.monotonic()
    print(f"{client.name}: READY uuid={identifier}; PLACED", flush=True)
    return identifier, placed_at


def hold_online(client_a, client_b, placed_a, placed_b):
    start = max(placed_a, placed_b)
    while True:
        client_a.assert_alive("the five-second online hold")
        client_b.assert_alive("the five-second online hold")
        client_a.assert_no_token(CLIENT_DISCONNECTED, "the five-second online hold")
        client_b.assert_no_token(CLIENT_DISCONNECTED, "the five-second online hold")
        remaining = start + HOLD_SECONDS - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 0.25))


def assert_server_kept_player(server, name, phase):
    text = server.log.read_text(errors="replace")
    departed = re.search(
        re.escape(name) + r" (?:left the game|lost connection|disconnected)", text)
    if departed is not None:
        raise RuntimeError(
            f"{server.log.name} observed {name} leave during {phase}: "
            f"{line_at(text, departed.start())}")


def setup_command_steps(spec):
    """Return mutations and their completion records in strict console order."""
    spawn = spec["spawn_block"]
    target = spec["target"]
    floor = spec["floor"]
    air = spec["air"]
    force = spec["forceload"]
    prefix = "execute in minecraft:overworld run "
    changed_or_noop = re.compile(r"Changed the block at|Could not set the block", re.IGNORECASE)
    filled_or_noop = re.compile(r"Successfully filled|No blocks were filled", re.IGNORECASE)
    return [
        (f"{prefix}gamerule respawn_radius 0",
         re.compile(r"Game rule respawn_radius is now set to 0", re.IGNORECASE)),
        (f"{prefix}forceload add {force[0]} {force[1]} {force[2]} {force[3]}",
         re.compile(r"Marked (?:[1-9]\d* )?chunks?\b|No chunks were marked for force loading", re.IGNORECASE)),
        (f"{prefix}setworldspawn {spawn[0]} {spawn[1]} {spawn[2]}",
         re.compile(r"Set the world spawn point", re.IGNORECASE)),
        (f"{prefix}fill {floor[0]} {floor[1]} {floor[2]} "
         f"{floor[3]} {floor[4]} {floor[5]} minecraft:stone", filled_or_noop),
        (f"{prefix}fill {air[0]} {air[1]} {air[2]} "
         f"{air[3]} {air[4]} {air[5]} minecraft:air", filled_or_noop),
        (f"{prefix}setblock {target[0]} {target[1] - 1} {target[2]} minecraft:stone",
         changed_or_noop),
        (f"{prefix}setblock {target[0]} {target[1]} {target[2]} minecraft:air",
         changed_or_noop),
    ]


def setup_verification_commands(spec):
    spawn = spec["spawn_block"]
    target = spec["target"]
    tokens = spec["tokens"]
    return [
        (f"execute in minecraft:overworld if block {spawn[0]} {spawn[1] - 1} {spawn[2]} "
         f"minecraft:stone run say {tokens['floor']}", tokens["floor"]),
        (f"execute in minecraft:overworld if block {spawn[0]} {spawn[1]} {spawn[2]} "
         f"minecraft:air run say {tokens['space']}", tokens["space"]),
        (f"execute in minecraft:overworld if block {target[0]} {target[1] - 1} {target[2]} "
         f"minecraft:stone run say {tokens['below']}", tokens["below"]),
        (f"execute in minecraft:overworld if block {target[0]} {target[1]} {target[2]} "
         f"minecraft:air run say {tokens['target']}", tokens["target"]),
    ]


def setup_commands(spec):
    return [command for command, _ in setup_command_steps(spec)] + [
        command for command, _ in setup_verification_commands(spec)]


def send_setup_command(child, command, completion):
    """Wait for each Region-scheduled mutation before issuing the next command."""
    offset = child.log.stat().st_size
    child.command(command)
    for line in child.lines(SETUP_TIMEOUT, offset):
        if completion.search(line) is not None:
            return
        failure = SETUP_COMMAND_FAILURE.search(line)
        if failure is not None:
            raise RuntimeError(f"setup command failed in {child.log.name}: {line.strip()}")
    raise RuntimeError(f"timed out waiting for setup command completion in {child.log.name}: {command}")


def prepare_setup_world(child, spec):
    offset = child.log.stat().st_size
    for command, completion in setup_command_steps(spec):
        send_setup_command(child, command, completion)
    for command, token in setup_verification_commands(spec):
        send_setup_command(child, command, re.compile(re.escape(token)))
    save_offset = child.log.stat().st_size
    child.command("save-all flush")
    REGION.wait_message(child, SAVED, 180, save_offset, tolerate_failures=True)
    text = read_log_since(child, offset)
    failure = SETUP_COMMAND_FAILURE.search(text)
    if failure is not None:
        line = text[:failure.start()].count("\n") + 1
        raise RuntimeError(
            f"setup command failed in {child.log.name} near line {line}: "
            f"{text.splitlines()[line - 1].strip()}")


def gradle_disposable_flags(gradle):
    """Keep the real client/audit JVM disposable and outside a shared daemon."""
    flags = []
    if "--no-daemon" not in gradle:
        flags.append("--no-daemon")
    if "--no-configuration-cache" not in gradle:
        flags.append("--no-configuration-cache")
    return flags


def audit_command(gradle, server_directory, identifier, chunk, target):
    arguments = (
        f"{server_directory} world {identifier} "
        f"{chunk[0]} {chunk[1]} {target[0]} {target[1]} {target[2]} {AUDIT_MIN_PLAY_TIME}")
    return gradle + [
        ":shreddedpaper-server:gameplayDiskAudit",
        *gradle_disposable_flags(gradle),
        f"--args={arguments}",
    ]


def client_command(gradle, port, name, spawn, target):
    arguments = (
        f"127.0.0.1 {port} {name} "
        f"{spawn[0]:.1f} {spawn[1]:.0f} {spawn[2]:.1f} "
        f"{target[0]} {target[1]} {target[2]}")
    return gradle + [
        ":shreddedpaper-server:realPlayerClient",
        *gradle_disposable_flags(gradle),
        f"--args={arguments}",
    ]


def find_json_play_time(value):
    if isinstance(value, dict):
        for key, item in value.items():
            normalized = key.replace("-", "_").lower()
            if normalized in ("play_time", "playtime", "play_time_ticks",
                              "playtime_ticks", "play_time_seconds"):
                if isinstance(item, (int, float)):
                    return int(item)
                if isinstance(item, str) and item.isdigit():
                    return int(item)
        for item in value.values():
            found = find_json_play_time(item)
            if found is not None:
                return found
    elif isinstance(value, list):
        for item in value:
            found = find_json_play_time(item)
            if found is not None:
                return found
    return None


def extract_play_time(text, label):
    values = []
    for line in text.splitlines():
        stripped = line.strip()
        start = stripped.find("{")
        if start < 0:
            continue
        try:
            value = json.loads(stripped[start:])
        except json.JSONDecodeError:
            continue
        found = find_json_play_time(value)
        if found is not None:
            values.append(found)
    for pattern in PLAY_TIME_PATTERNS:
        values.extend(int(match.group(1)) for match in pattern.finditer(text))
    if values:
        return max(values)
    raise RuntimeError(
        f"{label} succeeded but did not report play_time; output tail:\n{tail(text)}")


def finish_audit(process, label):
    try:
        code = process.wait(GRADLE_TIMEOUT)
    except subprocess.TimeoutExpired as exception:
        raise RuntimeError(f"{label} did not finish within {GRADLE_TIMEOUT}s") from exception
    process.close()
    text = process.log.read_text(errors="replace")
    if code != 0:
        raise RuntimeError(f"{label} failed with exit {code}; output tail:\n{tail(text)}")
    play_time = extract_play_time(text, label)
    if play_time <= 0:
        raise RuntimeError(f"{label} reported a non-positive play_time={play_time}")
    print(f"{label}: exit=0 play_time={play_time}", flush=True)
    return play_time, text


def line_at(text, index):
    start = text.rfind("\n", 0, index) + 1
    end = text.find("\n", index)
    if end < 0:
        end = len(text)
    return text[start:end].strip()


def scan_forbidden(paths):
    for path in paths:
        if not path.exists():
            continue
        text = path.read_text(errors="replace")
        for literal in FORBIDDEN_LITERALS:
            index = text.find(literal)
            if index >= 0:
                raise RuntimeError(
                    f"forbidden token {literal!r} in {path}: {line_at(text, index)}")
        for pattern in FORBIDDEN_PATTERNS:
            match = pattern.search(text)
            if match is not None:
                raise RuntimeError(
                    f"forbidden condition {pattern.pattern!r} in {path}: "
                    f"{line_at(text, match.start())}")


def print_diagnostics(children, clients):
    print("--- disposable process diagnostics (last 200 lines each) ---", flush=True)
    for item in children:
        log = getattr(item, "log", None)
        if log is None or not log.exists():
            continue
        with log.open(errors="replace") as source:
            print(f"--- {log} ---", flush=True)
            print("".join(deque(source, maxlen=200)), flush=True)
    for client in clients:
        text = client.text()
        if text:
            print(f"--- {client.log} ---", flush=True)
            print(tail(text, 200), flush=True)


def validate_fixture_coordinates():
    fixtures = (
        ("A", REGION_A, SPAWN_A, TARGET_A, CHUNK_A),
        ("B", REGION_B, SPAWN_B, TARGET_B, CHUNK_B),
    )
    for label, region, spawn, target, chunk in fixtures:
        spawn_region = (int(spawn[0] // 128), int(spawn[2] // 128))
        target_region = (target[0] // 128, target[2] // 128)
        target_chunk = (target[0] // 16, target[2] // 16)
        spawn_chunk = (int(spawn[0]) // 16, int(spawn[2]) // 16)
        if spawn_region != region or target_region != region:
            raise RuntimeError(
                f"fixture {label} spawn/target is outside Region {region}: "
                f"spawn Region={spawn_region}, target Region={target_region}")
        if target_chunk != chunk or spawn_chunk != chunk:
            raise RuntimeError(
                f"fixture {label} spawn/target chunk does not match audit chunk {chunk}: "
                f"spawn={spawn_chunk}, target={target_chunk}")


def run(args, root, children, clients):
    if abs(REGION_A[0] - REGION_B[0]) <= 2 and abs(REGION_A[1] - REGION_B[1]) <= 2:
        raise RuntimeError("the two Region centers must have disjoint 3x3 footprints")
    validate_fixture_coordinates()

    print("building disposable Loom coordinator, sidecar, and transport binaries", flush=True)
    binaries = REGION.build_binaries(args.loom, root)
    keys, allow = REGION.worker_identities(binaries, root)

    with ExitStack() as stack:
        def launch(command, log_name, cwd=None, console=False):
            child = PROBE.Child(command, root / log_name, cwd=cwd, console=console)
            children.append(child)
            stack.callback(child.close)
            return child

        def primary(listen, log_name):
            return launch(
                [binaries["loom-coordinator"], "serve-region-authority",
                 "--store", str(root / "leases"), "--world-store", str(root / "journal"),
                 "--identity", str(keys["coordinator"]), "--listen", listen, *allow],
                log_name)

        def sidecar(node):
            child = launch(
                [binaries["loom-sidecar"], "--identity", str(keys[node]),
                 "--node-id", node, "--authority", address, "--listen", REGION.LOOPBACK,
                 "--checkpoint-store", str(root / f"{node}-checkpoints"), *allow,
                 "--grpc", "127.0.0.1:0"],
                f"{node}-sidecar.log")
            grpc_address = child.startup()["grpc_address"]
            host, _, port = grpc_address.rpartition(":")
            if host != "127.0.0.1" or not port.isdigit() or int(port) == 0:
                raise RuntimeError(f"{node} did not advertise a loopback ephemeral gRPC address")
            return grpc_address

        server_dir_a = root / "server-a"
        server_dir_b = root / "server-b"
        # Setup needs no client or control-plane connection. Use an ephemeral game
        # port and a deliberately unreachable placeholder while Loom is disabled.
        write_server_files(server_dir_a, OWNER_A, 0, "127.0.0.1:1", False, None, args.vanilla_jar)
        write_server_files(server_dir_b, OWNER_B, 0, "127.0.0.1:1", False, None, args.vanilla_jar)

        setup_specs = (
            ("a", server_dir_a, {
                "spawn_block": SPAWN_BLOCK_A,
                "target": TARGET_A,
                "forceload": (12800, 12800, 12815, 12815),
                "floor": (12802, 100, 12802, 12806, 100, 12806),
                "air": (12802, 101, 12802, 12806, 103, 12806),
                "tokens": {
                    "floor": "LOOM_SETUP_A_FLOOR",
                    "space": "LOOM_SETUP_A_SPACE",
                    "below": "LOOM_SETUP_A_TARGET_BELOW",
                    "target": "LOOM_SETUP_A_TARGET_AIR",
                },
            }),
            ("b", server_dir_b, {
                "spawn_block": SPAWN_BLOCK_B,
                "target": TARGET_B,
                "forceload": (13312, 12800, 13327, 12815),
                "floor": (13314, 100, 12802, 13318, 100, 12806),
                "air": (13314, 101, 12802, 13318, 103, 12806),
                "tokens": {
                    "floor": "LOOM_SETUP_B_FLOOR",
                    "space": "LOOM_SETUP_B_SPACE",
                    "below": "LOOM_SETUP_B_TARGET_BELOW",
                    "target": "LOOM_SETUP_B_TARGET_AIR",
                },
            }),
        )

        # Setup JVMs run with Loom disabled.  They only prepare disposable
        # Overworld spawn platforms and exact target columns, then save and stop.
        for label, directory, spec in setup_specs:
            setup = launch(
                [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
                 "-jar", str(args.paperclip), "--nogui"],
                f"setup-{label}.log", cwd=directory, console=True)
            REGION.wait_message(setup, DONE, SETUP_TIMEOUT, 0, tolerate_failures=True)
            prepare_setup_world(setup, spec)
            STARTUP.stop_server(setup, timeout=SERVER_STOP_TIMEOUT)
            print(f"setup {label.upper()} completed and stopped normally", flush=True)

        # Start the control plane only after both setup JVMs have stopped. Match
        # the known-good online runner, including checkpoint stores and identities.
        coordinator = primary(REGION.LOOPBACK, "authority.log")
        startup = coordinator.startup()
        address = next(
            item for item in startup["listen_addresses"]
            if item.startswith("/ip4/127.0.0.1/udp/"))
        if not re.fullmatch(r"/ip4/127\.0\.0\.1/udp/[1-9]\d*/quic-v1/p2p/[^/]+", address):
            raise RuntimeError("the authority did not advertise a disposable loopback endpoint")
        print(f"authority listening at {address}", flush=True)

        sidecar_a = sidecar(OWNER_A)
        sidecar_b = sidecar(OWNER_B)
        print(f"sidecar A gRPC={sidecar_a}; sidecar B gRPC={sidecar_b}", flush=True)

        # Exercise authenticated acquisition, renewal, and release before spending
        # time on the formal JVMs. The independent world names cannot collide with
        # the gameplay Regions, and every preflight lease is released before continuing.
        transient_startup = re.compile(
            r"DEADLINE_EXCEEDED|UNAVAILABLE|CANCELLED|Connection refused|connect failed|"
            r"timed out|TimeoutException|worker did not acquire its complete tick footprint",
            re.IGNORECASE)
        for owner, grpc_address in ((OWNER_A, sidecar_a), (OWNER_B, sidecar_b)):
            command = maven_prefix() + [
                "-q", "-f", str(args.loom / "java" / "region-client" / "pom.xml"),
                "test-compile", "exec:java",
                f"-Dexec.args={grpc_address} {owner} integration_preflight_{owner} 1",
            ]
            for attempt in range(1, 5):
                log = root / f"preflight-{owner}-attempt-{attempt}.log"
                preflight = GradleProcess(command, log, args.loom)
                children.append(preflight)
                stack.callback(preflight.close)
                code = preflight.wait(120)
                preflight.close()
                text = log.read_text(errors="replace")
                if code == 0:
                    print(f"control-plane preflight passed for {owner} on attempt {attempt}: "
                          "acquire/renew/release", flush=True)
                    break
                if attempt == 4 or transient_startup.search(text) is None:
                    raise RuntimeError(
                        f"control-plane preflight failed for {owner} on attempt {attempt} "
                        f"with exit {code}:\n{tail(text)}")
                time.sleep(1.0)

        # Discover fixed client ports after the sidecars hold their own listeners.
        port_a, port_b = discover_free_tcp_ports(2)
        print(f"Minecraft TCP endpoints: A=127.0.0.1:{port_a} B=127.0.0.1:{port_b}",
              flush=True)

        # Formal acceptance: normal ticking, one owned Region per server, and
        # every probe/auto-save/auto-restore path explicitly disabled.
        write_server_files(server_dir_a, OWNER_A, port_a, sidecar_a, True, REGION_TEXT_A, args.vanilla_jar)
        write_server_files(server_dir_b, OWNER_B, port_b, sidecar_b, True, REGION_TEXT_B, args.vanilla_jar)

        server_a = launch(
            [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
             "-jar", str(args.paperclip), "--nogui"],
            "server-a.log", cwd=server_dir_a, console=True)
        server_b = launch(
            [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
             "-jar", str(args.paperclip), "--nogui"],
            "server-b.log", cwd=server_dir_b, console=True)
        epoch_a = await_gameplay_startup(server_a, REGION_A, OWNER_A)
        epoch_b = await_gameplay_startup(server_b, REGION_B, OWNER_B)

        gradle = gradle_prefix()
        print(f"Gradle command: {' '.join(gradle)}", flush=True)
        client_a = ClientProcess(
            client_command(gradle, port_a, PLAYER_NAME_A, SPAWN_A, TARGET_A),
            REPO_ROOT, root / "client-a.log", PLAYER_NAME_A)
        clients.append(client_a)
        stack.callback(client_a.close)
        client_b = ClientProcess(
            client_command(gradle, port_b, PLAYER_NAME_B, SPAWN_B, TARGET_B),
            REPO_ROOT, root / "client-b.log", PLAYER_NAME_B)
        clients.append(client_b)
        stack.callback(client_b.close)

        # Both real client processes are already running; wait for each real
        # join plus its READY/PLACED contract before starting the five-second hold.
        uuid_a, placed_a = await_client_ready_and_placed(client_a, PLAYER_NAME_A)
        uuid_b, placed_b = await_client_ready_and_placed(client_b, PLAYER_NAME_B)
        if uuid_a == uuid_b:
            raise RuntimeError(f"both real clients reported the same UUID: {uuid_a}")
        REGION.wait_message(
            server_a, re.compile(re.escape(PLAYER_NAME_A) + r" joined the game"),
            CLIENT_PLACED_TIMEOUT, 0, tolerate_failures=True)
        REGION.wait_message(
            server_b, re.compile(re.escape(PLAYER_NAME_B) + r" joined the game"),
            CLIENT_PLACED_TIMEOUT, 0, tolerate_failures=True)
        print(f"both real players joined: {PLAYER_NAME_A}={uuid_a}, "
              f"{PLAYER_NAME_B}={uuid_b}", flush=True)

        hold_online(client_a, client_b, placed_a, placed_b)
        print(f"both players stayed online for at least {HOLD_SECONDS:.0f}s", flush=True)

        client_a.assert_alive("the ordinary save")
        client_b.assert_alive("the ordinary save")
        client_a.assert_no_token(CLIENT_DISCONNECTED, "the ordinary save")
        client_b.assert_no_token(CLIENT_DISCONNECTED, "the ordinary save")
        assert_server_kept_player(server_a, PLAYER_NAME_A, "the ordinary save")
        assert_server_kept_player(server_b, PLAYER_NAME_B, "the ordinary save")
        save_a = ordinary_save(server_a)
        save_b = ordinary_save(server_b)
        print("both servers acknowledged ordinary save-all flush while both players "
              "were online", flush=True)

        online_a = GradleProcess(
            audit_command(gradle, server_dir_a, uuid_a, CHUNK_A, TARGET_A),
            root / "audit-a-online.log", REPO_ROOT)
        children.append(online_a)
        stack.callback(online_a.close)
        online_b = GradleProcess(
            audit_command(gradle, server_dir_b, uuid_b, CHUNK_B, TARGET_B),
            root / "audit-b-online.log", REPO_ROOT)
        children.append(online_b)
        stack.callback(online_b.close)
        play_time_a_online, _ = finish_audit(online_a, "online gameplayDiskAudit A")
        play_time_b_online, _ = finish_audit(online_b, "online gameplayDiskAudit B")

        client_a.assert_alive("the online disk audit")
        client_b.assert_alive("the online disk audit")
        client_a.assert_no_token(CLIENT_DISCONNECTED, "the online disk audit")
        client_b.assert_no_token(CLIENT_DISCONNECTED, "the online disk audit")
        assert_server_kept_player(server_a, PLAYER_NAME_A, "the online disk audit")
        assert_server_kept_player(server_b, PLAYER_NAME_B, "the online disk audit")

        # Disconnect through the real client stdin contract, then wait for both
        # the client record and the server's own left/lost-connection record.
        leave_offset_a = server_a.log.stat().st_size
        leave_offset_b = server_b.log.stat().st_size
        client_a.send_line("disconnect")
        client_b.send_line("disconnect")
        for client in (client_a, client_b):
            client.wait_for_text(CLIENT_DISCONNECTED, CLIENT_DISCONNECT_TIMEOUT)
            code = client.wait_exit(120)
            if code != 0:
                raise RuntimeError(
                    f"{client.name} exited with {code} after the real disconnect; "
                    f"output tail:\n{tail(client.text())}")
            client.close()
        REGION.wait_message(
            server_a,
            re.compile(re.escape(PLAYER_NAME_A)
                       + r" (?:left the game|lost connection|disconnected)"),
            CLIENT_DISCONNECT_TIMEOUT, leave_offset_a, tolerate_failures=True)
        REGION.wait_message(
            server_b,
            re.compile(re.escape(PLAYER_NAME_B)
                       + r" (?:left the game|lost connection|disconnected)"),
            CLIENT_DISCONNECT_TIMEOUT, leave_offset_b, tolerate_failures=True)
        print("both real clients disconnected and both servers observed the departure",
              flush=True)

        STARTUP.stop_server(server_a, timeout=SERVER_STOP_TIMEOUT)
        STARTUP.stop_server(server_b, timeout=SERVER_STOP_TIMEOUT)
        print("both formal servers stopped normally", flush=True)

        # The post-stop audit is the final disk authority after playerdata and
        # Region files have been closed by the normal shutdown.
        stopped_a = GradleProcess(
            audit_command(gradle, server_dir_a, uuid_a, CHUNK_A, TARGET_A),
            root / "audit-a-after-stop.log", REPO_ROOT)
        children.append(stopped_a)
        stack.callback(stopped_a.close)
        stopped_b = GradleProcess(
            audit_command(gradle, server_dir_b, uuid_b, CHUNK_B, TARGET_B),
            root / "audit-b-after-stop.log", REPO_ROOT)
        children.append(stopped_b)
        stack.callback(stopped_b.close)
        play_time_a_stopped, _ = finish_audit(stopped_a, "after-stop gameplayDiskAudit A")
        play_time_b_stopped, _ = finish_audit(stopped_b, "after-stop gameplayDiskAudit B")

        forbidden_paths = (
            server_a.log, server_b.log,
            root / "setup-a.log", root / "setup-b.log",
            client_a.log, client_b.log,
            root / "audit-a-online.log", root / "audit-b-online.log",
            root / "audit-a-after-stop.log", root / "audit-b-after-stop.log",
        )
        scan_forbidden(forbidden_paths)
        print("forbidden gameplay conditions were absent from every formal log", flush=True)

        summary = {
            "players": (
                {
                    "label": "A",
                    "name": PLAYER_NAME_A,
                    "uuid": uuid_a,
                    "region": REGION_TEXT_A,
                    "owner": OWNER_A,
                    "epoch": epoch_a,
                    "port": port_a,
                    "server_dir": str(server_dir_a),
                    "chunk": CHUNK_A,
                    "target": TARGET_A,
                    "play_time_online": play_time_a_online,
                    "play_time_after_stop": play_time_a_stopped,
                    "save": save_a,
                },
                {
                    "label": "B",
                    "name": PLAYER_NAME_B,
                    "uuid": uuid_b,
                    "region": REGION_TEXT_B,
                    "owner": OWNER_B,
                    "epoch": epoch_b,
                    "port": port_b,
                    "server_dir": str(server_dir_b),
                    "chunk": CHUNK_B,
                    "target": TARGET_B,
                    "play_time_online": play_time_b_online,
                    "play_time_after_stop": play_time_b_stopped,
                    "save": save_b,
                },
            ),
        }
    return summary


def print_summary(summary):
    print("PASS: dual-JVM real-player gameplay acceptance", flush=True)
    for player in summary["players"]:
        print(
            f"  {player['label']}: Region={player['region']} owner={player['owner']} "
            f"epoch={player['epoch']} player={player['name']} uuid={player['uuid']}",
            flush=True)
        print(
            f"     minecraft=127.0.0.1:{player['port']} serverDir={player['server_dir']} "
            f"chunk={player['chunk'][0]},{player['chunk'][1]} "
            f"target={player['target'][0]},{player['target'][1]},{player['target'][2]}",
            flush=True)
        print(
            f"     play_time={player['play_time_online']} "
            f"(after normal stop: {player['play_time_after_stop']})",
            flush=True)
    print("  ordinary save: save-all flush was acknowledged by both servers while both "
          "players were online", flush=True)
    print("  exact disk check: gameplayDiskAudit exit=0 online and after normal stop for "
          "both players (play_time, playerdata Pos/Inventory gold, and the exact target "
          "block)", flush=True)
    print("  forbidden conditions: none (AUTHORIZATION_FAILED, STALE_DISCARDED, "
          "REGION_CLOSED, UNFENCED_WRITE, off-main, chunk-system crash, LOOM_TICK_PROBE, "
          "WorldStore probe/auto-save)", flush=True)
    print("  cleanup: all disposable processes (authority, sidecars, servers, clients, "
          "Gradle invocations) and the temporary directory were removed", flush=True)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Set LOOM_GRADLE_CMD and LOOM_MVN_CMD to override build tools "
               "(default: the repository Gradle wrapper and mvn from PATH).")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True),
                        help="Optional local Mojang 26.3 server jar; preseed every paperclip cache")
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True),
                        help="Paperclip jar for the disposable servers")
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True),
                        help="Loom repository containing the Go commands")
    parser.add_argument("java", nargs="?", default="java",
                        help="Java 25 executable for the disposable servers (default: java)")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="loom-real-player-") as directory:
        root = Path(directory)
        children = []
        clients = []
        try:
            summary = run(args, root, children, clients)
            if any(item.process.poll() is None for item in [*children, *clients]):
                raise RuntimeError("a disposable process was not reaped")
        except BaseException:
            print("--- real-player harness failed; diagnostic tails follow ---", flush=True)
            print_diagnostics(children, clients)
            raise
    if root.exists():
        raise RuntimeError("temporary test files were not removed")
    print_summary(summary)


if __name__ == "__main__":
    main()
