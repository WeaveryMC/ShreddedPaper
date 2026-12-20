#!/usr/bin/env python3
"""Real client plays, disconnects, node-a fails, node-b restores world+player data, client reconnects."""

import argparse
import hashlib
import importlib.util
import json
import os
import re
import shlex
import shutil
import socket
import subprocess
import tempfile
import time
from collections import deque
from contextlib import ExitStack
from pathlib import Path


def load_module(filename, name):
    path = Path(__file__).resolve().with_name(filename)
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load helper module from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ONLINE = load_module("test_worldstore_online.py", "_loom_player_failover_online")
GAMEPLAY = load_module("test_real_player_gameplay.py", "_loom_player_failover_gameplay")
REGION = "100,100"
WORLDS = ("minecraft:overworld", "minecraft:the_nether", "minecraft:the_end")


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_until(predicate, seconds, description):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.5)
    raise RuntimeError(f"timed out waiting for {description}")


def run(args, root, children, clients, extra_processes):
    go = shutil.which("go")
    if not go:
        raise RuntimeError("Go is required")
    binaries = {}
    for name in ("loom-coordinator", "loom-sidecar", "loom-transport", "loom-failover"):
        path = root / name
        subprocess.run([go, "-C", str(args.loom), "build", "-o", str(path), f"./cmd/{name}"],
                       check=True, timeout=180)
        binaries[name] = str(path)
    workers = ("node-a", "node-b")
    keys = {worker: root / f"{worker}.key" for worker in workers}
    keys["coordinator"] = root / "coordinator.key"
    allow = []
    for worker in workers:
        output = subprocess.check_output([binaries["loom-transport"], "id", "--identity", str(keys[worker])], timeout=20)
        allow.extend(("--allow-worker", f"{worker}={json.loads(output)['node_id']}"))
    metadata = root / "metadata.json"

    def cli(*arguments):
        return subprocess.run([binaries["loom-coordinator"], *arguments, "--node-id", "coordinator",
                               "--store", str(metadata)], check=True, stdout=subprocess.PIPE, timeout=30)

    cli("init")
    for world in WORLDS:
        for dx in (-1, 0, 1):
            for dz in (-1, 0, 1):
                cli("set-placement", "--world", world, "--x", str(100 + dx), "--z", str(100 + dz),
                    "--owner", "node-a", "--generation", "1", "--state", "active")

    with ExitStack() as stack:
        def launch(command, log_name, cwd=None, console=False):
            child = ONLINE.Child(command, root / log_name, cwd=cwd, console=console)
            children.append(child)
            stack.callback(child.close)
            return child

        coordinator = launch([binaries["loom-coordinator"], "serve-region-authority", "--store", str(root / "leases"),
                              "--world-store", str(root / "journal"), "--player-session-store", str(root / "player-sessions"),
                              "--coordinator-metadata", str(metadata), "--identity", str(keys["coordinator"]),
                              "--listen", "/ip4/127.0.0.1/udp/0/quic-v1", *allow], "primary.log")
        startup = coordinator.startup()
        address = next(item for item in startup["listen_addresses"] if item.startswith("/ip4/127.0.0.1/udp/"))

        def sidecar(worker):
            process = launch([binaries["loom-sidecar"], "--identity", str(keys[worker]), "--node-id", worker,
                              "--authority", address, "--player-sessions",
                              "--listen", "/ip4/127.0.0.1/udp/0/quic-v1", "--grpc", "127.0.0.1:0"],
                             f"{worker}-sidecar.log")
            return process.startup()["grpc_address"]

        sidecar_a = sidecar("node-a")
        sidecar_b = sidecar("node-b")
        port_a = free_port()
        port_b = free_port()

        def server_dir(worker, grpc_address, port, directory_name):
            directory = root / directory_name
            directory.mkdir(exist_ok=True)
            (directory / "eula.txt").write_text("eula=true\n")
            (directory / "server.properties").write_text(
                f"server-ip=127.0.0.1\nserver-port={port}\nonline-mode=false\nwhite-list=false\nenforce-secure-profile=false\n"
                "gamemode=creative\nmax-players=4\nview-distance=2\nsimulation-distance=2\nspawn-protection=0\n"
                "allow-flight=true\nenable-query=false\nenable-rcon=false\nlevel-name=world\nlevel-seed=848269240\n"
                "level-type=flat\n")
            (directory / "shreddedpaper.yml").write_text(
                "loom:\n  enabled: true\n  world-store-enabled: true\n"
                f"  owned-regions:\n    - '{REGION}'\n  node-id: '{worker}'\n"
                f"  sidecar-address: '{grpc_address}'\n  lease-duration-millis: 300000\n"
                "  rpc-timeout-millis: 5000\n  world-store-auto-restore-timeout-millis: 60000\n"
                "  player-data-replication-enabled: true\noptimizations:\n  write-player-saves-async: false\n")
            if args.vanilla_jar:
                cache = directory / "cache"
                cache.mkdir(exist_ok=True)
                shutil.copyfile(args.vanilla_jar, cache / "mojang_26.3.jar")
            return directory, [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
                               "-jar", str(args.paperclip), "--nogui"]

        a_dir, a_command = server_dir("node-a", sidecar_a, port_a, "node-a")
        b_dir, b_command = server_dir("node-b", sidecar_b, port_b, "node-b")
        a = launch(a_command, "node-a.log", cwd=a_dir, console=True)
        a.wait_line(re.compile(r"Done \("), 300)
        a.wait_line(ONLINE.READY, 60)

        for command in (
            "execute in minecraft:overworld run gamerule respawn_radius 0",
            "execute in minecraft:overworld run forceload add 12800 12800 12815 12815",
            "execute in minecraft:overworld run setworldspawn 12804 101 12804",
            "execute in minecraft:overworld run fill 12802 100 12802 12806 100 12806 minecraft:stone",
            "execute in minecraft:overworld run fill 12802 101 12802 12806 103 12806 minecraft:air",
        ):
            a.command(command)
            time.sleep(0.8)
        before = a.log.stat().st_size
        a.command("save-all flush")
        a.wait_line(re.compile(r"Saved the game"), 120, before)
        print("node-a platform ready", flush=True)

        gradle = GAMEPLAY.gradle_prefix()
        def run_client(name, port, spawn, target, log_name):
            client = ONLINE.Child(GAMEPLAY.client_command(gradle, port, name, spawn, target),
                                  root / log_name, cwd=GAMEPLAY.REPO_ROOT)
            clients.append(client)
            stack.callback(client.close)
            seen = {"ready": False, "placed": False, "disconnected": False}
            for line in client.lines(600, 0):
                for token in ("LOOM_REAL_PLAYER READY", "LOOM_REAL_PLAYER PLACED", "LOOM_REAL_PLAYER DISCONNECTED"):
                    if token in line:
                        print("client: " + line.strip(), flush=True)
                if "LOOM_REAL_PLAYER READY" in line:
                    seen["ready"] = True
                if "LOOM_REAL_PLAYER PLACED" in line:
                    seen["placed"] = True
                if "LOOM_REAL_PLAYER ERROR" in line:
                    raise RuntimeError("real client reported error: " + line.strip())
                if "LOOM_REAL_PLAYER DISCONNECTED" in line:
                    seen["disconnected"] = True
                    break
            if not all(seen.values()):
                raise RuntimeError(f"client {name} incomplete: {seen}")
            if client.process.wait(timeout=120) != 0:
                raise RuntimeError(f"client {name} failed")
            return client

        publish_before = a.log.stat().st_size
        client_a = run_client("LoomOnlinePlayer", port_a, GAMEPLAY.SPAWN_A, GAMEPLAY.TARGET_A, "client-a.log")
        save_before = a.log.stat().st_size
        a.command("save-all flush")
        wait_until(lambda: "Saved the game" in a.log.read_text(errors="replace")[save_before:],
                   60, "node-a save-all flush")
        wait_until(lambda: "COMMITTED world=minecraft:overworld region=100,100 chunk=800,800" in
                   a.log.read_text(errors="replace")[save_before:], 60, "node-a block chunk commit")
        wait_until(lambda: "LOOM_PLAYER_DATA_PUBLISHED" in a.log.read_text(errors="replace")[publish_before:],
                   60, "node-a player data publication")
        print("node-a published player data", flush=True)

        start_b = root / "start-node-b.sh"
        java_command = " ".join(shlex.quote(part) for part in b_command)
        start_b.write_text(
            "#!/bin/bash\nset -e\n"
            f"cd {shlex.quote(str(b_dir))}\n"
            "rm -f console.in server.log server.pid console-holder.pid\n"
            "mkfifo console.in\n"
            "nohup setsid bash -c 'echo $$ > console-holder.pid; exec sleep 7200' > console.in 2>/dev/null < /dev/null &\n"
            "sleep 0.2\n"
            "nohup setsid bash -c 'echo $$ > server.pid; exec \"$0\" \"$@\"' "
            f"{java_command} < console.in > server.log 2>&1 &\n")
        start_b.chmod(0o700)
        supervisor_config = root / "failover.json"
        supervisor_config.write_text(json.dumps({
            "metadata_path": str(metadata),
            "coordinator_node_id": "coordinator",
            "check_interval_millis": 500,
            "failure_threshold": 1,
            "ready_timeout_millis": 120000,
            "command_timeout_millis": 10000,
            "units": [{
                "name": "main-region", "worlds": list(WORLDS), "x": 100, "z": 100,
                "nodes": [
                    {"id": "node-a", "check": ["sh", "-c", f"kill -0 {a.process.pid}"]},
                    {"id": "node-b",
                     "check": ["sh", "-c", f"grep -q 'LOOM_WORLDSTORE_ONLINE_READY' {shlex.quote(str(b_dir / 'server.log'))}"],
                     "start": ["bash", str(start_b)]},
                ],
            }],
        }, indent=2))
        supervisor = launch([binaries["loom-failover"], "--config", str(supervisor_config)], "failover.log")
        time.sleep(1)
        a.process.kill()
        a.process.wait(timeout=30)
        supervisor.wait_line(re.compile(r"failed over from node-a to node-b"), 180)
        wait_until(lambda: (b_dir / "server.log").exists() and "LOOM_WORLDSTORE_ONLINE_READY" in (b_dir / "server.log").read_text(errors="replace"), 120, "node-b READY")
        print("node-b took over", flush=True)

        target_b = (12805, 101, 12806)
        client_b = run_client("LoomOnlinePlayer", port_b, (12805.5, 101.0, 12805.5), target_b, "client-b.log")
        wait_until(lambda: "LOOM_PLAYER_DATA_PUBLISHED" in (b_dir / "server.log").read_text(errors="replace"), 30, "node-b player-data publish")
        b_log = (b_dir / "server.log").read_text(errors="replace")
        if "LOOM_PLAYER_DATA_RESTORED" not in b_log:
            raise RuntimeError("node-b did not restore replicated player data")
        if "LOOM_PLAYER_DATA_PUBLISHED" not in b_log:
            raise RuntimeError("node-b did not publish the reconnected player snapshot")
        player_data_dir = b_dir / "world/players/data"
        markers = list((player_data_dir / ".loom-player-replication").glob("*.properties"))
        backups = list((player_data_dir / ".loom-player-backups").glob("*"))
        if not markers or not backups:
            raise RuntimeError(f"player-data safety state missing: markers={markers} backups={backups}")
        if not any("version=2" in marker.read_text(errors="replace") for marker in markers):
            raise RuntimeError("player-data marker was not advanced to version 2")
        print("node-b restore marker and local backup present", flush=True)
        print("node-b restored player data and published a new snapshot", flush=True)

        b_fifo = b_dir / "console.in"
        def send_b(command):
            with b_fifo.open("w") as fifo:
                fifo.write(command + "\n")
        for tx, tz in ((12806, 12806), (12805, 12806)):
            send_b(f"execute in minecraft:overworld if block {tx} 101 {tz} minecraft:gold_block run say ONLINE_PLAYER_FAILOVER_BLOCK_{tx}_{tz}")
        wait_until(lambda: "ONLINE_PLAYER_FAILOVER_BLOCK_12806_12806" in (b_dir / "server.log").read_text(errors="replace") and
                            "ONLINE_PLAYER_FAILOVER_BLOCK_12805_12806" in (b_dir / "server.log").read_text(errors="replace"),
                   60, "both placed blocks on node-b")
        print("both player-placed blocks survived on node-b", flush=True)

        supervisor.process.terminate()
        supervisor.process.wait(timeout=20)
        send_b("stop")
        pid_file = b_dir / "server.pid"
        if pid_file.exists():
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline and (b_dir / "console.in").exists():
                try:
                    os.kill(int(pid_file.read_text().strip()), 0)
                except OSError:
                    break
                time.sleep(0.5)
        holder = b_dir / "console-holder.pid"
        if holder.exists():
            try:
                os.kill(int(holder.read_text().strip()), 9)
            except OSError:
                pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("java", nargs="?", default="java")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("--evidence-dir", type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="loom-worldstore-player-failover-"))
    children, clients, extra = [], [], []
    try:
        run(args, root, children, clients, extra)
    except Exception:
        if args.evidence_dir:
            archive_evidence(root, args.evidence_dir, args, "failed")
        print(f"--- test files retained at {root} ---", flush=True)
        for child in children + clients:
            if child.log.exists():
                with child.log.open(errors="replace") as log:
                    print(f"--- {child.log.name} ---", flush=True)
                    print("".join(deque(log, maxlen=200)), flush=True)
        for path in root.rglob("server.log"):
            print(f"--- {path} ---", flush=True)
            print("".join(deque(path.open(errors="replace"), maxlen=200)), flush=True)
        raise
    if any(child.process.poll() is None for child in children + clients):
        raise RuntimeError("a disposable process was not reaped")
    if args.evidence_dir:
        archive_evidence(root, args.evidence_dir, args, "passed")
    shutil.rmtree(root)
    print("PASS: real player data persisted across automatic failover and client reconnect")


def archive_evidence(root, evidence_dir, args, status):
    """Archive raw logs and run metadata on both PASS and FAIL before temp cleanup."""
    evidence_dir.mkdir(parents=True, exist_ok=True)
    logs = 0
    for source in sorted(root.rglob("*.log")):
        relative = source.relative_to(root)
        target = evidence_dir / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
        logs += 1
    metadata = {
        "status": status,
        "captured_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "paperclip": str(args.paperclip),
        "paperclip_sha256": hashlib.sha256(args.paperclip.read_bytes()).hexdigest(),
        "loom": str(args.loom),
        "java": args.java,
        "vanilla_jar": str(args.vanilla_jar) if args.vanilla_jar else None,
        "root": str(root),
        "log_files": logs,
    }
    (evidence_dir / "run.json").write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
