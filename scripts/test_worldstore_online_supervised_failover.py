#!/usr/bin/env python3
"""Unattended placement failover: loom-failover detects node-a death, moves placement and starts node-b."""

import argparse
import importlib.util
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import tempfile
import time
from collections import deque
from contextlib import ExitStack
from pathlib import Path


def load_online_helpers():
    path = Path(__file__).resolve().with_name("test_worldstore_online.py")
    spec = importlib.util.spec_from_file_location("_loom_supervised_online_helpers", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load online helper module from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ONLINE = load_online_helpers()
LEASE_SECONDS = 30
REGION = ONLINE.REGION
REGION_RESTORED = ONLINE.REGION_RESTORED
WORLDS = ("minecraft:overworld", "minecraft:the_nether", "minecraft:the_end")


def wait_file_line(path, pattern, seconds):
    deadline = time.monotonic() + seconds
    last = ""
    while time.monotonic() < deadline:
        if path.exists():
            last = path.read_text(errors="replace")
            if pattern.search(last):
                return last
        time.sleep(0.5)
    raise RuntimeError(f"timed out waiting for {pattern.pattern} in {path}; tail:\n{last[-3000:]}")


def send_fifo(directory, command):
    with (directory / "console.in").open("w") as fifo:
        fifo.write(command + "\n")


def pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def stop_pid(pid, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not pid_alive(pid):
            return
        time.sleep(0.2)
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass


def run(args, root, children, managed):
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
    metadata = root / "coordinator-metadata.json"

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
                              "--world-store", str(root / "journal"), "--coordinator-metadata", str(metadata),
                              "--identity", str(keys["coordinator"]),
                              "--listen", "/ip4/127.0.0.1/udp/0/quic-v1", *allow], "primary.log")
        startup = coordinator.startup()
        address = next(item for item in startup["listen_addresses"] if item.startswith("/ip4/127.0.0.1/udp/"))

        def sidecar(worker):
            process = launch([binaries["loom-sidecar"], "--identity", str(keys[worker]), "--node-id", worker,
                              "--authority", address, "--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
                              "--grpc", "127.0.0.1:0"], f"{worker}-sidecar.log")
            return process.startup()["grpc_address"]

        sidecar_a = sidecar("node-a")
        sidecar_b = sidecar("node-b")

        def make_server(worker, grpc_address, log_name, directory_name=None):
            directory = root / (directory_name or worker)
            directory.mkdir(exist_ok=True)
            (directory / "eula.txt").write_text("eula=true\n")
            (directory / "server.properties").write_text(
                "server-ip=127.0.0.1\nserver-port=0\nonline-mode=false\nenable-query=false\nenable-rcon=false\n"
                "level-name=world\nlevel-seed=848269240\nview-distance=2\nsimulation-distance=2\nmax-players=1\n")
            (directory / "shreddedpaper.yml").write_text(
                f"loom:\n  enabled: true\n  world-store-enabled: true\n  owned-regions:\n    - '{REGION}'\n"
                f"  node-id: '{worker}'\n  sidecar-address: '{grpc_address}'\n"
                f"  lease-duration-millis: {LEASE_SECONDS * 1000}\n  rpc-timeout-millis: 5000\n"
                "  world-store-auto-restore-timeout-millis: 60000\n")
            if args.vanilla_jar:
                cache = directory / "cache"
                cache.mkdir(exist_ok=True)
                shutil.copyfile(args.vanilla_jar, cache / "mojang_26.3.jar")
            (directory / "server.properties").write_text((directory / "server.properties").read_text() +
                f"spawn-protection=0\nallow-flight=true\n")
            command = [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4", "-jar", str(args.paperclip),
                       "--nogui"]
            return directory, command

        a_dir, a_command = make_server("node-a", sidecar_a, "node-a-first.log")
        b_dir, b_command = make_server("node-b", sidecar_b, "node-b-restore.log", "node-b")
        a = launch(a_command, "node-a-first.log", cwd=a_dir, console=True)
        a.wait_line(re.compile(r"Done \("), 300)
        a.wait_line(ONLINE.READY, 60)
        before = a.log.stat().st_size
        a.command("forceload add 12800 12800")
        time.sleep(2)
        a.command("setblock 12800 100 12800 stone")
        time.sleep(0.5)
        a.command("save-all flush")
        committed = ONLINE.wait_for_commit(a, 60, before, region=REGION, chunk="800,800", type="CHUNK_DATA")
        print(f"node-a committed {committed}", flush=True)

        # Build node-b's start script for the supervisor. It runs the server in the background
        # with a persistent FIFO console and writes the real Java PID.
        start_script = root / "start-node-b.sh"
        java_command = " ".join(shlex.quote(part) for part in b_command)
        start_script.write_text(
            "#!/bin/bash\nset -e\n"
            f"cd {shlex.quote(str(b_dir))}\n"
            "rm -f console.in server.log server.pid console-holder.pid\n"
            "mkfifo console.in\n"
            "nohup setsid bash -c 'echo $$ > console-holder.pid; exec sleep 7200' > console.in 2>/dev/null < /dev/null &\n"
            "sleep 0.2\n"
            "nohup setsid bash -c 'echo $$ > server.pid; exec \"$0\" \"$@\"' "
            f"{java_command} < console.in > server.log 2>&1 &\n")
        start_script.chmod(0o700)

        supervisor_config = root / "failover.json"
        supervisor_config.write_text(json.dumps({
            "metadata_path": str(metadata),
            "coordinator_node_id": "coordinator",
            "check_interval_millis": 500,
            "failure_threshold": 1,
            "ready_timeout_millis": 120000,
            "command_timeout_millis": 10000,
            "units": [{
                "name": "main-region",
                "worlds": list(WORLDS),
                "x": 100,
                "z": 100,
                "nodes": [
                    {"id": "node-a", "check": ["sh", "-c", f"kill -0 {a.process.pid}"]},
                    {"id": "node-b",
                     "check": ["sh", "-c", f"grep -q 'LOOM_WORLDSTORE_ONLINE_READY' {shlex.quote(str(b_dir / 'server.log'))}"],
                     "start": ["bash", str(start_script)]},
                ],
            }],
        }, indent=2))
        supervisor = launch([binaries["loom-failover"], "--config", str(supervisor_config)],
                            "failover-supervisor.log")
        mandatory = a
        a.process.kill()
        a.process.wait(timeout=30)
        print("killed node-a; supervisor should detect and start node-b", flush=True)

        wait_file_line(root / "failover-supervisor.log", re.compile(r"failed over from node-a to node-b"), 180)
        print("supervisor reported failover", flush=True)
        server_b_log = b_dir / "server.log"
        wait_file_line(server_b_log, re.compile(r"LOOM_WORLDSTORE_ONLINE_FORCE_HANDOFF"), 90)
        wait_file_line(server_b_log, re.compile(r"LOOM_WORLDSTORE_ONLINE_READY"), 60)
        wait_file_line(server_b_log, REGION_RESTORED, 60)
        print("node-b force-restored via supervisor", flush=True)
        send_fifo(b_dir, "forceload add 12800 12800")
        time.sleep(1)
        send_fifo(b_dir, "execute in minecraft:overworld if block 12800 100 12800 stone run say SUPERVISED_STONE_OK")
        wait_file_line(server_b_log, re.compile(r"SUPERVISED_STONE_OK"), 60)
        print("supervised failover stone verification passed", flush=True)
        status = cli("status")
        metadata_doc = json.loads(status.stdout)
        owners = {p["owner_node_id"] for p in metadata_doc["placements"]}
        if owners != {"node-b"}:
            raise RuntimeError(f"placement was not moved exclusively to node-b: {owners}")

        supervisor.process.terminate()
        supervisor.process.wait(timeout=20)
        send_fifo(b_dir, "stop")
        pid_file = b_dir / "server.pid"
        if pid_file.exists():
            stop_pid(int(pid_file.read_text().strip()), timeout=60)
        holder_file = b_dir / "console-holder.pid"
        if holder_file.exists():
            stop_pid(int(holder_file.read_text().strip()), timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("java", nargs="?", default="java")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True))
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="loom-worldstore-online-supervised-"))
    children = []
    managed = []
    try:
        run(args, root, children, managed)
    except Exception:
        print(f"--- test files retained at {root} ---", flush=True)
        for child in children:
            if child.log.exists():
                with child.log.open(errors="replace") as log:
                    print(f"--- {child.log.name} ---", flush=True)
                    print("".join(deque(log, maxlen=200)), flush=True)
        for name in ("server-b.log", "failover-supervisor.log"):
            path = root / ("node-b/" + name if name == "server-b.log" else name)
            if path.exists():
                print(f"--- {path} ---", flush=True)
                print("".join(deque(path.open(errors="replace"), maxlen=200)), flush=True)
        raise
    finally:
        for directory in (root / "node-b", root / "node-a"):
            for filename in ("server.pid", "console-holder.pid"):
                path = directory / filename
                if path.exists():
                    try:
                        stop_pid(int(path.read_text().strip()), timeout=5)
                    except Exception:
                        pass
    if any(child.process.poll() is None for child in children):
        raise RuntimeError("a disposable process was not reaped")
    shutil.rmtree(root)
    print("PASS: supervisor detected node-a failure, moved placement, and node-b force-restored the Region")


if __name__ == "__main__":
    main()
