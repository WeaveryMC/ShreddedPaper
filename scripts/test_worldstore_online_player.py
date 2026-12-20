#!/usr/bin/env python3
"""Real client joins an online WorldStore server, places a block, and persists through the journal."""

import argparse
import importlib.util
import json
import os
import re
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


ONLINE = load_module("test_worldstore_online.py", "_loom_worldstore_online_player_helpers")
GAMEPLAY = load_module("test_real_player_gameplay.py", "_loom_gameplay_helpers_player")
REGION = "100,100"


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def run(args, root, children, clients):
    go = shutil.which("go")
    if not go:
        raise RuntimeError("Go is required")
    binaries = {}
    for name in ("loom-coordinator", "loom-sidecar", "loom-transport"):
        path = root / name
        subprocess.run([go, "-C", str(args.loom), "build", "-o", str(path), f"./cmd/{name}"],
                       check=True, timeout=180)
        binaries[name] = str(path)
    keys = {name: root / f"{name}.key" for name in ("coordinator", "node-a")}
    output = subprocess.check_output([binaries["loom-transport"], "id", "--identity", str(keys["node-a"])], timeout=20)
    peer = json.loads(output)["node_id"]
    allow = ["--allow-worker", f"node-a={peer}"]

    with ExitStack() as stack:
        def launch(command, log_name, cwd=None, console=False):
            child = ONLINE.Child(command, root / log_name, cwd=cwd, console=console)
            children.append(child)
            stack.callback(child.close)
            return child

        coordinator = launch([binaries["loom-coordinator"], "serve-region-authority", "--store", str(root / "leases"),
                              "--world-store", str(root / "journal"), "--identity", str(keys["coordinator"]),
                              "--listen", "/ip4/127.0.0.1/udp/0/quic-v1", *allow], "primary.log")
        startup = coordinator.startup()
        address = next(item for item in startup["listen_addresses"] if item.startswith("/ip4/127.0.0.1/udp/"))
        sidecar = launch([binaries["loom-sidecar"], "--identity", str(keys["node-a"]), "--node-id", "node-a",
                          "--authority", address, "--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
                          "--grpc", "127.0.0.1:0"], "sidecar.log")
        grpc_address = sidecar.startup()["grpc_address"]

        port = free_port()
        directory = root / "server"
        directory.mkdir()
        (directory / "eula.txt").write_text("eula=true\n")
        (directory / "server.properties").write_text(
            f"server-ip=127.0.0.1\nserver-port={port}\nonline-mode=false\nwhite-list=false\nenforce-secure-profile=false\n"
            "gamemode=creative\nmax-players=2\nview-distance=2\nsimulation-distance=2\nspawn-protection=0\n"
            "allow-flight=true\nenable-query=false\nenable-rcon=false\nlevel-name=world\nlevel-seed=848269240\n")
        (directory / "shreddedpaper.yml").write_text(
            "loom:\n  enabled: true\n  world-store-enabled: true\n  owned-regions:\n"
            f"    - '{REGION}'\n  node-id: 'node-a'\n  sidecar-address: '{grpc_address}'\n"
            "  lease-duration-millis: 30000\n  rpc-timeout-millis: 5000\n"
            "  world-store-auto-restore-timeout-millis: 60000\n")
        if args.vanilla_jar:
            cache = directory / "cache"
            cache.mkdir()
            shutil.copyfile(args.vanilla_jar, cache / "mojang_26.3.jar")
        server = launch([args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4", "-jar", str(args.paperclip),
                         "--nogui"], "server.log", cwd=directory, console=True)
        server.wait_line(re.compile(r"Done \("), 300)
        server.wait_line(ONLINE.READY, 60)

        spec = {
            "spawn_block": (12804, 101, 12804),
            "target": GAMEPLAY.TARGET_A,
            "forceload": (12800, 12800, 12815, 12815),
            "floor": (12802, 100, 12802, 12806, 100, 12806),
            "air": (12802, 101, 12802, 12806, 103, 12806),
            "tokens": {},
        }
        for command, completion in GAMEPLAY.setup_command_steps(spec):
            GAMEPLAY.send_setup_command(server, command, completion)
        saved = server.log.stat().st_size
        server.command("save-all flush")
        server.wait_line(re.compile(r"Saved the game"), 180, saved)
        print("online server prepared player platform", flush=True)

        gradle = GAMEPLAY.gradle_prefix()
        command = GAMEPLAY.client_command(gradle, port, "LoomOnlinePlayer", GAMEPLAY.SPAWN_A, GAMEPLAY.TARGET_A)
        client = ONLINE.Child(command, root / "client.log", cwd=GAMEPLAY.REPO_ROOT)
        clients.append(client)
        stack.callback(client.close)
        seen_ready = False
        seen_placed = False
        seen_disconnected = False
        for line in client.lines(600, 0):
            for token in ("LOOM_REAL_PLAYER READY", "LOOM_REAL_PLAYER PLACED", "LOOM_REAL_PLAYER DISCONNECTED", "LOOM_REAL_PLAYER ERROR"):
                if token in line:
                    print("client: " + line.strip(), flush=True)
            if "LOOM_REAL_PLAYER READY" in line:
                seen_ready = True
            if "LOOM_REAL_PLAYER PLACED" in line:
                seen_placed = True
            if "LOOM_REAL_PLAYER ERROR" in line:
                raise RuntimeError("real player client reported an error: " + line.strip())
            if "LOOM_REAL_PLAYER DISCONNECTED" in line:
                seen_disconnected = True
                break
        if not (seen_ready and seen_placed and seen_disconnected):
            raise RuntimeError(f"real player client did not complete: ready={seen_ready} placed={seen_placed} disconnected={seen_disconnected}")
        if client.process.wait(timeout=120) != 0:
            raise RuntimeError("real player client failed")
        print("real player client finished", flush=True)

        commit_before = server.log.stat().st_size
        server.command("save-all flush")
        server.wait_line(re.compile(r"Saved the game"), 180, commit_before)
        commit_text = server.log.read_text(errors="replace")[commit_before:]
        if "LOOM_WORLDSTORE_ONLINE_COMMITTED" not in commit_text:
            raise RuntimeError("real player save did not commit through the online WorldStore")
        server.command("execute in minecraft:overworld if block 12806 101 12806 minecraft:gold_block run say ONLINE_PLAYER_GOLD_OK")
        server.wait_line(re.compile(r"ONLINE_PLAYER_GOLD_OK"), 60)
        print("player-placed gold_block verified and committed", flush=True)
        server.command("stop")
        if server.process.wait(timeout=180) != 0:
            raise RuntimeError("online player server did not stop cleanly")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("java", nargs="?", default="java")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True))
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="loom-worldstore-online-player-"))
    children = []
    clients = []
    try:
        run(args, root, children, clients)
    except Exception:
        print(f"--- test files retained at {root} ---", flush=True)
        for child in children + clients:
            if child.log.exists():
                with child.log.open(errors="replace") as log:
                    print(f"--- {child.log.name} ---", flush=True)
                    print("".join(deque(log, maxlen=200)), flush=True)
        raise
    if any(child.process.poll() is None for child in children + clients):
        raise RuntimeError("a disposable process was not reaped")
    shutil.rmtree(root)
    print("PASS: real player placed a block on an online WorldStore server and the journal committed it")


if __name__ == "__main__":
    main()
