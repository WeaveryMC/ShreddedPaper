#!/usr/bin/env python3
"""Online WorldStore owning the spawn Region: fresh startup, graceful shutdown, and matching-local restart."""

import argparse
import importlib.util
import json
import re
import shutil
import subprocess
import tempfile
import time
from collections import deque
from contextlib import ExitStack
from pathlib import Path


def load_online_helpers():
    path = Path(__file__).resolve().with_name("test_worldstore_online.py")
    spec = importlib.util.spec_from_file_location("_loom_worldstore_spawn_helpers", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load helper module from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ONLINE = load_online_helpers()
REGION = "0,0"
REGION_FILE = "r.0.0.mca"
REGION_RESTORED = re.compile(r"LOOM_WORLDSTORE_ONLINE_RESTORED world=minecraft:overworld region=0,0 (.*)")


def run(args, root, children):
    go = shutil.which("go")
    if not go:
        raise RuntimeError("Go is required")
    if args.vanilla_jar is None:
        raise RuntimeError("--vanilla-jar is required")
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

        directory = root / "server"
        directory.mkdir()
        (directory / "eula.txt").write_text("eula=true\n")
        (directory / "server.properties").write_text(
            "server-ip=127.0.0.1\nserver-port=0\nonline-mode=false\nenable-query=false\nenable-rcon=false\n"
            "level-name=world\nlevel-seed=848269240\nview-distance=2\nsimulation-distance=2\nmax-players=1\n")
        (directory / "shreddedpaper.yml").write_text(
            "loom:\n  enabled: true\n  world-store-enabled: true\n  owned-regions:\n    - '0,0'\n"
            f"  node-id: 'node-a'\n  sidecar-address: '{grpc_address}'\n"
            "  lease-duration-millis: 300000\n  rpc-timeout-millis: 30000\n")
        cache = directory / "cache"
        cache.mkdir()
        shutil.copyfile(args.vanilla_jar, cache / "mojang_26.3.jar")
        command = [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4", "-jar", str(args.paperclip),
                   "--nogui"]

        first = launch(command, "minecraft-first.log", cwd=directory, console=True)
        first.wait_line(re.compile(r"Done \("), 300)
        first.wait_line(ONLINE.READY, 60)
        offset = first.log.stat().st_size
        first.command("forceload add 0 0")
        time.sleep(1)
        first.command("setblock 0 100 0 stone")
        time.sleep(0.3)
        first.command("setblock 4 100 4 beehive")
        time.sleep(0.3)
        first.command("save-all flush")
        ONLINE.wait_for_commit(first, 60, offset, region=REGION, chunk="0,0", type="CHUNK_DATA")
        ONLINE.wait_for_commit(first, 60, offset, region=REGION, chunk="0,0", type="POI_DATA")
        first.wait_line(re.compile(r"Saved the game"), 180, offset)
        first.command("forceload remove 0 0")
        first.command("stop")
        if first.process.wait(timeout=240) != 0:
            raise RuntimeError("first spawn-Region server did not stop cleanly")
        local = list((directory / "world").rglob(REGION_FILE))
        if not local:
            raise RuntimeError("fresh spawn-Region startup did not persist the Region file")
        print(f"spawn Region wrote and stopped; local files={[str(p.relative_to(directory)) for p in local]}", flush=True)

        reused = launch(command, "minecraft-reuse.log", cwd=directory, console=True)
        reused.wait_line(re.compile(r"Done \("), 300)
        reused.wait_line(ONLINE.READY, 60)
        restored = reused.wait_line(REGION_RESTORED, 120)
        fields = dict(item.split("=", 1) for item in restored.group(1).split() if "=" in item)
        if int(fields.get("heads", "0")) < 2 or int(fields.get("rewritten", "-1")) != 0:
            raise RuntimeError(f"unexpected spawn Region reuse record: {restored.group(0)}")
        print(f"spawn Region reuse restored {fields}", flush=True)
        reused.command("forceload add 0 0")
        time.sleep(1)
        reused.command("execute in minecraft:overworld if block 0 100 0 stone run say ONLINE_SPAWN_STONE_OK")
        reused.wait_line(re.compile(r"ONLINE_SPAWN_STONE_OK"), 60)
        reused.command("forceload remove 0 0")
        reused.command("stop")
        if reused.process.wait(timeout=240) != 0:
            raise RuntimeError("reuse spawn-Region server did not stop cleanly")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("java", nargs="?", default="java")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True))
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="loom-worldstore-online-spawn-"))
    children = []
    try:
        run(args, root, children)
    except Exception:
        print(f"--- test files retained at {root} ---", flush=True)
        for child in children:
            if child.log.exists():
                with child.log.open(errors="replace") as log:
                    print(f"--- {child.log.name} ---", flush=True)
                    print("".join(deque(log, maxlen=200)), flush=True)
        raise
    if any(child.process.poll() is None for child in children):
        raise RuntimeError("a disposable process was not reaped")
    shutil.rmtree(root)
    print("PASS: online WorldStore started with the loaded spawn Region and reused matching local files")


if __name__ == "__main__":
    main()
