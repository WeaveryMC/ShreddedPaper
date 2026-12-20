#!/usr/bin/env python3
"""Placement-enforced two-node failover using ForceHandoff instead of waiting for lease expiry."""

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
    spec = importlib.util.spec_from_file_location("_loom_worldstore_online_placement_helpers", path)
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


def run(args, root, children):
    go = shutil.which("go")
    if not go:
        raise RuntimeError("Go is required")
    binaries = {}
    for name in ("loom-coordinator", "loom-sidecar", "loom-transport"):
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
        subprocess.run([binaries["loom-coordinator"], *arguments, "--node-id", "coordinator",
                        "--store", str(metadata)], check=True, stdout=subprocess.DEVNULL, timeout=30)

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

        def make_server(worker, grpc_address, log_name, directory_name=None, restore_timeout_ms=60000):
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
                f"  world-store-auto-restore-timeout-millis: {restore_timeout_ms}\n")
            if args.vanilla_jar:
                cache = directory / "cache"
                cache.mkdir(exist_ok=True)
                shutil.copyfile(args.vanilla_jar, cache / "mojang_26.3.jar")
            command = [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4", "-jar", str(args.paperclip),
                       "--nogui"]
            return launch(command, log_name, cwd=directory, console=True)

        a = make_server("node-a", sidecar_a, "node-a-first.log")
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
        a.process.kill()
        a.process.wait(timeout=30)

        for world in WORLDS:
            cli("move-footprint", "--world", world, "--x", "100", "--z", "100",
                "--owner", "node-b", "--state", "active")
        print("placement footprint moved to node-b", flush=True)

        started = time.monotonic()
        b = make_server("node-b", sidecar_b, "node-b-restore.log")
        b.wait_line(re.compile(r"Done \("), 300)
        b.wait_line(ONLINE.READY, 60)
        elapsed = time.monotonic() - started
        text = b.log.read_text(errors="replace")
        if "LOOM_WORLDSTORE_ONLINE_FORCE_HANDOFF" not in text:
            raise RuntimeError("node-b did not use placement-authorized ForceHandoff")
        restored = b.wait_line(REGION_RESTORED, 120)
        fields = dict(item.split("=", 1) for item in restored.group(1).split() if "=" in item)
        if int(fields.get("heads", "0")) < 1 or int(fields.get("rewritten", "0")) <= 0:
            raise RuntimeError(f"unexpected node-b restore record: {restored.group(0)}")
        print(f"node-b force-restored {fields} in {elapsed:.1f}s", flush=True)
        b.command("forceload add 12800 12800")
        time.sleep(1)
        b.command("execute in minecraft:overworld if block 12800 100 12800 stone run say ONLINE_PLACEMENT_STONE_OK")
        b.wait_line(re.compile(r"ONLINE_PLACEMENT_STONE_OK"), 60)

        stale = make_server("node-a", sidecar_a, "node-a-stale.log", "node-a-stale", restore_timeout_ms=10000)
        stale.process.wait(timeout=60)
        stale_text = stale.log.read_text(errors="replace")
        if "LOOM_WORLDSTORE_ONLINE_READY" in stale_text:
            raise RuntimeError("stale node-a started while node-b owned the placement")
        if "LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED" not in stale_text:
            raise RuntimeError("stale node-a did not fail closed")
        print("stale node-a was refused as expected", flush=True)

        b.command("stop")
        if b.process.wait(timeout=120) != 0:
            raise RuntimeError("node-b did not stop cleanly")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("java", nargs="?", default="java")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True))
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="loom-worldstore-online-placement-failover-"))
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
    print("PASS: placement-authorized ForceHandoff restored the Region immediately; stale node-a refused")


if __name__ == "__main__":
    main()
