#!/usr/bin/env python3
"""Exercise ordinary online WorldStore write-through and startup materialization."""

import argparse
import json
import re
import shutil
import subprocess
import tempfile
import time
from collections import deque
from contextlib import ExitStack
from pathlib import Path

LEASE_SECONDS = 30
REGION = "100,100"
REGION_FILE = "r.25.25.mca"
COMMITTED = re.compile(r"LOOM_WORLDSTORE_ONLINE_COMMITTED\s+(.*)")
RESTORED = re.compile(r"LOOM_WORLDSTORE_ONLINE_RESTORED\s+(.*)")
REGION_RESTORED = re.compile(r"LOOM_WORLDSTORE_ONLINE_RESTORED world=minecraft:overworld region=" + re.escape(REGION) + r" (.*)")
READY = re.compile(r"LOOM_WORLDSTORE_ONLINE_READY\s+(.*)")


class Child:
    def __init__(self, args, log, cwd=None, console=False):
        self.log = log
        with log.open("wb") as output:
            self.process = subprocess.Popen(args, cwd=cwd, stdout=output, stderr=subprocess.STDOUT,
                                            stdin=subprocess.PIPE if console else subprocess.DEVNULL)

    def command(self, line):
        self.process.stdin.write((line + "\n").encode())
        self.process.stdin.flush()

    def lines(self, seconds, offset=0):
        deadline = time.monotonic() + seconds
        with self.log.open("rb") as source:
            source.seek(offset)
            while time.monotonic() < deadline:
                start = source.tell()
                line = source.readline()
                if line.endswith(b"\n"):
                    yield line.decode(errors="replace")
                    continue
                if self.process.poll() is not None:
                    raise RuntimeError(f"{self.log.name} exited with {self.process.returncode}")
                source.seek(start)
                time.sleep(0.1)

    def wait_line(self, pattern, seconds, offset=0):
        for text in self.lines(seconds, offset):
            match = pattern.search(text)
            if match:
                return match
        raise RuntimeError(f"timed out waiting for {pattern.pattern} in {self.log.name}")

    def startup(self):
        record = ""
        for line in self.lines(60):
            if not record and not line.startswith("{"):
                continue
            record += line
            if len(record) > 64 << 10:
                raise RuntimeError(f"oversized startup record in {self.log.name}")
            try:
                return json.loads(record)
            except json.JSONDecodeError:
                continue
        raise RuntimeError(f"timed out waiting for startup JSON in {self.log.name}")

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=10)
        if self.process.stdin is not None:
            try:
                self.process.stdin.close()
            except OSError:
                pass


def wait_for_commit_types(child, types, seconds, offset):
    missing = set(types)
    deadline = time.monotonic() + seconds
    while missing and time.monotonic() < deadline:
        for line in child.lines(max(0.1, deadline - time.monotonic()), offset):
            match = COMMITTED.search(line)
            if not match:
                continue
            fields = dict(item.split("=", 1) for item in match.group(1).split() if "=" in item)
            if fields.get("region") == REGION and fields.get("type") in missing:
                missing.remove(fields["type"])
                print(f"committed {fields}", flush=True)
                if not missing:
                    break
        offset = child.log.stat().st_size
    if missing:
        raise RuntimeError(f"missing online WorldStore commits: {sorted(missing)}")



def wait_for_commit(child, seconds, offset, **criteria):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        for line in child.lines(max(0.1, deadline - time.monotonic()), offset):
            match = COMMITTED.search(line)
            if not match:
                continue
            fields = dict(item.split("=", 1) for item in match.group(1).split() if "=" in item)
            if all(fields.get(key) == value for key, value in criteria.items()):
                return fields
        offset = child.log.stat().st_size
    raise RuntimeError(f"timed out waiting for commit {criteria} in {child.log.name}")


def run(args, root, children):
    go = shutil.which("go")
    if not go:
        raise RuntimeError("Go is required to build the test sidecars and primary")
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
            child = Child(command, root / log_name, cwd=cwd, console=console)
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
                          "--grpc", "127.0.0.1:0"], "node-a-sidecar.log")
        grpc_address = sidecar.startup()["grpc_address"]

        directory = root / "node-a"
        directory.mkdir()
        (directory / "eula.txt").write_text("eula=true\n")
        (directory / "server.properties").write_text(
            "server-ip=127.0.0.1\nserver-port=0\nonline-mode=false\nenable-query=false\nenable-rcon=false\n"
            "level-name=world\nlevel-seed=848269240\nview-distance=2\nsimulation-distance=2\nmax-players=1\n")
        (directory / "shreddedpaper.yml").write_text(
            "loom:\n  enabled: true\n  world-store-enabled: true\n  owned-regions:\n    - '100,100'\n"
            f"  node-id: 'node-a'\n  sidecar-address: '{grpc_address}'\n"
            f"  lease-duration-millis: {LEASE_SECONDS * 1000}\n  rpc-timeout-millis: 5000\n")
        if args.vanilla_jar:
            cache = directory / "cache"
            cache.mkdir()
            shutil.copyfile(args.vanilla_jar, cache / "mojang_26.3.jar")
        command = [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4", "-jar", str(args.paperclip),
                   "--nogui"]
        server = launch(command, "minecraft-first.log", cwd=directory, console=True)
        server.wait_line(re.compile(r"Done \("), 300)
        ready = server.wait_line(READY, 60)
        ready_fields = dict(item.split("=", 1) for item in ready.group(1).split() if "=" in item)
        if int(ready_fields.get("targets", "0")) != 27:
            raise RuntimeError(f"expected 3 dimensions x 9 footprint targets, got: {ready.group(0)}")
        print(f"READY {ready.group(1)}", flush=True)

        before = server.log.stat().st_size
        server.command("forceload add 12800 12800")
        time.sleep(2)
        server.command("setblock 12800 100 12800 stone")
        time.sleep(0.5)
        server.command("setblock 12804 100 12804 beehive")
        time.sleep(0.5)
        server.command("save-all flush")
        wait_for_commit_types(server, ("CHUNK_DATA", "POI_DATA"), 60, before)

        server.command("forceload remove 12800 12800")
        server.command("stop")
        if server.process.wait(timeout=60) != 0:
            raise RuntimeError("first Minecraft server did not stop cleanly")
        first_log = server.log.read_text(errors="replace")
        if not re.search(r"LOOM_WORLDSTORE_ONLINE_COMMITTED .*\btype=ENTITY_DATA\b", first_log):
            raise RuntimeError("first graceful shutdown did not commit any ENTITY_DATA payload")
        print("first shutdown committed ENTITY_DATA", flush=True)

        local = list((directory / "world").rglob(REGION_FILE))
        if not local:
            raise RuntimeError("first run did not create a local Region file")
        print(f"found {len(local)} local Region file(s)", flush=True)

        # Restart with the local files still present: the journal comparison must reuse them.
        reused = launch(command, "minecraft-reuse.log", cwd=directory, console=True)
        reused.wait_line(re.compile(r"Done \("), 300)
        reused.wait_line(READY, 60)
        restored = reused.wait_line(REGION_RESTORED, 120)
        fields = dict(item.split("=", 1) for item in restored.group(1).split() if "=" in item)
        if int(fields.get("rewritten", "-1")) != 0 or int(fields.get("heads", "0")) < 2:
            raise RuntimeError(f"unexpected local-reuse record: {restored.group(0)}")
        print(f"reused {fields}", flush=True)
        reused.command("forceload add 12800 12800")
        time.sleep(1)
        reused.command("execute in minecraft:overworld if block 12800 100 12800 stone run say ONLINE_REUSE_STONE_OK")
        reused.wait_line(re.compile(r"ONLINE_REUSE_STONE_OK"), 60)
        reused.command("forceload remove 12800 12800")
        reused.command("stop")
        if reused.process.wait(timeout=60) != 0:
            raise RuntimeError("reuse Minecraft server did not stop cleanly")

        for path in local:
            path.unlink()
        print(f"removed {len(local)} local Region file(s) before rewrite restart", flush=True)

        second = launch(command, "minecraft-second.log", cwd=directory, console=True)
        second.wait_line(re.compile(r"Done \("), 300)
        second.wait_line(READY, 60)
        restored = second.wait_line(REGION_RESTORED, 120)
        fields = dict(item.split("=", 1) for item in restored.group(1).split() if "=" in item)
        if (int(fields.get("rewritten", "0")) != int(fields.get("heads", "-1")) or int(fields.get("heads", "0")) < 2):
            raise RuntimeError(f"unexpected startup restore record: {restored.group(0)}")
        recreated = list((directory / "world").rglob(REGION_FILE))
        if len(recreated) < 2 or not any("poi" in path.parts for path in recreated):
            raise RuntimeError(f"rewrite did not recreate chunk and POI Region files: {recreated}")
        print(f"restored {fields}; local files={[str(path.relative_to(directory)) for path in recreated]}", flush=True)
        second.command("forceload add 12800 12800")
        time.sleep(1)
        second.command("execute in minecraft:overworld if block 12800 100 12800 stone run say ONLINE_RESTORE_STONE_OK")
        second.wait_line(re.compile(r"ONLINE_RESTORE_STONE_OK"), 60)

        # Commit one more block, then SIGKILL before a graceful save. The journal must survive.
        crash_offset = second.log.stat().st_size
        second.command("setblock 12806 100 12806 diamond_block")
        time.sleep(0.5)
        second.command("save-all flush")
        crash_commit = wait_for_commit(second, 60, crash_offset, region=REGION, chunk="800,800", type="CHUNK_DATA")
        print(f"crash-window committed {crash_commit}", flush=True)
        second.process.kill()
        second.process.wait(timeout=30)
        for pattern in ("chunk_tickets.dat", "chunks.dat"):
            for ticket_file in (directory / "world").rglob(pattern):
                ticket_file.unlink()

        crashed = launch(command, "minecraft-crash.log", cwd=directory, console=True)
        crashed.wait_line(re.compile(r"Done \("), 300)
        crashed.wait_line(READY, 60)
        restored = crashed.wait_line(REGION_RESTORED, 120)
        fields = dict(item.split("=", 1) for item in restored.group(1).split() if "=" in item)
        if int(fields.get("heads", "0")) < 2:
            raise RuntimeError(f"unexpected crash restart record: {restored.group(0)}")
        print(f"crash-restored {fields}", flush=True)
        crashed.command("forceload add 12800 12800")
        time.sleep(1)
        crashed.command("execute in minecraft:overworld if block 12806 100 12806 diamond_block run say ONLINE_CRASH_DIAMOND_OK")
        crashed.wait_line(re.compile(r"ONLINE_CRASH_DIAMOND_OK"), 60)
        crashed.command("forceload remove 12800 12800")
        crashed.command("stop")
        if crashed.process.wait(timeout=60) != 0:
            raise RuntimeError("crash-restart Minecraft server did not stop cleanly")

        # A failed journal commit must make Moonrise flush/save-all fail instead of silently succeeding.
        failing = launch(command, "minecraft-failing.log", cwd=directory, console=True)
        failing.wait_line(re.compile(r"Done \("), 300)
        failing.wait_line(READY, 60)
        failing.command("forceload add 12800 12800")
        time.sleep(1)
        failing.command("setblock 12808 100 12808 stone")
        time.sleep(0.2)
        sidecar.process.kill()
        sidecar.process.wait(timeout=10)
        fail_offset = failing.log.stat().st_size
        failing.command("save-all flush")
        failing.wait_line(re.compile(r"online WorldStore has unconfirmed|commands\.save\.failed|Could not save the world", re.IGNORECASE), 60, fail_offset)
        print("save-all flush reported the unconfirmed WorldStore write", flush=True)
        failing.process.kill()
        failing.process.wait(timeout=30)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("java", nargs="?", default="java")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True))
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="loom-worldstore-online-"))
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
    print("PASS: online WorldStore wrote/restored chunk, entity and POI payloads, recovered a SIGKILL, and surfaced an unconfirmed save-all flush")


if __name__ == "__main__":
    main()
