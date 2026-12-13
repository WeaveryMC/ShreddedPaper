#!/usr/bin/env python3
"""Exercise a real chunk save, abrupt failure, and recovery in disposable servers."""

import argparse
from collections import deque
from contextlib import ExitStack
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time


LEASE_SECONDS = 30
REGION = "100 100"
OPERATIONS = (
    "10000000-0000-4000-8000-000000000001",
    "10000000-0000-4000-8000-000000000002",
)
COMMITTED = re.compile(r"LOOM_WORLDSTORE_COMMITTED epoch=(\d+) sequence=(\d+)\b")
RESTORED = re.compile(r"LOOM_WORLDSTORE_RESTORED epoch=(\d+) writtenEpoch=(\d+) sequence=(\d+) fixture=(\w+)\b")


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
            if "LOOM_WORLDSTORE_FAILED" in text or "LOOM_WORLDSTORE_PROBE_FAILED" in text:
                raise RuntimeError(text.strip())
            match = pattern.search(text)
            if match:
                return match
        raise RuntimeError(f"timed out waiting for {pattern.pattern} in {self.log.name}")

    def startup(self):
        # Cold control-plane startup can wait on a busy host's disk. Keep the
        # integration wait bounded without changing production RPC deadlines.
        # The primary emits indented JSON; sidecars may emit it on one line.
        record = ""
        for line in self.lines(60):
            if not record and not line.startswith("{"):
                continue
            record += line
            if len(record) > 64 << 10:
                raise RuntimeError(f"oversized startup record in {self.log.name}")
            try:
                value = json.loads(record)
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict) and "node_id" in value and "listen_addresses" in value:
                return value
            record = ""
        raise RuntimeError(f"timed out waiting for a startup record in {self.log.name}")

    def crash(self):
        if self.process.poll() is not None:
            raise RuntimeError(f"{self.log.name} exited before the crash test")
        self.process.kill()
        if self.process.wait(timeout=10) != -9:
            raise RuntimeError(f"{self.log.name} did not terminate by SIGKILL")

    def close(self):
        if self.process.poll() is None:
            if self.process.stdin is None:
                self.process.terminate()
            else:
                try:
                    self.command("stop")
                except BrokenPipeError:
                    pass
            try:
                self.process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=10)
        if self.process.stdin is not None:
            self.process.stdin.close()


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
    keys = {name: root / f"{name}.key" for name in ("coordinator", "node-a", "node-b")}
    allow = []
    for worker in ("node-a", "node-b"):
        output = subprocess.check_output([binaries["loom-transport"], "id", "--identity", str(keys[worker])], timeout=20)
        peer = json.loads(output)["node_id"]
        allow.extend(("--allow-worker", f"{worker}={peer}"))

    with ExitStack() as stack:
        def launch(command, log_name, cwd=None, console=False):
            child = Child(command, root / log_name, cwd=cwd, console=console)
            children.append(child)
            stack.callback(child.close)
            return child

        def primary(listen, log_name):
            return launch([binaries["loom-coordinator"], "serve-region-authority", "--store", str(root / "leases"),
                           "--world-store", str(root / "journal"), "--identity", str(keys["coordinator"]),
                           "--listen", listen, *allow], log_name)

        def worker(name, address):
            sidecar = launch([binaries["loom-sidecar"], "--identity", str(keys[name]), "--node-id", name,
                              "--authority", address, "--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
                              "--grpc", "127.0.0.1:0"], f"{name}-sidecar.log")
            return sidecar.startup()["grpc_address"]

        def server(name, address):
            directory = root / name
            directory.mkdir()
            (directory / "eula.txt").write_text("eula=true\n")
            (directory / "server.properties").write_text(
                "server-ip=127.0.0.1\nserver-port=0\nonline-mode=false\nenable-query=false\nenable-rcon=false\n"
                "level-name=world\nlevel-seed=848269240\nview-distance=2\nsimulation-distance=2\nmax-players=1\n")
            (directory / "shreddedpaper.yml").write_text(
                f"loom:\n  enabled: false\n  world-store-probe-enabled: true\n  node-id: '{name}'\n"
                f"  sidecar-address: '{address}'\n  lease-duration-millis: {LEASE_SECONDS * 1000}\n  rpc-timeout-millis: 5000\n")
            if args.vanilla_jar:
                cache = directory / "cache"
                cache.mkdir()
                shutil.copyfile(args.vanilla_jar, cache / "mojang_26.3.jar")
            child = launch([args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4", "-jar", str(args.paperclip),
                            "--nogui"], f"{name}-minecraft.log", cwd=directory, console=True)
            child.wait_line(re.compile(r"Done \("), 180)
            return child

        coordinator = primary("/ip4/127.0.0.1/udp/0/quic-v1", "primary.log")
        startup = coordinator.startup()
        address = next(item for item in startup["listen_addresses"] if item.startswith("/ip4/127.0.0.1/udp/"))
        if not re.fullmatch(r"/ip4/127\.0\.0\.1/udp/[1-9]\d*/quic-v1/p2p/[^/]+", address):
            raise RuntimeError("the primary did not advertise its disposable loopback endpoint")
        a = server("node-a", worker("node-a", address))
        source_epoch = None
        for i, fixture in enumerate(("stone", "gold")):
            offset = a.log.stat().st_size
            a.command(f"loom-worldstore-probe save {REGION} {OPERATIONS[i]} {i} {fixture}")
            epoch, sequence = map(int, a.wait_line(COMMITTED, 90, offset).groups())
            if sequence != i + 1 or epoch <= 0 or source_epoch not in (None, epoch):
                raise RuntimeError(f"unexpected durable receipt: epoch={epoch} sequence={sequence}")
            source_epoch = epoch
            print(f"A saved {fixture}: epoch={epoch} sequence={sequence}", flush=True)

        a.crash()
        # No renewal from A can extend the lease beyond this upper bound.
        drained_by = time.monotonic() + LEASE_SECONDS + 0.5
        coordinator.crash()
        restarted = primary(address.split("/p2p/", 1)[0], "primary-restarted.log").startup()
        if restarted["node_id"] != startup["node_id"] or address not in restarted["listen_addresses"]:
            raise RuntimeError("restarted primary changed its endpoint or identity")
        b = server("node-b", worker("node-b", address))
        # The first chunk of Region (100, 100) is (800, 800), in file (25, 25).
        target_files = (root / "node-b" / "world").rglob("r.25.25.mca")
        if next(target_files, None) is not None:
            raise RuntimeError("B already has the test Region file before restore")
        time.sleep(max(0, drained_by - time.monotonic()))
        new_epoch = None
        for attempt in range(2):
            offset = b.log.stat().st_size
            b.command(f"loom-worldstore-probe restore {REGION} gold")
            match = b.wait_line(RESTORED, 90, offset)
            epoch, original, sequence = map(int, match.groups()[:3])
            if epoch <= source_epoch or original != source_epoch or sequence != 2 or match[4] != "gold":
                raise RuntimeError(f"incorrect chunk recovered: {match[0]}")
            if new_epoch not in (None, epoch):
                raise RuntimeError("a repeated restore changed the target's lease")
            new_epoch = epoch
            print(f"B restored gold ({attempt + 1}/2): epoch={epoch} written_epoch={original} sequence={sequence}", flush=True)
        b.command("stop")
        exit_code = b.process.wait(timeout=30)
        if exit_code != 0:
            raise RuntimeError(f"target Minecraft server did not shut down cleanly: {exit_code}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paperclip", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("loom", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("java", nargs="?", default="java")
    parser.add_argument("--vanilla-jar", type=lambda value: Path(value).resolve(strict=True),
                        help="optional local base jar, verified by Paperclip")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="loom-worldstore-probe-") as directory:
        root = Path(directory)
        children = []
        try:
            run(args, root, children)
        except Exception:
            for child in children:
                with child.log.open(errors="replace") as log:
                    print(f"--- {child.log.name} ---", flush=True)
                    print("".join(deque(log, maxlen=40)), flush=True)
            raise
        if any(child.process.poll() is None for child in children):
            raise RuntimeError("a disposable process was not reaped")
    if root.exists():
        raise RuntimeError("temporary test files were not removed")
    print("PASS: the durable journal recovered the latest real chunk after both crashes; cleanup complete")


if __name__ == "__main__":
    main()
