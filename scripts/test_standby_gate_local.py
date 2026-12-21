#!/usr/bin/env python3
"""Local two-JVM skeleton for the t21 standby activation gate (N1 pre-activation evidence).

NOT acceptance evidence: this is a local happy-path harness skeleton for N1 and the
activation/WorldStore-restore ordering fix (ShreddedPaper #67). It is not executed by CI and
has not been run against the NAS. N2/N4/N5/N7 negative injections remain TODO.
Requires a jar with the deferred persistent-ticket order fix (PR #67) and Loom with the
activation-token failover (PR #60/#61): the activation assertions expect
LOOM_WORLDSTORE_ONLINE_PERSISTENT_TICKETS_DEFERRED/_ACTIVATED and READY targets=27.

Starts a local coordinator (placement metadata + authority + WorldStore journal), two sidecars
(node-a active, node-b pre-started standby with loom.standby-enabled) and two paperclip JVMs.
Before killing node-a it records N1 evidence for node-b: no WorldData/WorldStore/READY/Done
log lines, token/level.dat/marker absent, world directory unchanged (session.lock exempt), and
the server port refusing connections. It then starts loom-failover (which moves placement and
issues the activation token), kills node-a, and waits for node-b to activate and reach Done.

Prerequisites: a merged-build paperclip with the standby gate (PR #64/#65) and Loom source with
the activation-token failover (PR #60/#61); Go + a JDK 25 java. This is an integration skeleton;
N2/N4/N5/N7 negative injections are tracked in logs/m3-standby-integration-plan.md.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path

WORLDS = ("minecraft:overworld", "minecraft:the_nether", "minecraft:the_end")
MAIN_CENTER = (100, 100)
ANCHOR_CENTER = (0, 0)
FORBIDDEN_PRE_ACTIVATION = (
    "LOOM_WORLD_DATA_", "LOOM_WORLDSTORE_", "LOOM_GAMEPLAY_", "Preparing level",
    "Done (", "Starting minecraft server", "LOOM_STANDBY_ACTIVATION_ACCEPTED",
    "LOOM_STANDBY_ACTIVATED",
)


class Child:
    def __init__(self, command, log, cwd=None, console=False):
        self.log = log
        with log.open("wb") as output:
            self.process = subprocess.Popen(command, cwd=cwd, stdout=output, stderr=subprocess.STDOUT,
                                            stdin=subprocess.PIPE if console else subprocess.DEVNULL)

    def command(self, line):
        self.process.stdin.write((line + "\n").encode())
        self.process.stdin.flush()

    def wait_line(self, pattern, seconds):
        deadline = time.monotonic() + seconds
        offset = 0
        while time.monotonic() < deadline:
            if self.log.exists():
                with self.log.open("rb") as source:
                    source.seek(offset)
                    for raw in source.readlines():
                        offset = source.tell()
                        text = raw.decode(errors="replace")
                        match = pattern.search(text)
                        if match:
                            return match, text
            if self.process.poll() is not None:
                tail = self.log.read_text(errors="replace")[-4000:] if self.log.exists() else ""
                raise RuntimeError(f"{self.log.name} exited with {self.process.returncode}: {tail}")
            time.sleep(0.1)
        tail = self.log.read_text(errors="replace")[-4000:] if self.log.exists() else ""
        raise RuntimeError(f"timed out waiting for {pattern.pattern} in {self.log.name}: {tail}")

    def startup(self):
        record = ""
        deadline = time.monotonic() + 60
        offset = 0
        while time.monotonic() < deadline:
            with self.log.open("rb") as source:
                source.seek(offset)
                for raw in source.readlines():
                    offset = source.tell()
                    line = raw.decode(errors="replace")
                    if not record and not line.startswith("{"):
                        continue
                    record += line
                    try:
                        return json.loads(record)
                    except json.JSONDecodeError:
                        continue
            time.sleep(0.1)
        raise RuntimeError(f"timed out waiting for startup JSON in {self.log.name}")

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=10)


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def port_refuses(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return False
    except OSError:
        return True


def world_snapshot(world_dir):
    if not world_dir.exists():
        return {"exists": False, "files": {}}
    files = {}
    for path in sorted(world_dir.rglob("*")):
        if not path.is_file() or path.name == "session.lock":
            continue
        files[str(path.relative_to(world_dir))] = hashlib.sha256(path.read_bytes()).hexdigest()
    return {"exists": True, "files": files}


def pre_activation_evidence(root, b_dir, b_port, token_file, server_b, pre_snapshot):
    text = (root / "node-b.log").read_text(errors="replace")
    forbidden = [marker for marker in FORBIDDEN_PRE_ACTIVATION if marker in text]
    snapshot = world_snapshot(b_dir / "world")
    world_dir = b_dir / "world"
    entries = sorted(path.name for path in world_dir.iterdir()) if world_dir.exists() else []
    return {
        "waiting_log_present": "LOOM_STANDBY_WAITING" in text,
        "forbidden_markers": forbidden,
        "baseline_snapshot": pre_snapshot,
        "world_snapshot": snapshot,
        "baseline_exists": pre_snapshot["exists"],
        "current_exists": snapshot["exists"],
        # Only files (excluding session.lock) must be unchanged; validateAndCreateAccess may create
        # the world directory/session.lock before the standby gate pauses, so exists may go false->true.
        "world_snapshot_unchanged": snapshot["files"] == pre_snapshot["files"],
        "world_entries": entries,
        "world_has_files": bool(snapshot["files"]),
        "marker_present": any(world_dir.rglob(".loom-world-data-*")) if world_dir.exists() else False,
        "level_dat_present": (world_dir / "level.dat").exists(),
        "token_present": token_file.exists(),
        "port_listening": not port_refuses(b_port),
        "server_b_process_alive": server_b.process.poll() is None,
    }


def require_n1(n1, stage):
    problems = []
    if not n1["waiting_log_present"]:
        problems.append("missing LOOM_STANDBY_WAITING")
    if n1["forbidden_markers"]:
        problems.append("forbidden markers " + ",".join(n1["forbidden_markers"]))
    if not n1["world_snapshot_unchanged"]:
        problems.append("world snapshot changed since baseline")
    if n1["world_has_files"]:
        problems.append("world dir has files " + ",".join(sorted(n1["world_snapshot"]["files"])[:5]))
    if any(entry != "session.lock" for entry in n1["world_entries"]):
        problems.append("world entries " + ",".join(n1["world_entries"]))
    if n1["marker_present"] or n1["level_dat_present"]:
        problems.append("level.dat/marker written before activation")
    if n1["token_present"]:
        problems.append("activation token present before failover")
    if n1["port_listening"]:
        problems.append("server port listening before activation")
    if not n1["server_b_process_alive"]:
        problems.append("standby process not alive")
    if problems:
        raise RuntimeError("N1 pre-activation evidence failed " + stage + ": " + "; ".join(problems)
                           + " :: " + json.dumps(n1))


def build_binaries(loom_dir, root):
    go = shutil.which("go")
    if not go:
        raise RuntimeError("Go is required to build Loom test binaries")
    binaries = {}
    for name in ("loom-coordinator", "loom-sidecar", "loom-transport", "loom-failover"):
        path = root / name
        subprocess.run([go, "-C", str(loom_dir), "build", "-o", str(path), f"./cmd/{name}"],
                       check=True, timeout=240)
        binaries[name] = str(path)
    return binaries


def write_metadata(binaries, metadata):
    coordinator = binaries["loom-coordinator"]
    subprocess.run([coordinator, "init", "--node-id", "coordinator", "--store", str(metadata)],
                   check=True, timeout=60)
    placements = []
    for world in WORLDS:
        for dx in (-1, 0, 1):
            for dz in (-1, 0, 1):
                placements.append((world, MAIN_CENTER[0] + dx, MAIN_CENTER[1] + dz))
                placements.append((world, ANCHOR_CENTER[0] + dx, ANCHOR_CENTER[1] + dz))
    for world, x, z in placements:
        subprocess.run([coordinator, "set-placement", "--node-id", "coordinator", "--store", str(metadata),
                        "--world", world, "--x", str(x), "--z", str(z), "--owner", "node-a",
                        "--generation", "1", "--state", "active"], check=True, timeout=60)


def server_config(node, owned_region, grpc_address, standby=False, activation_file=None):
    lines = [
        "loom:",
        "  enabled: true",
        "  world-store-enabled: true",
        "  owned-regions:",
        f"    - '{owned_region}'",
        f"  node-id: '{node}'",
        f"  sidecar-address: '{grpc_address}'",
        "  lease-duration-millis: 30000",
        "  rpc-timeout-millis: 5000",
        "  world-store-auto-restore-timeout-millis: 120000",
        "  world-data-enabled: true",
        "  world-data-world: 'minecraft:overworld'",
        "  world-data-saveddata-enabled: true",
    ]
    if standby:
        lines += [
            "  standby-enabled: true",
            f"  standby-activation-file: '{activation_file}'",
            "  standby-unit: main-region",
            "  standby-poll-millis: 100",
            "  standby-wait-timeout-millis: 600000",
            "  standby-wait-log-interval-millis: 5000",
        ]
    lines += [
        "multithreading:",
        "  region-size: 8",
    ]
    return "\n".join(lines) + "\n"


def run(args):
    root = Path(args.root).resolve()
    evidence = Path(args.evidence_dir).resolve() if args.evidence_dir else root / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    children = []
    summary = {"result": "FAIL", "checks": [], "n1": {},
               "acceptance_evidence": False,
               "note": "local N1/activation happy-path harness skeleton; not acceptance evidence; N2/N4/N5/N7 pending"}
    loom_path = Path(args.loom).resolve()
    paperclip_path = Path(args.paperclip).resolve()
    loom_revision = "unknown"
    loom_dirty = "unknown"
    try:
        loom_revision = subprocess.check_output(["git", "-c", "safe.directory=*", "-C", str(loom_path), "rev-parse", "HEAD"],
                                                stderr=subprocess.DEVNULL, timeout=20).decode().strip()
        loom_dirty = bool(subprocess.check_output(["git", "-c", "safe.directory=*", "-C", str(loom_path), "status", "--porcelain"],
                                                  stderr=subprocess.DEVNULL, timeout=20).decode().strip())
    except Exception as failure:
        loom_dirty = "unknown: " + str(failure)
    try:
        java_version = subprocess.check_output([args.java, "-version"], stderr=subprocess.STDOUT, timeout=20).decode(errors="replace").splitlines()[0]
    except Exception as failure:
        raise RuntimeError("N1 baseline failed: cannot run --java " + args.java + ": " + str(failure))
    summary["versions"] = {
        "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "paperclip": str(paperclip_path),
        "paperclip_sha256": hashlib.sha256(paperclip_path.read_bytes()).hexdigest(),
        "loom": str(loom_path),
        "loom_head": loom_revision,
        "loom_worktree_dirty": loom_dirty,
        "java": java_version,
        "python": sys.version.split()[0],
    }
    def launch(command, log, cwd=None, console=False):
        child = Child(command, log, cwd=cwd, console=console)
        children.append(child)
        return child

    try:
        binaries = build_binaries(Path(args.loom).resolve(), root)
        summary["versions"]["loom_binary_sha256"] = {
            Path(path).name: hashlib.sha256(Path(path).read_bytes()).hexdigest() for path in binaries.values()
        }
        metadata = root / "metadata.json"
        write_metadata(binaries, metadata)
        keys = {name: root / f"{name}.key" for name in ("coordinator", "node-a", "node-b")}
        peers = {}
        for name in ("node-a", "node-b"):
            output = subprocess.check_output([binaries["loom-transport"], "id", "--identity", str(keys[name])], timeout=20)
            if not keys[name].exists():
                raise RuntimeError("loom-transport id did not create --identity file " + str(keys[name]))
            peers[name] = json.loads(output)["node_id"]
        allow = []
        for name in ("node-a", "node-b"):
            allow += ["--allow-worker", f"{name}={peers[name]}"]
        coordinator = launch([binaries["loom-coordinator"], "serve-region-authority",
                              "--store", str(root / "leases"), "--world-store", str(root / "journal"),
                              "--coordinator-metadata", str(metadata),
                              "--identity", str(keys["coordinator"]),
                              "--listen", "/ip4/127.0.0.1/udp/0/quic-v1", *allow], root / "coordinator.log")
        startup = coordinator.startup()
        address = next(item for item in startup["listen_addresses"] if item.startswith("/ip4/127.0.0.1/udp/"))
        sidecars = {}
        grpc = {}
        for name in ("node-a", "node-b"):
            sidecar = launch([binaries["loom-sidecar"], "--identity", str(keys[name]), "--node-id", name,
                              "--authority", address, "--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
                              "--grpc", "127.0.0.1:0"], root / f"{name}-sidecar.log")
            sidecars[name] = sidecar
            grpc[name] = sidecar.startup()["grpc_address"]

        def prepare_server(name, standby=False):
            directory = root / name
            directory.mkdir()
            (directory / "eula.txt").write_text("eula=true\n")
            port = free_port()
            (directory / "server.properties").write_text(
                f"server-ip=127.0.0.1\nserver-port={port}\nonline-mode=false\nenable-query=false\n"
                "enable-rcon=false\nlevel-name=world\nlevel-seed=848269240\nview-distance=2\n"
                "simulation-distance=2\nmax-players=4\n")
            activation = root / "standby.activation"
            (directory / "shreddedpaper.yml").write_text(
                server_config(name, "100,100", grpc[name], standby=standby, activation_file=activation))
            command = [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=4",
                       "-jar", str(paperclip_path), "--nogui"]
            return directory, port, activation, command

        b_dir, b_port, token_file, b_command = prepare_server("node-b", standby=True)
        pre_b_snapshot = world_snapshot(b_dir / "world")
        if token_file.exists():
            raise RuntimeError("N1 baseline failed: activation token exists before node-b start")
        server_b = launch(b_command, root / "node-b.log", cwd=b_dir, console=True)
        server_b.wait_line(re.compile(r"LOOM_STANDBY_WAITING"), 180)
        time.sleep(1.0)
        n1 = pre_activation_evidence(root, b_dir, b_port, token_file, server_b, pre_b_snapshot)
        summary["n1"] = n1
        require_n1(n1, "after WAITING")
        summary["checks"].append("N1:pre-activation-zero-write-and-no-world-startup")
        print("N1 pre-activation evidence recorded", flush=True)

        a_dir, a_port, _, a_command = prepare_server("node-a")
        server_a = launch(a_command, root / "node-a.log", cwd=a_dir, console=True)
        server_a.wait_line(re.compile(r"Done \("), 300)
        server_a.wait_line(re.compile(r"LOOM_WORLDSTORE_ONLINE_READY"), 60)
        server_a.command("forceload add 12800 12800")
        time.sleep(1.5)
        server_a.command("setblock 12800 100 12800 stone")
        time.sleep(0.5)
        server_a.command("save-all flush")
        server_a.wait_line(re.compile(r"Saved the game"), 120)

        failover_config = {
            "metadata_path": str(metadata),
            "coordinator_node_id": "coordinator",
            "check_interval_millis": 250,
            "failure_threshold": 2,
            "ready_timeout_millis": 120000,
            "command_timeout_millis": 15000,
            "activation_ttl_millis": 30000,
            "units": [{
                "name": "main-region",
                "worlds": list(WORLDS),
                "x": MAIN_CENTER[0], "z": MAIN_CENTER[1],
                "extra_footprints": [{"x": ANCHOR_CENTER[0], "z": ANCHOR_CENTER[1]}],
                "nodes": [
                    # A zombie still answers kill -0; require a live (non-Z) state too. The harness
                    # also reaps node-a before the supervisor starts its dead-owner detection.
                    {"id": "node-a", "check": ["sh", "-c", f"kill -0 {server_a.process.pid} 2>/dev/null && ps -o stat= -p {server_a.process.pid} | grep -qv Z"]},
                    {"id": "node-b", "check": ["sh", "-c", f"grep -q LOOM_WORLDSTORE_ONLINE_READY {root / 'node-b.log'}"],
                     "activation_file": str(token_file)},
                ],
            }],
        }
        failover_json = root / "failover.json"
        failover_json.write_text(json.dumps(failover_config, indent=2) + "\n")
        supervisor = launch([binaries["loom-failover"], "--config", str(failover_json)], root / "failover.log")
        time.sleep(1.0)
        pre_kill = pre_activation_evidence(root, b_dir, b_port, token_file, server_b, pre_b_snapshot)
        summary["n1_before_kill"] = pre_kill
        require_n1(pre_kill, "before kill")
        os.kill(server_a.process.pid, signal.SIGKILL)
        # Reap the killed JVM before the supervisor polls: an unreaped zombie still answers
        # kill -0, which would make the supervisor believe node-a is healthy forever.
        server_a.process.wait(timeout=10)
        if server_a.process.poll() is None or server_a.process.returncode != -signal.SIGKILL:
            raise RuntimeError("node-a was not reaped after SIGKILL: returncode=" + str(server_a.process.returncode))
        summary["checks"].append("N1:node-a-reaped-after-sigkill")
        started = time.monotonic()
        supervisor.wait_line(re.compile(r"failed over from node-a to node-b"), 150)
        summary["failover_supervisor_seconds"] = round(time.monotonic() - started, 1)
        server_b.wait_line(re.compile(r"LOOM_STANDBY_ACTIVATION_ACCEPTED"), 60)
        server_b.wait_line(re.compile(r"LOOM_WORLDSTORE_ONLINE_READY targets=27\b"), 150)
        server_b.wait_line(re.compile(r"Done \("), 150)
        summary["node_b_ready_seconds_after_kill"] = round(time.monotonic() - started, 1)
        text_b_after = (root / "node-b.log").read_text(errors="replace")
        activated_at = text_b_after.find("LOOM_WORLDSTORE_ONLINE_PERSISTENT_TICKETS_ACTIVATED")
        ready_at = text_b_after.find("LOOM_WORLDSTORE_ONLINE_READY")
        checks = {
            "activation_accepted": "LOOM_STANDBY_ACTIVATION_ACCEPTED" in text_b_after,
            "worldstore_ready_targets_27": re.search(r"LOOM_WORLDSTORE_ONLINE_READY targets=27\b", text_b_after) is not None,
            "persistent_tickets_deferred": "LOOM_WORLDSTORE_ONLINE_PERSISTENT_TICKETS_DEFERRED" in text_b_after,
            "persistent_tickets_activated": activated_at >= 0,
            "tickets_activated_before_ready": activated_at >= 0 and ready_at >= 0 and activated_at < ready_at,
            "target_region_restored_or_empty": re.search(
                r"LOOM_WORLDSTORE_ONLINE_(RESTORE_EMPTY|RESTORED) world=minecraft:overworld region=100,100",
                text_b_after) is not None,
            "no_fence_errors": not any(bad in text_b_after for bad in (
                "cannot rewrite a loaded Region", "local CHUNK_DATA data is missing",
                "LOOM_STANDBY_ACTIVATION_FAILED", "LOOM_STANDBY_ACTIVATION_REJECTED",
                "LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED")),
            "data_anchor_owner_node_b": re.search(
                r"LOOM_WORLD_DATA_ANCHOR_FORCE_HANDOFF [^\n]*owner=node-b", text_b_after) is not None,
        }
        summary["activation_checks"] = checks
        failed = [name for name, ok in checks.items() if not ok]
        if failed:
            raise RuntimeError("standby activation assertions failed: " + ", ".join(failed))
        summary["checks"].extend([
            "node-b:activation-accepted",
            "node-b:worldstore-ready-targets-27",
            "node-b:persistent-tickets-deferred-then-activated-before-ready",
            "node-b:region-100,100-restored-or-empty",
            "node-b:no-fence-or-startup-failure",
            "node-b:data-anchor-owner-node-b",
        ])
        summary["activation_log_lines"] = [line for line in text_b_after.splitlines()
                                           if "LOOM_STANDBY_" in line or "PERSISTENT_TICKETS" in line
                                           or "LOOM_WORLDSTORE_ONLINE_READY" in line][:30]
        summary["result"] = "PASS"
        print("PASS", flush=True)
    except BaseException as exception:
        summary["error"] = str(exception)
        print("FAIL: " + str(exception), file=sys.stderr, flush=True)
        raise
    finally:
        for child in reversed(children):
            child.close()
            log = child.log
            if log.exists():
                try:
                    shutil.copyfile(log, evidence / log.name)
                except OSError:
                    pass
        (evidence / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        if args.keep:
            print(f"kept root {root}", flush=True)
        else:
            shutil.rmtree(root, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("paperclip")
    parser.add_argument("--loom", required=True, help="Loom source checkout with the activation-token failover (PR #60/#61 or later)")
    java_home = os.environ.get("JAVA_HOME", "")
    parser.add_argument("--java", default=os.path.join(java_home, "bin", "java") if java_home else "java")
    parser.add_argument("--root", default="", help="working directory (default: temporary directory)")
    parser.add_argument("--evidence-dir", default="")
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    if not args.root:
        import tempfile
        args.root = tempfile.mkdtemp(prefix="loom-standby-e2e-")
    Path(args.root).mkdir(parents=True, exist_ok=True)
    run(args)


if __name__ == "__main__":
    main()
