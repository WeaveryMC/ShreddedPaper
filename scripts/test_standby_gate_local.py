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


def pre_activation_evidence(root, b_dir, b_port, token_file, server_b, pre_snapshot, log_name="node-b.log"):
    text = (root / log_name).read_text(errors="replace")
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


def server_config(node, owned_region, grpc_address, standby=False, activation_file=None,
                  standby_wait_timeout_millis=600000, standby_wait_log_interval_millis=5000):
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
            f"  standby-wait-timeout-millis: {standby_wait_timeout_millis}",
            f"  standby-wait-log-interval-millis: {standby_wait_log_interval_millis}",
        ]
    lines += [
        "multithreading:",
        "  region-size: 8",
    ]
    return "\n".join(lines) + "\n"


def token_text(*, nonce, now_ms, node="node-b", owner="node-b", unit="main-region", generation=1,
               epoch=0, issued_ms=None, ttl_ms=30000, protocol=1):
    if issued_ms is None:
        issued_ms = now_ms
    return "\n".join([
        f"protocol_version={protocol}",
        f"node_id={node}",
        f"owner_node_id={owner}",
        f"unit={unit}",
        f"placement_generation={generation}",
        f"expected_lease_epoch={epoch}",
        f"activation_nonce={nonce}",
        f"issued_at_ms={issued_ms}",
        f"ttl_ms={ttl_ms}",
    ]) + "\n"


def invalid_token_spec(mode, now_ms, seed):
    nonce = hashlib.sha256(f"{seed}:{mode}".encode()).hexdigest()[:32]
    if mode == "expired":
        return token_text(nonce=nonce, now_ms=now_ms, issued_ms=now_ms - 60000, ttl_ms=30000), "expired"
    if mode == "not_yet_valid":
        return token_text(nonce=nonce, now_ms=now_ms, issued_ms=now_ms + 60000), "not_yet_valid"
    if mode == "wrong_node":
        return token_text(nonce=nonce, now_ms=now_ms, node="node-a"), "node_id_mismatch"
    if mode == "wrong_owner":
        return token_text(nonce=nonce, now_ms=now_ms, owner="node-a"), "owner_mismatch"
    if mode == "wrong_unit":
        return token_text(nonce=nonce, now_ms=now_ms, unit="other-unit"), "unit_mismatch"
    if mode == "bad_nonce":
        return token_text(nonce="short", now_ms=now_ms), "nonce"
    if mode == "zero_generation":
        return token_text(nonce=nonce, now_ms=now_ms, generation=0), "placement_generation"
    if mode == "wrong_protocol":
        return token_text(nonce=nonce, now_ms=now_ms, protocol=2), "protocol_version"
    raise RuntimeError("unknown --inject-invalid-tokens mode: " + mode)


def inject_invalid_tokens(root, b_dir, b_port, token_file, server_b, pre_snapshot, modes):
    """N2/N4: write bad activation tokens before failover; each must be rejected, moved aside
    and must not activate/load the world; the gate must keep waiting for the supervisor token."""
    results = []
    for index, mode in enumerate(modes):
        now_ms = int(time.time() * 1000)
        text, expected_reason = invalid_token_spec(mode, now_ms, index)
        before_names = {path.name for path in root.glob("standby.activation.rejected-*")}
        log_before = (root / "node-b.log").read_text(errors="replace").count("LOOM_STANDBY_ACTIVATION_REJECTED")
        write_atomic(token_file, text)
        deadline = time.monotonic() + 10.0
        observed = None
        rejected_new = []
        while time.monotonic() < deadline:
            log_text = (root / "node-b.log").read_text(errors="replace")
            rejected_lines = [line for line in log_text.splitlines() if "LOOM_STANDBY_ACTIVATION_REJECTED" in line]
            rejected_new = sorted({path.name for path in root.glob("standby.activation.rejected-*")} - before_names)
            if len(rejected_lines) > log_before and rejected_new:
                observed = rejected_lines[-1]
                break
            if server_b.process.poll() is not None:
                raise RuntimeError("standby exited during invalid-token injection " + mode)
            time.sleep(0.05)
        if observed is None:
            raise RuntimeError("timed out waiting for activation rejection of mode " + mode)
        if "reason=" + expected_reason not in observed:
            raise RuntimeError(f"invalid token mode {mode} rejected with unexpected reason: {observed}")
        if token_file.exists():
            raise RuntimeError("invalid activation token was not consumed/moved aside: " + mode)
        evidence = pre_activation_evidence(root, b_dir, b_port, token_file, server_b, pre_snapshot)
        require_n1(evidence, "after invalid-token injection " + mode)
        results.append({
            "mode": mode,
            "expected_reason": expected_reason,
            "rejected_line": observed.strip(),
            "rejected_files": rejected_new,
            "gate_still_waiting": True,
            "accepted_or_activated": any(marker in (root / "node-b.log").read_text(errors="replace")
                                         for marker in ("LOOM_STANDBY_ACTIVATION_ACCEPTED", "LOOM_STANDBY_ACTIVATED")),
        })
        if results[-1]["accepted_or_activated"]:
            raise RuntimeError("invalid token activated the standby: " + mode)
        time.sleep(0.05)
    return results


def write_atomic(path, content):
    temporary = path.resolve().parent / (path.name + ".tmp")
    temporary.write_text(content, encoding="utf-8")
    os.replace(temporary, path)


def run(args):
    root = Path(args.root).resolve()
    evidence = Path(args.evidence_dir).resolve() if args.evidence_dir else root / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    children = []
    summary = {"result": "FAIL", "checks": [], "n1": {},
               "acceptance_evidence": False,
               "note": "local N1/N2/N4/N7 harness skeleton; N1 happy path + N2/N4 invalid-token rejection + N7 timeout negative covered; N5/N6/N8-N14, token signature, placement/epoch validation and authenticated agent stream pending; not acceptance evidence"}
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

        def prepare_server(name, standby=False, node_id=None, grpc_address=None):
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
                server_config(node_id or name, "100,100", grpc_address or grpc[name], standby=standby, activation_file=activation))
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

        server_b2 = None
        b2_dir = None
        b2_port = None
        pre_b2_snapshot = None
        if args.dual_standby:
            b2_dir, b2_port, _, b2_command = prepare_server("node-b2", standby=True, node_id="node-b", grpc_address=grpc["node-b"])
            pre_b2_snapshot = world_snapshot(b2_dir / "world")
            server_b2 = launch(b2_command, root / "node-b2.log", cwd=b2_dir, console=True)
            server_b2.wait_line(re.compile(r"LOOM_STANDBY_WAITING"), 180)
            time.sleep(1.0)
            n1_b2 = pre_activation_evidence(root, b2_dir, b2_port, token_file, server_b2, pre_b2_snapshot, log_name="node-b2.log")
            summary["n1_dual_standby_b2"] = n1_b2
            require_n1(n1_b2, "dual standby node-b2 after WAITING")
            summary["checks"].append("N5:dual-standby-second-waiting-zero-write")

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

        node_b_check = f"grep -q LOOM_WORLDSTORE_ONLINE_READY {root / 'node-b.log'}"
        if args.dual_standby:
            node_b_check = node_b_check + f" || grep -q LOOM_WORLDSTORE_ONLINE_READY {root / 'node-b2.log'}"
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
                    {"id": "node-b", "check": ["sh", "-c", node_b_check],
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
        if args.dual_standby:
            pre_kill_b2 = pre_activation_evidence(root, b2_dir, b2_port, token_file, server_b2, pre_b2_snapshot, log_name="node-b2.log")
            summary["n1_before_kill_dual_standby_b2"] = pre_kill_b2
            require_n1(pre_kill_b2, "dual standby node-b2 before kill")
        if args.coordinator_down:
            coordinator.process.kill()
            coordinator.process.wait(timeout=10)
            summary["checks"].append("N6:coordinator-stopped-before-failover")
            os.kill(server_a.process.pid, signal.SIGKILL)
            server_a.process.wait(timeout=10)
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline and server_b.process.poll() is None:
                if "LOOM_WORLDSTORE_ONLINE_READY" in (root / "node-b.log").read_text(errors="replace"):
                    break
                time.sleep(0.2)
            text_b_neg = (root / "node-b.log").read_text(errors="replace")
            supervisor_neg = (root / "failover.log").read_text(errors="replace")
            world_neg = b_dir / "world"
            consumed_neg = list(root.glob("standby.activation.consumed-*"))
            neg_checks = {
                "no_ready": "LOOM_WORLDSTORE_ONLINE_READY" not in text_b_neg and "Done (" not in text_b_neg,
                "no_failed_over": "failed over from node-a to node-b" not in supervisor_neg,
                "no_supervisor_ready": "ready_observed node=node-b ok=true" not in supervisor_neg,
                "no_level_data_or_markers": not (world_neg / "level.dat").exists()
                and not (any(world_neg.rglob(".loom-world-data-*")) if world_neg.exists() else False),
                "fail_closed": any(marker in text_b_neg for marker in (
                    "LOOM_STANDBY_ACTIVATION_FAILED", "LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED", "Failed to start"))
                or server_b.process.poll() is not None
                or ("LOOM_STANDBY_WAITING" in text_b_neg and not consumed_neg),
                "token_consumed_at_most_once": len(consumed_neg) <= 1,
            }
            summary["negative_coordinator_down"] = {"checks": neg_checks, "node_b_returncode": server_b.process.poll(),
                                                     "node_b_log_tail": [line for line in text_b_neg.splitlines() if "LOOM_" in line][-8:]}
            failed_neg = [name for name, ok in neg_checks.items() if not ok]
            if failed_neg:
                raise RuntimeError("N6 coordinator-down assertions failed: " + ", ".join(failed_neg))
            summary["checks"].append("N6:coordinator-unreachable-fail-closed-no-ready")
            summary["result"] = "PASS"
            print("PASS (coordinator-down N6)", flush=True)
            return
        expected_rejections = 0
        if args.inject_invalid_tokens:
            injection_modes = [mode.strip() for mode in args.inject_invalid_tokens.split(",") if mode.strip()]
            injections = inject_invalid_tokens(root, b_dir, b_port, token_file, server_b, pre_b_snapshot, injection_modes)
            summary["inject_invalid_tokens"] = injections
            expected_rejections = len(injections)
            summary["checks"].append(f"N2/N4:invalid-token-rejection:{expected_rejections}")
            print(f"injected {expected_rejections} invalid activation token(s); all rejected, gate still waiting", flush=True)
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
        dual_active_log = None
        dual_inactive_log = None
        if args.dual_standby:
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                text_b_cur = (root / "node-b.log").read_text(errors="replace")
                text_b2_cur = (root / "node-b2.log").read_text(errors="replace")
                accepted_b = "LOOM_STANDBY_ACTIVATION_ACCEPTED" in text_b_cur
                accepted_b2 = "LOOM_STANDBY_ACTIVATION_ACCEPTED" in text_b2_cur
                if accepted_b or accepted_b2:
                    dual_active_log = "node-b.log" if accepted_b else "node-b2.log"
                    dual_inactive_log = "node-b2.log" if accepted_b else "node-b.log"
                    break
                time.sleep(0.1)
            if dual_active_log is None:
                raise RuntimeError("dual standby: neither node-b JVM accepted the activation token")
            active_server = server_b if dual_active_log == "node-b.log" else server_b2
            active_server.wait_line(re.compile(r"LOOM_WORLDSTORE_ONLINE_READY targets=27\b"), 150)
            active_server.wait_line(re.compile(r"Done \("), 150)
            text_b_after = (root / dual_active_log).read_text(errors="replace")
            inactive_text = (root / dual_inactive_log).read_text(errors="replace")
        else:
            server_b.wait_line(re.compile(r"LOOM_STANDBY_ACTIVATION_ACCEPTED"), 60)
            server_b.wait_line(re.compile(r"LOOM_WORLDSTORE_ONLINE_READY targets=27\b"), 150)
            server_b.wait_line(re.compile(r"Done \("), 150)
            text_b_after = (root / "node-b.log").read_text(errors="replace")
        summary["node_b_ready_seconds_after_kill"] = round(time.monotonic() - started, 1)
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
                "LOOM_STANDBY_ACTIVATION_FAILED", "LOOM_WORLDSTORE_ONLINE_STARTUP_FAILED")),
            "rejected_count_matches": text_b_after.count("LOOM_STANDBY_ACTIVATION_REJECTED") == expected_rejections,
            "valid_token_consumed_once": len(list(root.glob("standby.activation.consumed-*"))) == 1 and not token_file.exists(),
            "used_nonce_persisted": (root / "standby.activation.used").exists()
            and bool((root / "standby.activation.used").read_text().strip()),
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
            "node-b:valid-token-consumed-once-and-used-nonce-persisted",
            "node-b:rejected-count-matches-injections",
        ])
        if args.dual_standby:
            inactive_server = server_b2 if dual_active_log == "node-b.log" else server_b
            inactive_dir = b2_dir if dual_active_log == "node-b.log" else b_dir
            world_dir = inactive_dir / "world"
            entries = sorted(path.name for path in world_dir.iterdir()) if world_dir.exists() else []
            snapshot = world_snapshot(world_dir)
            inactive_accepted = "LOOM_STANDBY_ACTIVATION_ACCEPTED" in inactive_text or "LOOM_STANDBY_ACTIVATED" in inactive_text
            dual_checks = {
                "exactly_one_accepted": ("LOOM_STANDBY_ACTIVATION_ACCEPTED" in text_b_after) and not inactive_accepted,
                "inactive_still_waiting_and_alive": ("LOOM_STANDBY_WAITING" in inactive_text) and inactive_server.process.poll() is None,
                "inactive_no_ready": "LOOM_WORLDSTORE_ONLINE_READY" not in inactive_text and "Done (" not in inactive_text,
                "inactive_zero_world_writes": all(entry == "session.lock" for entry in entries) and not snapshot["files"]
                and not (world_dir / "level.dat").exists(),
                "single_consumed_token": len(list(root.glob("standby.activation.consumed-*"))) == 1,
                "single_used_nonce_line": len([line for line in (root / "standby.activation.used").read_text().splitlines() if line.strip()]) == 1,
            }
            summary["dual_standby"] = {"active_log": dual_active_log, "inactive_log": dual_inactive_log,
                                       "inactive_entries": entries, "checks": dual_checks}
            failed_dual = [name for name, ok in dual_checks.items() if not ok]
            if failed_dual:
                raise RuntimeError("N5 dual-standby assertions failed: " + ", ".join(failed_dual))
            summary["checks"].extend(["N5:dual-standby-exactly-one-activated", "N5:inactive-waiting-zero-write",
                                      "N5:single-consumed-token-and-used-nonce"])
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


def run_negative_timeout(args):
    """N7 local negative injection: node-b alone, short standby wait timeout, no token, no sidecar.
    Expects LOOM_STANDBY_TIMEOUT + LOOM_STANDBY_ACTIVATION_FAILED stage=activation_gate, a nonzero
    exit, no READY/admission, no world writes beyond session.lock, and no level.dat/marker."""
    timeout_millis = args.negative_timeout_millis
    if timeout_millis < 1000 or timeout_millis > 60000:
        raise RuntimeError("--negative-timeout-millis must be 1000..60000")
    root = Path(args.root).resolve()
    evidence = Path(args.evidence_dir).resolve() if args.evidence_dir else root / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    paperclip_path = Path(args.paperclip).resolve()
    try:
        java_version = subprocess.check_output([args.java, "-version"], stderr=subprocess.STDOUT, timeout=20).decode(errors="replace").splitlines()[0]
    except Exception as failure:
        raise RuntimeError("negative-timeout: cannot run --java " + args.java + ": " + str(failure))
    summary = {"result": "FAIL", "mode": "negative-timeout", "acceptance_evidence": False,
               "note": "N7 local negative injection (standby timeout before world/authority work); not acceptance evidence",
               "versions": {"script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                            "paperclip": str(paperclip_path),
                            "paperclip_sha256": hashlib.sha256(paperclip_path.read_bytes()).hexdigest(),
                            "java": java_version, "python": sys.version.split()[0]}}
    child = None
    try:
        server_dir = root / "node-b"
        server_dir.mkdir(parents=True)
        (server_dir / "eula.txt").write_text("eula=true\n")
        port = free_port()
        (server_dir / "server.properties").write_text(
            f"server-ip=127.0.0.1\nserver-port={port}\nonline-mode=false\nenable-query=false\n"
            "enable-rcon=false\nlevel-name=world\nlevel-seed=848269240\nview-distance=2\n"
            "simulation-distance=2\nmax-players=4\n")
        activation = root / "standby.activation"
        (server_dir / "shreddedpaper.yml").write_text(
            server_config("node-b", "100,100", "127.0.0.1:1", standby=True, activation_file=activation,
                          standby_wait_timeout_millis=timeout_millis, standby_wait_log_interval_millis=5000))
        command = [args.java, "-Xms256m", "-Xmx2g", "-XX:ActiveProcessorCount=2",
                   "-jar", str(paperclip_path), "--nogui"]
        child = Child(command, root / "node-b.log", cwd=server_dir, console=False)
        child.wait_line(re.compile(r"LOOM_STANDBY_TIMEOUT node=node-b"), max(30.0, timeout_millis / 1000.0 + 60.0))
        child.wait_line(re.compile(r"LOOM_STANDBY_ACTIVATION_FAILED node=node-b stage=activation_gate"), 30)
        returncode = child.process.wait(timeout=60)
        text = (root / "node-b.log").read_text(errors="replace")
        world_dir = server_dir / "world"
        entries = sorted(path.name for path in world_dir.iterdir()) if world_dir.exists() else []
        snapshot = world_snapshot(world_dir)
        checks = {
            "standby_timeout_logged": "LOOM_STANDBY_TIMEOUT node=node-b" in text,
            "activation_failed_activation_gate_logged": "LOOM_STANDBY_ACTIVATION_FAILED node=node-b stage=activation_gate" in text,
            # Paperclip/Paper exits 0 after "Failed to start the minecraft server" even though the
            # standby gate failed closed; the failure signal is the log + missing READY/world state.
            "failed_start_logged": "Failed to start the minecraft server" in text,
            "no_world_startup": not any(marker in text for marker in (
                "Preparing level", "Starting minecraft server", "LOOM_WORLD_DATA_", "LOOM_WORLDSTORE_",
                "LOOM_STANDBY_ACTIVATION_ACCEPTED", "LOOM_STANDBY_ACTIVATED", "Done (")),
            "world_only_session_lock": all(entry == "session.lock" for entry in entries) and not snapshot["files"],
            "no_level_dat_or_marker": not (world_dir / "level.dat").exists() and not (
                any(world_dir.rglob(".loom-world-data-*")) if world_dir.exists() else False),
            "no_token_consumed_or_used": not activation.exists() and not list(root.glob("standby.activation.*")),
        }
        summary["checks"] = checks
        summary["returncode"] = returncode
        summary["returncode_note"] = "Paperclip exits 0 after startup failure; fail-closed evidence is LOGS + no READY + no world writes, not exit code"
        summary["world_entries"] = entries
        summary["log_lines"] = [line for line in text.splitlines() if "LOOM_STANDBY_" in line][:10]
        failed = [name for name, ok in checks.items() if not ok]
        if failed:
            raise RuntimeError("negative-timeout assertions failed: " + ", ".join(failed))
        summary["result"] = "PASS"
        print("PASS (negative-timeout)", flush=True)
    except BaseException as exception:
        summary["error"] = str(exception)
        print("FAIL: " + str(exception), file=sys.stderr, flush=True)
        raise
    finally:
        if child is not None:
            child.close()
            if child.log.exists():
                try:
                    shutil.copyfile(child.log, evidence / child.log.name)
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
    parser.add_argument("--loom", default="", help="Loom source checkout with the activation-token failover (PR #60/#61 or later)")
    parser.add_argument("--inject-invalid-tokens", default="", help="N2/N4: comma list of expired,not_yet_valid,wrong_node,wrong_owner,wrong_unit,bad_nonce,zero_generation,wrong_protocol")
    parser.add_argument("--negative-timeout-millis", type=int, default=0, help="N7: run node-b alone with this standby wait timeout (1000..60000) and expect timeout/failed exit")
    parser.add_argument("--dual-standby", action="store_true", help="N5: start a second standby JVM (node-b2, same node-id/token path) and assert exactly one activates")
    parser.add_argument("--coordinator-down", action="store_true", help="N6: stop the coordinator before failover and assert fail-closed/no READY")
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
    if args.dual_standby and args.inject_invalid_tokens:
        parser.error("--dual-standby cannot be combined with --inject-invalid-tokens")
    if args.coordinator_down and (args.inject_invalid_tokens or args.dual_standby):
        parser.error("--coordinator-down cannot be combined with --inject-invalid-tokens/--dual-standby")
    if args.negative_timeout_millis:
        if args.inject_invalid_tokens or args.dual_standby or args.coordinator_down:
            parser.error("--negative-timeout-millis cannot be combined with other negative modes")
        if args.loom:
            parser.error("--negative-timeout-millis does not use --loom")
        run_negative_timeout(args)
    else:
        if not args.loom:
            parser.error("--loom is required unless --negative-timeout-millis is used")
        run(args)


if __name__ == "__main__":
    main()
