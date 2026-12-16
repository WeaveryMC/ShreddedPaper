#!/usr/bin/env python3
"""Bounded real multi-machine control-plane preflight over SSH.

This script deliberately stops before world setup, Minecraft server JVMs, game
forwards, and real clients. It validates SSH access, deploys only disposable
Loom control binaries and identities, starts the coordinator and both sidecars,
and by default exercises RegionControlProbe acquire/renew/release. That probe
is a control utility, not a Minecraft JVM or real client.

Sidecar gRPC listeners remain on remote loopback. Real lease probes run with a
disposable Java classpath on each node's own loopback; no forwarded gRPC channel
is needed. With --control-mode ssh, the coordinator likewise stays on VPS loopback and
each node uses its outbound SSH control relay. These fixed relays are not NAT
traversal, host failover, shared world storage, or an automatic HA layer.

Remote processes reuse the runner's setsid/PGID helpers. Only the recorded,
run-marked group with PID == PGID == SID is signalled; no name matching is used.
One-time remote directories are removed and their absence is verified. SSH
passwords come only from SSHPASS or VPS_SSHPASS/NODE_SSHPASS. Split secrets use
fresh 0600 files and sshpass -f, never command-line values or repository files.

The summary distinguishes control-sidecars from control-lease-probe. PASS is
emitted only after exact process-group cleanup, verified remote-root removal,
and removal of the local temporary directory.
"""
import argparse
from contextlib import ExitStack
import importlib.util
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile

SCRIPT_DIR = Path(__file__).resolve().parent
BINARY_NAMES = ("loom-coordinator", "loom-sidecar", "loom-transport")
NODES = ("node-a", "node-b")
LEASE_RENEWAL_ROUNDS = 1
LEASE_REGIONS = 9
LEASE_PROBE_TIMEOUT = 120
MAX_PROBE_LOG_BYTES = 1 << 20


def load_runner():
    """Load existing helpers without starting the acceptance path."""
    path = SCRIPT_DIR / "test_real_player_multimachine.py"
    spec = importlib.util.spec_from_file_location(
        "_loom_control_preflight_runner", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load the multi-machine helpers from {path}")
    module = importlib.util.module_from_spec(spec)
    previous_bytecode = sys.dont_write_bytecode
    previous_module = sys.modules.get(spec.name)
    sys.dont_write_bytecode = True
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous_bytecode
        if previous_module is None:
            sys.modules.pop(spec.name, None)
        else:
            sys.modules[spec.name] = previous_module
    return module


RUNNER = load_runner()
GAMEPLAY = RUNNER.GAMEPLAY
REGION = RUNNER.REGION
MigrationError = RUNNER.MigrationError
require = RUNNER.require


def safe_error(error, limit=4000):
    """Bound diagnostics and defensively remove every supported SSH secret."""
    text = str(error)
    for name in ("VPS_SSHPASS", "NODE_SSHPASS", "SSHPASS"):
        secret = os.environ.get(name)
        if secret:
            text = text.replace(secret, "<redacted>")
    return text[-limit:]


def read_log_tail(path, limit=MAX_PROBE_LOG_BYTES):
    """Read only a bounded suffix of a probe log."""
    with Path(path).open("rb") as source:
        source.seek(0, os.SEEK_END)
        size = source.tell()
        source.seek(max(0, size - limit))
        data = source.read(limit)
    return data.decode("utf-8", "replace")


def new_cleanup_state():
    return {"roots": {}, "remote": {}, "local": {}, "probe": {}}


def new_summary(args):
    """Start unverified; cleanup and lease success are never inferred."""
    return {
        "schema_version": 1,
        "status": "FAIL",
        "stage": "not_started",
        "scope": "control-preflight",
        "control_mode": args.control_mode,
        "control_port": 0,
        "authority": "",
        "coordinator_peer": "",
        "sidecar_grpc": {},
        "artifacts": {},
        "artifact_source": "explicit-directory" if args.binary_dir else "local-build",
        "minecraft_started": False,
        "world_setup_performed": False,
        "real_client_started": False,
        "lease_probe": {"status": "not_run"},
        "cleanup": {"remote_roots_removed": False, "process_groups_stopped": False},
    }


def finalize_cleanup(summary, state):
    """Project facts only after their cleanup operations have returned."""
    roots = list(state["roots"].values())
    remote_groups = list(state["remote"].values())
    local_groups = [*state["local"].values(), *state["probe"].values()]
    summary["cleanup"] = {
        "remote_roots_removed": bool(roots) and all(roots),
        "process_groups_stopped": bool(remote_groups) and all(remote_groups)
            and all(local_groups),
    }
    return summary["cleanup"]


def register_root(stack, host, state):
    state["roots"][host.label] = False

    def cleanup():
        if not getattr(host, "root", ""):
            return
        host.remove_one_time_root()
        # The existing helper returns only after verifying remote absence.
        state["roots"][host.label] = True

    stack.callback(cleanup)


def register_remote_process(stack, process, state):
    state["remote"][process.label] = False

    def cleanup():
        process.stop()
        state["remote"][process.label] = True

    stack.callback(cleanup)


def register_local_forward(stack, forward, state):
    state["local"][forward.label] = False

    def cleanup():
        forward.close()
        state["local"][forward.label] = True

    stack.callback(cleanup)


def prepare_binaries(args, root, summary):
    binaries, source, artifacts = RUNNER.prepare_binaries(args, root)
    summary["artifact_source"] = source
    summary["artifacts"] = artifacts
    return binaries


def build_sidecar_probe_forward_argv(host, local_port, remote_grpc):
    """Build a control-only loopback SSH forward without credential values."""
    RUNNER.validate_port(local_port, "local sidecar probe port")
    remote_port = RUNNER.validate_loopback_address(remote_grpc, "remote sidecar gRPC")
    argv = host.build_argv("true")
    destination = argv[-2]
    argv = argv[:-2]
    argv.extend((
        "-N",
        "-o", "ExitOnForwardFailure=yes",
        "-o", "ServerAliveInterval=15",
        "-o", "ServerAliveCountMax=3",
        "-L", f"127.0.0.1:{local_port}:127.0.0.1:{remote_port}",
        destination,
    ))
    return argv


def lease_probe_command(args, target, node):
    RUNNER.validate_loopback_address(target, "lease probe target")
    require(node in NODES, f"unknown lease probe node: {node}")
    return GAMEPLAY.maven_prefix() + [
        "-q",
        "-f", str(args.loom / "java" / "region-client" / "pom.xml"),
        "test-compile",
        "exec:java",
        f"-Dexec.args={target} {node} integration_preflight_{node} {LEASE_RENEWAL_ROUNDS}",
    ]


def remote_lease_probe_script(args, host, node, target):
    """Run the real Java probe on the node that owns the loopback sidecar."""
    RUNNER.validate_loopback_address(target, "remote lease probe target")
    require(node in NODES, f"unknown lease probe node: {node}")
    classpath = shlex.quote(f"{host.root}/probe-lib/*")
    command = (f"{shlex.quote(args.node_java)} -cp {classpath} "
               f"mc.weavery.loom.region.RegionControlProbe {shlex.quote(target)} "
               f"{shlex.quote(node)} integration_preflight_{shlex.quote(node)} 1")
    inner = (f"echo $$ > {shlex.quote(host.root + '/logs/lease-probe-' + node + '.pid')}\n"
             f"exec {command} > {shlex.quote(host.root + '/logs/lease-probe-' + node + '.log')} 2>&1")
    return RUNNER._setsid_wrapper(inner)


def parse_lease_probe_record(text, node):
    """Require the real probe receipt; exit zero alone is insufficient."""
    records = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped.startswith("{"):
            continue
        try:
            value = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and "node_id" in value:
            records.append(value)
    require(len(records) == 1, f"{node}: expected one lease probe receipt, got {len(records)}")
    record = records[0]
    expected_keys = {"node_id", "epoch", "renewals", "released_regions", "release_rejected"}
    require(set(record) == expected_keys, f"{node}: unexpected lease probe receipt fields")
    require(record["node_id"] == node, f"{node}: lease probe owner mismatch")
    require(type(record["epoch"]) is int and record["epoch"] > 0,
            f"{node}: probe-reported epoch must be positive")
    require(type(record["renewals"]) is int
            and record["renewals"] == LEASE_RENEWAL_ROUNDS,
            f"{node}: lease probe renewal rounds do not match")
    require(type(record["released_regions"]) is int
            and record["released_regions"] == LEASE_REGIONS,
            f"{node}: lease probe did not release the complete footprint")
    # This field is a constant in RegionControlProbe, not a negative-RPC receipt.
    require(record["release_rejected"] is True,
            f"{node}: unrecognized lease probe receipt")
    return record


def node_probe_result(node, record):
    """Record one unretried high-level invocation of the nine-Region probe."""
    # These are not per-RPC counts: the probe covers nine Regions and its
    # LeaseCoordinator may also renew in the background.
    return {
        "status": "PASS",
        "resource": f"integration_preflight_{node}:0:0",
        "owner": node,
        "probe_reported_epoch": record["epoch"],
        "operations": ["acquire", "renew", "release"],
        "attempts": {"acquire": 1, "renew": 1, "release": 1},
    }


def run_lease_probe(args, root, node, target, state):
    if getattr(args, "node_java", None) is not None:
        return run_remote_lease_probe(args, root, state["hosts"][node], node, target, state)
    """Run one bounded control probe and always reap its exact local PGID."""
    command = lease_probe_command(args, target, node)
    label = f"lease-probe-{node}"
    log = root / "logs" / f"{label}.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    state["probe"][label] = False
    process = GAMEPLAY.GradleProcess(command, log, args.loom)
    try:
        try:
            code = process.wait(LEASE_PROBE_TIMEOUT)
        except subprocess.TimeoutExpired as error:
            raise MigrationError(f"{node}: acquire/renew/release probe timed out") from error
        finally:
            process.close()
        state["probe"][label] = True
    except BaseException:
        process.close()
        raise
    text = read_log_tail(log)
    if code != 0:
        raise MigrationError(
            f"{node}: acquire/renew/release probe exited {code}: "
            + safe_error(GAMEPLAY.tail(text, 80)))
    return node_probe_result(node, parse_lease_probe_record(text, node))


def run_remote_lease_probe(args, root, host, node, target, state):
    """Use a disposable Java classpath on the remote node, never a forwarded gRPC channel."""
    stage = root / "staging" / f"probe-lib-{node}"
    shutil.copytree(args.probe_lib, stage)
    host.push_tree(stage, f"{host.root}/probe-lib")
    process = host.launch_process(
        f"lease-probe-{node}", remote_lease_probe_script(args, host, node, target),
        f"{host.root}/logs/lease-probe-{node}.log",
        f"{host.root}/logs/lease-probe-{node}.pid", None,
        root / "logs" / f"lease-probe-{node}.log")
    register_remote_process(state["stack"], process, state)
    try:
        RUNNER.read_remote_startup(process.console, LEASE_PROBE_TIMEOUT)
        text = process.console.text()
        require(RUNNER.wait_remote_pid_gone(host, process.remote_pid, LEASE_PROBE_TIMEOUT),
                f"{node}: remote lease probe did not exit")
        result = node_probe_result(node, parse_lease_probe_record(text, node))
    except BaseException:
        process.stop()
        raise
    process.stop()
    return result



def _copy_executable(source, destination):
    shutil.copyfile(source, destination)
    os.chmod(destination, 0o755)


def _copy_private(source, destination):
    shutil.copyfile(source, destination)
    os.chmod(destination, 0o600)


def run(args, root, summary, state):
    """Run only SSH/control stages; never enter the gameplay path."""
    (root / "keys").mkdir(parents=True, exist_ok=True)
    (root / "logs").mkdir(parents=True, exist_ok=True)
    binaries = prepare_binaries(args, root, summary)
    keys, _ = REGION.worker_identities(binaries, root / "keys")
    coordinator_peer = RUNNER.peer_id_of(binaries["loom-transport"], keys["coordinator"])
    summary["coordinator_peer"] = coordinator_peer
    expected_peers = {
        node: RUNNER.peer_id_of(binaries["loom-transport"], keys[node]) for node in NODES
    }
    worker_pairs = [f"{node}={peer}" for node, peer in expected_peers.items()]

    session = RUNNER.create_ssh_session(root)
    if session.use_password and shutil.which("sshpass") is None:
        raise MigrationError("SSH password authentication requires sshpass")
    require(args.control_mode != "ssh" or session.use_password,
            "--control-mode ssh requires SSHPASS or split VPS/NODE password credentials")
    vps = RUNNER.SshHost(session, "vps", args.vps_ssh_host, args.vps_ssh_user,
                         args.vps_ssh_port)
    session.vps = vps
    node_a = RUNNER.SshHost(session, "node-a", args.node_a_ssh_host, args.node_ssh_user,
                            args.node_ssh_port)
    node_b = RUNNER.SshHost(session, "node-b", args.node_b_ssh_host, args.node_ssh_user,
                            args.node_ssh_port)
    hosts = (vps, node_a, node_b)

    with ExitStack() as stack:
        state["stack"] = stack
        for host in hosts:
            register_root(stack, host, state)
            host.create_one_time_root()
            print(f"preflight stage=ssh host={host.label} root=created", flush=True)

        for host in hosts:
            host.run(
                "for c in tar setsid mktemp kill awk sleep sed tr tail wc rm cat chmod; do "
                "command -v \"$c\" >/dev/null || { echo missing:$c; exit 9; }; done",
                timeout=RUNNER.SSH_QUICK_TIMEOUT)
            host.run("test -r /proc/self/stat", timeout=RUNNER.SSH_QUICK_TIMEOUT)
        if args.control_mode == "ssh":
            for host in (node_a, node_b):
                host.run(
                    "for c in ssh python3; do command -v \"$c\" >/dev/null || "
                    "{ echo missing:$c; exit 9; }; done",
                    timeout=RUNNER.SSH_QUICK_TIMEOUT)

        staging = root / "staging"
        deploy_vps = staging / "deploy-vps"
        (deploy_vps / "bin").mkdir(parents=True)
        (deploy_vps / "keys").mkdir()
        _copy_executable(binaries["loom-coordinator"], deploy_vps / "bin" / "loom-coordinator")
        _copy_private(keys["coordinator"], deploy_vps / "keys" / "coordinator.key")
        vps.push_tree(deploy_vps, vps.root)
        RUNNER._make_remote_directories(vps, "logs")

        for host, node in ((node_a, "node-a"), (node_b, "node-b")):
            deploy = staging / f"deploy-{node}"
            (deploy / "bin").mkdir(parents=True)
            (deploy / "keys").mkdir()
            _copy_executable(binaries["loom-sidecar"], deploy / "bin" / "loom-sidecar")
            _copy_private(keys[node], deploy / "keys" / f"{node}.key")
            host.push_tree(deploy, host.root)
            RUNNER._make_remote_directories(host, "logs")
        print("preflight stage=deploy artifacts=control-only", flush=True)

        control_port = RUNNER.choose_control_port(hosts, args.control_port, args.control_mode)
        if args.control_mode == "quic-v1":
            listen = f"/ip4/0.0.0.0/udp/{control_port}/quic-v1"
        elif args.control_mode == "tcp":
            listen = f"/ip4/0.0.0.0/tcp/{control_port}"
        else:
            listen = f"/ip4/127.0.0.1/tcp/{control_port}"
        coordinator = vps.launch_process(
            "coordinator",
            RUNNER.coordinator_script(
                f"{vps.root}/bin/loom-coordinator", f"{vps.root}/keys/coordinator.key",
                f"{vps.root}/leases", f"{vps.root}/worldstore",
                f"{vps.root}/player-sessions", listen, worker_pairs,
                f"{vps.root}/logs/coordinator.log", f"{vps.root}/logs/coordinator.pid"),
            f"{vps.root}/logs/coordinator.log", f"{vps.root}/logs/coordinator.pid", None,
            root / "logs" / "coordinator.log")
        register_remote_process(stack, coordinator, state)
        coordinator_record = RUNNER.read_remote_startup(
            coordinator.console, RUNNER.SSH_COMMAND_TIMEOUT)
        require(coordinator_record.get("node_id") == coordinator_peer,
                "coordinator startup peer does not match the local identity")
        control_port = RUNNER.parse_control_plane_port(coordinator_record, args.control_mode)
        require(args.control_port == 0 or args.control_port == control_port,
                f"coordinator started on port {control_port}, expected {args.control_port}")
        authority = RUNNER.authority_multiaddr(
            args.vps_domain, control_port, coordinator_peer, args.control_mode)
        summary["control_port"] = control_port
        summary["authority"] = authority
        print("preflight stage=coordinator startup=validated", flush=True)

        if args.control_mode == "ssh":
            for host in (node_a, node_b):
                forward = host.launch_process(
                    f"control-forward-{host.label}",
                    RUNNER.prepare_local_forward(host, session, control_port, vps),
                    f"{host.root}/logs/control-forward.log",
                    f"{host.root}/logs/control-forward.pid", None,
                    root / "logs" / f"control-forward-{host.label}.log")
                register_remote_process(stack, forward, state)
            for host in (node_a, node_b):
                RUNNER.wait_remote_tcp(host, control_port)
            print("preflight stage=control_forward relay=fixed-ssh", flush=True)

        for host, node in ((node_a, "node-a"), (node_b, "node-b")):
            sidecar = host.launch_process(
                f"{node}-sidecar",
                RUNNER.sidecar_script(
                    f"{host.root}/bin/loom-sidecar", f"{host.root}/keys/{node}.key",
                    node, authority, "/ip4/127.0.0.1/udp/0/quic-v1",
                    f"{host.root}/checkpoints", "127.0.0.1:0", worker_pairs,
                    f"{host.root}/logs/{node}-sidecar.log",
                    f"{host.root}/logs/{node}-sidecar.pid"),
                f"{host.root}/logs/{node}-sidecar.log",
                f"{host.root}/logs/{node}-sidecar.pid", None,
                root / "logs" / f"{node}-sidecar.log")
            register_remote_process(stack, sidecar, state)
            record = RUNNER.read_remote_startup(sidecar.console, RUNNER.SSH_COMMAND_TIMEOUT)
            summary["sidecar_grpc"][node] = RUNNER.parse_sidecar_startup(
                record, expected_peers[node])
        summary["stage"] = "control-sidecars"
        print("preflight stage=sidecars startup=validated", flush=True)

        if args.skip_lease_probe:
            print("preflight stage=lease_probe status=not_run reason=user-skip", flush=True)
            return

        state["hosts"] = {"node-a": node_a, "node-b": node_b}
        if getattr(args, "node_java", None) is not None:
            probe_targets = {node: summary["sidecar_grpc"][node] for node in NODES}
        else:
            local_ports = GAMEPLAY.discover_free_tcp_ports(2)
            probe_targets = {}
            for host, node, local_port in zip((node_a, node_b), NODES, local_ports):
                forward = RUNNER.LocalForward(
                    f"lease-probe-forward-{node}",
                    build_sidecar_probe_forward_argv(
                        host, local_port, summary["sidecar_grpc"][node]),
                    root / "logs" / f"lease-probe-forward-{node}.log")
                register_local_forward(stack, forward, state)
                RUNNER.wait_local_forward(local_port)
                probe_targets[node] = f"127.0.0.1:{local_port}"

        observations = {}
        for node in NODES:
            observations[node] = run_lease_probe(
                args, root, node, probe_targets[node], state)
            print(f"preflight stage=lease_probe node={node} "
                  "acquire=observed renew=observed release=observed", flush=True)
        summary["lease_probe"] = {
            "status": "PASS",
            "nodes": observations,
            "release_reject_check": {
                "status": "not_run",
                "reason": "probe field is constant; no rejection RPC observed",
            },
        }
        summary["stage"] = "control-lease-probe"
    # ExitStack has now stopped exact PGIDs and verified one-time root removal.


def build_parser():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--vps-ssh-host", required=True)
    parser.add_argument("--vps-ssh-user", default="root")
    parser.add_argument("--vps-ssh-port", type=int, default=22)
    parser.add_argument("--vps-domain", required=True)
    parser.add_argument("--node-a-ssh-host", required=True)
    parser.add_argument("--node-b-ssh-host", required=True)
    parser.add_argument("--node-ssh-user", required=True)
    parser.add_argument("--node-ssh-port", type=int, default=22)
    parser.add_argument("--loom", type=lambda value: Path(value).resolve(),
                        default=SCRIPT_DIR.parent / "loom-control-protocol")
    parser.add_argument("--binary-dir", type=lambda value: Path(value).resolve(),
                        help="reuse three control binaries instead of building")
    parser.add_argument("--node-java",
                        help="remote JDK Java executable for the node-local lease probe")
    parser.add_argument("--probe-lib", type=lambda value: Path(value).resolve(),
                        help="disposable directory containing the RegionControlProbe classpath")
    parser.add_argument("--binary-hash", action="append", default=[],
                        help="pin every reused binary with NAME=SHA256; repeat for all three")
    parser.add_argument("--control-port", type=int, default=0)
    parser.add_argument("--control-mode", choices=("quic-v1", "tcp", "ssh"), default="quic-v1")
    parser.add_argument("--skip-lease-probe", action="store_true",
                        help="stop after sidecars; record lease_probe.status=not_run")
    parser.add_argument("--summary-json", type=lambda value: Path(value).resolve(),
                        help="write the exact final summary outside the temporary root")
    return parser


def validate_args(args, parser):
    RUNNER.validate_ssh_host(args.vps_ssh_host, "VPS SSH host")
    RUNNER.validate_ssh_user(args.vps_ssh_user, "VPS SSH user")
    RUNNER.validate_port(args.vps_ssh_port, "VPS SSH port")
    RUNNER.validate_dns_name(args.vps_domain, "VPS dns4 domain")
    RUNNER.validate_ssh_host(args.node_a_ssh_host, "node A SSH host")
    RUNNER.validate_ssh_host(args.node_b_ssh_host, "node B SSH host")
    RUNNER.validate_ssh_user(args.node_ssh_user, "node SSH user")
    RUNNER.validate_port(args.node_ssh_port, "node SSH port")
    RUNNER.validate_port(args.control_port, "coordinator control port", allow_zero=True)
    require(len({args.vps_ssh_host, args.node_a_ssh_host, args.node_b_ssh_host}) == 3,
            "the VPS, node A, and node B SSH hosts must be distinct")
    RUNNER.parse_binary_hashes(args.binary_hash)
    require(not args.binary_hash or args.binary_dir is not None,
            "--binary-hash requires --binary-dir")
    if args.binary_dir is not None:
        require(args.binary_dir.is_dir(), f"binary directory is missing: {args.binary_dir}")
    else:
        require((args.loom / "cmd" / "loom-coordinator").is_dir(),
                f"Loom control-plane repository is missing: {args.loom}")
    for tool in ("ssh", "scp"):
        if shutil.which(tool) is None:
            parser.error(f"{tool} is required on this host")
    if args.binary_dir is None and shutil.which("go") is None:
        parser.error("go is required on this host when --binary-dir is absent")
    if not args.skip_lease_probe:
        require(args.node_java is not None, "--node-java is required for the node-local lease probe")
        RUNNER.validate_absolute_remote_path(args.node_java, "remote lease probe Java")
        require(args.probe_lib is not None and args.probe_lib.is_dir(),
                "--probe-lib must contain the disposable RegionControlProbe classpath")
        require((args.probe_lib / "loom-region-client-0.1.0-SNAPSHOT.jar").is_file(),
                "--probe-lib is missing loom-region-client-0.1.0-SNAPSHOT.jar")


def write_summary(path, summary):
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(summary, sort_keys=True, separators=(",", ":")) + "\n"
    descriptor, temporary = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as output:
            output.write(payload)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def emit_summary(summary):
    if summary["status"] == "PASS" and not all(summary["cleanup"].values()):
        raise MigrationError("refusing to emit PASS with incomplete cleanup")
    payload = json.dumps(summary, sort_keys=True, separators=(",", ":"))
    if summary["status"] == "PASS":
        print("PASS: real multi-machine control preflight", flush=True)
    else:
        print("FAIL: real multi-machine control preflight", flush=True)
    print(f'  stage: {summary["stage"]}; scope: {summary["scope"]}', flush=True)
    print("  no world setup, Minecraft server JVM, real client, NAT traversal, or HA claim",
          flush=True)
    print(f"LOOM_EVIDENCE_JSON:{payload}", flush=True)


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    validate_args(args, parser)
    summary = new_summary(args)
    state = new_cleanup_state()
    root = None
    failure = None
    try:
        with tempfile.TemporaryDirectory(prefix="loom-control-preflight-") as directory:
            root = Path(directory)
            run(args, root, summary, state)
        finalize_cleanup(summary, state)
        require(not root.exists(), "local preflight temporary directory still exists")
        require(all(summary["cleanup"].values()),
                "control preflight cleanup was not completely verified")
        summary["status"] = "PASS"
    except Exception as error:
        failure = safe_error(error)
        finalize_cleanup(summary, state)
        summary["status"] = "FAIL"
        summary["error"] = failure
    write_summary(args.summary_json, summary)
    emit_summary(summary)
    return 1 if failure is not None else 0


if __name__ == "__main__":
    raise SystemExit(main())
