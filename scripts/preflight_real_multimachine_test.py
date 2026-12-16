#!/usr/bin/env python3
"""Pure-local tests for the real control preflight; no SSH, Go, Java, or client."""
import argparse
from contextlib import ExitStack, redirect_stdout
import importlib.util
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
PEERS = {
    "coordinator": "12D3KooW" + "A" * 22,
    "node-a": "12D3KooW" + "B" * 22,
    "node-b": "12D3KooW" + "C" * 22,
}


def load_preflight():
    spec = importlib.util.spec_from_file_location(
        "_loom_control_preflight_under_test", SCRIPT_DIR / "preflight_real_multimachine.py")
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load the control preflight")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


PREFLIGHT = load_preflight()
RUNNER = PREFLIGHT.RUNNER


def receipt(node="node-a", epoch=7):
    return {
        "node_id": node,
        "epoch": epoch,
        "renewals": 1,
        "released_regions": 9,
        "release_rejected": True,
    }


def receipt_text(node="node-a", epoch=7):
    return "Maven control utility\n" + json.dumps(receipt(node, epoch)) + "\n"


class ProbeContractTest(unittest.TestCase):
    def test_receipt_is_strict_and_epoch_is_only_probe_reported(self):
        record = PREFLIGHT.parse_lease_probe_record(receipt_text(), "node-a")
        result = PREFLIGHT.node_probe_result("node-a", record)
        self.assertEqual(result["probe_reported_epoch"], 7)
        self.assertNotIn("epoch", result)
        self.assertEqual(result["operations"], ["acquire", "renew", "release"])
        self.assertEqual(result["attempts"], {"acquire": 1, "renew": 1, "release": 1})
        self.assertEqual(result["resource"], "integration_preflight_node-a:0:0")

    def test_bad_or_duplicate_receipts_are_rejected(self):
        invalid = []
        for key, value in (("node_id", "node-b"), ("epoch", 0), ("renewals", 0),
                           ("released_regions", 8), ("release_rejected", False)):
            record = receipt()
            record[key] = value
            invalid.append(json.dumps(record))
        invalid.extend(("not json", json.dumps(receipt()) + "\n" + json.dumps(receipt())))
        for text in invalid:
            with self.subTest(text=text):
                with self.assertRaises(RUNNER.MigrationError):
                    PREFLIGHT.parse_lease_probe_record(text, "node-a")

    def test_command_has_loopback_resource_and_no_secret(self):
        args = SimpleNamespace(loom=Path("/tmp/loom"))
        secret = "never-in-argv"
        with mock.patch.dict(os.environ, {"SSHPASS": secret}), \
                mock.patch.object(PREFLIGHT.GAMEPLAY, "maven_prefix", return_value=["mvn"]):
            command = PREFLIGHT.lease_probe_command(args, "127.0.0.1:45000", "node-a")
        joined = shlex.join(command)
        self.assertNotIn(secret, joined)
        self.assertIn("127.0.0.1:45000 node-a integration_preflight_node-a 1", joined)
        self.assertNotIn("paperclip", joined)

    def test_non_loopback_probe_target_is_rejected(self):
        args = SimpleNamespace(loom=Path("/tmp/loom"))
        with self.assertRaises(RUNNER.MigrationError):
            PREFLIGHT.lease_probe_command(args, "192.0.2.1:50051", "node-a")

    def test_probe_forward_preserves_both_loopback_endpoints(self):
        class Host:
            def build_argv(self, command):
                return ["sshpass", "-f", "/tmp/0600-file", "ssh", "user@node", command]

        argv = PREFLIGHT.build_sidecar_probe_forward_argv(Host(), 46000, "127.0.0.1:50051")
        self.assertEqual(argv[-1], "user@node")
        self.assertNotIn("true", argv)
        self.assertIn("127.0.0.1:46000:127.0.0.1:50051", argv)
        self.assertNotIn("password", argv)
        with self.assertRaises(RUNNER.MigrationError):
            PREFLIGHT.build_sidecar_probe_forward_argv(Host(), 46000, "0.0.0.0:50051")

    def test_remote_probe_uses_node_loopback_and_disposable_classpath(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            probe_lib = root / "probe-lib"
            probe_lib.mkdir()
            (probe_lib / "loom-region-client-0.1.0-SNAPSHOT.jar").write_bytes(b"probe")
            args = SimpleNamespace(node_java="/usr/bin/java", probe_lib=probe_lib)
            state = PREFLIGHT.new_cleanup_state()
            host = SimpleNamespace(root="/home/user/loom-multimachine.AbC123", pushed=[])
            process = SimpleNamespace(
                label="lease-probe-node-a", remote_pid="/tmp/probe.pid", stopped=False,
                console=SimpleNamespace(text=lambda: receipt_text()))
            process.stop = lambda: setattr(process, "stopped", True)
            host.push_tree = lambda local, remote: host.pushed.append((local, remote))
            host.launch_process = lambda *args: process
            state["hosts"] = {"node-a": host}
            with ExitStack() as stack:
                state["stack"] = stack
                with mock.patch.object(RUNNER, "read_remote_startup", return_value=receipt()), \
                        mock.patch.object(RUNNER, "wait_remote_pid_gone", return_value=True):
                    result = PREFLIGHT.run_lease_probe(args, root, "node-a", "127.0.0.1:45000", state)
            self.assertEqual(result["status"], "PASS")
            self.assertTrue(process.stopped)
            self.assertEqual(host.pushed[0][1], "/home/user/loom-multimachine.AbC123/probe-lib")
            self.assertIn("probe-lib/*", PREFLIGHT.remote_lease_probe_script(args, host, "node-a", "127.0.0.1:45000"))
            self.assertNotIn("mvn", PREFLIGHT.remote_lease_probe_script(args, host, "node-a", "127.0.0.1:45000"))

    def test_single_failed_probe_is_not_retried_or_reported_as_pass(self):
        instances = []

        class FailedProcess:
            def __init__(self, command, log, cwd):
                self.log = log
                self.closed = False
                instances.append(self)
                log.write_text("UNAVAILABLE: control unavailable")

            def wait(self, timeout):
                return 1

            def close(self):
                self.closed = True

        args = SimpleNamespace(loom=Path("/tmp/loom"))
        state = PREFLIGHT.new_cleanup_state()
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(PREFLIGHT, "lease_probe_command", return_value=["probe"]), \
                mock.patch.object(PREFLIGHT.GAMEPLAY, "GradleProcess", FailedProcess):
            with self.assertRaises(RUNNER.MigrationError):
                PREFLIGHT.run_lease_probe(
                    args, Path(directory), "node-a", "127.0.0.1:45000", state)
        self.assertEqual(len(instances), 1)
        self.assertTrue(instances[0].closed)
        self.assertTrue(state["probe"]["lease-probe-node-a"])


class CleanupContractTest(unittest.TestCase):
    def test_pending_or_failed_cleanup_is_never_inferred(self):
        summary = {"cleanup": {}}
        state = PREFLIGHT.new_cleanup_state()
        state["roots"] = {"vps": True, "node-a": False}
        state["remote"] = {"coordinator": True, "node-a-sidecar": False}
        state["local"] = {"forward": True}
        cleanup = PREFLIGHT.finalize_cleanup(summary, state)
        self.assertEqual(set(cleanup), {"remote_roots_removed", "process_groups_stopped"})
        self.assertFalse(cleanup["remote_roots_removed"])
        self.assertFalse(cleanup["process_groups_stopped"])

    def test_root_and_remote_callbacks_mark_only_after_return(self):
        events = []

        class Host:
            label = "vps"
            root = "/home/user/loom-multimachine.AbC123"
            def remove_one_time_root(self):
                events.append("root-removed")

        class Process:
            label = "coordinator"
            def stop(self):
                events.append("group-stopped")

        state = PREFLIGHT.new_cleanup_state()
        with ExitStack() as stack:
            PREFLIGHT.register_root(stack, Host(), state)
            PREFLIGHT.register_remote_process(stack, Process(), state)
            self.assertFalse(state["roots"]["vps"])
            self.assertFalse(state["remote"]["coordinator"])
        self.assertEqual(events, ["group-stopped", "root-removed"])
        self.assertTrue(state["roots"]["vps"])
        self.assertTrue(state["remote"]["coordinator"])

    def test_root_creation_failure_after_assignment_is_cleaned(self):
        events = []

        class FailingHost:
            label = "node-a"

            def __init__(self):
                self.root = ""

            def create_one_time_root(self):
                self.root = "/home/user/loom-multimachine.AbC123"
                raise RUNNER.MigrationError("injected writable probe failure")

            def remove_one_time_root(self):
                events.append(self.root)
                self.root = ""

        host = FailingHost()
        state = PREFLIGHT.new_cleanup_state()
        with self.assertRaisesRegex(RUNNER.MigrationError, "writable probe failure"):
            with ExitStack() as stack:
                PREFLIGHT.register_root(stack, host, state)
                host.create_one_time_root()
        self.assertEqual(events, ["/home/user/loom-multimachine.AbC123"])
        self.assertTrue(state["roots"]["node-a"])

    def test_root_creation_failure_before_assignment_stays_unverified(self):
        events = []

        class FailingHost:
            label = "vps"
            root = ""

            def create_one_time_root(self):
                raise RUNNER.MigrationError("injected invalid root")

            def remove_one_time_root(self):
                events.append("unsafe removal")

        host = FailingHost()
        state = PREFLIGHT.new_cleanup_state()
        with self.assertRaisesRegex(RUNNER.MigrationError, "invalid root"):
            with ExitStack() as stack:
                PREFLIGHT.register_root(stack, host, state)
                host.create_one_time_root()
        self.assertEqual(events, [])
        self.assertFalse(state["roots"]["vps"])


class FakeConsole:
    def __init__(self, name):
        self.name = name


class FakeProcess:
    next_pgid = 41000

    def __init__(self, host, label, console):
        self.host = host
        self.label = label
        self.console = console
        self.pgid = FakeProcess.next_pgid
        FakeProcess.next_pgid += 1
        self.remote_pid = "unused"
        self.stopped = False
        host.processes.append(self)

    def stop(self):
        self.stopped = True


class FakeHost:
    instances = []

    def __init__(self, session, label, ssh_host, ssh_user, ssh_port):
        self.session = session
        self.label = label
        self.ssh_host = ssh_host
        self.ssh_user = ssh_user
        self.ssh_port = ssh_port
        self.root = ""
        self.processes = []
        self.deployments = []
        self.commands = []
        self.removed = False
        FakeHost.instances.append(self)

    def create_one_time_root(self):
        self.root = "/home/user/loom-multimachine.AbC123"

    def remove_one_time_root(self):
        self.removed = True
        self.root = ""

    def run(self, command, **kwargs):
        self.commands.append(command)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    def push_tree(self, local_directory, remote_directory):
        files = [path.name for path in Path(local_directory).rglob("*") if path.is_file()]
        self.deployments.append(files)
        self.assert_control_files(files)

    @staticmethod
    def assert_control_files(files):
        if any(name == "paperclip.jar" for name in files):
            raise AssertionError("game artifact entered control preflight")

    def launch_process(self, label, script, remote_log, remote_pid, remote_fifo, local_log):
        return FakeProcess(self, label, FakeConsole(label))

    def build_argv(self, command):
        return ["ssh", f"{self.ssh_user}@{self.ssh_host}", command]


class FakeLocalForward:
    instances = []

    def __init__(self, label, command, log_path):
        self.label = label
        self.command = command
        self.closed = False
        FakeLocalForward.instances.append(self)

    def close(self):
        self.closed = True


class OrchestrationTest(unittest.TestCase):
    def setUp(self):
        FakeHost.instances = []
        FakeLocalForward.instances = []

    def args(self, root, binary_dir, skip):
        return SimpleNamespace(
            control_mode="quic-v1", control_port=41000, binary_dir=binary_dir,
            vps_ssh_host="vps.example.com", vps_ssh_user="root", vps_ssh_port=22,
            vps_domain="vps.example.com", node_a_ssh_host="a.example.com",
            node_b_ssh_host="b.example.com", node_ssh_user="loom", node_ssh_port=22,
            loom=root / "loom", skip_lease_probe=skip, binary_hash=[])

    def fake_startup(self, console, timeout):
        if console.name == "coordinator":
            return {
                "node_id": PEERS["coordinator"],
                "listen_addresses": ["/ip4/0.0.0.0/udp/41000/quic-v1"],
            }
        node = console.name.removesuffix("-sidecar")
        return {"node_id": PEERS[node], "grpc_address":
                "127.0.0.1:" + ("51001" if node == "node-a" else "51002")}

    def fake_identities(self, binaries, root):
        keys = {}
        for name in PEERS:
            path = root / f"{name}.key"
            path.write_text("disposable-test-key")
            keys[name] = path
        return keys, []

    def execute(self, skip, probe_side_effect=None, node_java=None):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            binary_dir = base / "provided-bin"
            binary_dir.mkdir()
            for name in PREFLIGHT.BINARY_NAMES:
                path = binary_dir / name
                path.write_bytes(("binary-" + name).encode())
                path.chmod(0o755)
            root = base / "work"
            root.mkdir()
            args = self.args(base, binary_dir, skip)
            args.node_java = node_java
            args.probe_lib = base if node_java is not None else None
            summary = PREFLIGHT.new_summary(args)
            state = PREFLIGHT.new_cleanup_state()
            self.last_summary = summary
            self.last_state = state
            session = SimpleNamespace(use_password=False, vps=None)

            def peer_id(binary, identity):
                return PEERS[Path(identity).stem]

            with ExitStack() as patches:
                for target, attribute, value in (
                    (RUNNER, "create_ssh_session", lambda unused: session),
                    (RUNNER, "SshHost", FakeHost),
                    (RUNNER, "LocalForward", FakeLocalForward),
                    (RUNNER, "peer_id_of", peer_id),
                    (RUNNER, "read_remote_startup", self.fake_startup),
                    (RUNNER, "wait_local_forward", lambda port: True),
                    (PREFLIGHT.REGION, "worker_identities", self.fake_identities),
                    (PREFLIGHT.GAMEPLAY, "discover_free_tcp_ports", lambda count: (52001, 52002)),
                ):
                    patches.enter_context(mock.patch.object(target, attribute, value))
                for attribute in ("render_remote_setup_server", "server_script"):
                    patches.enter_context(mock.patch.object(
                        RUNNER, attribute, side_effect=AssertionError(attribute)))
                patches.enter_context(mock.patch.object(
                    PREFLIGHT.GAMEPLAY, "ClientProcess",
                    side_effect=AssertionError("real client")))
                if probe_side_effect is not None:
                    patches.enter_context(mock.patch.object(
                        PREFLIGHT, "run_lease_probe", side_effect=probe_side_effect))
                PREFLIGHT.run(args, root, summary, state)
            return summary, state

    def test_sidecar_only_slice_never_enters_gameplay(self):
        summary, state = self.execute(skip=True)
        self.assertEqual(summary["stage"], "control-sidecars")
        self.assertEqual(summary["lease_probe"], {"status": "not_run"})
        self.assertEqual(summary["artifact_source"], "explicit-directory")
        self.assertEqual(set(summary["sidecar_grpc"]), {"node-a", "node-b"})
        self.assertEqual(set(summary["artifacts"]), set(PREFLIGHT.BINARY_NAMES))
        self.assertFalse(summary["world_setup_performed"])
        self.assertFalse(summary["minecraft_started"])
        self.assertFalse(summary["real_client_started"])
        self.assertEqual(summary["coordinator_peer"], PEERS["coordinator"])
        self.assertEqual(FakeLocalForward.instances, [])
        self.assertTrue(all(host.removed for host in FakeHost.instances))
        self.assertTrue(all(process.stopped for host in FakeHost.instances
                            for process in host.processes))
        self.assertFalse(summary["cleanup"]["remote_roots_removed"])
        cleanup = PREFLIGHT.finalize_cleanup(summary, state)
        self.assertTrue(all(cleanup.values()))

    def test_real_probe_results_advance_stage_and_close_probe_forwards(self):
        def probe(args, root, node, target, state):
            return PREFLIGHT.node_probe_result(node, receipt(node))

        summary, state = self.execute(skip=False, probe_side_effect=probe)
        self.assertEqual(summary["stage"], "control-lease-probe")
        self.assertEqual(summary["lease_probe"]["status"], "PASS")
        self.assertEqual(summary["lease_probe"]["release_reject_check"]["status"], "not_run")
        self.assertNotIn("epoch", summary["lease_probe"]["nodes"]["node-a"])
        self.assertEqual(summary["lease_probe"]["nodes"]["node-b"]["probe_reported_epoch"], 7)
        self.assertEqual(len(FakeLocalForward.instances), 2)
        self.assertTrue(all(item.closed for item in FakeLocalForward.instances))
        self.assertTrue(all(PREFLIGHT.finalize_cleanup(summary, state).values()))

    def test_real_probe_uses_named_remote_hosts(self):
        calls = []
        def probe(args, root, node, target, state):
            calls.append(node)
            return PREFLIGHT.node_probe_result(node, receipt(node))
        summary, state = self.execute(skip=False, probe_side_effect=probe, node_java="/usr/bin/java")
        self.assertEqual(summary["stage"], "control-lease-probe")
        self.assertEqual(calls, ["node-a", "node-b"])
        self.assertEqual(set(state["hosts"]), {"node-a", "node-b"})
        self.assertEqual(FakeLocalForward.instances, [])
        self.assertTrue(all(PREFLIGHT.finalize_cleanup(summary, state).values()))

    def test_partial_probe_never_advances_or_skips_cleanup(self):
        calls = []

        def probe(args, root, node, target, state):
            calls.append(node)
            if node == "node-b":
                raise RUNNER.MigrationError("injected release failure")
            return PREFLIGHT.node_probe_result(node, receipt(node))

        with self.assertRaisesRegex(RUNNER.MigrationError, "injected release failure"):
            self.execute(skip=False, probe_side_effect=probe)
        self.assertEqual(calls, ["node-a", "node-b"])
        self.assertEqual(self.last_summary["stage"], "control-sidecars")
        self.assertEqual(self.last_summary["lease_probe"], {"status": "not_run"})
        self.assertEqual(self.last_summary["status"], "FAIL")
        self.assertTrue(all(host.removed for host in FakeHost.instances))
        self.assertTrue(all(process.stopped for host in FakeHost.instances
                            for process in host.processes))
        self.assertTrue(all(item.closed for item in FakeLocalForward.instances))

    def test_explicit_binaries_need_no_loom_source_or_go_for_sidecar_only(self):
        with tempfile.TemporaryDirectory() as directory:
            args = self.args(Path(directory), Path(directory), True)
            parser = argparse.ArgumentParser()
            with mock.patch.object(
                    PREFLIGHT.shutil, "which",
                    side_effect=lambda tool: None if tool == "go" else f"/bin/{tool}"):
                PREFLIGHT.validate_args(args, parser)


class SummaryTest(unittest.TestCase):
    def test_atomic_summary_and_canonical_stdout_match(self):
        args = SimpleNamespace(control_mode="ssh", binary_dir=None)
        summary = PREFLIGHT.new_summary(args)
        summary["status"] = "PASS"
        summary["stage"] = "control-sidecars"
        summary["cleanup"] = {"remote_roots_removed": True, "process_groups_stopped": True}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "summary.json"
            PREFLIGHT.write_summary(path, summary)
            written = json.loads(path.read_text())
        output = io.StringIO()
        with redirect_stdout(output):
            PREFLIGHT.emit_summary(summary)
        lines = output.getvalue().splitlines()
        self.assertEqual(lines[0], "PASS: real multi-machine control preflight")
        marker = "LOOM_EVIDENCE_JSON:"
        evidence = next(line for line in lines if line.startswith(marker))
        self.assertEqual(json.loads(evidence[len(marker):]), written)
        self.assertEqual(summary["scope"], "control-preflight")
        self.assertEqual(summary["cleanup"],
                         {"remote_roots_removed": True, "process_groups_stopped": True})

    def test_emit_rejects_pass_with_unverified_cleanup(self):
        args = SimpleNamespace(control_mode="quic-v1", binary_dir=None)
        summary = PREFLIGHT.new_summary(args)
        summary["status"] = "PASS"
        summary["stage"] = "control-sidecars"
        output = io.StringIO()
        with self.assertRaisesRegex(RUNNER.MigrationError, "incomplete cleanup"), \
                redirect_stdout(output):
            PREFLIGHT.emit_summary(summary)
        self.assertEqual(output.getvalue(), "")

    def test_safe_error_redacts_all_supported_passwords(self):
        with mock.patch.dict(os.environ, {
            "SSHPASS": "one-secret", "VPS_SSHPASS": "two-secret", "NODE_SSHPASS": "three-secret"
        }):
            text = PREFLIGHT.safe_error("one-secret two-secret three-secret")
        self.assertNotIn("secret", text)
        self.assertEqual(text.count("<redacted>"), 3)


class MainTest(unittest.TestCase):
    def test_pass_is_written_only_after_local_temp_removal_and_cleanup(self):
        observed = {}
        with tempfile.TemporaryDirectory() as directory:
            output_path = Path(directory) / "summary.json"
            args = SimpleNamespace(control_mode="quic-v1", binary_dir=Path(directory),
                                   summary_json=output_path)
            parser = mock.Mock()
            parser.parse_args.return_value = args

            def fake_run(args, root, summary, state):
                observed["root"] = root
                observed["status_during_run"] = summary["status"]
                self.assertTrue(root.exists())
                summary["stage"] = "control-sidecars"
                state["roots"]["vps"] = True
                state["remote"]["coordinator"] = True

            with mock.patch.object(PREFLIGHT, "build_parser", return_value=parser), \
                    mock.patch.object(PREFLIGHT, "validate_args"), \
                    mock.patch.object(PREFLIGHT, "run", side_effect=fake_run), \
                    redirect_stdout(io.StringIO()):
                code = PREFLIGHT.main([])
            written = json.loads(output_path.read_text())
        self.assertEqual(code, 0)
        self.assertEqual(observed["status_during_run"], "FAIL")
        self.assertFalse(observed["root"].exists())
        self.assertEqual(written["status"], "PASS")
        self.assertTrue(all(written["cleanup"].values()))

    def test_run_failure_writes_fail_and_never_prints_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            output_path = Path(directory) / "summary.json"
            args = SimpleNamespace(control_mode="quic-v1", binary_dir=Path(directory),
                                   summary_json=output_path)
            parser = mock.Mock()
            parser.parse_args.return_value = args

            def fake_run(args, root, summary, state):
                summary["stage"] = "control-sidecars"
                state["roots"]["vps"] = True
                state["remote"]["coordinator"] = False
                raise RUNNER.MigrationError("injected cleanup failure")

            output = io.StringIO()
            with mock.patch.object(PREFLIGHT, "build_parser", return_value=parser), \
                    mock.patch.object(PREFLIGHT, "validate_args"), \
                    mock.patch.object(PREFLIGHT, "run", side_effect=fake_run), \
                    redirect_stdout(output):
                code = PREFLIGHT.main([])
            written = json.loads(output_path.read_text())
        self.assertEqual(code, 1)
        self.assertEqual(written["status"], "FAIL")
        self.assertIn("injected cleanup failure", written["error"])
        self.assertFalse(written["cleanup"]["process_groups_stopped"])
        self.assertIn("FAIL: real multi-machine control preflight", output.getvalue())
        self.assertNotIn("PASS: real multi-machine control preflight", output.getvalue())


if __name__ == "__main__":
    unittest.main()
