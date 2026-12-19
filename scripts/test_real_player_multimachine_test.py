#!/usr/bin/env python3
"""Pure-local contract tests for the real multi-machine migration runner.

No test invokes SSH, Java, Go, Gradle, Minecraft, a real control plane, or a
remote host.  Only the standard library, fake host objects, temporary files,
and in-memory tar streams are used.
"""
import importlib.util
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
from unittest import mock
from types import SimpleNamespace
from contextlib import ExitStack, redirect_stdout

SCRIPT_DIR = Path(__file__).resolve().parent
PLAYER = "LoomMigrateA"
PLAYER_UUID = "3f2504e0-4f89-11d3-9a0c-0305e82c3301"
TRANSFER_ID = "0123456789abcdef0123456789abcdef"
CHECKSUM = "a" * 64
PEER_ID = "12D3KooWABCDEFGHJKLMNPQRSTUVWXYZ"
TARGET_PORT = 25566
MARKER = "/home/user/loom-multimachine.AbC123"


def load_runner():
    spec = importlib.util.spec_from_file_location(
        "_loom_multimachine_runner_under_test",
        SCRIPT_DIR / "test_real_player_multimachine.py")
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load the multimachine runner")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


RUNNER = load_runner()
MIGRATION = RUNNER.MIGRATION


def event(kind, side="A", **fields):
    return MIGRATION.Event(kind, side, fields)


def happy_events():
    return [
        event("client_ready", "C", name=PLAYER, uuid=PLAYER_UUID),
        event("client_placed", "C", name=PLAYER, x="12808", y="101", z="12804"),
        event("migration_sealed", player=PLAYER_UUID, transferId=TRANSFER_ID, epoch="2",
              target="node-b", checksum=CHECKSUM),
        event("migration_target_ready", "B", player=PLAYER_UUID,
              transferId=TRANSFER_ID, epoch="2"),
        event("migration_committed", player=PLAYER_UUID, transferId=TRANSFER_ID,
              epoch="2"),
        event("migration_transfer_sent", player=PLAYER_UUID,
              transferId=TRANSFER_ID, epoch="2", host="127.0.0.1",
              port=str(TARGET_PORT)),
        event("transfer_request", "C", name=PLAYER, uuid=PLAYER_UUID, session="1",
              host="127.0.0.1", port=str(TARGET_PORT)),
        event("transfer_connect", "C", name=PLAYER, uuid=PLAYER_UUID, session="2",
              host="127.0.0.1", port=str(TARGET_PORT), intent="transfer"),
        event("migration_admitted", "B", player=PLAYER_UUID,
              transferId=TRANSFER_ID, epoch="2", transferred="true"),
        event("b_player_joined", "B", name=PLAYER),
        event("client_reconnected", "C", name=PLAYER, uuid=PLAYER_UUID, session="2"),
        event("transferred_ready", "C", name=PLAYER, uuid=PLAYER_UUID, session="2",
              x="13318.5", y="101.0", z="12804.5"),
        event("migration_source_released", player=PLAYER_UUID,
              transferId=TRANSFER_ID),
        event("a_player_left", name=PLAYER),
        event("transferred_placed", "C", name=PLAYER, uuid=PLAYER_UUID, session="2",
              x="13320", y="101", z="12804"),
        event("client_disconnected", "C", name=PLAYER, uuid=PLAYER_UUID, session="2"),
        event("b_player_left", "B", name=PLAYER),
    ]


def tar_bytes(members):
    """Build an in-memory tar from a list of (name, data) or (name, TarInfo)."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        for name, payload in members:
            if isinstance(payload, tarfile.TarInfo):
                archive.addfile(payload)
                continue
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))
    return buffer.getvalue()


class NormalTimelineTest(unittest.TestCase):
    def expectation(self):
        return MIGRATION.MigrationExpectation(player_uuid=PLAYER_UUID,
                                              target_port=TARGET_PORT)

    def test_complete_normal_handoff_is_reused_without_recovery(self):
        summary = MIGRATION.validate_migration_events(happy_events(),
                                                      self.expectation())
        self.assertNotIn("recovery_admitted", summary["timeline"])
        for first, second in (
                ("migration_sealed", "migration_target_ready"),
                ("migration_target_ready", "migration_committed"),
                ("migration_committed", "migration_transfer_sent"),
                ("migration_transfer_sent", "migration_admitted")):
            self.assertLess(summary["timeline"].index(first),
                            summary["timeline"].index(second))

    def test_normal_handoff_cannot_be_replaced_by_plain_login(self):
        events = happy_events()
        admitted = next(item for item in events
                        if item.kind == "migration_admitted")
        admitted.fields["transferred"] = "false"
        with self.assertRaises(MIGRATION.MigrationError):
            MIGRATION.validate_migration_events(events, self.expectation())

    def test_commit_before_target_ready_is_rejected(self):
        events = happy_events()
        ready = next(item for item in events
                     if item.kind == "migration_target_ready")
        committed = next(item for item in events
                         if item.kind == "migration_committed")
        events.remove(ready)
        events.insert(events.index(committed) + 1, ready)
        for index, record in enumerate(events, 1):
            record.order = index
        with self.assertRaises(MIGRATION.MigrationError):
            MIGRATION.validate_migration_events(events, self.expectation())

    def test_client_restart_and_wrong_forward_port_are_rejected(self):
        for kind, field, value in (
                ("transfer_connect", "session", "3"),
                ("transfer_connect", "intent", "login"),
                ("transfer_request", "port", str(TARGET_PORT + 1))):
            with self.subTest(kind=kind, field=field):
                events = happy_events()
                record = next(item for item in events if item.kind == kind)
                record.fields[field] = value
                with self.assertRaises(MIGRATION.MigrationError):
                    MIGRATION.validate_migration_events(events, self.expectation())


class RecoveryContractTest(unittest.TestCase):
    def line(self, **overrides):
        fields = dict(player=PLAYER_UUID, transferId=TRANSFER_ID, epoch="2",
                      checksum=CHECKSUM, resumed="true")
        fields.update(overrides)
        return RUNNER.RECOVERY_ADMITTED_TOKEN + " " + " ".join(
            f"{key}={value}" for key, value in fields.items())

    def expectation(self):
        return RUNNER.RecoveryExpectation(PLAYER_UUID, TRANSFER_ID, 2, CHECKSUM)

    def test_recovery_token_is_strict_and_separate_from_normal_admission(self):
        record = RUNNER.parse_recovery_event(self.line(), self.expectation())
        self.assertEqual(record.kind, "recovery_admitted")
        self.assertEqual(record.side, "B")
        self.assertIsNone(MIGRATION.parse_server_event("B", self.line()))

    def test_recovery_rejects_false_and_bad_credentials(self):
        cases = (
            self.line(resumed="false"),
            self.line(resumed="yes"),
            self.line(epoch="two"),
            self.line(checksum="b" * 64),
            self.line(transferId="XYZ"),
            self.line(player="not-a-uuid"),
            RUNNER.RECOVERY_ADMITTED_TOKEN + " player=" + PLAYER_UUID,
        )
        for line in cases:
            with self.subTest(line=line):
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.parse_recovery_event(line, self.expectation())

    def test_post_join_waits_require_session_three(self):
        source = (SCRIPT_DIR / "test_real_player_multimachine.py").read_text()
        self.assertIn("uuid={player_uuid} session=3", source)
        self.assertIn("session_three_login", source)
        self.assertIn("session_three_reconnected", source)
        self.assertIn("session_three_ready", source)

    def test_recovery_server_parser_accepts_side_and_line(self):
        line = ("LOOM_PLAYER_MIGRATION_RECOVERY_ADMITTED player=" + PLAYER_UUID
                + " transferId=" + TRANSFER_ID + " epoch=2 checksum=" + "a" * 64
                + " resumed=true")
        self.assertEqual(RUNNER.parse_recovery_server_event("B", line).kind,
                         "recovery_admitted")
        self.assertIsNone(RUNNER.parse_recovery_server_event("B", "Starting org.bukkit.craftbukkit.Main"))

    def test_recovery_without_expectation_validates_the_record_format(self):
        record = RUNNER.parse_recovery_event(self.line())
        self.assertEqual(record.fields["resumed"], "true")
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.parse_recovery_event(self.line(resumed="false"))

    def test_recovery_rejects_other_valid_credentials(self):
        cases = (
            {"player": "0f8fad5b-d9cb-469f-a165-70867728950e"},
            {"transferId": "fedcba9876543210fedcba9876543210"},
            {"epoch": "3"},
            {"checksum": "b" * 64},
        )
        for overrides in cases:
            with self.subTest(overrides=overrides):
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.parse_recovery_event(self.line(**overrides),
                                                self.expectation())


class SyntheticFailureWindowMatrixTest(unittest.TestCase):
    def setUp(self):
        self.cases = {case["name"]: case for case in RUNNER.SYNTHETIC_TRANSFER_FAILURE_MATRIX}

    def evidence(self, case):
        identity = {"actor": case["actor"], "player": PLAYER_UUID,
                    "transferId": TRANSFER_ID, "epoch": 2, "checksum": CHECKSUM}
        return {
            "recorded": dict(identity), "initial": dict(identity), "retry": dict(identity),
            "events": [MIGRATION.event(kind.split(":", 1)[1], kind.split(":", 1)[0], {})
                       for kind in case["expected"]],
            "after_failure": dict(case["after_failure"]),
            "after_retry": dict(case["after_retry"]),
            "cleanup_assertions": dict(case["cleanup_assertions"]), "process_crash": False}

    def assertRejected(self, case, evidence):
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.validate_synthetic_failure_window(case["name"], evidence)

    def test_four_windows_are_valid_synthetic_contracts_only(self):
        self.assertEqual(set(self.cases), {
            "mark-before-persistence", "mark-after-persistence-response-loss",
            "join-before-persistence", "join-after-persistence-response-loss"})
        for case in self.cases.values():
            with self.subTest(window=case["name"]):
                summary = RUNNER.validate_synthetic_failure_window(
                    case["name"], self.evidence(case))
                self.assertEqual(summary["validation_scope"], "synthetic-contract-only")
                self.assertFalse(summary["process_crash_validated"])
                self.assertFalse(summary["real_cleanup_proven"])

    def test_missing_duplicate_reordered_and_forbidden_events_are_rejected(self):
        for case in self.cases.values():
            for index, expected in enumerate(case["expected"]):
                with self.subTest(window=case["name"], mutation="missing", expected=expected):
                    evidence = self.evidence(case)
                    evidence["events"].pop(index)
                    self.assertRejected(case, evidence)
                with self.subTest(window=case["name"], mutation="duplicate", expected=expected):
                    evidence = self.evidence(case)
                    evidence["events"].append(evidence["events"][index])
                    self.assertRejected(case, evidence)
            with self.subTest(window=case["name"], mutation="reordered"):
                evidence = self.evidence(case)
                evidence["events"].reverse()
                self.assertRejected(case, evidence)
            for kind in case["forbidden"]:
                with self.subTest(window=case["name"], forbidden=kind):
                    evidence = self.evidence(case)
                    evidence["events"].append(event(kind, "A"))
                    self.assertRejected(case, evidence)

    def test_wrong_intent_and_every_identity_drift_are_rejected(self):
        replacements = {
            "actor": "node-c", "player": "0f8fad5b-d9cb-469f-a165-70867728950e",
            "transferId": "fedcba9876543210fedcba9876543210", "epoch": 3,
            "checksum": "b" * 64}
        for case in self.cases.values():
            for field, replacement in replacements.items():
                for labels in (("retry",), ("initial", "retry")):
                    with self.subTest(window=case["name"], field=field, labels=labels):
                        evidence = self.evidence(case)
                        for label in labels:
                            evidence[label][field] = replacement
                        self.assertRejected(case, evidence)
        intents = (
            ("join-before-persistence", "control:prepare_transfer_retry", "control:prepare_login"),
            ("join-after-persistence-response-loss", "control:prepare_login",
             "control:prepare_transfer_retry"))
        for name, expected, wrong in intents:
            with self.subTest(window=name, intent="wrong"):
                case = self.cases[name]
                evidence = self.evidence(case)
                evidence["events"] = [event(wrong.split(":", 1)[1], wrong.split(":", 1)[0])
                                        if f"{record.side}:{record.kind}" == expected else record
                                        for record in evidence["events"]]
                self.assertRejected(case, evidence)

    def test_state_cleanup_and_process_crash_contradictions_are_rejected(self):
        for case in self.cases.values():
            for phase in ("after_failure", "after_retry"):
                for key, wanted in case[phase].items():
                    with self.subTest(window=case["name"], phase=phase, field=key):
                        evidence = self.evidence(case)
                        if isinstance(wanted, bool):
                            evidence[phase][key] = not wanted
                        elif isinstance(wanted, int):
                            evidence[phase][key] = wanted + 1
                        else:
                            evidence[phase][key] = "CORRUPT"
                        self.assertRejected(case, evidence)
            for key in case["cleanup_assertions"]:
                with self.subTest(window=case["name"], cleanup=key):
                    evidence = self.evidence(case)
                    evidence["cleanup_assertions"][key] = False
                    self.assertRejected(case, evidence)
            with self.subTest(window=case["name"], crash=True):
                evidence = self.evidence(case)
                evidence["process_crash"] = True
                self.assertRejected(case, evidence)


class StaticSafetyContractTest(unittest.TestCase):
    def test_ssh_host_keeps_process_and_file_methods(self):
        for method in ("launch_process", "pull_files", "existing_files", "region_directory"):
            self.assertTrue(callable(getattr(RUNNER.SshHost, method)), method)

    def text(self):
        return (SCRIPT_DIR / "test_real_player_multimachine.py").read_text()

    def test_no_environment_specific_hosts_credentials_or_jdk(self):
        text = self.text()
        for forbidden in (
                "193.134.209.37", "26666.et.net", "29663.et.net",
                "29084.et.net", "29478.et.net", "loom-jdk25-m4-",
                "/var/services/homes/jimo", "jimo"):
            with self.subTest(forbidden=forbidden):
                self.assertNotIn(forbidden, text)

    def test_only_loopback_and_wildcard_ipv4_literals_are_embedded(self):
        literals = set(re.findall(r"\b\d{1,3}(?:\.\d{1,3}){3}\b", self.text()))
        self.assertEqual(literals, {"127.0.0.1", "0.0.0.0"})

    def test_no_name_based_process_matching_or_host_configuration(self):
        text = self.text()
        for forbidden in (r"\bpkill\b", r"\bkillall\b", r"\bsystemctl\b",
                          r"\biptables\b", r"\bnft\b", r"\bdocker\b",
                          r"easytier-cli"):
            with self.subTest(forbidden=forbidden):
                self.assertIsNone(re.search(forbidden, text))

    def test_split_credentials_use_role_files_with_no_secret_in_argv(self):
        with tempfile.TemporaryDirectory(prefix="loom-split-ssh-test-") as directory:
            root = Path(directory)
            with mock.patch.dict(os.environ, {
                    "VPS_SSHPASS": "dummy-vps-secret", "NODE_SSHPASS": "dummy-node-secret"}):
                session = RUNNER.create_ssh_session(root)
            self.assertEqual(session.password_files["vps"].stat().st_mode & 0o777, 0o600)
            self.assertEqual(session.password_files["nodes"].stat().st_mode & 0o777, 0o600)
            vps = RUNNER.SshHost(session, "vps", "vps.example", "root", 22)
            node = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            vps_argv = RUNNER.build_ssh_argv(session, vps, "true")
            node_argv = RUNNER.build_ssh_argv(session, node, "true")
            self.assertEqual(vps_argv[:3], ["sshpass", "-f", str(session.password_files["vps"])])
            self.assertEqual(node_argv[:3], ["sshpass", "-f", str(session.password_files["nodes"])])
            for secret in ("dummy-vps-secret", "dummy-node-secret"):
                self.assertNotIn(secret, vps_argv)
                self.assertNotIn(secret, node_argv)

    def test_nodes_use_vps_proxy_command_with_separate_password_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            session = RUNNER.SshSession(root / "known", root / "cm", True, {
                "vps": root / "vps-pass", "nodes": root / "node-pass"})
            jump = RUNNER.SshHost(session, "vps", "vps.example", "root", 78)
            session.vps = jump
            node = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            argv = RUNNER.build_ssh_argv(session, node, "true")
            self.assertEqual(argv[:3], ["sshpass", "-f", str(root / "node-pass")])
            option = next(item for item in argv if item.startswith("ProxyCommand="))
            self.assertIn(str(root / "vps-pass"), option)
            self.assertIn("vps.example", option)
            self.assertIn("-W %h:%p", option)
            self.assertIn("-p 78", option)
            self.assertNotIn("dummy-vps-secret", option)
            self.assertNotIn("dummy-node-secret", option)

    def test_document_does_not_claim_nat_or_transparent_failover(self):
        documentation = RUNNER.__doc__.lower()
        self.assertIn("ssh", documentation)
        self.assertIn("not nat", documentation)
        self.assertIn("dns4", documentation)
        self.assertNotIn("transparent ha", documentation)

    def test_gradle_client_is_disposable_and_uses_loopback(self):
        command = MIGRATION.client_command(
            ["gradle", "--no-problems-report"], TARGET_PORT)
        arguments = next(item for item in command if item.startswith("--args="))
        self.assertIn(f"127.0.0.1 {TARGET_PORT} {PLAYER}", arguments)
        self.assertIn("--require-transfer", arguments)
        self.assertIn("--no-daemon", command)
        self.assertIn("--no-configuration-cache", command)

    def test_password_is_only_taken_from_the_environment(self):
        text = self.text()
        self.assertIn("SSHPASS", text)
        self.assertIn("sshpass", text)
        self.assertIn('"-e"', text)
        self.assertNotIn("--password", text)
        self.assertNotIn("SSHPASS=", text)

    def test_remote_root_is_a_new_mktemp_directory_under_home(self):
        text = self.text()
        self.assertIn('mktemp -d "$HOME/{ONE_TIME_PREFIX}.XXXXXX"', text)
        self.assertIn("ONE_TIME_PREFIX", text)
        self.assertIsNone(re.search(r"/home/[a-z]+/loom", text))

    def test_every_wait_is_bounded(self):
        for name in ("SSH_COMMAND_TIMEOUT", "SSH_QUICK_TIMEOUT", "DEPLOY_TIMEOUT",
                     "SERVER_STARTUP_TIMEOUT", "SETUP_STARTUP_TIMEOUT",
                     "SERVER_STOP_TIMEOUT", "GROUP_STOP_GRACE",
                     "FORWARD_READY_TIMEOUT", "PLAYER_FILE_WAIT_TIMEOUT"):
            value = getattr(RUNNER, name)
            self.assertGreater(value, 0, name)
            self.assertLessEqual(value, 3600, name)

    def test_remote_process_groups_are_signalled_only_by_exact_pgid(self):
        text = self.text()
        self.assertIn("kill -{signal_name} -- -{pgid}", text)
        self.assertNotIn("for pid in {exact}", text)
        self.assertIsNone(re.search(r"kill -(?:TERM|KILL) [0-9]", text))
        self.assertIn("pgid_probe_script", text)
        self.assertIn("group_pids_script", text)
        self.assertIn("/proc/$pid/stat", text)
        self.assertNotIn("ps -o pid", text)

    def test_remote_processes_start_with_setsid_and_a_pid_file(self):
        script = RUNNER.server_script("/opt/jdk/bin/java", "/run/paperclip.jar",
                                      "/run/server", "/run/proc", "server-a")
        self.assertIn("setsid sh -c", script)
        self.assertIn("echo $$ >", script)
        self.assertIn("mkfifo", script)
        self.assertIn("exec ", script)
        self.assertIn("/run/paperclip.jar", script)


class SshCommandTest(unittest.TestCase):
    def endpoint(self):
        session = RUNNER.SshSession("/tmp/known_hosts", "/tmp/control", False)
        return session, RUNNER.SshHost(session, "node", "node.example.test",
                                       "operator", 2222)

    def test_ssh_argv_carries_host_user_port_and_control_master(self):
        session, endpoint = self.endpoint()
        argv = RUNNER.build_ssh_argv(session, endpoint, "printf ok")
        self.assertEqual(argv[0], "ssh")
        self.assertEqual(argv[-1], "printf ok")
        self.assertEqual(argv[-2], "operator@node.example.test")
        self.assertIn("2222", argv)
        self.assertIn("ControlMaster=auto", argv)
        self.assertIn("ControlPersist=60", argv)
        self.assertIn("BatchMode=yes", argv)
        self.assertNotIn("sshpass", argv)

    def test_password_mode_uses_sshpass_env_and_never_argv_password(self):
        session = RUNNER.SshSession("/tmp/known_hosts", "/tmp/control", True)
        endpoint = RUNNER.SshHost(session, "node", "node.example.test",
                                  "operator", 22)
        argv = RUNNER.build_ssh_argv(session, endpoint, "true")
        self.assertEqual(argv[:2], ["sshpass", "-e"])
        self.assertIn("BatchMode=no", argv)
        self.assertFalse(any("SSHPASS" in item for item in argv))

    def test_client_forward_is_loopback_to_the_magic_domain(self):
        session, endpoint = self.endpoint()
        argv = RUNNER.build_forward_argv(session, endpoint, 41000,
                                         "node-a.example.test", 30000)
        self.assertIn("-N", argv)
        self.assertIn("ExitOnForwardFailure=yes", argv)
        position = argv.index("-L")
        self.assertEqual(argv[position + 1],
                         "127.0.0.1:41000:node-a.example.test:30000")
        self.assertEqual(argv[-1], "operator@node.example.test")
        self.assertNotIn("ControlMaster=auto", argv)
        self.assertNotIn("ControlPersist=60", argv)
        self.assertFalse(any(item.startswith("ControlPath=") for item in argv))

    def test_reverse_forward_uses_only_loopback_and_secret_file_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            session = RUNNER.SshSession(root / "known", root / "cm", True, {
                "vps": root / "vps-pass", "nodes": root / "node-pass"})
            vps = RUNNER.SshHost(session, "vps", "vps.example", "root", 78)
            vps.root = "/root/loom-multimachine.AbC123"
            session.vps = vps
            node = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            script = RUNNER.build_local_forward_script(node, vps, 11011)
            self.assertIn("-L 127.0.0.1:11011:127.0.0.1:11011", script)
            self.assertIn("vps-askpass", script)
            self.assertIn("vps.example", script)
            self.assertNotIn("exec setsid ssh", script)
            self.assertIn("forward.ssh_config", script)
            self.assertIn("PubkeyAuthentication=no", script)
            self.assertIn("NumberOfPasswordPrompts=1", script)
            self.assertNotIn("SSH_ASKPASS_REQUIRE", script)
            self.assertNotIn("#!/bin/sh\\ncat", script)
            self.assertIn("StrictHostKeyChecking=accept-new", script)
            self.assertNotIn("dummy-vps-secret", script)
            self.assertNotIn("dummy-node-secret", script)

    def test_remote_extraction_changes_to_the_requested_directory(self):
        source = (SCRIPT_DIR / "test_real_player_multimachine.py").read_text()
        self.assertIn("cd {shlex.quote(remote_directory)} && tar -xf", source)

    def test_scp_upload_uses_complete_archive_and_no_stdin_tar(self):
        with tempfile.TemporaryDirectory() as directory:
            archive = Path(directory) / "artifact.tar"
            archive.write_bytes(b"tar")
            session = RUNNER.SshSession("/run/known", "/run/cm", False)
            host = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            host.root = "/run/loom-root"
            argv = RUNNER.build_scp_argv(host, archive, host.root + "/artifact.tar")
            self.assertIn("scp", argv)
            self.assertIn("-O", argv)
            self.assertIn("-P", argv)
            self.assertIn(str(archive), argv)
            self.assertIn("jimo@node.example:/run/loom-root/artifact.tar", argv)
            self.assertNotIn("tar -xf -", argv)

    def test_forward_and_authority_reject_ip_literals(self):
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.authority_multiaddr("127.0.0.1", 5000, "12D3KooExamplePeerIdLongEnough")
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.validate_dns_name("single-label", "domain")


class SshFailureTest(unittest.TestCase):
    def host(self):
        session = RUNNER.SshSession("/tmp/known_hosts", "/tmp/control", False)
        return RUNNER.SshHost(session, "node-a", "node.example.test",
                              "operator", 22)

    def test_nonzero_remote_command_cannot_pass_with_fake_success_output(self):
        completed = subprocess.CompletedProcess(
            ["ssh"], 255, stdout=b"PASS SEALED TARGET_READY ADMITTED\n",
            stderr=b"connection closed\n")
        with mock.patch.object(RUNNER.subprocess, "run", return_value=completed) as run:
            with self.assertRaisesRegex(MIGRATION.MigrationError, "255"):
                self.host().run("printf PASS", timeout=7)
        self.assertEqual(run.call_args.kwargs["timeout"], 7)
        self.assertIs(run.call_args.kwargs["stdin"], subprocess.DEVNULL)

    def test_midcommand_timeout_is_not_a_success(self):
        failure = subprocess.TimeoutExpired(["ssh"], 9,
                                            output=b"TARGET_READY\n")
        with mock.patch.object(RUNNER.subprocess, "run", side_effect=failure):
            with self.assertRaisesRegex(MIGRATION.MigrationError, "timed out after 9s"):
                self.host().run("printf TARGET_READY", timeout=9)

    def test_remote_cleanup_requires_the_root_to_disappear(self):
        host = self.host()
        host.home = "/home/user"
        host.root = MARKER
        responses = iter((
            RUNNER._Completed(0, b"", b""),
            RUNNER._Completed(0, b"", b""),
        ))
        with mock.patch.object(host, "run", side_effect=lambda *args, **kwargs: next(responses)):
            with self.assertRaisesRegex(MIGRATION.MigrationError, "still exists"):
                host.remove_one_time_root()
        self.assertEqual(host.root, MARKER, "a failed cleanup must retain its diagnostic path")

    def test_remote_cleanup_probe_error_is_not_proof_of_absence(self):
        host = self.host()
        host.home = "/home/user"
        host.root = MARKER
        responses = iter((
            RUNNER._Completed(0, b"", b""),
            RUNNER._Completed(255, b"", b"ssh failed"),
        ))
        with mock.patch.object(host, "run", side_effect=lambda *args, **kwargs: next(responses)):
            with self.assertRaisesRegex(MIGRATION.MigrationError, "255|probe|check|verify"):
                host.remove_one_time_root()
        self.assertEqual(host.root, MARKER)

    def test_create_root_writable_failure_immediately_cleans_verified_directory(self):
        host = self.host()
        with mock.patch.object(host, "text", side_effect=["/home/user", MARKER]), \
                mock.patch.object(host, "run", side_effect=[
                    MIGRATION.MigrationError("not writable"),
                    RUNNER._Completed(0, "", ""),
                    RUNNER._Completed(1, "", ""),
                ]) as commands:
            with self.assertRaisesRegex(MIGRATION.MigrationError, "not writable"):
                host.create_one_time_root()
        self.assertEqual(host.root, "")
        self.assertEqual(commands.call_count, 3)
        self.assertIn("rm -rf", commands.call_args_list[1].args[0])
        self.assertIn("test -e", commands.call_args_list[2].args[0])

    def test_invalid_created_path_fails_with_leak_note_and_no_unsafe_delete(self):
        host = self.host()
        with mock.patch.object(host, "text",
                               side_effect=["/home/user", "/home/user/not-a-run-root"]), \
                mock.patch.object(host, "run") as commands:
            with self.assertRaises(MIGRATION.MigrationError) as caught:
                host.create_one_time_root()
        self.assertTrue(any("LEAK" in note for note in caught.exception.__notes__))
        commands.assert_not_called()

    def test_unknown_create_outcome_fails_with_leak_note_and_no_delete(self):
        host = self.host()
        with mock.patch.object(host, "text", side_effect=[
                "/home/user", MIGRATION.MigrationError("SSH outcome unknown")]), \
                mock.patch.object(host, "run") as commands:
            with self.assertRaises(MIGRATION.MigrationError) as caught:
                host.create_one_time_root()
        self.assertTrue(any("unverified" in note and "LEAK" in note
                            for note in caught.exception.__notes__))
        commands.assert_not_called()

    def test_run_registers_cleanup_before_root_creation(self):
        source = (SCRIPT_DIR / "test_real_player_multimachine.py").read_text()
        callback = source.index("stack.callback(_cleanup_remote, host)")
        create = source.index("host.create_one_time_root()")
        self.assertLess(callback, create)


class ValidationTest(unittest.TestCase):
    def test_dns4_names(self):
        self.assertEqual(RUNNER.validate_dns_name("node-a.example.test", "domain"),
                         "node-a.example.test")
        for bad in ("", "node", "10.0.0.1", "/dns4/x/udp/1", "a b.test",
                    "UPPER.example.test", "a..test"):
            with self.subTest(bad=bad):
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.validate_dns_name(bad, "domain")

    def test_one_time_directory_must_be_under_home(self):
        self.assertEqual(
            RUNNER.validate_one_time_directory("/home/user", MARKER), MARKER)
        for bad in ("/home/user/other.abcdef", "/home/user/loom-multimachine.",
                    "/home/other/loom-multimachine.abc123",
                    "/home/user/../loom-multimachine.abc123", "relative/abc"):
            with self.subTest(bad=bad):
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.validate_one_time_directory("/home/user", bad)

    def test_remote_root_itself_is_not_an_escape(self):
        root = "/home/user/loom-multimachine.AbC123"
        self.assertEqual(RUNNER.validate_remote_child(root, root), root)
        self.assertEqual(RUNNER.validate_remote_child(root, root + "/server"), root + "/server")
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.validate_remote_child(root, root + "-other")

    def test_remote_child_paths_cannot_escape(self):
        root = "/home/user/loom-multimachine.abc123"
        self.assertEqual(RUNNER.validate_remote_child(root, root + "/server"),
                         root + "/server")
        for bad in ("/home/user", root + "/../escape", "/tmp/x"):
            with self.subTest(bad=bad):
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.validate_remote_child(root, bad)

    def test_loopback_and_sidecar_startup(self):
        self.assertEqual(RUNNER.validate_loopback_address("127.0.0.1:5000", "gRPC"),
                         5000)
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.validate_loopback_address("0.0.0.0:5000", "gRPC")
        record = {"node_id": "12D3KooPeer", "grpc_address": "127.0.0.1:5000"}
        self.assertEqual(RUNNER.parse_sidecar_startup(record, "12D3KooPeer"),
                         "127.0.0.1:5000")
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.parse_sidecar_startup(record, "12D3KooOther")

    def test_ssh_control_plane_port_and_loopback_authority(self):
        self.assertEqual(RUNNER.authority_multiaddr("vps.example", 11011, PEER_ID, "tcp"),
                         "/dns4/vps.example/tcp/11011/p2p/" + PEER_ID)
        self.assertEqual(RUNNER.authority_multiaddr("vps.example", 11011, PEER_ID, "ssh"),
                         "/ip4/127.0.0.1/tcp/11011/p2p/" + PEER_ID)
        self.assertEqual(RUNNER.parse_control_plane_port(
            {"listen_addresses": ["/ip4/127.0.0.1/tcp/11011"]}, "ssh"), 11011)

    def test_control_plane_port_and_authority_multiaddr(self):
        startup = {"node_id": "12D3KooPeer",
                   "listen_addresses": ["/ip4/0.0.0.0/udp/54321/quic-v1"]}
        self.assertEqual(RUNNER.parse_control_plane_port(startup), 54321)
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.parse_control_plane_port({"listen_addresses": ["/ip4/0.0.0.0/tcp/1"]})
        self.assertEqual(
            RUNNER.authority_multiaddr("vps.example.test", 54321,
                                       "12D3KooWABCDEFGHJKLMNPQRSTUVWXYZ"),
            "/dns4/vps.example.test/udp/54321/quic-v1/p2p/"
            "12D3KooWABCDEFGHJKLMNPQRSTUVWXYZ")

    def test_port_discovery_script_is_exact_and_bounded(self):
        script = RUNNER.discover_port_script(30000, attempts=20)
        self.assertIn("/proc/net/tcp", script)
        self.assertIn("printf '%04X'", script)
        self.assertIn("awk", script)
        self.assertIn("port=$((port + 1))", script)
        self.assertIn("i -lt 20", script)
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.discover_port_script(30000, attempts=0)


class LaunchScriptTest(unittest.TestCase):
    def test_coordinator_script_uses_dns4_authority_inputs(self):
        script = RUNNER.coordinator_script(
            "/run/loom-coordinator", "/run/coordinator.key", "/run/leases",
            "/run/worldstore", "/run/player-sessions",
            "/ip4/0.0.0.0/udp/0/quic-v1", ["node-a=peer-a", "node-b=peer-b"],
            "/run/coordinator.log", "/run/coordinator.pid")
        self.assertIn("serve-region-authority", script)
        self.assertIn("--player-session-store", script)
        self.assertIn("--listen /ip4/0.0.0.0/udp/0/quic-v1", script)
        self.assertIn("--allow-worker node-a=peer-a", script)
        self.assertIn("setsid sh -c", script)
        self.assertIn("echo $$ >", script)

    def test_sidecar_script_enables_player_sessions_on_loopback_grpc(self):
        script = RUNNER.sidecar_script(
            "/run/loom-sidecar", "/run/node-a.key", "node-a",
            "/dns4/vps.example.test/udp/54321/quic-v1/p2p/peer",
            "/ip4/127.0.0.1/udp/0/quic-v1", "/run/checkpoints",
            "127.0.0.1:0", ["node-a=peer-a"], "/run/sidecar.log",
            "/run/sidecar.pid")
        self.assertIn("--player-sessions", script)
        self.assertIn("--authority /dns4/vps.example.test", script)
        self.assertIn("--grpc 127.0.0.1:0", script)
        self.assertIn("--checkpoint-store", script)

    def test_launch_scripts_are_valid_posix_shell(self):
        scripts = (
            RUNNER.coordinator_script(
                "/run/loom-coordinator", "/run/coordinator.key", "/run/leases",
                "/run/worldstore", "/run/player-sessions",
                "/ip4/0.0.0.0/udp/0/quic-v1", ["node-a=peer-a"],
                "/run/coordinator.log", "/run/coordinator.pid"),
            RUNNER.sidecar_script(
                "/run/loom-sidecar", "/run/node-a.key", "node-a",
                "/dns4/vps.example.test/udp/54321/quic-v1/p2p/peer",
                "/ip4/127.0.0.1/udp/0/quic-v1", "/run/checkpoints",
                "127.0.0.1:0", ["node-a=peer-a"], "/run/sidecar.log",
                "/run/sidecar.pid"),
            RUNNER.server_script("/opt/jdk/bin/java", "/run/paperclip.jar",
                                 "/run/server", "/run/proc", "server-a"),
            RUNNER.discover_port_script(30000),
        )
        for script in scripts:
            with self.subTest(script=script.splitlines()[0]):
                completed = subprocess.run(["sh", "-n"], input=script,
                                           text=True, capture_output=True)
                self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_server_script_keeps_the_console_fifo_writer_open(self):
        script = RUNNER.server_script("/opt/jdk/bin/java", "/run/paperclip.jar",
                                      "/run/server", "/run/proc", "server-a")
        self.assertIn("mkfifo", script)
        self.assertIn("3>", script)
        self.assertIn("< /run/proc/server-a.fifo", script)
        self.assertIn("-XX:ActiveProcessorCount=4", script)
        self.assertIn("mkdir -p /run/server /run/proc", script)


class ProcessLaunchValidationTest(unittest.TestCase):
    def test_large_linux_pid_is_not_mistaken_for_a_port(self):
        self.assertEqual(RUNNER.validate_process_id(3727707, "large PID"), 3727707)
        self.assertIn("pid=3727707", RUNNER.pgid_probe_script(3727707, MARKER))
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.validate_process_id(1, "init PGID")

    def test_launch_validation_failure_attempts_verified_cleanup(self):
        session = RUNNER.SshSession("/run/known", "/run/cm", False)
        host = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
        host.root = "/run/loom-root"
        host.run = mock.Mock(return_value=RUNNER._Completed(0, "3727707", ""))
        host._run_bytes = mock.Mock(return_value=RUNNER._Completed(0, b"", b""))
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(RUNNER, "wait_remote_pgid",
                                   side_effect=MIGRATION.MigrationError("bad pgid")), \
                    mock.patch.object(RUNNER, "stop_remote_process") as stop:
                with self.assertRaises(MIGRATION.MigrationError):
                    host.launch_process("server-a", "true", "/run/log", "/run/pid", None,
                                        Path(directory) / "local.log")
            process = stop.call_args.args[0]
            self.assertEqual(process.pgid, 3727707)
            self.assertEqual(process.remote_pid, "/run/pid")


class BinaryBuildContractTest(unittest.TestCase):
    def test_go_binaries_are_built_without_cgo_for_remote_hosts(self):
        with mock.patch.object(RUNNER.REGION.subprocess, "run") as run:
            RUNNER.REGION.build_binaries(Path("/tmp/loom"), Path("/tmp/bin"))
        self.assertEqual(run.call_count, 3)
        for call in run.call_args_list:
            self.assertEqual(call.kwargs["env"]["CGO_ENABLED"], "0")


class SshTransportRetryTest(unittest.TestCase):
    def test_transient_ssh_failure_is_retried_with_a_bounded_attempt_count(self):
        failures = [RUNNER._Completed(255, b"", b"Connection timed out during banner exchange")]
        with mock.patch.object(RUNNER.subprocess, "run", side_effect=failures + [RUNNER._Completed(0, b"ok", b"")]) as run, \
                mock.patch.object(RUNNER.time, "sleep"):
            session = RUNNER.SshSession("/run/known", "/run/cm", False)
            host = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            result = host._run_bytes("true", timeout=1)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(run.call_count, 2)

    def test_authentication_failure_is_not_retried(self):
        with mock.patch.object(RUNNER.subprocess, "run",
                               return_value=RUNNER._Completed(5, b"", b"Permission denied")) as run:
            session = RUNNER.SshSession("/run/known", "/run/cm", True)
            host = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            result = host._run_bytes("true", timeout=1)
        self.assertEqual(result.returncode, 5)
        self.assertEqual(run.call_count, 1)


class SshLongTimeoutRetryTest(unittest.TestCase):
    def test_long_read_only_timeout_can_be_retried_explicitly(self):
        with mock.patch.object(RUNNER.subprocess, "run", side_effect=[
                subprocess.TimeoutExpired("ssh", 180),
                RUNNER._Completed(0, b"log", b"")]) as run, mock.patch.object(RUNNER.time, "sleep"):
            session = RUNNER.SshSession("/run/known", "/run/cm", False)
            host = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            result = host._run_bytes("tail log", timeout=180, retry_on_timeout=True)
        self.assertEqual(result.stdout, b"log")
        self.assertEqual(run.call_count, 2)

    def test_tar_transport_error_is_transient_but_other_errors_are_not(self):
        self.assertTrue(RUNNER.is_transient_ssh_failure(
            MIGRATION.MigrationError("tar push failed with 255: Connection timed out during banner exchange")))
        self.assertFalse(RUNNER.is_transient_ssh_failure(
            MIGRATION.MigrationError("tar push failed with 255: Permission denied")))


class SshShortTimeoutRetryTest(unittest.TestCase):
    def test_retry_delay_is_bounded(self):
        self.assertEqual([RUNNER.ssh_retry_delay(value) for value in (1, 2, 3, 100)], [1, 2, 2, 2])
        self.assertEqual(RUNNER.SSH_MAX_ATTEMPTS, 6)

    def test_console_timeout_is_not_retried_or_replayed(self):
        with mock.patch.object(RUNNER.subprocess, "run",
                               side_effect=subprocess.TimeoutExpired("ssh", 60)) as run:
            session = RUNNER.SshSession("/run/known", "/run/cm", False)
            host = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            with self.assertRaises(MIGRATION.MigrationError):
                host.run("printf x > fifo", timeout=60, retry_quick_timeout=False)
        self.assertEqual(run.call_count, 1)

    def test_short_ssh_timeout_is_retried_with_a_bounded_attempt_count(self):
        failures = [subprocess.TimeoutExpired("ssh", 60), subprocess.TimeoutExpired("ssh", 60)]
        with mock.patch.object(RUNNER.subprocess, "run", side_effect=failures + [RUNNER._Completed(0, b"ok", b"")]) as run, \
                mock.patch.object(RUNNER.time, "sleep"):
            session = RUNNER.SshSession("/run/known", "/run/cm", False)
            host = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            result = host._run_bytes("true", timeout=60)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(run.call_count, 3)


class TarSafetyTest(unittest.TestCase):
    def test_relative_path_gate(self):
        self.assertEqual(RUNNER.validate_relative_path("world/players/data/x.dat",
                                                       "member"),
                         "world/players/data/x.dat")
        for bad in ("/etc/passwd", "../escape", "a/../../b", "./a", "a//b",
                    "a\\b", "", "a\x00b", "a/./b"):
            with self.subTest(bad=bad):
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.validate_relative_path(bad, "member")

    def test_extract_tar_accepts_only_the_allowlisted_files(self):
        with tempfile.TemporaryDirectory() as directory:
            data = tar_bytes([("world/players/stats/x.json", b"{}")])
            extracted = RUNNER.extract_tar_bytes(
                data, Path(directory) / "out", {"world/players/stats/x.json"})
            self.assertEqual(extracted, {"world/players/stats/x.json"})
            self.assertEqual(
                (Path(directory) / "out" / "world" / "players" / "stats"
                 / "x.json").read_bytes(), b"{}")

    def test_extract_tar_rejects_escape_unexpected_links_and_missing(self):
        cases = (
            (tar_bytes([("../escape.txt", b"x")]), {"allowed.txt"}),
            (tar_bytes([("/absolute.txt", b"x")]), {"absolute.txt"}),
            (tar_bytes([("extra.txt", b"x")]), {"allowed.txt"}),
            (tar_bytes([("allowed.txt", b"x"), ("allowed.txt", b"y")]),
             {"allowed.txt"}),
            (tar_bytes([]), {"allowed.txt"}),
        )
        for data, allowed in cases:
            with self.subTest(allowed=allowed):
                with tempfile.TemporaryDirectory() as directory:
                    destination = Path(directory) / "out"
                    with self.assertRaises(MIGRATION.MigrationError):
                        RUNNER.extract_tar_bytes(data, destination, allowed)
                    self.assertFalse((Path(directory) / "escape.txt").exists())
        link = tarfile.TarInfo("allowed.txt")
        link.type = tarfile.SYMTYPE
        link.linkname = "/etc/passwd"
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(MIGRATION.MigrationError):
                RUNNER.extract_tar_bytes(tar_bytes([("allowed.txt", link)]),
                                         Path(directory) / "out", {"allowed.txt"})

    def test_member_limits_and_write_stream(self):
        self.assertGreaterEqual(RUNNER.tar_member_limit("x.dat"), 64 << 20)
        self.assertGreaterEqual(RUNNER.tar_member_limit("x.json"), 16 << 20)
        self.assertGreaterEqual(RUNNER.tar_member_limit("r.0.0.mca"), 64 << 20)
        self.assertLess(RUNNER.tar_member_limit("x.bin"), 64 << 20)
        with tempfile.TemporaryDirectory() as directory:
            stage = Path(directory)
            (stage / "logs").mkdir()
            (stage / "logs" / "a.log").write_bytes(b"hello")
            buffer = io.BytesIO()
            RUNNER.write_tar_stream(stage, buffer)
            names = []
            with tarfile.open(fileobj=io.BytesIO(buffer.getvalue())) as archive:
                names = archive.getnames()
            self.assertIn("logs/a.log", names)
            self.assertIn("logs", names)

    def test_write_stream_refuses_symlinks(self):
        with tempfile.TemporaryDirectory() as directory:
            stage = Path(directory)
            (stage / "target").write_text("x")
            os.symlink(stage / "target", stage / "link")
            with self.assertRaises(MIGRATION.MigrationError):
                RUNNER.write_tar_stream(stage, io.BytesIO())

    def test_extract_rejects_hardlinks_and_special_files(self):
        for kind in (tarfile.LNKTYPE, tarfile.FIFOTYPE, tarfile.CHRTYPE):
            with self.subTest(kind=kind):
                member = tarfile.TarInfo("allowed.txt")
                member.type = kind
                member.linkname = "../../outside" if kind == tarfile.LNKTYPE else ""
                with tempfile.TemporaryDirectory() as directory:
                    with self.assertRaises(MIGRATION.MigrationError):
                        RUNNER.extract_tar_bytes(
                            tar_bytes([("allowed.txt", member)]),
                            Path(directory) / "out", {"allowed.txt"})
                    self.assertFalse((Path(directory) / "outside").exists())


class FakePullHost:
    label = "fake-node"
    root = MARKER
    directory = "world/region"

    def __init__(self, tar_data):
        self.tar_data = tar_data
        self.pulled = None

    def region_directory(self, server_directory):
        return self.directory

    def existing_files(self, server_directory, candidates):
        return list(candidates)

    def pull_files(self, server_directory, relative_paths):
        self.pulled = list(relative_paths)
        return self.tar_data


class AuditBundleTest(unittest.TestCase):
    def advancements(self):
        return f"world/players/advancements/{PLAYER_UUID}.json"

    def bundle(self, directory):
        return (f"world/players/data/{PLAYER_UUID}.dat",
                f"world/players/stats/{PLAYER_UUID}.json",
                "world/region/r.0.0.mca")

    def test_bundle_pulls_only_player_triple_and_exact_region_file(self):
        names = (f"world/players/data/{PLAYER_UUID}.dat",
                 f"world/players/stats/{PLAYER_UUID}.json",
                 self.advancements(),
                 "world/region/r.0.0.mca")
        data = tar_bytes([(names[0], b"data"), (names[1], b"{}"),
                          (names[2], b"{}"), (names[3], b"anvil")])
        host = FakePullHost(data)
        with tempfile.TemporaryDirectory() as directory:
            destination = RUNNER.pull_audit_bundle(
                host, "/run/server", PLAYER_UUID, (2, 1),
                Path(directory) / "bundle")
            self.assertEqual(host.pulled, list(names))
            self.assertTrue((Path(destination) / names[0]).is_file())

    def test_bundle_rejects_unexpected_members(self):
        names = (f"world/players/data/{PLAYER_UUID}.dat",
                 f"world/players/stats/{PLAYER_UUID}.json",
                 self.advancements(),
                 "world/region/r.0.0.mca")
        data = tar_bytes([(names[0], b"data"), (names[1], b"{}"),
                          (names[2], b"{}"), (names[3], b"anvil"),
                          ("world/level.dat", b"x")])
        host = FakePullHost(data)
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(MIGRATION.MigrationError):
                RUNNER.pull_audit_bundle(host, "/run/server", PLAYER_UUID,
                                         (2, 1), Path(directory) / "bundle")

    def test_remote_directory_probes_tolerate_absent_candidates(self):
        source = (SCRIPT_DIR / "test_real_player_multimachine.py").read_text()
        self.assertGreaterEqual(source.count("script += \"exit 0\\n\""), 2)

    def test_region_file_names_use_chunk_coordinates(self):
        self.assertEqual(RUNNER.region_file_for((832, 800)), "r.26.25.mca")
        self.assertEqual(RUNNER.region_file_for((800, 800)), "r.25.25.mca")


class FakePgidHost:
    label = "fake-vps"
    root = MARKER

    def __init__(self, stubborn=False):
        self.stubborn = stubborn
        self.scripts = []
        self.terminated = False
        self.killed = False

    def run(self, script, timeout=None, check=True):
        self.scripts.append(script)
        if script.startswith("cat "):
            return RUNNER._Completed(0, "4321", "")
        if "/proc/$pid/stat" in script:
            marker_ok = 1 if MARKER in script else 0
            return RUNNER._Completed(0, f"4321 4321 4321 {marker_ok}\n", "")
        if script.startswith("kill -TERM"):
            self.terminated = True
            return RUNNER._Completed(0, "", "")
        if script.startswith("kill -KILL"):
            self.killed = True
            return RUNNER._Completed(0, "", "")
        return RUNNER._Completed(0, "", "")

    def text(self, script, timeout=None):
        self.scripts.append(script)
        if "/proc/[0-9]*/stat" in script:
            if self.killed:
                return ""
            if self.stubborn:
                return "4321\n"
            return "" if self.terminated else "4321\n"
        return ""

    def _run_bytes(self, script, timeout=None, retry_on_timeout=False):
        self.scripts.append(script)
        if script.startswith("kill -0 -4321"):
            if self.killed:
                alive = False
            elif self.stubborn:
                alive = True
            else:
                alive = not self.terminated
            return RUNNER._Completed(0 if alive else 1, b"", b"")
        return RUNNER._Completed(0, b"", b"")


class FakeConsole:
    def __init__(self):
        self.log = Path("/tmp/fake.log")

    def sync(self):
        return 0


class ProcessGroupTest(unittest.TestCase):
    def test_stop_signals_only_the_recorded_pgid_with_term(self):
        host = FakePgidHost()
        process = RUNNER.RemoteProcess(host, "server-a", 4321, "/run/pid",
                                       FakeConsole())
        process.stop(grace=0.1)
        self.assertTrue(host.terminated)
        self.assertFalse(host.killed)
        joined = "\n".join(host.scripts)
        self.assertIn("kill -TERM -- -4321", joined)
        self.assertNotIn("kill -TERM 4321", joined)
        self.assertNotIn("pkill", joined)

    def test_stubborn_group_falls_back_to_kill(self):
        host = FakePgidHost(stubborn=True)
        process = RUNNER.RemoteProcess(host, "server-a", 4321, "/run/pid",
                                       FakeConsole())
        process.stop(grace=0.05)
        self.assertTrue(host.terminated)
        self.assertTrue(host.killed)
        joined = "\n".join(host.scripts)
        self.assertIn("kill -KILL -- -4321", joined)

    def test_pgid_one_is_never_signalled(self):
        host = FakePgidHost()
        process = RUNNER.RemoteProcess(host, "server-a", 1, "/run/pid",
                                       FakeConsole())
        with self.assertRaises(MIGRATION.MigrationError):
            process.stop(grace=0.1)
        self.assertFalse(host.terminated)

    def test_disappeared_process_group_is_not_signalled_again(self):
        with tempfile.TemporaryDirectory() as directory:
            session = RUNNER.SshSession("/run/known", "/run/cm", False)
            host = RUNNER.SshHost(session, "node-a", "node.example", "jimo", 22)
            host.root = directory
            with mock.patch.object(RUNNER, "remote_group_members", return_value=[]), \
                    mock.patch.object(RUNNER, "group_exists", return_value=False), \
                    mock.patch.object(host, "run") as run:
                self.assertFalse(RUNNER.signal_remote_group(host, 4321, "KILL", "server-a"))
            run.assert_not_called()

    def test_process_group_cleanup_is_idempotent(self):
        host = FakePgidHost()
        process = RUNNER.RemoteProcess(host, "server-a", 4321, "/run/pid",
                                       FakeConsole())
        process.stop(grace=0.1)
        scripts = len(host.scripts)
        process.stop(grace=0.1)
        self.assertEqual(len(host.scripts), scripts)


class FakeLogHost:
    label = "fake-node"

    def __init__(self, content=b""):
        self.content = content
        self.calls = []

    def _run_bytes(self, script, timeout=None, retry_on_timeout=False):
        self.calls.append(script)
        size_check = re.search(r"if \[ \"\$size\" -lt (\d+) \]; then exit 4", script)
        if size_check is not None and len(self.content) < int(size_check.group(1)):
            return RUNNER._Completed(4, b"", b"")
        match = re.search(r"tail -c \+(\d+) ", script)
        start = int(match.group(1)) - 1
        return RUNNER._Completed(0, self.content[start:], b"")


class RemoteLogTest(unittest.TestCase):
    def test_remote_log_mirror_yields_only_complete_lines(self):
        host = FakeLogHost(b"one\ntwo\npart")
        with tempfile.TemporaryDirectory() as directory:
            log = RUNNER.RemoteLog(host, "/run/log", None,
                                   Path(directory) / "mirror.log", "log")
            lines = list(log.lines(0.05, 0))
            self.assertEqual(lines, ["one\n", "two\n"])
            host.content = b"one\ntwo\npartial line\n"
            lines = list(log.lines(0.05, 0))
            self.assertEqual(lines, ["one\n", "two\n", "partial line\n"])

    def test_remote_log_truncation_is_not_silently_accepted(self):
        host = FakeLogHost(b"first generation\n")
        with tempfile.TemporaryDirectory() as directory:
            log = RUNNER.RemoteLog(host, "/run/log", None,
                                   Path(directory) / "mirror.log", "log")
            log.sync()
            host.content = b"new\n"
            with self.assertRaisesRegex(MIGRATION.MigrationError, "truncated|reset|shrank"):
                log.sync()

    def test_wait_remote_pgid_requires_pid_equals_pgid_equals_sid(self):
        host = FakePgidHost()
        self.assertEqual(RUNNER.wait_remote_pgid(host, "/run/pid", MARKER,
                                                 "label", timeout=0.2), 4321)
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.wait_remote_pgid(host, "/run/pid", "/other/marker",
                                    "label", timeout=0.2)

    def test_pgid_probe_scripts_use_proc_and_are_valid_shell(self):
        probe = RUNNER.pgid_probe_script(4321, MARKER)
        group = RUNNER.group_marker_script(4321, MARKER)
        for script in (probe, group):
            self.assertIn("/proc", script)
            self.assertIn("/stat", script)
            self.assertIn("sed 's/^.*) //'", script)
            self.assertIn("tr '", script)
            self.assertNotIn("ps -o", script)
            completed = subprocess.run(["sh", "-n"], input=script, text=True,
                                       capture_output=True)
            self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertIn("/proc/$pid/stat", probe)
        self.assertIn("/proc/[0-9]*/stat", group)
        self.assertIn(MARKER, probe)
        self.assertIn(MARKER, group)

    def test_startup_record_parser_handles_pretty_json(self):
        payload = json.dumps({"node_id": "12D3KooPeer",
                              "listen_addresses": ["/ip4/0.0.0.0/udp/9/quic-v1"]},
                             indent=2)
        class Console:
            name = "coordinator.log"
            def lines(self, seconds, offset=0):
                for line in payload.splitlines(keepends=True):
                    yield line
        record = RUNNER.read_remote_startup(Console(), 1)
        self.assertEqual(record["node_id"], "12D3KooPeer")


class ServerConfigurationTest(unittest.TestCase):
    def test_setup_and_formal_configuration_bind_all_interfaces(self):
        with tempfile.TemporaryDirectory() as directory:
            setup = Path(directory) / "setup"
            RUNNER.render_remote_setup_server(
                setup, "node-a", "127.0.0.1:5000", ["100,100"])
            properties = (setup / "server.properties").read_text()
            self.assertIn("server-ip=0.0.0.0\n", properties)
            self.assertIn("server-port=0\n", properties)
            formal = Path(directory) / "formal"
            RUNNER.render_remote_formal_server(
                formal, "node-a", 30001, "127.0.0.1:5000", ["100,100"])
            properties = (formal / "server.properties").read_text()
            self.assertIn("server-ip=0.0.0.0\n", properties)
            self.assertIn("server-port=30001\n", properties)
            self.assertIn("accepts-transfers=true\n", properties)
            MIGRATION.assert_migration_configuration(formal, "node-a", "100,100")

    def test_player_snapshot_digest_and_no_save_comparison(self):
        with tempfile.TemporaryDirectory() as directory:
            server = Path(directory)
            for relative in RUNNER.player_relative_paths(PLAYER_UUID):
                path = server / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(relative.encode())
            snapshot = MIGRATION.snapshot_player_files(server, PLAYER_UUID)
            self.assertEqual(set(snapshot), {"player_data", "stats", "advancements"})
            self.assertIsNotNone(snapshot["player_data"])
            MIGRATION.validate_source_unchanged(snapshot, dict(snapshot))
            changed = dict(snapshot)
            changed["player_data"] = "b" * 64
            with self.assertRaises(MIGRATION.MigrationError):
                MIGRATION.validate_source_unchanged(snapshot, changed)


class ArtifactReuseTest(unittest.TestCase):
    payloads = {
        "loom-coordinator": b"coordinator\x00\xff",
        "loom-sidecar": b"sidecar\x00\xfe\x01",
        "loom-transport": b"transport\x00\xfd\x02",
    }

    def make_artifacts(self, directory):
        directory.mkdir()
        for name, payload in self.payloads.items():
            path = directory / name
            path.write_bytes(payload)
            path.chmod(0o755)
        return directory

    def arguments(self, directory, hashes=None):
        return SimpleNamespace(binary_dir=directory, binary_hash=hashes or [],
                               loom=Path("/unused-loom-source"))

    def test_reuses_exact_three_files_and_records_staged_hashes(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifacts = self.make_artifacts(root / "artifacts")
            with mock.patch.object(RUNNER.REGION, "build_binaries") as build:
                binaries, source, evidence = RUNNER.prepare_binaries(
                    self.arguments(artifacts), root / "run")
            build.assert_not_called()
            self.assertEqual(source, "explicit-directory")
            self.assertEqual(set(binaries), set(self.payloads))
            for name, payload in self.payloads.items():
                self.assertEqual(evidence[name], {
                    "sha256": hashlib.sha256(payload).hexdigest(), "size": len(payload)})
                self.assertEqual(Path(binaries[name]).read_bytes(), payload)
                self.assertTrue(Path(binaries[name]).stat().st_mode & 0o111)

    def test_missing_nonfile_and_nonexecutable_artifacts_never_fall_back_to_build(self):
        for failure in ("missing", "directory", "nonexecutable"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                artifacts = self.make_artifacts(root / "artifacts")
                target = artifacts / "loom-transport"
                if failure == "missing":
                    target.unlink()
                elif failure == "directory":
                    target.unlink()
                    target.mkdir()
                else:
                    target.chmod(0o644)
                with mock.patch.object(RUNNER.REGION, "build_binaries") as build:
                    with self.assertRaises(MIGRATION.MigrationError):
                        RUNNER.prepare_binaries(self.arguments(artifacts), root / "run")
                build.assert_not_called()

    def test_hash_pin_mismatch_is_fatal_and_partial_pins_are_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifacts = self.make_artifacts(root / "artifacts")
            pins = {name: hashlib.sha256(payload).hexdigest()
                    for name, payload in self.payloads.items()}
            pins["loom-sidecar"] = "0" * 64
            values = [name + "=" + digest for name, digest in pins.items()]
            with mock.patch.object(RUNNER.REGION, "build_binaries") as build:
                with self.assertRaisesRegex(MIGRATION.MigrationError, "does not match"):
                    RUNNER.prepare_binaries(self.arguments(artifacts, values), root / "run")
            build.assert_not_called()
            with self.assertRaisesRegex(MIGRATION.MigrationError, "cover every"):
                RUNNER.parse_binary_hashes(values[:1])

    def test_default_still_builds_and_hashes_all_binaries(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            def build(_loom, destination):
                destination.mkdir(parents=True, exist_ok=True)
                for name, payload in self.payloads.items():
                    path = destination / name
                    path.write_bytes(payload)
                    path.chmod(0o755)
                return {name: str(destination / name) for name in self.payloads}
            with mock.patch.object(RUNNER.REGION, "build_binaries", side_effect=build) as built:
                binaries, source, evidence = RUNNER.prepare_binaries(
                    self.arguments(None), root / "run")
            built.assert_called_once()
            self.assertEqual(source, "local-build")
            self.assertEqual(set(evidence), set(self.payloads))
            self.assertEqual(set(binaries), set(self.payloads))


class ControlRestartLifecycleTest(unittest.TestCase):
    def process(self, host, label, pgid, events):
        process = SimpleNamespace(
            host=host, label=label, pgid=pgid,
            remote_pid=f"{host.root}/logs/{label}.pid", stopped=False)

        def stop():
            if not process.stopped:
                process.stopped = True
                events.append(("stop", label))

        process.stop = stop
        return process

    def contract(self):
        return {"identity": PEER_ID, "authority": "/dns4/vps.test/tcp/41001/p2p/" + PEER_ID,
                "grpc": "127.0.0.1:42002"}

    def test_readiness_retry_cleans_failed_process_and_records_exact_lifecycle(self):
        events = []
        host = SimpleNamespace(root=MARKER, label="node-b")
        original = self.process(host, "node-b-sidecar", 4100, events)
        launched = []
        registered = []

        def launch(attempt):
            events.append(("launch", attempt))
            process = self.process(host, f"node-b-sidecar-restart-{attempt}", 4200 + attempt, events)
            launched.append(process)
            return process

        def ready(process, attempt):
            events.append(("ready", process.label))
            if attempt == 1:
                raise MIGRATION.MigrationError("not ready")
            return {"node_id": PEER_ID, "grpc": "127.0.0.1:42002"}

        replacement, evidence = RUNNER.restart_recorded_process(
            "sidecar-b", original, launch, registered.append, ready, self.contract())
        self.assertTrue(original.stopped)
        self.assertTrue(launched[0].stopped)
        self.assertFalse(replacement.stopped)
        self.assertEqual(registered, launched)
        self.assertEqual([record["status"] for record in evidence["launch_attempts"]],
                         ["stopped-after-readiness-failure", "ready"])
        self.assertEqual(evidence["original"]["pgid"], 4100)
        self.assertEqual(evidence["replacement"]["pgid"], 4202)
        self.assertEqual(evidence["disposable_root"], MARKER)
        self.assertEqual(evidence["grpc"], "127.0.0.1:42002")
        self.assertFalse(evidence["synthetic_response_loss"])
        self.assertFalse(evidence["target_jvm_restarted"])
        self.assertFalse(evidence["automatic_source_takeover"])

    def test_readiness_retries_are_bounded_and_every_attempt_is_stopped(self):
        events = []
        host = SimpleNamespace(root=MARKER, label="vps")
        original = self.process(host, "coordinator", 4300, events)
        launched = []

        def launch(attempt):
            process = self.process(host, f"coordinator-restart-{attempt}", 4400 + attempt, events)
            launched.append(process)
            return process

        with self.assertRaisesRegex(MIGRATION.MigrationError, "not ready"):
            RUNNER.restart_recorded_process(
                "coordinator", original, launch, lambda _process: None,
                lambda _process, _attempt: (_ for _ in ()).throw(
                    MIGRATION.MigrationError("not ready")),
                {"identity": PEER_ID, "authority": "same", "listen": "same-listen"},
                max_attempts=2)
        self.assertEqual(len(launched), 2)
        self.assertTrue(all(process.stopped for process in launched))
        self.assertEqual(sum(item == ("stop", "coordinator") for item in events), 1)

    def test_replacement_cleanup_precedes_root_removal_and_final_evidence(self):
        events = []
        host = SimpleNamespace(root=MARKER, label="vps")
        original = self.process(host, "coordinator", 4500, events)
        with tempfile.TemporaryDirectory() as temporary:
            with ExitStack() as stack:
                stack.callback(lambda: events.append(("root-removed",)))
                replacement, evidence = RUNNER.restart_recorded_process(
                    "coordinator", original,
                    lambda attempt: self.process(host, f"coordinator-restart-{attempt}",
                                                 4500 + attempt, events),
                    lambda process: stack.callback(process.stop),
                    lambda _process, _attempt: {"node_id": PEER_ID},
                    {"identity": PEER_ID, "authority": "same", "listen": "same-listen"})
            self.assertTrue(replacement.stopped)
            self.assertEqual(events[-2:], [("stop", "coordinator-restart-1"), ("root-removed",)])
            summary = {"restart_kind": "coordinator", "process_restart": evidence}
            RUNNER.finalize_summary(summary, Path(temporary) / "already-removed")
            self.assertEqual(summary["cleanup"], {
                "remote_roots_removed": True, "process_groups_stopped": True,
                "restart_original_group_stopped": True,
                "restart_replacement_group_stopped": True,
            })

    def expected(self):
        return {"player": PLAYER_UUID, "transferId": TRANSFER_ID, "epoch": 2,
                "checksum": CHECKSUM}

    def snapshot(self, state):
        restore = state == "COMMITTED"
        return {
            "node": RUNNER.TARGET_NODE, "player": PLAYER_UUID, "epoch": 2,
            "owner": RUNNER.TARGET_NODE, "state": state, "source": RUNNER.SOURCE_NODE,
            "target": RUNNER.TARGET_NODE, "transferId": TRANSFER_ID, "checksum": CHECKSUM,
            "snapshotSize": 128, "transferSent": True, "restoreRequired": restore,
            "snapshotBytes": 128 if restore else 0,
        }

    def test_authority_requires_committed_restore_then_active_no_replay(self):
        before = self.snapshot("COMMITTED")
        evidence = RUNNER.validate_restart_authority(
            self.expected(), before, dict(before), self.snapshot("ACTIVE"))
        self.assertEqual(evidence["before_restart"]["state"], "COMMITTED")
        self.assertTrue(evidence["after_restart"]["restoreRequired"])
        self.assertFalse(evidence["after_active_reconnect"]["restoreRequired"])
        bad_cases = []
        for key, value in (("owner", RUNNER.SOURCE_NODE), ("transferSent", False),
                           ("transferId", "f" * 32)):
            bad_cases.append(("after-" + key, "after", key, value))
        bad_cases.extend((("active-restore", "active", "restoreRequired", True),
                          ("active-bytes", "active", "snapshotBytes", 128)))
        for name, phase, key, value in bad_cases:
            with self.subTest(case=name):
                snapshots = {"before": dict(before), "after": dict(before),
                             "active": self.snapshot("ACTIVE")}
                snapshots[phase][key] = value
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.validate_restart_authority(
                        self.expected(), snapshots["before"], snapshots["after"],
                        snapshots["active"])

    def test_authority_reconnect_retries_are_bounded(self):
        expected = self.expected()
        committed = self.snapshot("COMMITTED")
        host = SimpleNamespace(root=MARKER, label="node-b")
        with mock.patch.object(
                RUNNER, "capture_fault_authority",
                side_effect=[MIGRATION.MigrationError("down"),
                             MIGRATION.MigrationError("down"), committed]) as query, \
                mock.patch.object(RUNNER.time, "sleep") as sleep:
            snapshot, attempts = RUNNER.await_restart_authority(
                host, "/opt/jdk/bin/java", "127.0.0.1:42002", PLAYER_UUID, expected)
        self.assertEqual(snapshot, committed)
        self.assertEqual(attempts, 3)
        self.assertEqual(query.call_count, 3)
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2])
        with mock.patch.object(RUNNER, "capture_fault_authority",
                               side_effect=MIGRATION.MigrationError("down")) as query, \
                mock.patch.object(RUNNER.time, "sleep"):
            with self.assertRaisesRegex(MIGRATION.MigrationError, "after 2 attempts"):
                RUNNER.await_restart_authority(
                    host, "/opt/jdk/bin/java", "127.0.0.1:42002", PLAYER_UUID,
                    expected, max_attempts=2)
        self.assertEqual(query.call_count, 2)


class ControlStageTest(unittest.TestCase):
    peers = {
        "coordinator": PEER_ID,
        "node-a": PEER_ID + "A",
        "node-b": PEER_ID + "B",
    }

    def execute(self, temporary, control=True, mode="quic-v1", fault=False, restart=None):
        root = Path(temporary)
        artifacts = root / "artifacts"
        artifacts.mkdir()
        for name in RUNNER.BINARY_NAMES:
            path = artifacts / name
            path.write_bytes((name + "-payload").encode())
            path.chmod(0o755)
        paperclip = root / "paperclip.jar"
        paperclip.write_bytes(b"paperclip")
        run_root = root / "run"
        run_root.mkdir()
        args = SimpleNamespace(
            stop_after_control_sidecars=control, fault_after_transfer_sent=fault,
            restart_after_transfer_sent=restart, fault_window=None,
            binary_dir=artifacts, binary_hash=[], loom=root / "unused",
            vps_ssh_host="vps.example.test", vps_ssh_user="root", vps_ssh_port=22,
            node_a_ssh_host="a.example.test", node_b_ssh_host="b.example.test",
            node_ssh_user="operator", node_ssh_port=22,
            vps_domain="vps.overlay.test", node_a_domain="a.overlay.test",
            node_b_domain="b.overlay.test", node_java="/opt/jdk/bin/java",
            paperclip=paperclip, vanilla_jar=None, control_mode=mode,
            control_port=0, a_port=0, b_port=0, port_base=30000, heap="2g")
        if control:
            args.node_java = None
            args.paperclip = None
        events = []
        hosts = []
        commands = []
        launches = []

        class Process:
            def __init__(self, host, label):
                self.host = host
                self.label = label
                self.console = SimpleNamespace(name=label)
                self.pgid = 4000 + len(events)
                self.remote_pid = f"{host.root}/logs/{label}.pid"
                self.stopped = False

            def stop(self):
                if self.stopped:
                    return
                self.stopped = True
                events.append(("stop", self.host.label + ":" + self.label))

        class Host:
            def __init__(self, _session, label, *_args):
                self.label = label
                self.home = "/home/user"
                self.root = ""

            def create_one_time_root(self):
                self.root = MARKER
                events.append(("create", self.label))

            def remove_one_time_root(self):
                events.append(("remove", self.label))
                self.root = ""

            def push_tree(self, _local, _remote):
                pass

            def run(self, script, **_kwargs):
                commands.append((self.label, script))
                return RUNNER._Completed(0, b"", b"")

            def launch_process(self, label, _script, *_args):
                events.append(("launch", self.label + ":" + label))
                launches.append((self.label, label, _script))
                return Process(self, label)

        def make_host(*host_args):
            host = Host(*host_args)
            hosts.append(host)
            return host

        def identities(_binaries, key_root):
            keys = {}
            for name in self.peers:
                path = key_root / (name + ".key")
                path.write_text(name)
                keys[name] = path
            return keys, []

        listen = ("/ip4/127.0.0.1/tcp/41001" if mode == "ssh"
                  else "/ip4/0.0.0.0/udp/41001/quic-v1")
        def startup(console, _timeout):
            if console.name.startswith("coordinator"):
                return {"node_id": self.peers["coordinator"], "listen_addresses": [listen]}
            if console.name.startswith("node-a-sidecar"):
                return {"node_id": self.peers["node-a"], "grpc_address": "127.0.0.1:42001"}
            return {"node_id": self.peers["node-b"], "grpc_address": "127.0.0.1:42002"}

        def gameplay_boundary(*_args, **kwargs):
            summary = {"full_marker": True}
            if restart is not None:
                _replacement, evidence = kwargs["restart_control"](restart)
                summary.update({"restart_kind": restart, "process_restart": evidence})
            return summary

        session = SimpleNamespace(use_password=False)
        with mock.patch.object(RUNNER, "create_ssh_session", return_value=session), \
                mock.patch.object(RUNNER, "SshHost", side_effect=make_host), \
                mock.patch.object(RUNNER.REGION, "worker_identities", side_effect=identities), \
                mock.patch.object(RUNNER, "peer_id_of",
                                  side_effect=lambda _binary, key: self.peers[Path(key).stem]), \
                mock.patch.object(RUNNER, "choose_control_port", return_value=41001), \
                mock.patch.object(RUNNER, "read_remote_startup", side_effect=startup), \
                mock.patch.object(RUNNER, "package_fault_proxy", return_value=None) as packager, \
                mock.patch.object(RUNNER, "prepare_local_forward", return_value="true"), \
                mock.patch.object(RUNNER, "wait_remote_tcp"), \
                mock.patch.object(RUNNER.MIGRATION, "validate_fixture") as fixture, \
                mock.patch.object(RUNNER.GAMEPLAY, "gradle_prefix",
                                  return_value=["gradle"]) as gradle, \
                mock.patch.object(RUNNER, "_run_gameplay",
                                  side_effect=gameplay_boundary) as gameplay:
            summary = RUNNER.run(args, run_root)
        return SimpleNamespace(summary=summary, events=events, hosts=hosts,
                               commands=commands, launches=launches, gameplay=gameplay,
                               fixture=fixture, gradle=gradle, packager=packager,
                               run_root=run_root)

    def test_control_stops_after_valid_sidecars_and_cleans_before_summary(self):
        for mode in ("quic-v1", "ssh"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary:
                result = self.execute(temporary, mode=mode)
                summary = result.summary
                self.assertEqual(summary["stage"], "control-sidecars")
                self.assertEqual(summary["scope"], "control-preflight")
                self.assertEqual(summary["lease_probe"], {"status": "not_run"})
                self.assertEqual(summary["sidecar_grpc"], {
                    "node-a": "127.0.0.1:42001", "node-b": "127.0.0.1:42002"})
                self.assertFalse(summary["minecraft_started"])
                self.assertFalse(summary["world_setup_performed"])
                self.assertFalse(summary["real_client_started"])
                self.assertNotIn("status", summary)
                self.assertNotIn("cleanup", summary)
                result.gameplay.assert_not_called()
                result.fixture.assert_not_called()
                result.gradle.assert_not_called()
                stop_positions = [index for index, item in enumerate(result.events)
                                  if item[0] == "stop"]
                remove_positions = [index for index, item in enumerate(result.events)
                                    if item[0] == "remove"]
                self.assertEqual(len(remove_positions), 3)
                self.assertGreater(len(stop_positions), 0)
                self.assertLess(max(stop_positions), min(remove_positions))
                self.assertFalse(any("test -x" in command
                                     for _label, command in result.commands))
                self.assertFalse((result.run_root / "staging" / "deploy-node-a" /
                                  "paperclip.jar").exists())
                launched = [item[1] for item in result.events if item[0] == "launch"]
                self.assertFalse(any("server-" in label or "setup-" in label
                                     for label in launched))
                if mode == "ssh":
                    self.assertEqual(sum("control-forward" in label for label in launched), 2)

    def test_default_and_fault_continue_through_unchanged_gameplay_boundary(self):
        for fault, stage, scope in (
                (False, "migration_acceptance", "real-player-multimachine-migration"),
                (True, "target_jvm_recovery",
                 "real-player-multimachine-target-jvm-recovery")):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                result = self.execute(temporary, control=False, fault=fault)
                result.gameplay.assert_called_once()
                result.fixture.assert_called_once()
                result.gradle.assert_called_once()
                self.assertEqual(result.summary["stage"], stage)
                self.assertEqual(result.summary["scope"], scope)
                self.assertTrue(result.summary["minecraft_started"])
                self.assertTrue(result.summary["world_setup_performed"])
                self.assertTrue(result.summary["real_client_started"])
        source = (SCRIPT_DIR / "test_real_player_multimachine.py").read_text()
        self.assertIn("recovery=(args.fault_after_transfer_sent", source)
        self.assertIn("or control_restart_kind(args) is not None", source)
        self.assertIn("restart_target=restart_target if args.fault_after_transfer_sent else None",
                      source)

    def test_real_control_restart_callbacks_preserve_contract_and_cleanup(self):
        for kind in RUNNER.RESTART_AFTER_TRANSFER_SENT:
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as temporary:
                result = self.execute(temporary, control=False, restart=kind)
                result.packager.assert_called_once()
                self.assertEqual(result.summary["stage"], "control_process_restart")
                self.assertEqual(result.summary["scope"],
                                 "real-player-multimachine-control-process-restart")
                evidence = result.summary["process_restart"]
                self.assertTrue(evidence["actual_process_restart"])
                self.assertFalse(evidence["synthetic_response_loss"])
                self.assertFalse(evidence["target_jvm_restarted"])
                self.assertTrue(evidence["original"]["stopped"])
                self.assertEqual(evidence["disposable_root"], MARKER)
                self.assertNotEqual(evidence["original"]["pgid"],
                                    evidence["replacement"]["pgid"])
                restart_launches = [item for item in result.launches if "restart-1" in item[1]]
                self.assertEqual(len(restart_launches), 1)
                script = restart_launches[0][2]
                self.assertIn(MARKER, script)
                if kind == "coordinator":
                    self.assertIn("/ip4/0.0.0.0/udp/41001/quic-v1", script)
                    self.assertEqual(evidence["listen"], "/ip4/0.0.0.0/udp/41001/quic-v1")
                else:
                    self.assertIn("--node-id node-b", script)
                    self.assertIn("--grpc 127.0.0.1:42002", script)
                    self.assertEqual(evidence["grpc"], "127.0.0.1:42002")
                stop_positions = [index for index, item in enumerate(result.events)
                                  if item[0] == "stop"]
                remove_positions = [index for index, item in enumerate(result.events)
                                    if item[0] == "remove"]
                self.assertLess(max(stop_positions), min(remove_positions))


class RunnerCliAndEvidenceTest(unittest.TestCase):
    def cli(self, artifacts, *extra):
        argv = [
            "--vps-ssh-host", "vps.example.test", "--vps-domain", "vps.overlay.test",
            "--node-a-ssh-host", "a.example.test", "--node-b-ssh-host", "b.example.test",
            "--node-a-domain", "a.overlay.test", "--node-b-domain", "b.overlay.test",
            "--node-ssh-user", "operator", *extra,
        ]
        if artifacts is not None:
            argv.extend(("--binary-dir", str(artifacts)))
        return RUNNER.build_parser().parse_args(argv)

    def test_control_cli_needs_no_game_artifacts_go_or_loom_source(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifacts = Path(temporary) / "artifacts"
            artifacts.mkdir()
            args = self.cli(artifacts, "--stop-after-control-sidecars")
            args.loom = Path(temporary) / "missing-source"
            calls = []
            def which(tool):
                calls.append(tool)
                return "/usr/bin/ssh" if tool == "ssh" else None
            with mock.patch.object(RUNNER.shutil, "which", side_effect=which):
                RUNNER.validate_args(args, RUNNER.build_parser())
            self.assertEqual(calls, ["ssh"])
            self.assertIsNone(args.node_java)
            self.assertIsNone(args.paperclip)

    def test_full_cli_still_requires_game_artifacts_and_control_rejects_fault(self):
        with tempfile.TemporaryDirectory() as temporary:
            with mock.patch("sys.stderr", new=io.StringIO()):
                with self.assertRaises(SystemExit):
                    RUNNER.validate_args(self.cli(None), RUNNER.build_parser())
            args = self.cli(None, "--stop-after-control-sidecars",
                            "--fault-after-transfer-sent")
            with self.assertRaisesRegex(MIGRATION.MigrationError, "cannot be combined"):
                RUNNER.validate_args(args, RUNNER.build_parser())

    def test_final_json_is_written_after_cleanup_and_matches_stdout(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = {
                "schema_version": 1, "stage": "control-sidecars",
                "scope": "control-preflight", "control_mode": "quic-v1",
                "control_port": 41001,
                "authority": "/dns4/vps.overlay.test/udp/41001/quic-v1/p2p/" + PEER_ID,
                "coordinator_peer": PEER_ID,
                "sidecar_grpc": {"node-a": "127.0.0.1:42001",
                                 "node-b": "127.0.0.1:42002"},
                "lease_probe": {"status": "not_run"},
                "artifact_source": "explicit-directory",
                "artifacts": {name: {"sha256": hashlib.sha256(name.encode()).hexdigest(),
                                     "size": len(name)} for name in RUNNER.BINARY_NAMES},
                "minecraft_started": False, "world_setup_performed": False,
                "real_client_started": False,
            }
            RUNNER.finalize_summary(summary, root / "already-removed")
            self.assertEqual(summary["status"], "PASS")
            self.assertEqual(summary["cleanup"], {
                "remote_roots_removed": True, "process_groups_stopped": True})
            destination = root / "summary.json"
            RUNNER.write_summary_json(summary, destination)
            self.assertEqual(json.loads(destination.read_text()), summary)
            output = io.StringIO()
            with redirect_stdout(output):
                RUNNER.print_summary(summary)
            lines = output.getvalue().splitlines()
            self.assertTrue(lines[0].startswith("PASS: real multi-machine control-sidecar"))
            self.assertNotIn("migration acceptance", lines[0])
            self.assertTrue(lines[-1].startswith("LOOM_EVIDENCE_JSON: "))
            self.assertEqual(json.loads(lines[-1].split(": ", 1)[1]), summary)

    def test_summary_serialization_failure_prints_no_pass_prefix(self):
        output = io.StringIO()
        with redirect_stdout(output):
            with self.assertRaises(ValueError):
                RUNNER.print_summary({"stage": "control-sidecars", "bad": float("nan")})
        self.assertEqual(output.getvalue(), "")

    def test_failed_new_run_invalidates_stale_pass_summary(self):
        with tempfile.TemporaryDirectory() as temporary:
            destination = Path(temporary) / "summary.json"
            destination.write_text('{"status":"PASS"}\n')
            args = SimpleNamespace(summary_json=destination)
            parser = mock.Mock()
            parser.parse_args.return_value = args
            output = io.StringIO()
            with mock.patch.object(RUNNER, "build_parser", return_value=parser), \
                    mock.patch.object(RUNNER, "validate_args"), \
                    mock.patch.object(RUNNER, "run",
                                      side_effect=MIGRATION.MigrationError("injected failure")), \
                    redirect_stdout(output):
                with self.assertRaisesRegex(MIGRATION.MigrationError, "injected failure"):
                    RUNNER.main([])
            self.assertFalse(destination.exists())
            self.assertNotIn("PASS", output.getvalue())

    def test_validation_failure_also_invalidates_stale_pass_summary(self):
        with tempfile.TemporaryDirectory() as temporary:
            destination = Path(temporary) / "summary.json"
            destination.write_text('{"status":"PASS"}\n')
            args = SimpleNamespace(summary_json=destination)
            parser = mock.Mock()
            parser.parse_args.return_value = args
            with mock.patch.object(RUNNER, "build_parser", return_value=parser), \
                    mock.patch.object(RUNNER, "validate_args",
                                      side_effect=MIGRATION.MigrationError("bad arguments")), \
                    mock.patch.object(RUNNER, "run") as run:
                with self.assertRaisesRegex(MIGRATION.MigrationError, "bad arguments"):
                    RUNNER.main([])
            self.assertFalse(destination.exists())
            run.assert_not_called()


class RpcFaultWindowContractTest(unittest.TestCase):
    def event(self, spec, kind, session=None):
        fields = {}
        if session is not None:
            fields["session"] = str(session)
        if kind == "fault_proxy_injected":
            fields.update(rpc=spec["rpc"], mode=spec["mode"], count="1")
        elif kind == "migration_failed":
            fields["operation"] = "commit"
        elif kind in ("join_retry_wait", "join_retry_connect"):
            fields.update(retry=spec["retry"], restore=spec["restore"], replay="none")
        elif kind == "transfer_connect":
            fields["intent"] = "transfer"
        elif kind == "login_connect":
            fields["intent"] = "login"
        return MIGRATION.event(kind, spec["side"], fields)

    def events(self, spec):
        records = [self.event(spec, kind, session)
                   for kind, session in RUNNER.fault_event_sequence(spec)]
        for index, record in enumerate(records, 1):
            record.order = index
        return records

    def test_four_real_sequences_and_full_logs(self):
        self.assertEqual(set(RUNNER.RPC_FAULT_WINDOWS), {
            "mark-before-persistence", "mark-after-response-loss",
            "join-before-persistence", "join-after-response-loss"})
        for name in RUNNER.RPC_FAULT_WINDOWS:
            with self.subTest(window=name):
                spec = RUNNER.fault_window_spec(name)
                records = self.events(spec)
                RUNNER.validate_fault_event_sequence(spec, records)
                RUNNER.validate_fault_full_logs(spec, records, [], [])

    def test_missing_duplicate_reordered_and_wrong_intent_are_rejected(self):
        for name in RUNNER.RPC_FAULT_WINDOWS:
            spec = RUNNER.fault_window_spec(name)
            with self.subTest(window=name, mutation="missing"):
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.validate_fault_event_sequence(spec, self.events(spec)[1:])
            with self.subTest(window=name, mutation="duplicate"):
                records = self.events(spec)
                records.append(records[0])
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.validate_fault_event_sequence(spec, records)
            with self.subTest(window=name, mutation="reordered"):
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.validate_fault_event_sequence(spec, list(reversed(self.events(spec))))
            if spec["retry"] is not None:
                with self.subTest(window=name, mutation="intent"):
                    records = self.events(spec)
                    retry = next(record for record in records
                                 if record.kind in ("transfer_connect", "login_connect")
                                 and record.fields.get("session") == "3")
                    retry.fields["intent"] = "login" if spec["retry"] == "transfer" else "transfer"
                    with self.assertRaises(MIGRATION.MigrationError):
                        RUNNER.validate_fault_event_sequence(spec, records)

    def test_expected_failure_offset_advances_before_retry(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "server-a.log"
            path.write_text("LOOM_PLAYER_MIGRATION_FAILED operation=commit error=injected\n")
            class Child:
                log = path
                def sync(self):
                    pass
                def lines(self, _seconds, offset):
                    for line in self.log.read_bytes()[offset:].splitlines(keepends=True):
                        yield line.decode()
            child = Child()
            events = []
            RUNNER.remote_event(child, "A", MIGRATION.parse_server_event,
                                "migration_failed", 1, 0, events)
            retry_offset = RUNNER.remote_offset(child)
            with path.open("a") as stream:
                stream.write("LOOM_PLAYER_MIGRATION_COMMITTED player=" + PLAYER_UUID
                             + " transferId=" + TRANSFER_ID + " epoch=2\n")
            committed = RUNNER.remote_event(child, "A", MIGRATION.parse_server_event,
                                            "migration_committed", 1, retry_offset, events)
            self.assertEqual(committed.kind, "migration_committed")
            self.assertEqual([record.kind for record in events],
                             ["migration_failed", "migration_committed"])

    def test_console_commit_failure_is_normalized_only_for_known_suffix(self):
        line = "LOOM_PLAYER_MIGRATION_FAILED operation=commit; see the server log"
        record = RUNNER.parse_fault_server_event("A", line)
        self.assertEqual(record.fields["operation"], "commit")
        with self.assertRaises(MIGRATION.MigrationError):
            RUNNER.parse_fault_server_event("A", line.replace("see the server log", "unexpected"))

    def test_fault_client_session_does_not_reread_previous_session(self):
        client = RUNNER.GAMEPLAY.ClientProcess.__new__(RUNNER.GAMEPLAY.ClientProcess)
        client._lines = [
            "LOOM_REAL_PLAYER RECONNECTED name=LoomMigrateA uuid=" + PLAYER_UUID + " session=2\n",
            "LOOM_REAL_PLAYER RECONNECTED name=LoomMigrateA uuid=" + PLAYER_UUID + " session=3\n",
        ]
        client._next_line = 0
        client._eof = True
        client._condition = threading.Condition()
        client.process = SimpleNamespace(poll=lambda: 0)
        client.name = "cursor"
        client.log = Path("client.log")
        events = []
        record = RUNNER.wait_fault_client_session(
            client, RUNNER.RECONNECTED_TOKEN, "client_reconnected", 3, 1, events)
        self.assertEqual(record.fields["session"], "3")
        self.assertEqual([event.fields["session"] for event in events], ["2", "3"])
        self.assertEqual(client._next_line, 2)

    def test_proxy_ready_and_injection_are_strict(self):
        self.assertEqual(RUNNER.parse_fault_proxy_ready("LOOM_FAULT_PROXY_READY port=43210"),
                         "127.0.0.1:43210")
        for bad in ("LOOM_FAULT_PROXY_READY port=0", "LOOM_FAULT_PROXY_READY port=1 port=2",
                    "LOOM_FAULT_PROXY_READY port=123 extra=x", "prefix LOOM_FAULT_PROXY_READY port=123"):
            with self.subTest(bad=bad), self.assertRaises(MIGRATION.MigrationError):
                RUNNER.parse_fault_proxy_ready(bad)
        record = RUNNER.parse_fault_proxy_event(
            "B", "LOOM_FAULT_PROXY_INJECTED rpc=JoinComplete mode=after-response-loss count=1")
        self.assertEqual(record.kind, "fault_proxy_injected")
        self.assertEqual(record.fields["mode"], "after-response-loss")

    def authority(self, spec, after=False):
        if after:
            state = "COMMITTED" if spec["rpc"] == "MarkTransferSent" else "ACTIVE"
            restore = spec["rpc"] == "MarkTransferSent"
            sent = True
        else:
            state = "ACTIVE" if spec["name"] == "join-after-response-loss" else "COMMITTED"
            restore = state != "ACTIVE"
            sent = spec["mode"] == "after-response-loss" or spec["rpc"] == "JoinComplete"
        return {
            "node": RUNNER.TARGET_NODE, "player": PLAYER_UUID, "epoch": 2,
            "owner": RUNNER.TARGET_NODE, "state": state, "source": RUNNER.SOURCE_NODE,
            "target": RUNNER.TARGET_NODE, "transferId": TRANSFER_ID, "checksum": CHECKSUM,
            "snapshotSize": 128, "transferSent": sent, "restoreRequired": restore,
            "snapshotBytes": 128 if restore else 0,
        }

    def expected(self):
        return {"player": PLAYER_UUID, "transferId": TRANSFER_ID, "epoch": 2, "checksum": CHECKSUM}

    def test_authority_transitions_and_target_identity(self):
        for name in RUNNER.RPC_FAULT_WINDOWS:
            spec = RUNNER.fault_window_spec(name)
            before = self.authority(spec)
            after = self.authority(spec, after=True)
            with self.subTest(window=name):
                evidence = RUNNER.validate_fault_authority(spec, self.expected(), before, after)
                self.assertEqual(evidence["after_failure"], before)
                wrong = dict(before, node=RUNNER.SOURCE_NODE)
                with self.assertRaises(MIGRATION.MigrationError):
                    RUNNER.validate_fault_authority(spec, self.expected(), wrong, after)

    def test_authority_parser_rejects_contradictions(self):
        line = ("LOOM_AUTHORITY_SNAPSHOT node=node-b player=" + PLAYER_UUID +
                " epoch=2 owner=node-b state=COMMITTED source=node-a target=node-b"
                " transferId=" + TRANSFER_ID + " checksum=" + CHECKSUM +
                " snapshotSize=128 transferSent=false restoreRequired=true snapshotBytes=128")
        parsed = RUNNER.parse_authority_snapshot(line)
        self.assertFalse(parsed["transferSent"])
        self.assertTrue(parsed["restoreRequired"])
        for bad in (line + "\n" + line, line.replace("snapshotBytes=128", "snapshotBytes=0"),
                    line.replace("state=COMMITTED", "state=SEALED")):
            with self.subTest(bad=bad), self.assertRaises(MIGRATION.MigrationError):
                RUNNER.parse_authority_snapshot(bad)

    def test_exact_authority_probe_arguments_use_target_node(self):
        output = ("LOOM_AUTHORITY_SNAPSHOT node=node-b player=" + PLAYER_UUID +
                  " epoch=2 owner=node-b state=COMMITTED source=node-a target=node-b"
                  " transferId=" + TRANSFER_ID + " checksum=" + CHECKSUM +
                  " snapshotSize=128 transferSent=true restoreRequired=true snapshotBytes=128")
        host = SimpleNamespace(root=MARKER, label="node-b")
        host.text = mock.Mock(return_value=output)
        snapshot = RUNNER.capture_fault_authority(host, "/opt/jdk/bin/java",
                                                 "127.0.0.1:43001", PLAYER_UUID)
        self.assertEqual(snapshot["node"], RUNNER.TARGET_NODE)
        argv = shlex.split(host.text.call_args.args[0])
        self.assertEqual(argv[:2], ["/opt/jdk/bin/java", "--class-path"])
        self.assertEqual(argv[3], MARKER + "/fault-proxy/SessionAuthorityProbe.java")
        self.assertEqual(argv[4:], ["127.0.0.1:43001", RUNNER.TARGET_NODE, PLAYER_UUID])
        self.assertEqual(host.text.call_args.kwargs["timeout"], RUNNER.SSH_COMMAND_TIMEOUT)

    def test_client_controls_preserve_normal_and_recovery_defaults(self):
        normal = RUNNER.MIGRATION.client_command(["gradle"], 25565, recovery=False)
        recovery = RUNNER.MIGRATION.client_command(["gradle"], 25565, recovery=True)
        self.assertNotIn("join-failure-recovery", normal[-1])
        self.assertIn("--pause-before-transfer --recovery-login", recovery[-1])
        mark = RUNNER.fault_client_command(["gradle"], 25565,
                                          RUNNER.fault_window_spec("mark-before-persistence"))
        self.assertIn("--pause-before-transfer", mark[-1])
        self.assertNotIn("--recovery-login", mark[-1])
        join = RUNNER.fault_client_command(["gradle"], 25565,
                                          RUNNER.fault_window_spec("join-after-response-loss"))
        self.assertIn("--join-failure-recovery login", join[-1])

    def test_play_time_parser_is_strict(self):
        with tempfile.TemporaryDirectory() as temporary:
            stats = Path(temporary) / "world" / "players" / "stats"
            stats.mkdir(parents=True)
            path = stats / (PLAYER_UUID + ".json")
            path.write_text(json.dumps({"stats": {"minecraft:custom": {"minecraft:play_time": 42}}}))
            self.assertEqual(RUNNER.read_play_time(temporary, PLAYER_UUID), 42)
            path.write_text(json.dumps({"stats": {"minecraft:custom": {"minecraft:play_time": True}}}))
            with self.assertRaises(MIGRATION.MigrationError):
                RUNNER.read_play_time(temporary, PLAYER_UUID)


class RpcFaultProxyPackagingTest(unittest.TestCase):
    def test_maven_prefix_and_test_classpath_are_packaged(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            module = root / "loom" / "java" / "region-client"
            proxy = module / "target" / "test-classes" / "mc" / "weavery" / "loom" / "region"
            proxy.mkdir(parents=True)
            (proxy / "SessionFaultProxy.class").write_bytes(b"proxy")
            (module / "target" / "classes").mkdir(parents=True)
            (module / "pom.xml").write_text("<project/>")
            jar = root / "grpc.jar"
            jar.write_bytes(b"jar")
            def package_run(argv, **_kwargs):
                output = next(value.split("=", 1)[1] for value in argv
                              if value.startswith("-Dmdep.outputFile="))
                Path(output).write_text(str(jar))
                return RUNNER._Completed(0, b"", b"")
            args = SimpleNamespace(loom=root / "loom")
            with mock.patch.object(RUNNER.GAMEPLAY, "maven_prefix",
                                   return_value=["/opt/maven/bin/mvn"]) as maven, \
                    mock.patch.object(RUNNER.subprocess, "run", side_effect=package_run) as run:
                staged = RUNNER.package_fault_proxy(args, root, root / "staged")
            maven.assert_called_once_with()
            self.assertEqual(run.call_args.args[0][0], "/opt/maven/bin/mvn")
            self.assertIn("test-compile", run.call_args.args[0])
            self.assertEqual((staged / "lib" / "grpc.jar").read_bytes(), b"jar")
            self.assertTrue((staged / "test-classes" / "mc" / "weavery" / "loom" / "region" /
                             "SessionFaultProxy.class").is_file())
            self.assertIn("PlayerSessionClient", (staged / "SessionAuthorityProbe.java").read_text())

    def test_proxy_launch_is_registered_before_ready_and_stopped_before_root(self):
        events = []
        class Process:
            label = "fault-proxy-node-a"
            def lines(self, _seconds, _offset):
                return iter(("LOOM_FAULT_PROXY_READY port=43100\n",))
            def stop(self):
                events.append("proxy-stopped")
        process = Process()
        host = SimpleNamespace(root=MARKER, label="node-a")
        host.launch_process = mock.Mock(return_value=process)
        host.remove_one_time_root = mock.Mock(side_effect=lambda: events.append("root-removed"))
        spec = RUNNER.fault_window_spec("mark-before-persistence")
        args = SimpleNamespace(node_java="/opt/jdk/bin/java")
        with tempfile.TemporaryDirectory() as temporary:
            with ExitStack() as stack:
                stack.callback(host.remove_one_time_root)
                proxy, address = RUNNER.launch_fault_proxy(
                    args, Path(temporary), host, spec, "127.0.0.1:42001",
                    lambda item: stack.callback(item.stop))
                self.assertIs(proxy, process)
                self.assertEqual(address, "127.0.0.1:43100")
        self.assertEqual(events, ["proxy-stopped", "root-removed"])
        script = host.launch_process.call_args.args[1]
        self.assertIn("--target=127.0.0.1:42001", script)
        self.assertIn("--rpc=MarkTransferSent", script)
        self.assertIn("setsid", script)


class RpcFaultCliTest(unittest.TestCase):
    def test_fault_choices_and_mutual_exclusion(self):
        base = ["--vps-ssh-host", "vps.example.test", "--vps-domain", "vps.overlay.test",
                "--node-a-ssh-host", "a.example.test", "--node-b-ssh-host", "b.example.test",
                "--node-a-domain", "a.overlay.test", "--node-b-domain", "b.overlay.test",
                "--node-ssh-user", "operator"]
        for name in RUNNER.RPC_FAULT_WINDOWS:
            args = RUNNER.build_parser().parse_args([*base, "--fault-window", name])
            self.assertEqual(args.fault_window, name)
        with mock.patch("sys.stderr", new=io.StringIO()), self.assertRaises(SystemExit):
            RUNNER.build_parser().parse_args([
                *base, "--fault-after-transfer-sent", "--fault-window", "mark-before-persistence"])

    def test_validate_uses_maven_override_and_rejects_control_fault(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifacts = root / "artifacts"
            artifacts.mkdir()
            paperclip = root / "paperclip.jar"
            paperclip.write_bytes(b"paperclip")
            pom = root / "loom" / "java" / "region-client" / "pom.xml"
            pom.parent.mkdir(parents=True)
            pom.write_text("<project/>")
            cli = RunnerCliAndEvidenceTest().cli
            args = cli(artifacts, "--fault-window", "mark-before-persistence",
                       "--node-java", "/opt/jdk/bin/java", "--paperclip", str(paperclip))
            args.loom = root / "loom"
            with mock.patch.object(RUNNER.shutil, "which", return_value="/usr/bin/ssh"), \
                    mock.patch.object(RUNNER.GAMEPLAY, "maven_prefix",
                                      return_value=["/opt/maven/bin/mvn"]) as maven:
                RUNNER.validate_args(args, RUNNER.build_parser())
            maven.assert_called_once_with()
            control = cli(artifacts, "--stop-after-control-sidecars",
                          "--fault-window", "mark-before-persistence")
            with self.assertRaisesRegex(MIGRATION.MigrationError, "cannot be combined"):
                RUNNER.validate_args(control, RUNNER.build_parser())


class ControlRestartCliTest(unittest.TestCase):
    def test_choices_and_fault_mutual_exclusion(self):
        cli = RunnerCliAndEvidenceTest().cli
        for kind in RUNNER.RESTART_AFTER_TRANSFER_SENT:
            args = cli(None, "--restart-after-transfer-sent", kind)
            self.assertEqual(RUNNER.control_restart_kind(args), kind)
        for option in (("--fault-after-transfer-sent",),
                       ("--fault-window", "mark-before-persistence")):
            with self.subTest(option=option), mock.patch("sys.stderr", new=io.StringIO()), \
                    self.assertRaises(SystemExit):
                RUNNER.build_parser().parse_args([
                    "--vps-ssh-host", "vps.example.test", "--vps-domain", "vps.overlay.test",
                    "--node-a-ssh-host", "a.example.test", "--node-b-ssh-host", "b.example.test",
                    "--node-a-domain", "a.overlay.test", "--node-b-domain", "b.overlay.test",
                    "--node-ssh-user", "operator", "--restart-after-transfer-sent", "coordinator",
                    *option])

    def test_control_only_restart_is_rejected_before_game_validation(self):
        args = RunnerCliAndEvidenceTest().cli(
            None, "--stop-after-control-sidecars", "--restart-after-transfer-sent", "sidecar-b")
        with self.assertRaisesRegex(MIGRATION.MigrationError, "cannot be combined"):
            RUNNER.validate_args(args, RUNNER.build_parser())


if __name__ == "__main__":
    unittest.main(verbosity=2)
