#!/usr/bin/env python3
import copy
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().with_name("render_multimachine_evidence.py")
SPEC = importlib.util.spec_from_file_location("evidence_under_test", SCRIPT)
RENDER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RENDER)
HASH_A = "a" * 64
HASH_B = "b" * 64
HASH_C = "c" * 64
PLAYER = "3f2504e0-4f89-11d3-9a0c-0305e82c3301"
TRANSFER_ID = "0123456789abcdef0123456789abcdef"
ARTIFACTS = {"loom-coordinator": {"sha256": HASH_A, "size": 11}, "loom-sidecar": {"sha256": HASH_B, "size": 12}, "loom-transport": {"sha256": HASH_C, "size": 13}}

def control_summary(stage="control-lease-probe"):
    probe = {"status": "not_run"}
    if stage == "control-lease-probe":
        observations = {node: {"status": "PASS", "owner": node, "probe_reported_epoch": 1, "operations": ["acquire", "renew", "release"], "attempts": {"acquire": 1, "renew": 1, "release": 1}} for node in ("node-a", "node-b")}
        probe = {"status": "PASS", "nodes": observations, "release_reject_check": {"status": "not_run", "reason": "constant field; no rejection RPC observed"}}
    return {"schema_version": 1, "status": "PASS", "stage": stage, "scope": "control-preflight", "control_mode": "ssh", "control_port": 20000, "authority": "/ip4/127.0.0.1/tcp/20000/p2p/test", "sidecar_grpc": {"node-a": "127.0.0.1:40001", "node-b": "127.0.0.1:40002"}, "artifacts": copy.deepcopy(ARTIFACTS), "artifact_source": "explicit-directory", "minecraft_started": False, "world_setup_performed": False, "real_client_started": False, "lease_probe": probe, "cleanup": {"remote_roots_removed": True, "process_groups_stopped": True}}

def full_summary(recovery=True):
    if recovery:
        timeline = ["client_ready", "client_placed", "migration_sealed", "migration_target_ready", "migration_committed", "migration_transfer_sent", "transfer_request", "transfer_hold", "migration_source_released", "a_player_left", "migration_target_ready", "login_connect", "migration_admitted", "recovery_admitted", "b_player_joined", "client_reconnected", "transferred_ready", "transferred_placed", "login_connect", "client_reconnected", "transferred_ready", "client_disconnected", "b_player_left"]
    else:
        timeline = ["client_ready", "client_placed", "migration_sealed", "migration_target_ready", "migration_committed", "migration_transfer_sent", "transfer_request", "transfer_connect", "migration_admitted", "b_player_joined", "client_reconnected", "transferred_ready", "migration_source_released", "a_player_left", "transferred_placed", "client_disconnected", "b_player_left"]
    return {"schema_version": 1, "status": "PASS", "stage": "target_jvm_recovery" if recovery else "migration_acceptance", "scope": "real-player-multimachine-target-jvm-recovery" if recovery else "real-player-multimachine-migration", "control_mode": "ssh", "control_port": 20000, "authority": "/ip4/127.0.0.1/tcp/20000/p2p/test", "sidecar_grpc": {"node-a": "127.0.0.1:40001", "node-b": "127.0.0.1:40002"}, "artifacts": copy.deepcopy(ARTIFACTS), "minecraft_started": True, "world_setup_performed": True, "real_client_started": True, "player": PLAYER, "transfer_id": TRANSFER_ID, "epoch": 2, "checksum": HASH_A, "recovery": recovery, "timeline": timeline, "source_snapshot": {"player_data": HASH_A, "stats": HASH_B, "advancements": HASH_C}, "source_final": {"player_data": HASH_A, "stats": HASH_B, "advancements": HASH_C}, "play_time": {"play_time_source": 211, "play_time_target_online": 859, "play_time_target_after_stop": 1487, "growth": 628}, "cleanup": {"remote_roots_removed": True, "process_groups_stopped": True}}

def authority_snapshot(state, sent, restore):
    return {"checksum": HASH_A, "epoch": 2, "node": "node-b", "owner": "node-b", "player": PLAYER, "restoreRequired": restore, "snapshotBytes": 1930 if restore else 0, "snapshotSize": 1930, "source": "node-a", "state": state, "target": "node-b", "transferId": TRANSFER_ID, "transferSent": sent}

def fault_summary(name="mark-before-persistence"):
    summary = full_summary(False)
    summary.update(stage="rpc_fault_window", scope="real-player-multimachine-rpc-fault-window", fault_window=name, process_crash_validated=False)
    summary.pop("recovery", None)
    rpc = "MarkTransferSent" if name.startswith("mark-") else "JoinComplete"
    mode = "after-response-loss" if name.endswith("response-loss") else "before-persistence"
    node = "node-a" if rpc == "MarkTransferSent" else "node-b"
    address = "127.0.0.1:40001" if node == "node-a" else "127.0.0.1:40002"
    summary["fault_proxy"] = {"node": node, "address": address, "rpc": rpc, "mode": mode, "injected_count": 1}
    summary["jvm_grpc"] = {"node-a": address if node == "node-a" else "127.0.0.1:40001", "node-b": address if node == "node-b" else "127.0.0.1:40002"}
    summary["cleanup"]["fault_proxy_group_stopped"] = True
    if rpc == "MarkTransferSent":
        summary["timeline"] = ["client_ready", "client_placed", "migration_sealed", "migration_target_ready", "transfer_request", "transfer_hold", "fault_proxy_injected", "migration_failed", "migration_committed", "migration_transfer_sent", "transfer_connect", "migration_admitted", "b_player_joined", "client_reconnected", "transferred_ready", "migration_source_released", "a_player_left", "transferred_placed", "client_disconnected", "b_player_left"]
        before_sent = mode == "after-response-loss"
        summary["authority_evidence"] = {"after_failure": authority_snapshot("COMMITTED", before_sent, True), "after_retry": authority_snapshot("COMMITTED", True, True)}
    else:
        retry = "transfer_connect" if name == "join-before-persistence" else "login_connect"
        summary["timeline"] = ["client_ready", "client_placed", "migration_sealed", "migration_target_ready", "migration_committed", "migration_transfer_sent", "transfer_request", "transfer_connect", "fault_proxy_injected", "migration_admit_failed", "join_retry_wait", retry, "join_retry_connect", "migration_admitted", "b_player_joined", "client_reconnected", "transferred_ready"]
        if name == "join-before-persistence":
            summary["timeline"].append("transferred_placed")
        summary["timeline"] += ["client_disconnected", "b_player_left"]
        before_state = "ACTIVE" if name == "join-after-response-loss" else "COMMITTED"
        before_restore = before_state != "ACTIVE"
        summary["authority_evidence"] = {"after_failure": authority_snapshot(before_state, True, before_restore), "after_retry": authority_snapshot("ACTIVE", True, False)}
    return summary

def restart_summary(kind="coordinator"):
    summary = full_summary(True)
    summary.update(stage="control_process_restart", scope="real-player-multimachine-control-process-restart", restart_kind=kind, target_jvm_recovery=False)
    summary.pop("recovery", None)
    summary["control_port"] = 20000
    root = "/tmp/loom-multimachine.AbC123"
    identity = "12D3KooWTestRestartPeerIdentity0123456789abcdef"
    startup = {"node_id": identity, "control_port": 20000, "listen": ["/ip4/127.0.0.1/tcp/20000"]}
    if kind == "sidecar-b":
        startup = {"node_id": identity, "grpc": "127.0.0.1:45529"}
    process = {
        "restart_kind": kind, "actual_process_restart": True, "synthetic_response_loss": False,
        "target_jvm_restarted": False, "operator_assisted": True, "automatic_source_takeover": False,
        "automatic_ha": False, "disposable_root": root, "identity": identity,
        "authority": "/ip4/127.0.0.1/tcp/20000/p2p/" + identity,
        "target_reprepare": "operator-assisted-idempotent-after-committed-transfer-sent",
        "original": {"label": kind, "pgid": 4100, "remote_pid": root + "/logs/original.pid", "stopped": True},
        "replacement": {"label": kind + "-restart-1", "pgid": 4200, "remote_pid": root + "/logs/restart.pid", "startup": startup},
        "launch_attempts": [{"attempt": 1, "label": kind + "-restart-1", "pgid": 4200, "status": "ready"}],
        "max_launch_attempts": 3,
        "authority_query_attempts_after_restart": 1,
        "authority_evidence": {
            "before_restart": authority_snapshot("COMMITTED", True, True),
            "after_restart": authority_snapshot("COMMITTED", True, True),
            "after_active_reconnect": authority_snapshot("ACTIVE", True, False),
        },
    }
    if kind == "coordinator":
        process["listen"] = "/ip4/127.0.0.1/tcp/20000"
        summary["coordinator_peer"] = identity
    else:
        process["grpc"] = "127.0.0.1:45529"
    summary["process_restart"] = process
    summary["cleanup"].update(restart_original_group_stopped=True, restart_replacement_group_stopped=True)
    return summary

def concurrency_summary():
    players = []
    for index, uuid in enumerate((PLAYER, "0f8fad5b-d9cb-469f-a165-70867728950e")):
        history = [100, 200 + index * 10, 300 + index * 10]
        cycles = []
        for number in (1, 2):
            target = "node-b" if number == 1 else "node-a"
            source = "node-a" if number == 1 else "node-b"
            transfer = f"{index + 1:02d}{number:02d}" + "ab" * 14
            active = authority_snapshot("ACTIVE", True, False)
            active.update(player=uuid, transferId=transfer, epoch=number + 1, node=target, owner=target, source=source, target=target)
            crash = None
            if index == 0 and number == 1:
                before = authority_snapshot("COMMITTED", True, True)
                crash = {"original_pgid": 4100, "replacement_pgid": 4200, "before": before, "after": copy.deepcopy(before)}
            cycles.append({"cycle": number, "direction": "A->B" if number == 1 else "B->A", "player": uuid, "epoch": number + 1, "transferId": transfer, "checksum": HASH_A, "sealed_snapshot": {"player_data": HASH_A, "stats": HASH_B, "advancements": HASH_C}, "source_final": {"player_data": HASH_A, "stats": HASH_B, "advancements": HASH_C}, "active": active, "online_play_time": history[number], "crash": crash})
        players.append({"index": index, "name": f"LoomSoak{index}", "uuid": uuid, "crash_participant": index == 0, "second_target": [13320 + index * 2, 101, 12804], "play_time_history": history, "after_stop_play_time": history[-1] + 20, "final_play_time_growth": history[-1] + 20 - history[0], "cycle_evidence": cycles, "timeline": ["client_placed", "migration_sealed", "transfer_connect", "client_disconnected"], "event_records": []})
    return {"schema_version": 1, "status": "PASS", "stage": "concurrency_soak", "scope": "real-player-multimachine-concurrency-soak", "control_mode": "ssh", "control_port": 20001, "artifacts": copy.deepcopy(ARTIFACTS), "minecraft_started": True, "world_setup_performed": True, "real_client_started": True, "cycles": 2, "soak_crash_b": True, "players": players, "play_time": {"players": {player["uuid"]: {"after_stop": player["after_stop_play_time"], "growth": player["final_play_time_growth"]} for player in players}}, "cleanup": {"remote_roots_removed": True, "process_groups_stopped": True}}

class EvidenceTest(unittest.TestCase):
    def write_summary(self, directory, summary):
        path = Path(directory) / "summary.json"
        path.write_text(RENDER.canonical_json(summary), encoding="utf-8")
        return path
    def test_concurrency_evidence_renders_and_checks_cycles(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            RENDER.write_rendered(concurrency_summary(), output)
            text = (output / "evidence.md").read_text()
            self.assertIn("Concurrent players and alternating migration", text)
            self.assertIn("B crashed before any B admission", text)
            self.assertIn("play_time grows every cycle", text)
    def test_concurrency_simultaneous_evidence_renders_without_claiming_crash(self):
        summary = concurrency_summary()
        summary["simultaneous"] = True
        summary["soak_crash_b"] = False
        for player in summary["players"]:
            player["crash_participant"] = False
            for cycle in player["cycle_evidence"]:
                cycle["crash"] = None
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            RENDER.write_rendered(summary, output)
            text = (output / "evidence.md").read_text()
            self.assertIn("simultaneous transfer: `True`", text)
            self.assertIn("B-crash soak: `False`", text)
        combined = copy.deepcopy(summary)
        combined["soak_crash_b"] = True
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(combined)
        bad = copy.deepcopy(summary)
        bad["simultaneous"] = "yes"
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(bad)

    def test_concurrency_rejects_snapshot_mixing_and_play_time_regression(self):
        summary = concurrency_summary()
        summary["players"][0]["cycle_evidence"][0]["source_final"]["player_data"] = HASH_B
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
        summary = concurrency_summary()
        summary["players"][0]["play_time_history"][2] = 100
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
    def test_concurrency_rejects_wrong_crash_window_and_duplicate_targets(self):
        summary = concurrency_summary()
        summary["players"][1]["cycle_evidence"][0]["crash"] = summary["players"][0]["cycle_evidence"][0]["crash"]
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
        summary = concurrency_summary()
        summary["players"][1]["second_target"] = summary["players"][0]["second_target"]
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
        summary = concurrency_summary()
        summary["players"][0]["cycle_evidence"][0]["crash"] = None
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
    def test_control_probe_renders_json_and_bilingual_markdown(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            RENDER.write_rendered(control_summary(), output)
            self.assertEqual(json.loads((output / "summary.json").read_text()), control_summary())
            self.assertIn("control-lease-probe", (output / "evidence.md").read_text())
            self.assertIn("不执行世界 setup", (output / "evidence.zh-CN.md").read_text())
    def test_control_sidecars_requires_not_run_probe(self):
        summary = control_summary("control-sidecars")
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            RENDER.write_rendered(summary, output)
            self.assertIn("not_run", (output / "evidence.md").read_text())
        summary["lease_probe"]["status"] = "PASS"
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
    def test_control_rejects_failed_cleanup(self):
        summary = control_summary()
        summary["cleanup"]["remote_roots_removed"] = False
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(RENDER.EvidenceError):
                RENDER.write_rendered(summary, Path(directory) / "out")
            self.assertFalse((Path(directory) / "out").exists())
    def test_control_rejects_gameplay_or_missing_negative_flags(self):
        for key in ("minecraft_started", "world_setup_performed", "real_client_started"):
            summary = control_summary()
            summary[key] = True
            with self.subTest(key=key), self.assertRaises(RENDER.EvidenceError):
                RENDER.validate_summary(summary)
        summary = control_summary()
        del summary["real_client_started"]
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
    def test_probe_requires_observations_and_explicit_negative_rpc_status(self):
        summary = control_summary()
        del summary["lease_probe"]["nodes"]
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
        summary = control_summary()
        summary["lease_probe"]["release_reject_check"]["status"] = "PASS"
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
    def test_full_recovery_renders_timeline_and_play_time(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            RENDER.write_rendered(full_summary(), output)
            text = (output / "evidence.md").read_text()
            self.assertIn("recovery_admitted", text)
            self.assertIn("1487", text)
            self.assertIn(TRANSFER_ID, text)
            self.assertIn("target_jvm_recovery", text)
    def test_full_rejects_snapshot_change_and_scope_mismatch(self):
        summary = full_summary()
        summary["source_final"]["player_data"] = HASH_B
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
        summary = full_summary()
        summary["scope"] = "control-preflight"
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
    def test_full_rejects_replayed_recovery_or_missing_transfer_intent(self):
        summary = full_summary()
        summary["timeline"].append("recovery_admitted")
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
    def test_rpc_fault_evidence_renders_bilingual_and_checks_cleanup(self):
        for name in RENDER.FAULT_WINDOWS:
            summary = fault_summary(name)
            with self.subTest(window=name), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "out"
                RENDER.write_rendered(summary, output)
                self.assertIn(name, (output / "evidence.md").read_text())
                self.assertIn("not process-crash validation", (output / "evidence.md").read_text())
                self.assertIn("不是进程崩溃验证", (output / "evidence.zh-CN.md").read_text())
                self.assertIn("Proxy process group stopped: `True`", (output / "evidence.md").read_text())
    def test_rpc_fault_rejects_bad_authority_proxy_and_crash_claims(self):
        summary = fault_summary()
        summary["authority_evidence"]["after_failure"]["transferSent"] = True
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
        for mutate in (
                lambda value: value["fault_proxy"].update(injected_count=2),
                lambda value: value["cleanup"].update(fault_proxy_group_stopped=False),
                lambda value: value.update(process_crash_validated=True),
                lambda value: value["jvm_grpc"].update(**{"node-a": "127.0.0.1:49999"}),
                lambda value: value.update(scope="control-preflight")):
            summary = fault_summary()
            mutate(summary)
            with self.subTest(mutate=mutate), self.assertRaises(RENDER.EvidenceError):
                RENDER.validate_summary(summary)
        summary = full_summary(False)
        summary["timeline"].remove("transfer_connect")
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
    def test_control_restart_evidence_renders_bilingual_and_checks_cleanup(self):
        for kind in RENDER.RESTART_KINDS:
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                summary = restart_summary(kind)
                output = Path(directory) / "out"
                RENDER.write_rendered(summary, output)
                self.assertIn(kind, (output / "evidence.md").read_text())
                self.assertIn("not automatic HA", (output / "evidence.md").read_text())
                self.assertIn("不是自动 HA", (output / "evidence.zh-CN.md").read_text())
                self.assertIn("replacement group stopped: `True`", (output / "evidence.md").read_text())
                self.assertIn("restoreRequired=`False`", (output / "evidence.md").read_text())
    def test_control_restart_rejects_bad_process_authority_and_cleanup(self):
        summary = restart_summary()
        summary["process_restart"]["original"]["stopped"] = False
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
        for mutate in (
                lambda value: value["process_restart"].update(automatic_ha=True),
                lambda value: value["process_restart"]["replacement"].update(pgid=value["process_restart"]["original"]["pgid"]),
                lambda value: value["process_restart"]["replacement"]["startup"].update(control_port=29999),
                lambda value: value["cleanup"].update(restart_replacement_group_stopped=False),
                lambda value: value["process_restart"]["authority_evidence"]["after_restart"].update(restoreRequired=False),
                lambda value: value.update(scope="control-preflight"),
                lambda value: value.update(target_jvm_recovery=True),
                lambda value: value["process_restart"]["authority_evidence"].update(before_restart=dict(value["process_restart"]["authority_evidence"]["before_restart"], snapshotBytes=0))):
            summary = restart_summary()
            mutate(summary)
            with self.subTest(mutate=mutate), self.assertRaises(RENDER.EvidenceError):
                RENDER.validate_summary(summary)
    def test_log_input_requires_exactly_one_json_record(self):
        summary = control_summary()
        encoded = RENDER.canonical_json(summary)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "run.log"
            path.write_text("no json evidence\n")
            with self.assertRaises(RENDER.EvidenceError):
                RENDER.read_input(path)
            path.write_text("LOOM_EVIDENCE_JSON:" + encoded + "LOOM_EVIDENCE_JSON:" + encoded)
            with self.assertRaises(RENDER.EvidenceError):
                RENDER.read_input(path)
            path.write_text("PASS: real multi-machine control preflight\nLOOM_EVIDENCE_JSON:" + encoded)
            self.assertEqual(RENDER.read_input(path), summary)
            path.write_text("FAIL: old result\nLOOM_EVIDENCE_JSON:" + encoded)
            with self.assertRaises(RENDER.EvidenceError):
                RENDER.read_input(path)
            path.write_text("LOOM_EVIDENCE_JSON:" + encoded + "\nFAIL: later failure")
            with self.assertRaises(RENDER.EvidenceError):
                RENDER.read_input(path)
            path.write_text("plain text without a status\nLOOM_EVIDENCE_JSON:" + encoded)
            with self.assertRaises(RENDER.EvidenceError):
                RENDER.read_input(path)
    def test_secret_values_and_secret_fields_are_rejected(self):
        summary = control_summary()
        with mock.patch.dict(os.environ, {"VPS_SSHPASS": "dummy-test-secret"}):
            summary["error"] = "dummy-test-secret"
            with self.assertRaises(RENDER.EvidenceError):
                RENDER.validate_summary(summary)
        summary = control_summary()
        summary["password"] = "not-a-real-password"
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
    def test_existing_output_directory_is_never_reused(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            output.mkdir()
            marker = output / "old.txt"
            marker.write_text("old")
            with self.assertRaises(RENDER.EvidenceError):
                RENDER.write_rendered(control_summary(), output)
            self.assertEqual(marker.read_text(), "old")
    def test_invalid_input_returns_error_without_output(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            result = RENDER.main(["--input", str(Path(directory) / "missing.json"), "--output-dir", str(output)])
            self.assertEqual(result, 2)
            self.assertFalse(output.exists())
    def test_fail_evidence_is_not_reported_as_pass(self):
        summary = control_summary("control-sidecars")
        summary["status"] = "FAIL"
        summary["cleanup"]["process_groups_stopped"] = False
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            result = RENDER.main(["--input", str(self.write_summary(directory, summary)), "--output-dir", str(output)])
            self.assertEqual(result, 1)
            self.assertIn("FAIL", (output / "evidence.md").read_text())
    def test_nan_artifacts_and_non_loopback_are_rejected(self):
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.parse_json("NaN")
        summary = control_summary()
        summary["artifacts"]["loom-sidecar"]["sha256"] = "bad"
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)
        summary = control_summary()
        summary["sidecar_grpc"]["node-a"] = "192.0.2.1:40001"
        with self.assertRaises(RENDER.EvidenceError):
            RENDER.validate_summary(summary)

if __name__ == "__main__":
    unittest.main()
