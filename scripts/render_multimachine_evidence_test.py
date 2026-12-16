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

class EvidenceTest(unittest.TestCase):
    def write_summary(self, directory, summary):
        path = Path(directory) / "summary.json"
        path.write_text(RENDER.canonical_json(summary), encoding="utf-8")
        return path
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
        summary = full_summary(False)
        summary["timeline"].remove("transfer_connect")
        with self.assertRaises(RENDER.EvidenceError):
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
