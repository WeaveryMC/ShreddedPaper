#!/usr/bin/env python3
# Strict multi-machine evidence renderer; never infer success from a log line.
import argparse
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile

CONTROL_STAGES = {"control-sidecars", "control-lease-probe"}
FULL_SCOPES = {"migration_acceptance": "real-player-multimachine-migration", "target_jvm_recovery": "real-player-multimachine-target-jvm-recovery", "rpc_fault_window": "real-player-multimachine-rpc-fault-window", "control_process_restart": "real-player-multimachine-control-process-restart", "concurrency_soak": "real-player-multimachine-concurrency-soak"}
RESTART_KINDS = {"coordinator", "sidecar-b"}
FAULT_WINDOWS = {
    "mark-before-persistence": ("MarkTransferSent", "before-persistence", "node-a"),
    "mark-after-response-loss": ("MarkTransferSent", "after-response-loss", "node-a"),
    "join-before-persistence": ("JoinComplete", "before-persistence", "node-b"),
    "join-after-response-loss": ("JoinComplete", "after-response-loss", "node-b"),
}
BINARY_NAMES = {"loom-coordinator", "loom-sidecar", "loom-transport"}
UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
HEX32_RE = re.compile(r"[0-9a-f]{32}")
HEX64_RE = re.compile(r"[0-9a-f]{64}")
SECRET_KEY_RE = re.compile(r"password|secret|credential|sshpass", re.IGNORECASE)
MAX_INPUT_BYTES = 2 << 20
MAX_ERROR_BYTES = 4000

class EvidenceError(ValueError):
    pass

def require(condition, message):
    if not condition:
        raise EvidenceError(message)

def parse_json(text):
    def reject_constant(value):
        raise EvidenceError(f"non-finite JSON constant: {value}")
    try:
        result = json.loads(text, parse_constant=reject_constant)
    except (json.JSONDecodeError, EvidenceError) as error:
        raise EvidenceError(f"invalid evidence JSON: {error}") from error
    require(isinstance(result, dict), "evidence root must be an object")
    return result

def read_input(path):
    path = Path(path)
    require(path.is_file(), f"evidence input is not a file: {path}")
    require(path.stat().st_size <= MAX_INPUT_BYTES, "evidence input is too large")
    text = path.read_text(encoding="utf-8", errors="strict")
    if text.lstrip().startswith("{"):
        return parse_json(text)
    records = [line.removeprefix("LOOM_EVIDENCE_JSON:").strip() for line in text.splitlines() if line.startswith("LOOM_EVIDENCE_JSON:")]
    require(len(records) == 1, "a PASS log needs exactly one LOOM_EVIDENCE_JSON line")
    summary = parse_json(records[0])
    lines = [line for line in text.rstrip().splitlines() if line.strip()]
    require(lines and lines[-1].startswith("LOOM_EVIDENCE_JSON:"), "the JSON evidence must be the last non-empty log line")
    require(lines[-1].removeprefix("LOOM_EVIDENCE_JSON:").strip() == records[0], "the final JSON record is not the input evidence")
    expected_prefix = "PASS:" if summary.get("status") == "PASS" else "FAIL:"
    require(any(line.startswith(expected_prefix) for line in lines[:-1]),
            f"log status does not match evidence status {summary.get('status')!r}")
    return summary

def reject_secrets(value):
    if isinstance(value, dict):
        for key, nested in value.items():
            require(isinstance(key, str) and not SECRET_KEY_RE.search(key), f"secret-like evidence field: {key!r}")
            reject_secrets(nested)
    elif isinstance(value, list):
        for nested in value:
            reject_secrets(nested)
    elif isinstance(value, str):
        for name in ("VPS_SSHPASS", "NODE_SSHPASS", "SSHPASS"):
            secret = os.environ.get(name)
            require(not secret or secret not in value, f"{name} value leaked into evidence")
        require("SSHPASS=" not in value and "VPS_SSHPASS=" not in value and "NODE_SSHPASS=" not in value, "credential assignment in evidence")

def loopback_address(value):
    require(isinstance(value, str), "gRPC address must be a string")
    host, separator, port_text = value.rpartition(":")
    require(separator and host and port_text.isdigit(), f"invalid gRPC address: {value!r}")
    require(ipaddress.ip_address(host).is_loopback, f"non-loopback gRPC address: {value!r}")
    require(1 <= int(port_text) <= 65535, f"invalid gRPC port: {value!r}")

def validate_artifacts(artifacts):
    require(isinstance(artifacts, dict), "artifacts must be an object")
    for name, record in artifacts.items():
        require(name in BINARY_NAMES, f"unknown artifact: {name}")
        require(isinstance(record, dict), f"artifact {name} is not an object")
        require(isinstance(record.get("sha256"), str) and HEX64_RE.fullmatch(record["sha256"]), f"artifact {name} has invalid SHA-256")
        require(type(record.get("size")) is int and record["size"] > 0, f"artifact {name} has invalid size")

def validate_cleanup(cleanup, stage):
    allowed = {"remote_roots_removed", "process_groups_stopped"}
    if stage == "rpc_fault_window":
        allowed.add("fault_proxy_group_stopped")
    if stage == "control_process_restart":
        allowed.update({"restart_original_group_stopped", "restart_replacement_group_stopped"})
    require(isinstance(cleanup, dict) and set(cleanup) == allowed, "cleanup has invalid fields")
    require(all(type(value) is bool for value in cleanup.values()), "cleanup flags must be boolean")

def validate_lease_probe(summary):
    probe = summary.get("lease_probe")
    require(isinstance(probe, dict), "control evidence requires lease_probe")
    require(probe.get("status") in {"PASS", "not_run"}, "invalid lease_probe.status")
    if summary["stage"] == "control-sidecars":
        require(probe["status"] == "not_run", "control-sidecars must not claim a lease probe")
        return
    require(probe["status"] == "PASS", "control-lease-probe requires an actual successful probe")
    observations = probe.get("nodes")
    require(isinstance(observations, dict) and set(observations) == {"node-a", "node-b"}, "lease probe requires both nodes")
    for node, observation in observations.items():
        require(isinstance(observation, dict), f"{node}: observation is not an object")
        require(observation.get("status") == "PASS" and observation.get("owner") == node, f"{node}: owner/status mismatch")
        require(observation.get("operations") == ["acquire", "renew", "release"], f"{node}: incomplete operations")
        attempts = observation.get("attempts")
        require(isinstance(attempts, dict) and set(attempts) == {"acquire", "renew", "release"}, f"{node}: invalid attempts")
        require(all(attempts[operation] == 1 for operation in ("acquire", "renew", "release")), f"{node}: high-level probe must run once per operation")
        require(type(observation.get("probe_reported_epoch")) is int and observation["probe_reported_epoch"] > 0, f"{node}: invalid probe_reported_epoch")
    rejection = probe.get("release_reject_check")
    require(isinstance(rejection, dict) and rejection.get("status") == "not_run", "release_reject_check must be not_run")
    require(isinstance(rejection.get("reason"), str) and rejection["reason"], "release_reject_check requires a reason")

def validate_full(summary, allow_fault=False):
    require(summary.get("minecraft_started") is True, "full evidence must start Minecraft")
    require(summary.get("world_setup_performed") is True, "full evidence must perform world setup")
    require(summary.get("real_client_started") is True, "full evidence must start a real client")
    for key in ("player", "transfer_id", "checksum", "timeline", "source_snapshot", "source_final", "play_time"):
        require(key in summary, f"full evidence is missing {key}")
    require(isinstance(summary["player"], str) and UUID_RE.fullmatch(summary["player"]), "invalid player UUID")
    require(isinstance(summary["transfer_id"], str) and HEX32_RE.fullmatch(summary["transfer_id"]), "invalid transferId")
    require(isinstance(summary["checksum"], str) and HEX64_RE.fullmatch(summary["checksum"]), "invalid checksum")
    require(type(summary.get("epoch")) is int and summary["epoch"] > 0, "invalid epoch")
    timeline = summary["timeline"]
    require(isinstance(timeline, list) and timeline and all(isinstance(item, str) and item for item in timeline), "timeline must be a non-empty string list")
    require(allow_fault or not {"migration_failed", "client_error"}.intersection(timeline), "timeline contains a failure event")
    require(isinstance(summary["source_snapshot"], dict) and isinstance(summary["source_final"], dict), "source snapshots must be objects")
    for snapshot in (summary["source_snapshot"], summary["source_final"]):
        for name, digest in snapshot.items():
            require(name in {"player_data", "stats", "advancements"}, "unexpected source file kind")
            require(digest is None or (isinstance(digest, str) and HEX64_RE.fullmatch(digest)), "invalid source digest")
    require(summary["source_snapshot"] == summary["source_final"], "source snapshot changed")
    stats = summary["play_time"]
    require(isinstance(stats, dict), "play_time must be an object")
    for key in ("play_time_source", "play_time_target_online", "play_time_target_after_stop"):
        require(type(stats.get(key)) is int and stats[key] > 0, f"invalid {key}")
    require(type(stats.get("growth")) is int and stats["growth"] >= 0, "play_time growth must not be negative")
    require(stats["play_time_target_after_stop"] >= stats["play_time_target_online"], "play_time regressed after the online audit")
    if summary["stage"] == "target_jvm_recovery":
        require(summary.get("recovery") is True, "target recovery must set recovery=true")
        require(timeline.count("recovery_admitted") == 1, "target recovery needs one recovery record")
        require(timeline.count("login_connect") == 2, "target recovery needs two LOGIN events")
        require(timeline.count("transferred_ready") == 2, "target recovery needs two transferred-ready events")
        require("transfer_connect" not in timeline, "target recovery must not use TRANSFER intent")
    elif summary["stage"] == "migration_acceptance":
        require("recovery_admitted" not in timeline, "normal migration must not contain recovery evidence")
        require("transfer_connect" in timeline, "normal migration requires TRANSFER intent")
    elif summary["stage"] == "control_process_restart":
        require(timeline.count("recovery_admitted") == 1, "control restart needs one recovery record")
        require(timeline.count("login_connect") == 2, "control restart needs two LOGIN events")
        require(timeline.count("transferred_ready") == 2, "control restart needs two transferred-ready events")
        require("transfer_connect" not in timeline, "control restart must not use TRANSFER intent")

def validate_restart(summary):
    kind = summary.get("restart_kind")
    require(kind in RESTART_KINDS, f"unknown control restart kind: {kind!r}")
    process = summary.get("process_restart")
    require(isinstance(process, dict), "control restart requires process_restart evidence")
    require(process.get("restart_kind") == kind, "process_restart kind mismatch")
    for key, wanted in (("actual_process_restart", True), ("synthetic_response_loss", False),
                        ("target_jvm_restarted", False), ("operator_assisted", True),
                        ("automatic_source_takeover", False), ("automatic_ha", False)):
        require(process.get(key) is wanted, f"process_restart.{key} must be {wanted}")
    require(summary.get("target_jvm_recovery", False) is False,
            "control restart must not claim target-JVM recovery")
    root = process.get("disposable_root")
    require(isinstance(root, str) and "/loom-multimachine." in root,
            "control restart requires a disposable root")
    identity = process.get("identity")
    require(isinstance(identity, str) and 20 <= len(identity) <= 100,
            "control restart requires a stable identity")
    if kind == "coordinator":
        require(isinstance(process.get("listen"), str) and process["listen"], "coordinator restart requires a listen address")
        if isinstance(summary.get("coordinator_peer"), str):
            require(identity == summary["coordinator_peer"], "coordinator restart changed its peer identity")
    else:
        loopback_address(process.get("grpc"))
    for key in ("original", "replacement"):
        record = process.get(key)
        require(isinstance(record, dict), f"{key} process record is required")
        require(isinstance(record.get("label"), str) and record["label"], f"{key} label is required")
        require(type(record.get("pgid")) is int and record["pgid"] > 1, f"{key} PGID is invalid")
        require(isinstance(record.get("remote_pid"), str) and record["remote_pid"].startswith(root + "/"),
                f"{key} remote_pid must stay in the disposable root")
    require(process["original"].get("stopped") is True, "original process must be stopped")
    require(process["original"]["pgid"] != process["replacement"]["pgid"],
            "replacement must have a different PGID")
    startup = process["replacement"].get("startup")
    require(isinstance(startup, dict), "replacement startup evidence is required")
    if kind == "coordinator":
        require(startup.get("node_id") == identity, "restarted coordinator changed identity")
        require(type(startup.get("control_port")) is int and startup["control_port"] == summary.get("control_port"),
                "restarted coordinator changed its listen port")
    else:
        require(startup.get("node_id") == identity, "restarted sidecar changed identity")
        require(startup.get("grpc") == process["grpc"], "restarted sidecar changed its gRPC port")
    attempts = process.get("launch_attempts")
    maximum = process.get("max_launch_attempts")
    require(isinstance(attempts, list) and 1 <= len(attempts) <= 10, "invalid launch attempts")
    require(type(maximum) is int and len(attempts) <= maximum <= 10, "invalid max launch attempts")
    require(attempts[-1].get("status") == "ready", "last restart attempt must be ready")
    for attempt in attempts:
        require(type(attempt.get("pgid")) is int and attempt["pgid"] > 1, "invalid attempt PGID")
    require(process.get("target_reprepare") == "operator-assisted-idempotent-after-committed-transfer-sent",
            "control restart must record operator-assisted exact TargetReady")
    evidence = process.get("authority_evidence")
    require(isinstance(evidence, dict) and set(evidence) == {"before_restart", "after_restart", "after_active_reconnect"},
            "restart authority_evidence requires three phases")
    fields = {"checksum", "epoch", "node", "owner", "player", "restoreRequired", "snapshotBytes", "snapshotSize", "source", "state", "target", "transferId", "transferSent"}
    for phase, state, restore in (("before_restart", "COMMITTED", True), ("after_restart", "COMMITTED", True), ("after_active_reconnect", "ACTIVE", False)):
        record = evidence[phase]
        require(isinstance(record, dict) and set(record) == fields, f"{phase}: invalid authority fields")
        require(record["player"] == summary["player"] and record["transferId"] == summary["transfer_id"] and record["checksum"] == summary["checksum"] and record["epoch"] == summary["epoch"], f"{phase}: transfer identity mismatch")
        require(record["node"] == "node-b" and record["owner"] == "node-b" and record["source"] == "node-a" and record["target"] == "node-b", f"{phase}: authority owner/source/target mismatch")
        require(record["state"] == state and record["transferSent"] is True and record["restoreRequired"] is restore, f"{phase}: wrong authority state or restore flag")
        require(type(record["snapshotSize"]) is int and record["snapshotSize"] > 0, f"{phase}: invalid snapshotSize")
        require(record["snapshotBytes"] == (record["snapshotSize"] if restore else 0), f"{phase}: snapshot bytes contradict restore flag")
    require(evidence["before_restart"] == evidence["after_restart"],
            "restart changed COMMITTED authority or retained snapshot")

def validate_fault(summary):
    name = summary.get("fault_window")
    require(name in FAULT_WINDOWS, f"unknown RPC fault window: {name!r}")
    rpc, mode, node = FAULT_WINDOWS[name]
    proxy = summary.get("fault_proxy")
    require(isinstance(proxy, dict) and set(proxy) == {"node", "address", "rpc", "mode", "injected_count"}, "invalid fault_proxy fields")
    require(proxy["node"] == node and proxy["rpc"] == rpc and proxy["mode"] == mode and proxy["injected_count"] == 1, "fault proxy identity or count mismatch")
    loopback_address(proxy["address"])
    addresses = summary.get("jvm_grpc")
    require(isinstance(addresses, dict) and set(addresses) == {"node-a", "node-b"}, "jvm_grpc must contain both nodes")
    for address in addresses.values():
        loopback_address(address)
    require(addresses[node] == proxy["address"], "selected JVM is not routed through the injected proxy")
    require(summary.get("process_crash_validated", False) is False, "RPC fault evidence must not claim process-crash validation")
    timeline = summary["timeline"]
    require(timeline.count("fault_proxy_injected") == 1 and "recovery_admitted" not in timeline and "client_error" not in timeline, "invalid RPC fault timeline")
    if rpc == "MarkTransferSent":
        require(timeline.count("migration_failed") == 1 and "migration_admit_failed" not in timeline, "Mark fault has wrong failure records")
        require("join_retry_wait" not in timeline and "join_retry_connect" not in timeline, "Mark fault used a join retry")
    else:
        require(timeline.count("migration_admit_failed") == 1 and "migration_failed" not in timeline, "Join fault has wrong failure records")
        require(timeline.count("join_retry_wait") == 1 and timeline.count("join_retry_connect") == 1, "Join fault requires one controlled retry")
        if name == "join-before-persistence":
            require(timeline.count("transfer_connect") == 2 and "login_connect" not in timeline, "pre-ACTIVE retry must use TRANSFER")
        else:
            require(timeline.count("login_connect") == 1 and "transferred_placed" not in timeline, "post-ACTIVE LOGIN must not replay placement")
    evidence = summary.get("authority_evidence")
    require(isinstance(evidence, dict) and set(evidence) == {"after_failure", "after_retry"}, "authority_evidence requires before/after records")
    failure_state = "ACTIVE" if name == "join-after-response-loss" else "COMMITTED"
    retry_state = "COMMITTED" if rpc == "MarkTransferSent" else "ACTIVE"
    failure_sent = rpc == "JoinComplete" or mode == "after-response-loss"
    for phase, state, sent, restore in (("after_failure", failure_state, failure_sent, failure_state != "ACTIVE"), ("after_retry", retry_state, True, rpc == "MarkTransferSent")):
        record = evidence[phase]
        fields = {"checksum", "epoch", "node", "owner", "player", "restoreRequired", "snapshotBytes", "snapshotSize", "source", "state", "target", "transferId", "transferSent"}
        require(isinstance(record, dict) and set(record) == fields, f"{phase}: invalid authority fields")
        require(record["player"] == summary["player"] and record["transferId"] == summary["transfer_id"] and record["checksum"] == summary["checksum"] and record["epoch"] == summary["epoch"], f"{phase}: transfer identity mismatch")
        require(record["node"] == "node-b" and record["owner"] == "node-b" and record["source"] == "node-a" and record["target"] == "node-b", f"{phase}: authority owner/source/target mismatch")
        require(record["state"] == state and record["transferSent"] is sent and record["restoreRequired"] is restore, f"{phase}: wrong authority state or restore flag")
        require(type(record["snapshotSize"]) is int and record["snapshotSize"] > 0, f"{phase}: invalid snapshotSize")
        require(record["snapshotBytes"] == (record["snapshotSize"] if restore else 0), f"{phase}: snapshot bytes contradict restore flag")

def validate_concurrency(summary):
    require(summary.get("minecraft_started") is True, "concurrency evidence must start Minecraft")
    require(summary.get("world_setup_performed") is True, "concurrency evidence must perform world setup")
    require(summary.get("real_client_started") is True, "concurrency evidence must start real clients")
    cycles = summary.get("cycles")
    require(type(cycles) is int and 1 <= cycles <= 4, "concurrency cycles must be 1..4")
    soak = summary.get("soak_crash_b")
    require(type(soak) is bool, "soak_crash_b must be boolean")
    require(type(summary.get("simultaneous", False)) is bool, "simultaneous must be boolean")
    require(not (summary.get("simultaneous", False) and soak),
            "simultaneous evidence must not claim the sequential B-crash window")
    players = summary.get("players")
    require(isinstance(players, list) and 2 <= len(players) <= 4, "concurrency requires 2..4 players")
    require(len({player.get("uuid") for player in players}) == len(players), "duplicate concurrency player UUID")
    require(len({tuple(player.get("second_target", [])) for player in players}) == len(players),
            "duplicate concurrency second-block target")
    for player in players:
        uuid = player.get("uuid")
        require(isinstance(uuid, str) and UUID_RE.fullmatch(uuid), "invalid concurrency player UUID")
        require(isinstance(player.get("name"), str) and player["name"], "concurrency player name is required")
        require(type(player.get("index")) is int and player["index"] >= 0, "invalid concurrency player index")
        require(len(player.get("second_target", [])) == 3, "invalid second-block target")
        history = player.get("play_time_history")
        require(isinstance(history, list) and len(history) == cycles + 1 and all(type(value) is int and value > 0 for value in history),
                f"{uuid}: invalid play_time history")
        require(all(history[index] > history[index - 1] for index in range(1, len(history))),
                f"{uuid}: play_time did not grow across every cycle")
        after_stop = player.get("after_stop_play_time")
        require(type(after_stop) is int and after_stop >= history[-1], f"{uuid}: play_time regressed after stop")
        require(type(player.get("final_play_time_growth")) is int and player["final_play_time_growth"] > 0,
                f"{uuid}: no play_time growth across soak")
        evidence = player.get("cycle_evidence")
        require(isinstance(evidence, list) and len(evidence) == cycles, f"{uuid}: missing cycle evidence")
        for cycle in evidence:
            number = cycle.get("cycle")
            direction = "A->B" if number % 2 else "B->A"
            source = "node-a" if number % 2 else "node-b"
            target = "node-b" if number % 2 else "node-a"
            require(type(number) is int and 1 <= number <= cycles and cycle.get("direction") == direction,
                    f"{uuid}: invalid cycle direction")
            require(cycle.get("player") == uuid and cycle.get("epoch") == number + 1,
                    f"{uuid}: cycle identity or epoch mismatch")
            require(isinstance(cycle.get("transferId"), str) and HEX32_RE.fullmatch(cycle["transferId"]),
                    f"{uuid}: invalid cycle transferId")
            require(isinstance(cycle.get("checksum"), str) and HEX64_RE.fullmatch(cycle["checksum"]),
                    f"{uuid}: invalid cycle checksum")
            require(isinstance(cycle.get("sealed_snapshot"), dict) and cycle["sealed_snapshot"] == cycle.get("source_final"),
                    f"{uuid}: source files changed during cycle")
            require(cycle.get("online_play_time") == history[number], f"{uuid}: cycle play_time mismatch")
            active = cycle.get("active")
            fields = {"checksum", "epoch", "node", "owner", "player", "restoreRequired", "snapshotBytes", "snapshotSize", "source", "state", "target", "transferId", "transferSent"}
            require(isinstance(active, dict) and set(active) == fields, f"{uuid}: invalid ACTIVE authority fields")
            require(active["player"] == uuid and active["transferId"] == cycle["transferId"] and active["checksum"] == cycle["checksum"] and active["epoch"] == number + 1,
                    f"{uuid}: ACTIVE identity mismatch")
            require(active["node"] == target and active["owner"] == target and active["source"] == source and active["target"] == target,
                    f"{uuid}: ACTIVE source/target mismatch")
            require(active["state"] == "ACTIVE" and active["transferSent"] is True and active["restoreRequired"] is False and active["snapshotBytes"] == 0,
                    f"{uuid}: ACTIVE restore/replay evidence mismatch")
            crash = cycle.get("crash")
            if soak and player["index"] == 0 and number % 2:
                require(isinstance(crash, dict), f"{uuid}: missing odd-cycle crash evidence")
            else:
                require(crash is None, f"{uuid}: unexpected crash outside first-player A->B window")
            if crash is not None:
                require(soak and player["index"] == 0 and player.get("crash_participant") is True and number % 2 == 1,
                        f"{uuid}: invalid crash participant or cycle")
                require(type(crash.get("original_pgid")) is int and type(crash.get("replacement_pgid")) is int
                        and crash["original_pgid"] > 1 and crash["replacement_pgid"] > 1
                        and crash["original_pgid"] != crash["replacement_pgid"],
                        f"{uuid}: invalid crash PGID evidence")
                before, after = crash.get("before"), crash.get("after")
                require(isinstance(before, dict) and before == after, f"{uuid}: crash changed retained snapshot")
                require(before["state"] == "COMMITTED" and before["restoreRequired"] is True
                        and before["snapshotBytes"] == before["snapshotSize"],
                        f"{uuid}: crash did not retain the COMMITTED snapshot")
        timeline = player.get("timeline")
        require(isinstance(timeline, list) and timeline and not {"migration_failed", "client_error"}.intersection(timeline),
                f"{uuid}: invalid or failed event timeline")
        require(isinstance(player.get("event_records"), list), f"{uuid}: missing event records")
    stats = summary.get("play_time", {}).get("players")
    require(isinstance(stats, dict) and set(stats) == {player["uuid"] for player in players},
            "play_time player map does not match concurrency players")
    for player in players:
        record = stats[player["uuid"]]
        require(record.get("after_stop") == player["after_stop_play_time"] and record.get("growth") == player["final_play_time_growth"],
                f"{player['uuid']}: play_time summary mismatch")


def validate_summary(summary):
    reject_secrets(summary)
    require(summary.get("schema_version") == 1, "unsupported schema_version")
    status = summary.get("status")
    require(status in {"PASS", "FAIL"}, "status must be PASS or FAIL")
    stage = summary.get("stage")
    scope = summary.get("scope")
    require(stage in CONTROL_STAGES | set(FULL_SCOPES), f"unknown stage: {stage!r}")
    require(scope == "control-preflight" or scope in FULL_SCOPES.values(), f"unknown scope: {scope!r}")
    if stage in CONTROL_STAGES:
        require(scope == "control-preflight", "control stages must use control-preflight scope")
    else:
        require(scope == FULL_SCOPES[stage], "full stage and scope do not match")
    require(summary.get("control_mode") in {"quic-v1", "tcp", "ssh"}, "invalid control_mode")
    if "artifacts" in summary:
        validate_artifacts(summary["artifacts"])
    if "sidecar_grpc" in summary:
        require(isinstance(summary["sidecar_grpc"], dict), "sidecar_grpc must be an object")
        for node, address in summary["sidecar_grpc"].items():
            require(node in {"node-a", "node-b"}, f"unexpected sidecar node: {node}")
            loopback_address(address)
    cleanup = summary.get("cleanup")
    validate_cleanup(cleanup, stage)
    if status == "PASS":
        require(cleanup["remote_roots_removed"] and cleanup["process_groups_stopped"], "PASS requires verified cleanup")
        if stage == "rpc_fault_window":
            require(cleanup["fault_proxy_group_stopped"], "RPC fault PASS requires proxy cleanup")
        if stage == "control_process_restart":
            require(cleanup["restart_original_group_stopped"] and cleanup["restart_replacement_group_stopped"],
                    "control restart PASS requires both process groups stopped")
    if stage in CONTROL_STAGES:
        require(summary.get("minecraft_started") is False, "control evidence must not start Minecraft")
        require(summary.get("world_setup_performed") is False, "control evidence must not perform world setup")
        require(summary.get("real_client_started") is False, "control evidence must not start a real client")
        validate_lease_probe(summary)
    elif stage == "rpc_fault_window":
        validate_full(summary, allow_fault=True)
        validate_fault(summary)
    elif stage == "control_process_restart":
        validate_full(summary)
        validate_restart(summary)
    elif stage == "concurrency_soak":
        validate_concurrency(summary)
    else:
        validate_full(summary)
    if "error" in summary:
        require(isinstance(summary["error"], str) and len(summary["error"]) <= MAX_ERROR_BYTES, "error is not a bounded string")
    return summary

def canonical_json(summary):
    return json.dumps(summary, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n"

def render_markdown(summary, chinese=False):
    stage = summary["stage"]
    if chinese:
        lines = ["# 多机证据", "", f"- 状态：`{summary['status']}`", f"- 阶段：`{stage}`", f"- 范围：`{summary['scope']}`", f"- 控制模式：`{summary['control_mode']}`", ""]
    else:
        lines = ["# Multi-machine evidence", "", f"- Status: `{summary['status']}`", f"- Stage: `{stage}`", f"- Scope: `{summary['scope']}`", f"- Control mode: `{summary['control_mode']}`", ""]
    cleanup = summary["cleanup"]
    lines += (["## 清理", "", f"- 远端目录删除并核实：`{cleanup['remote_roots_removed']}`", f"- 进程组停止：`{cleanup['process_groups_stopped']}`", ""] if chinese else ["## Cleanup", "", f"- Remote roots removed and absent: `{cleanup['remote_roots_removed']}`", f"- Process groups stopped: `{cleanup['process_groups_stopped']}`", ""])
    if stage == "rpc_fault_window":
        proxy = summary["fault_proxy"]
        before = summary["authority_evidence"]["after_failure"]
        after = summary["authority_evidence"]["after_retry"]
        lines += (["## RPC 故障窗口", "", f"- 窗口：`{summary['fault_window']}`", f"- RPC：`{proxy['rpc']}`", f"- 模式：`{proxy['mode']}`", f"- 注入次数：`{proxy['injected_count']}`", f"- 代理进程组停止：`{cleanup['fault_proxy_group_stopped']}`", f"- 故障后：`{before['state']}` / transferSent=`{before['transferSent']}` / restoreRequired=`{before['restoreRequired']}`", f"- 重试后：`{after['state']}` / transferSent=`{after['transferSent']}` / restoreRequired=`{after['restoreRequired']}`", "- 这是实际 RPC 故障注入证据，不是进程崩溃验证。", ""] if chinese else ["## RPC fault window", "", f"- Window: `{summary['fault_window']}`", f"- RPC: `{proxy['rpc']}`", f"- Mode: `{proxy['mode']}`", f"- Injections: `{proxy['injected_count']}`", f"- Proxy process group stopped: `{cleanup['fault_proxy_group_stopped']}`", f"- After failure: `{before['state']}` / transferSent=`{before['transferSent']}` / restoreRequired=`{before['restoreRequired']}`", f"- After retry: `{after['state']}` / transferSent=`{after['transferSent']}` / restoreRequired=`{after['restoreRequired']}`", "- This is real RPC fault-injection evidence, not process-crash validation.", ""])
    if stage == "control_process_restart":
        process = summary["process_restart"]
        before = process["authority_evidence"]["before_restart"]
        after = process["authority_evidence"]["after_restart"]
        active = process["authority_evidence"]["after_active_reconnect"]
        endpoint = f"listen=`{process['listen']}`" if "listen" in process else f"grpc=`{process['grpc']}`"
        lines += (["## 控制进程重启", "", f"- 组件：`{summary['restart_kind']}`", f"- 原 PGID：`{process['original']['pgid']}`（已停止），新 PGID：`{process['replacement']['pgid']}`", f"- 一次性目录：`{process['disposable_root']}`", f"- 身份：`{process['identity']}`", f"- {endpoint}", f"- 原进程组停止：`{cleanup['restart_original_group_stopped']}`，新进程组停止：`{cleanup['restart_replacement_group_stopped']}`", f"- 重启前：`{before['state']}` / restoreRequired=`{before['restoreRequired']}`", f"- 重启后：`{after['state']}` / restoreRequired=`{after['restoreRequired']}`", f"- ACTIVE 重连：`{active['state']}` / restoreRequired=`{active['restoreRequired']}`", "- 这是操作员辅助的进程重启证据，不是自动 HA、源端接管或 B JVM 崩溃恢复。", ""] if chinese else ["## Control process restart", "", f"- Component: `{summary['restart_kind']}`", f"- Original PGID: `{process['original']['pgid']}` (stopped), replacement PGID: `{process['replacement']['pgid']}`", f"- Disposable root: `{process['disposable_root']}`", f"- Identity: `{process['identity']}`", f"- {endpoint}", f"- Original group stopped: `{cleanup['restart_original_group_stopped']}`, replacement group stopped: `{cleanup['restart_replacement_group_stopped']}`", f"- Before restart: `{before['state']}` / restoreRequired=`{before['restoreRequired']}`", f"- After restart: `{after['state']}` / restoreRequired=`{after['restoreRequired']}`", f"- ACTIVE reconnect: `{active['state']}` / restoreRequired=`{active['restoreRequired']}`", "- This is operator-assisted process-restart evidence, not automatic HA, source takeover, or B-JVM crash recovery.", ""])
    if stage == "concurrency_soak":
        lines += (["## 多玩家并发与反复迁移", "", f"- 玩家数：`{len(summary['players'])}`，循环数：`{summary['cycles']}`，同时 transfer：`{summary.get('simultaneous', False)}`，B 崩溃 soak：`{summary['soak_crash_b']}`", ""] if chinese else ["## Concurrent players and alternating migration", "", f"- Players: `{len(summary['players'])}`, cycles: `{summary['cycles']}`, simultaneous transfer: `{summary.get('simultaneous', False)}`, B-crash soak: `{summary['soak_crash_b']}`", ""])
        for player in summary["players"]:
            lines.append(f"- {player['name']} `{player['uuid']}`: growth `{player['final_play_time_growth']}`, after-stop `{player['after_stop_play_time']}`")
            for cycle in player["cycle_evidence"]:
                crash = "; B crashed before any B admission" if cycle.get("crash") else ""
                lines.append(f"  - cycle `{cycle['cycle']}` `{cycle['direction']}` transferId=`{cycle['transferId']}` play_time=`{cycle['online_play_time']}`{crash}")
        lines += (["", "- 每个玩家的 sealed 快照与源端最终文件一致；play_time 每轮增长；其他玩家保持在线；第二轮不重放金块放置。", ""] if chinese else ["", "- Each player's sealed snapshot matches its final source files; play_time grows every cycle; other players stay online; placement is not replayed after cycle 1.", ""])
    if stage in CONTROL_STAGES:
        probe = summary["lease_probe"]
        lines += ([f"- lease probe：`{probe['status']}`", f"- 拒绝 RPC 检查：`{probe.get('release_reject_check', {}).get('status', 'not_run')}`", "- 本阶段不执行世界 setup、Minecraft JVM 或真实客户端。", ""] if chinese else [f"- Lease probe: `{probe['status']}`", f"- Rejection RPC check: `{probe.get('release_reject_check', {}).get('status', 'not_run')}`", "- No world setup, Minecraft JVM, or real client was performed.", ""])
    elif stage != "concurrency_soak":
        lines += (["## 玩家迁移", "", f"- 玩家：`{summary['player']}`", f"- transferId：`{summary['transfer_id']}`", f"- epoch：`{summary['epoch']}`", f"- checksum：`{summary['checksum']}`", ""] if chinese else ["## Player migration", "", f"- Player: `{summary['player']}`", f"- transferId: `{summary['transfer_id']}`", f"- epoch: `{summary['epoch']}`", f"- checksum: `{summary['checksum']}`", ""])
        lines += ["### 时间线" if chinese else "### Timeline", "", "```text", " -> ".join(summary["timeline"]), "```", ""]
        stats = summary["play_time"]
        lines += ([f"- play_time：源端 `{stats['play_time_source']}`，目标在线 `{stats['play_time_target_online']}`，目标停止后 `{stats['play_time_target_after_stop']}`，增长 `{stats['growth']}`。", "- 源端三份玩家文件与最终快照字节一致。", ""] if chinese else [f"- play_time: source `{stats['play_time_source']}`, target online `{stats['play_time_target_online']}`, after stop `{stats['play_time_target_after_stop']}`, growth `{stats['growth']}`.", "- The three source player files are byte-identical to the final snapshot.", ""])
    if summary.get("artifacts"):
        lines += ["## 构建产物", "", "| 名称 | SHA-256 | 字节数 |", "| --- | --- | ---: |"] if chinese else ["## Artifacts", "", "| Name | SHA-256 | Bytes |", "| --- | --- | ---: |"]
        for name, record in sorted(summary["artifacts"].items()):
            lines.append(f"| {name} | `{record['sha256']}` | {record['size']} |")
        lines.append("")
    if summary["status"] == "FAIL" and summary.get("error"):
        lines += ["## 失败原因" if chinese else "## Failure", "", "```text", summary["error"], "```", ""]
    lines += (["本证据只描述实际记录的范围，不宣称共享 world-store、生产认证、公网 NAT 穿透或自动 HA。", ""] if chinese else ["This evidence is limited to the recorded scope; it does not claim shared world storage, production authentication, public NAT traversal, or automatic HA.", ""])
    return "\n".join(lines)

def render(summary):
    validate_summary(summary)
    return canonical_json(summary), render_markdown(summary, False), render_markdown(summary, True)

def write_rendered(summary, output_dir):
    canonical, english, chinese = render(summary)
    output_dir = Path(output_dir)
    require(not output_dir.exists(), f"output directory already exists; stale PASS is not reusable: {output_dir}")
    require(output_dir.parent.is_dir(), f"output parent is not a directory: {output_dir.parent}")
    temporary = Path(tempfile.mkdtemp(prefix=output_dir.name + ".tmp-", dir=output_dir.parent))
    try:
        (temporary / "summary.json").write_text(canonical, encoding="utf-8")
        (temporary / "evidence.md").write_text(english, encoding="utf-8")
        (temporary / "evidence.zh-CN.md").write_text(chinese, encoding="utf-8")
        os.replace(temporary, output_dir)
    except BaseException:
        shutil.rmtree(temporary, ignore_errors=True)
        raise
    return output_dir

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--output-dir", required=True)
    args = parser.parse_args(argv)
    try:
        summary = read_input(args.input)
        write_rendered(summary, args.output_dir)
    except (EvidenceError, OSError, UnicodeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    print("PASS: evidence rendered" if summary["status"] == "PASS" else "FAIL: input evidence status=FAIL", flush=True)
    print("LOOM_EVIDENCE_JSON:" + canonical_json(summary).rstrip("\n"), flush=True)
    return 0 if summary["status"] == "PASS" else 1

if __name__ == "__main__":
    raise SystemExit(main())
