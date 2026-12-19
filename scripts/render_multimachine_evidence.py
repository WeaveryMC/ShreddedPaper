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
FULL_SCOPES = {"migration_acceptance": "real-player-multimachine-migration", "target_jvm_recovery": "real-player-multimachine-target-jvm-recovery"}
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

def validate_cleanup(cleanup):
    require(isinstance(cleanup, dict) and set(cleanup) == {"remote_roots_removed", "process_groups_stopped"}, "cleanup has invalid fields")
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

def validate_full(summary):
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
    require(not {"migration_failed", "client_error"}.intersection(timeline), "timeline contains a failure event")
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
    else:
        require("recovery_admitted" not in timeline, "normal migration must not contain recovery evidence")
        require("transfer_connect" in timeline, "normal migration requires TRANSFER intent")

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
    validate_cleanup(cleanup)
    if status == "PASS":
        require(cleanup["remote_roots_removed"] and cleanup["process_groups_stopped"], "PASS requires verified cleanup")
    if stage in CONTROL_STAGES:
        require(summary.get("minecraft_started") is False, "control evidence must not start Minecraft")
        require(summary.get("world_setup_performed") is False, "control evidence must not perform world setup")
        require(summary.get("real_client_started") is False, "control evidence must not start a real client")
        validate_lease_probe(summary)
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
    if stage in CONTROL_STAGES:
        probe = summary["lease_probe"]
        lines += ([f"- lease probe：`{probe['status']}`", f"- 拒绝 RPC 检查：`{probe.get('release_reject_check', {}).get('status', 'not_run')}`", "- 本阶段不执行世界 setup、Minecraft JVM 或真实客户端。", ""] if chinese else [f"- Lease probe: `{probe['status']}`", f"- Rejection RPC check: `{probe.get('release_reject_check', {}).get('status', 'not_run')}`", "- No world setup, Minecraft JVM, or real client was performed.", ""])
    else:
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
