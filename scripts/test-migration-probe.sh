#!/usr/bin/env bash
# Disposable two-JVM ordered Loom checkpoint handoff harness.
#
# The Java probe contract asserted by this script:
#   LOOM_MIGRATION_PREPARED {json}       checkpoint_id/source_node_id/target_node_id/
#                                        source_address/world/region_x/region_z/epoch/
#                                        drain_until_ms/stale_writes_discarded/
#                                        stale_outcome=STALE_DISCARDED and stale_marker_absent=true
#   LOOM_MIGRATION_RESTORED {json}       epoch/chunks/fixture_verified=true/
#                                        commit_outcome=COMMITTED plus a truthy marker field
#                                        (current code: commit_marker_present=true)
#   LOOM_MIGRATION_COMPLETE {json}       epoch/owner
#   LOOM_MIGRATION_AUTHORIZED {json}     epoch/owner
#   LOOM_MIGRATION_PROBE failed ...      command failure (followed by a stack trace)
#   LOOM_MIGRATION_COMMIT_PROBE {json}   current real commit-boundary rejection after authority
#                                        loss: commit_outcome=AUTHORIZATION_FAILED,
#                                        marker_absent=true, stale_metric_unchanged=true,
#                                        authorization_failures>=1, authorization_status is
#                                        present, and authorization_lease_expired=false. A
#                                        natural "region lease expired" result is rejected.
#   LOOM_MIGRATION_COMMIT_REJECTED ...   planned/alternate rejection token accepted as well
#   LOOM_MIGRATION_STALE_PROBE {json}    real current-local-epoch Moonrise write rejected at
#                                        the stale fence: commit_outcome=STALE_DISCARDED,
#                                        marker_absent=true, stale_writes_discarded>=1
#
# This is an integration harness only. It never touches an existing world, EasyTier,
# or host network configuration: all servers use disposable directories, loopback
# addresses, and ephemeral ports.
set -euo pipefail

usage() {
  cat <<'USAGE'
usage: test-migration-probe.sh [options] /path/to/paperclip.jar /path/to/loom-repo [java]

Runs an ordered two-JVM Loom checkpoint handoff against two disposable Paper
servers in a fresh temporary directory. The source (node-a) prepares the Region,
the target (node-b) accepts/restores it, the source completes the handoff, and a
real commit probe must be rejected after the shared authority is stopped. The
commit phase accepts either LOOM_MIGRATION_COMMIT_PROBE with
commit_outcome=AUTHORIZATION_FAILED and marker_absent=true (current probe) or
the planned LOOM_MIGRATION_COMMIT_REJECTED token, but rejects a natural Region
lease expiry as proof of authority loss. A separate commit-stale probe proves
the real stale-write fence on the stopped source and on the retired source.

Options:
  --corrupt-checkpoint      Run the negative path instead: corrupt the source
                            checkpoint payload after prepare and before accept.
  --no-corrupt-checkpoint   Disable corruption mode (overrides the environment).
  --keep-tmp                Always preserve the temporary working directory.
  --no-keep-tmp             Always remove the temporary working directory.
  -h, --help                Show this message and exit.

Environment:
  LOOM_MIGRATION_CORRUPT_CHECKPOINT=1   Same as --corrupt-checkpoint.
  CORRUPT_CHECKPOINT=1                  Lower-precedence alias for the above.
  KEEP_TMP=1|0                          Same as --keep-tmp / --no-keep-tmp.
                                        Default: always remove the temporary directory.
  JAVA, GO, PYTHON                      Tool overrides (java / go / python3).
  LOOM_MIGRATION_STARTUP_TIMEOUT        Per-server startup timeout in seconds (300).
  LOOM_MIGRATION_READY_TIMEOUT          Coordinator/sidecar readiness timeout (60).
  LOOM_MIGRATION_COMMAND_TIMEOUT        Per-command outcome timeout (300).
  LOOM_MIGRATION_FAILURE_TIMEOUT        Negative-outcome/reason timeout (90).
  LOOM_MIGRATION_SHUTDOWN_TIMEOUT       Graceful server shutdown timeout (60).

The temporary directory is printed at startup and removed on both success and
failure by default. Preserve it only with an explicit --keep-tmp / KEEP_TMP=1.
All JSON and log processing uses `python -I` with file paths passed as arguments.
USAGE
}

section() { printf '\n== %s ==\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

normalize_bool() {
  case "$1" in
    1|true|TRUE|True|yes|YES|on|ON) printf '1' ;;
    0|false|FALSE|False|no|NO|off|OFF) printf '0' ;;
    auto|AUTO|Auto|'') printf 'auto' ;;
    *) return 1 ;;
  esac
}

require_uint() {
  local name=$1 value=$2
  [[ $value =~ ^[0-9]+$ ]] || die "$name must be a non-negative integer, got: $value"
  (( 10#$value > 0 )) || die "$name must be greater than zero"
}

canonical() {
  if command -v realpath >/dev/null 2>&1; then
    realpath -- "$1"
    return
  fi
  if [[ -d $1 ]]; then
    (cd "$1" && pwd)
    return
  fi
  local directory base
  directory=$(dirname "$1")
  base=$(basename "$1")
  (cd "$directory" && printf '%s/%s\n' "$(pwd)" "$base")
}

POSITIONAL=()
CORRUPT=${LOOM_MIGRATION_CORRUPT_CHECKPOINT:-${CORRUPT_CHECKPOINT:-0}}
KEEP_TMP=${KEEP_TMP:-0}
for argument in "$@"; do
  case "$argument" in
    --corrupt-checkpoint) CORRUPT=1 ;;
    --no-corrupt-checkpoint) CORRUPT=0 ;;
    --keep-tmp) KEEP_TMP=1 ;;
    --no-keep-tmp) KEEP_TMP=0 ;;
    -h|--help) usage; exit 0 ;;
    --*)
      printf 'unknown option: %s\n' "$argument" >&2
      usage >&2
      exit 2
      ;;
    *) POSITIONAL+=("$argument") ;;
  esac
done

if (( ${#POSITIONAL[@]} < 2 || ${#POSITIONAL[@]} > 3 )); then
  usage >&2
  exit 2
fi

if ! CORRUPT=$(normalize_bool "$CORRUPT"); then
  die "corruption mode must be 0, 1, true, false, yes, no, on, off, or auto"
fi
if ! KEEP_TMP=$(normalize_bool "$KEEP_TMP"); then
  die "KEEP_TMP must be 0, 1, true, false, yes, no, on, off, or auto"
fi
if [[ $CORRUPT == auto ]]; then
  CORRUPT=0
fi

JAR_ARGUMENT=${POSITIONAL[0]}
LOOM_ARGUMENT=${POSITIONAL[1]}
JAVA=${POSITIONAL[2]:-${JAVA:-java}}
GO=${GO:-go}
PYTHON=${PYTHON:-python3}

[[ -f $JAR_ARGUMENT ]] || die "paperclip jar not found: $JAR_ARGUMENT"
[[ -d $LOOM_ARGUMENT ]] || die "Loom repository not found: $LOOM_ARGUMENT"
JAR=$(canonical "$JAR_ARGUMENT")
LOOM_REPO=$(canonical "$LOOM_ARGUMENT")
[[ -f $JAR ]] || die "cannot resolve paperclip jar: $JAR_ARGUMENT"
[[ -d $LOOM_REPO/cmd/loom-coordinator ]] || die "not a Loom repository: $LOOM_REPO"
[[ -d $LOOM_REPO/cmd/loom-sidecar ]] || die "missing cmd/loom-sidecar in $LOOM_REPO"
[[ -d $LOOM_REPO/cmd/loom-transport ]] || die "missing cmd/loom-transport in $LOOM_REPO"
command -v "$JAVA" >/dev/null 2>&1 || die "java executable not found: $JAVA"
command -v "$GO" >/dev/null 2>&1 || die "go executable not found: $GO"
command -v "$PYTHON" >/dev/null 2>&1 \
  || die "python executable not found: $PYTHON (set PYTHON=/path/to/python3)"
"$PYTHON" -I -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 6) else 1)' \
  || die "python 3.6 or newer with -I support is required: $PYTHON"

STARTUP_TIMEOUT=${LOOM_MIGRATION_STARTUP_TIMEOUT:-300}
READY_TIMEOUT=${LOOM_MIGRATION_READY_TIMEOUT:-60}
COMMAND_TIMEOUT=${LOOM_MIGRATION_COMMAND_TIMEOUT:-300}
FAILURE_TIMEOUT=${LOOM_MIGRATION_FAILURE_TIMEOUT:-90}
SHUTDOWN_TIMEOUT=${LOOM_MIGRATION_SHUTDOWN_TIMEOUT:-60}
require_uint LOOM_MIGRATION_STARTUP_TIMEOUT "$STARTUP_TIMEOUT"
require_uint LOOM_MIGRATION_READY_TIMEOUT "$READY_TIMEOUT"
require_uint LOOM_MIGRATION_COMMAND_TIMEOUT "$COMMAND_TIMEOUT"
require_uint LOOM_MIGRATION_FAILURE_TIMEOUT "$FAILURE_TIMEOUT"
require_uint LOOM_MIGRATION_SHUTDOWN_TIMEOUT "$SHUTDOWN_TIMEOUT"

umask 077
WORK=$(mktemp -d "${TMPDIR:-/tmp}/loom-migration-probe-XXXXXX") \
  || die "cannot create a temporary work directory"
WORK=$(canonical "$WORK")
BIN="$WORK/bin"
KEYS="$WORK/keys"
PY_DIR="$WORK/py"
STORE_A="$WORK/store-a"
STORE_B="$WORK/store-b"
AUTHORITY_DIR="$WORK/authority"
LOG_COORD="$WORK/coordinator.json"
ERR_COORD="$WORK/coordinator.err"
LOG_SIDECAR_A="$WORK/sidecar-a.json"
LOG_SIDECAR_B="$WORK/sidecar-b.json"
ERR_SIDECAR_A="$WORK/sidecar-a.err"
ERR_SIDECAR_B="$WORK/sidecar-b.err"
LOG_A="$WORK/server-a.log"
LOG_B="$WORK/server-b.log"
FIFO_A="$WORK/server-a.fifo"
FIFO_B="$WORK/server-b.fifo"
mkdir -p "$BIN" "$KEYS" "$PY_DIR" "$STORE_A" "$STORE_B" "$AUTHORITY_DIR"

NODE_A=node-a
NODE_B=node-b
REGION_X=100
REGION_Z=100

PIDS=()
SERVER_PIDS=()
PID_COORD=""
PID_SIDECAR_A=""
PID_SIDECAR_B=""
PID_SERVER_A=""
PID_SERVER_B=""
FIFO_A_OPEN=0
FIFO_B_OPEN=0
CLEANED=0
MATCH_LINE=""
MATCH_TOKEN=""

printf 'work directory: %s\n' "$WORK" >&2

cleanup() {
  local status=$?
  if (( CLEANED == 1 )); then
    return 0
  fi
  CLEANED=1
  trap - EXIT INT TERM
  set +e

  if (( FIFO_A_OPEN == 1 )); then
    printf 'stop\n' >&3 2>/dev/null || true
  fi
  if (( FIFO_B_OPEN == 1 )); then
    printf 'stop\n' >&4 2>/dev/null || true
  fi

  local deadline alive i pid
  if (( ${#SERVER_PIDS[@]} > 0 )); then
    deadline=$((SECONDS + SHUTDOWN_TIMEOUT))
    while (( SECONDS < deadline )); do
      alive=0
      for pid in ${SERVER_PIDS[@]+"${SERVER_PIDS[@]}"}; do
        if kill -0 "$pid" 2>/dev/null; then
          alive=1
        fi
      done
      if (( alive == 0 )); then
        break
      fi
      sleep 0.2
    done
  fi

  if (( ${#PIDS[@]} > 0 )); then
    for (( i=${#PIDS[@]}-1; i>=0; i-- )); do
      pid=${PIDS[$i]}
      if kill -0 "$pid" 2>/dev/null; then
        kill -TERM "$pid" 2>/dev/null || true
      fi
    done
    deadline=$((SECONDS + 15))
    while (( SECONDS < deadline )); do
      alive=0
      for pid in ${PIDS[@]+"${PIDS[@]}"}; do
        if kill -0 "$pid" 2>/dev/null; then
          alive=1
        fi
      done
      if (( alive == 0 )); then
        break
      fi
      sleep 0.2
    done
    for pid in ${PIDS[@]+"${PIDS[@]}"}; do
      if kill -0 "$pid" 2>/dev/null; then
        kill -KILL "$pid" 2>/dev/null || true
      fi
    done
  fi

  for pid in ${PIDS[@]+"${PIDS[@]}"}; do
    wait "$pid" 2>/dev/null || true
  done
  { exec 3>&-; } 2>/dev/null || true
  { exec 4>&-; } 2>/dev/null || true

  local keep=0
  case "$KEEP_TMP" in
    1) keep=1 ;;
    0) keep=0 ;;
    *) if (( status != 0 )); then keep=1; fi ;;
  esac
  if (( keep == 1 )); then
    printf 'work directory preserved: %s\n' "$WORK" >&2
  else
    rm -rf -- "$WORK"
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

dump_logs() {
  local file
  for file in "$ERR_COORD" "$ERR_SIDECAR_A" "$ERR_SIDECAR_B" "$LOG_A" "$LOG_B"; do
    if [[ -f $file ]]; then
      printf '\n----- %s (tail 120) -----\n' "$file" >&2
      tail -n 120 "$file" >&2 || true
    fi
  done
}

cursor_of() {
  local file=$1
  if [[ -f $file ]]; then
    wc -c < "$file" | tr -d '[:space:]'
  else
    printf '0'
  fi
}

scan_log() {
  "$PYTHON" -I "$PY_DIR/scan_log.py" "$@"
}

wait_event() {
  local file=$1 start=$2 timeout=$3 label=$4 pid=$5
  shift 5
  local -a ok_tokens=()
  local -a bad_tokens=()
  local mode=ok token
  for token in "$@"; do
    case "$token" in
      --ok) mode=ok ;;
      --bad) mode=bad ;;
      *)
        if [[ $mode == ok ]]; then
          ok_tokens+=("$token")
        else
          bad_tokens+=("$token")
        fi
        ;;
    esac
  done
  if (( ${#ok_tokens[@]} == 0 )); then
    printf 'internal error: no expected tokens for %s\n' "$label" >&2
    return 1
  fi

  local deadline=$((SECONDS + timeout)) result found_token found_line candidate
  while (( SECONDS < deadline )); do
    if [[ -n $pid ]] && ! kill -0 "$pid" 2>/dev/null; then
      printf 'process %s exited while waiting for %s\n' "$pid" "$label" >&2
      dump_logs
      return 1
    fi
    if result=$(scan_log "$file" "$start" \
        ${bad_tokens[@]+"${bad_tokens[@]}"} ${ok_tokens[@]+"${ok_tokens[@]}"}); then
      found_token=${result%%$'\t'*}
      found_line=${result#*$'\t'}
      for candidate in ${bad_tokens[@]+"${bad_tokens[@]}"}; do
        if [[ $found_token == "$candidate" ]]; then
          printf 'unexpected log event for %s: %s\n' "$label" "$found_line" >&2
          dump_logs
          return 1
        fi
      done
      for candidate in ${ok_tokens[@]+"${ok_tokens[@]}"}; do
        if [[ $found_token == "$candidate" ]]; then
          printf '%s: %s\n' "$label" "$found_line"
          MATCH_LINE=$found_line
          MATCH_TOKEN=$found_token
          return 0
        fi
      done
      printf 'internal error: unmatched log token %s for %s\n' "$found_token" "$label" >&2
      return 1
    fi
    sleep 0.2
  done
  printf 'timed out after %ss waiting for %s in %s\n' "$timeout" "$label" "$file" >&2
  dump_logs
  return 1
}

wait_for_text() {
  local file=$1 start=$2 timeout=$3 label=$4
  shift 4
  local deadline=$((SECONDS + timeout)) result
  while (( SECONDS < deadline )); do
    if result=$(scan_log "$file" "$start" "$@"); then
      printf '%s: %s\n' "$label" "${result#*$'\t'}"
      return 0
    fi
    sleep 0.2
  done
  printf 'timed out after %ss waiting for %s in %s\n' "$timeout" "$label" "$file" >&2
  dump_logs
  return 1
}

assert_no_tokens() {
  local file=$1 start=$2 label=$3
  shift 3
  local result
  if result=$(scan_log "$file" "$start" "$@"); then
    printf 'unexpected log event after %s: %s\n' "$label" "${result#*$'\t'}" >&2
    dump_logs
    return 1
  fi
  return 0
}

write_match_line() {
  printf '%s\n' "$MATCH_LINE" > "$1"
}

assert_stale_probe() {
  local fd=$1 pid=$2 file=$3 label=$4 expected_epoch=$5 match_file=$6 json_file=$7 cursor
  cursor=$(cursor_of "$file")
  if ! send_command "$fd" "$pid" \
    "loom-migration-probe commit-stale $REGION_X $REGION_Z" "$label"; then
    return 1
  fi
  if ! wait_event "$file" "$cursor" "$COMMAND_TIMEOUT" "$label" "$pid" \
    --ok LOOM_MIGRATION_STALE_PROBE \
    --bad 'LOOM_MIGRATION_PROBE failed' \
    --bad LOOM_MIGRATION_COMMITTED \
    --bad LOOM_MIGRATION_AUTHORIZED; then
    return 1
  fi
  write_match_line "$match_file"
  extract_json "$match_file" LOOM_MIGRATION_STALE_PROBE "$json_file"
  "$PYTHON" -I "$PY_DIR/verify.py" stale-probe \
    "$json_file" "$expected_epoch" "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"
  sleep 0.5
  if ! assert_no_tokens "$file" "$cursor" "$label" \
    'LOOM_MIGRATION_PROBE failed' LOOM_MIGRATION_COMMITTED LOOM_MIGRATION_AUTHORIZED \
    LOOM_MIGRATION_RESTORED LOOM_MIGRATION_COMPLETE; then
    return 1
  fi
}

run_handoff() {
  local source=$1 target=$2
  local source_fd source_pid source_log source_store source_address
  local target_pid target_log target_store
  if [[ $source == "$NODE_A" ]]; then
    source_fd=3
    source_pid=$PID_SERVER_A
    source_log=$LOG_A
    source_store=$STORE_A
    source_address=$SOURCE_ADDRESS
    target_pid=$PID_SERVER_B
    target_log=$LOG_B
    target_store=$STORE_B
  else
    source_fd=4
    source_pid=$PID_SERVER_B
    source_log=$LOG_B
    source_store=$STORE_B
    source_address=$SOURCE_ADDRESS_B
    target_pid=$PID_SERVER_A
    target_log=$LOG_A
    target_store=$STORE_A
  fi

  section "handoff $source -> $target"
  local cursor=$(cursor_of "$source_log")
  if ! send_command "$source_fd" "$source_pid" \
    "loom-migration-probe prepare $REGION_X $REGION_Z $target $source_address" "prepare $source"; then
    return 1
  fi
  if ! wait_event "$source_log" "$cursor" "$COMMAND_TIMEOUT" "prepare $source" "$source_pid" \
    --ok LOOM_MIGRATION_PREPARED \
    --bad 'LOOM_MIGRATION_PROBE failed'; then
    return 1
  fi
  write_match_line "$WORK/match-prepared-$source.txt"
  extract_json "$WORK/match-prepared-$source.txt" LOOM_MIGRATION_PREPARED "$WORK/prepared.json"
  CHECKPOINT_ID=$(json_get "$WORK/prepared.json" checkpoint_id)
  PREPARED_EPOCH=$(json_get "$WORK/prepared.json" epoch)
  DRAIN_UNTIL_MS=$(json_get "$WORK/prepared.json" drain_until_ms)
  PREPARED_SOURCE=$(json_get "$WORK/prepared.json" source_node_id)
  PREPARED_TARGET=$(json_get "$WORK/prepared.json" target_node_id)
  PREPARED_SOURCE_ADDRESS=$(json_get "$WORK/prepared.json" source_address)
  PREV_EPOCH=$((PREPARED_EPOCH - 1))
  [[ $PREPARED_SOURCE == "$source" && $PREPARED_TARGET == "$target" ]] \
    || die "handoff participants differ from the requested $source -> $target"
  cp "$WORK/prepared.json" "$WORK/prepared-epoch-$PREPARED_EPOCH.json"
  "$PYTHON" -I "$PY_DIR/verify.py" prepared \
    "$WORK/prepared.json" "$source" "$target" "$source_address" "$REGION_X" "$REGION_Z"
  local meta_source="$source_store/$CHECKPOINT_ID/metadata.json"
  local payload_source="$source_store/$CHECKPOINT_ID/payload.nbt"
  local meta_target="$target_store/$CHECKPOINT_ID/metadata.json"
  local payload_target="$target_store/$CHECKPOINT_ID/payload.nbt"
  "$PYTHON" -I "$PY_DIR/verify.py" store \
    "$meta_source" "$payload_source" "$CHECKPOINT_ID" "$PREV_EPOCH" "$source" "$target" 1 \
    "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"
  local checksum_source
  checksum_source=$(json_get "$meta_source" checksum)

  cursor=$(cursor_of "$target_log")
  local target_fd=3
  [[ $target == "$NODE_A" ]] || target_fd=4
  if ! send_command "$target_fd" "$target_pid" \
    "loom-migration-probe accept $REGION_X $REGION_Z $PREPARED_SOURCE $PREPARED_SOURCE_ADDRESS $CHECKPOINT_ID $PREPARED_EPOCH $DRAIN_UNTIL_MS" \
    "accept $target"; then
    return 1
  fi
  if ! wait_event "$target_log" "$cursor" "$COMMAND_TIMEOUT" "accept $target" "$target_pid" \
    --ok LOOM_MIGRATION_RESTORED \
    --bad 'LOOM_MIGRATION_PROBE failed'; then
    return 1
  fi
  write_match_line "$WORK/match-restored-$target.txt"
  extract_json "$WORK/match-restored-$target.txt" LOOM_MIGRATION_RESTORED "$WORK/restored.json"
  cp "$WORK/restored.json" "$WORK/restored-epoch-$PREPARED_EPOCH.json"
  "$PYTHON" -I "$PY_DIR/verify.py" restored \
    "$WORK/restored.json" "$PREPARED_EPOCH" "$target" "$REGION_X" "$REGION_Z" "$PREPARED_WORLD"
  [[ -f $meta_target && -f $payload_target ]] || die "target checkpoint copy is missing after accept"
  "$PYTHON" -I "$PY_DIR/verify.py" store \
    "$meta_target" "$payload_target" "$CHECKPOINT_ID" "$PREV_EPOCH" "$source" "$target" 1 \
    "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"
  [[ $(json_get "$meta_target" checksum) == "$checksum_source" ]] || die "source/target checkpoint checksums differ"
  [[ -f $source_store/$CHECKPOINT_ID/receipt.json ]] || die "source receipt is missing after accept"
  [[ -f $target_store/$CHECKPOINT_ID/receipt.json ]] || die "target receipt is missing after accept"
  "$PYTHON" -I "$PY_DIR/verify.py" receipt \
    "$source_store/$CHECKPOINT_ID/receipt.json" "$CHECKPOINT_ID" "$source" "$target" \
    "$PREV_EPOCH" "$checksum_source" "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"
  "$PYTHON" -I "$PY_DIR/verify.py" receipt \
    "$target_store/$CHECKPOINT_ID/receipt.json" "$CHECKPOINT_ID" "$source" "$target" \
    "$PREV_EPOCH" "$checksum_source" "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"

  cursor=$(cursor_of "$source_log")
  if ! send_command "$source_fd" "$source_pid" "loom-migration-probe complete $REGION_X $REGION_Z" "complete $source"; then
    return 1
  fi
  if ! wait_event "$source_log" "$cursor" "$COMMAND_TIMEOUT" "complete $source" "$source_pid" \
    --ok LOOM_MIGRATION_COMPLETE \
    --bad 'LOOM_MIGRATION_PROBE failed'; then
    return 1
  fi
  write_match_line "$WORK/match-complete-$source.txt"
  extract_json "$WORK/match-complete-$source.txt" LOOM_MIGRATION_COMPLETE "$WORK/complete.json"
  cp "$WORK/complete.json" "$WORK/complete-epoch-$PREPARED_EPOCH.json"
  "$PYTHON" -I "$PY_DIR/verify.py" complete \
    "$WORK/complete.json" "$PREPARED_EPOCH" "$target" "$REGION_X" "$REGION_Z" "$PREPARED_WORLD"
  if ! assert_stale_probe "$source_fd" "$source_pid" "$source_log" "retired source stale commit $source" \
    "$PREPARED_EPOCH" "$WORK/match-stale-$source.txt" "$WORK/stale-$source.json"; then
    return 1
  fi
}

extract_json() {
  local line_file=$1 token=$2 output=$3
  "$PYTHON" -I "$PY_DIR/extract_json.py" "$line_file" "$token" > "$output"
}

json_get() {
  "$PYTHON" -I "$PY_DIR/verify.py" get "$1" "$2"
}

json_first() {
  "$PYTHON" -I "$PY_DIR/verify.py" first "$1" "$2"
}

wait_json_ready() {
  local file=$1 pid=$2 timeout=$3 label=$4
  local deadline=$((SECONDS + timeout)) value
  while (( SECONDS < deadline )); do
    if [[ -s $file ]]; then
      if value=$("$PYTHON" -I -c '
import json
import sys
with open(sys.argv[1], "r", encoding="utf-8") as handle:
    document = json.load(handle)
value = document.get("node_id")
assert isinstance(value, str) and value
print(value)
' "$file" 2>/dev/null); then
        return 0
      fi
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      printf '%s exited before reporting readiness\n' "$label" >&2
      return 1
    fi
    sleep 0.2
  done
  printf 'timed out after %ss waiting for %s readiness\n' "$timeout" "$label" >&2
  return 1
}

send_command() {
  local fd=$1 pid=$2 command=$3 label=$4
  if ! kill -0 "$pid" 2>/dev/null; then
    printf '%s process is not running\n' "$label" >&2
    dump_logs
    return 1
  fi
  case "$fd" in
    3) printf '%s\n' "$command" >&3 ;;
    4) printf '%s\n' "$command" >&4 ;;
    *) printf 'internal error: invalid console fd %s\n' "$fd" >&2; return 1 ;;
  esac
}

forget_pid() {
  local target=$1 pid
  local -a remaining=()
  for pid in ${PIDS[@]+"${PIDS[@]}"}; do
    if [[ $pid != "$target" ]]; then
      remaining+=("$pid")
    fi
  done
  if (( ${#remaining[@]} > 0 )); then
    PIDS=("${remaining[@]}")
  else
    PIDS=()
  fi
}

stop_coordinator() {
  local pid=$PID_COORD deadline
  if [[ -z $pid ]]; then
    printf 'coordinator PID is unknown\n' >&2
    return 1
  fi
  if ! kill -0 "$pid" 2>/dev/null; then
    printf 'coordinator is not running before the outage test\n' >&2
    dump_logs
    return 1
  fi
  kill -TERM "$pid" 2>/dev/null || true
  deadline=$((SECONDS + 30))
  while kill -0 "$pid" 2>/dev/null; do
    if (( SECONDS >= deadline )); then
      kill -KILL "$pid" 2>/dev/null || true
      break
    fi
    sleep 0.2
  done
  wait "$pid" 2>/dev/null || true
  forget_pid "$pid"
  PID_COORD=""
  printf 'coordinator stopped for the outage check\n'
}

start_server() {
  local name=$1 node=$2 grpc=$3 directory
  directory="$WORK/server-$name"
  mkdir -p "$directory"
  printf 'eula=true\n' > "$directory/eula.txt"
  cat > "$directory/server.properties" <<PROPERTIES
server-ip=127.0.0.1
server-port=0
online-mode=false
enable-query=false
enable-rcon=false
level-name=world
# One shared world model: this Region-only slice does not migrate level metadata/seeds.
level-seed=848269240
view-distance=2
simulation-distance=2
spawn-protection=0
max-players=1
PROPERTIES
  cat > "$directory/shreddedpaper.yml" <<YAML
loom:
  enabled: false
  migration-probe-enabled: true
  node-id: node-$node
  sidecar-address: $grpc
  # Long enough that the ordered accept/complete assertions cannot race a natural
  # target-lease expiry; the real commit probe still fails only on authority loss.
  lease-duration-millis: 30000
  rpc-timeout-millis: 3000
YAML
}

# ---------------------------------------------------------------------------
# Python helpers (written into the disposable work directory).
# ---------------------------------------------------------------------------
cat > "$PY_DIR/scan_log.py" <<'PY'
import re
import sys

RECORD_SEP = re.compile(r"\r\n|\r|\n")


def main():
    if len(sys.argv) < 4:
        print("usage: scan_log.py PATH BYTE_OFFSET TOKEN...", file=sys.stderr)
        return 2
    path = sys.argv[1]
    try:
        start = int(sys.argv[2], 10)
    except ValueError:
        print("scan_log.py: invalid byte offset", file=sys.stderr)
        return 2
    tokens = sys.argv[3:]
    try:
        with open(path, "rb") as handle:
            data = handle.read()
    except FileNotFoundError:
        return 1
    except OSError as error:
        print("scan_log.py: cannot read " + path + ": " + str(error), file=sys.stderr)
        return 2
    if start < 0:
        start = 0
    if start > len(data):
        start = len(data)
    # If the cursor landed inside a record, discard the remainder of that record.
    if 0 < start < len(data) and data[start - 1:start] not in (b"\n", b"\r"):
        while start < len(data) and data[start:start + 1] not in (b"\n", b"\r"):
            start += 1
        start += 1
    chunk = data[start:].decode("utf-8", "replace")
    records = RECORD_SEP.split(chunk)
    if chunk and chunk[-1] not in "\r\n":
        records = records[:-1]
    for record in records:
        for token in tokens:
            if token in record:
                print(token + "\t" + record)
                return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
PY

cat > "$PY_DIR/extract_json.py" <<'PY'
import json
import re
import sys

ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def main():
    if len(sys.argv) != 3:
        print("usage: extract_json.py LINE_FILE TOKEN", file=sys.stderr)
        return 2
    path, token = sys.argv[1], sys.argv[2]
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            lines = handle.read().splitlines()
    except OSError as error:
        print("extract_json.py: cannot read " + path + ": " + str(error), file=sys.stderr)
        return 2
    for line in lines:
        if token not in line:
            continue
        payload = ANSI.sub("", line)
        index = payload.find(token)
        payload = payload[index + len(token):].strip()
        start = payload.find("{")
        if start < 0:
            continue
        try:
            value, _ = json.JSONDecoder().raw_decode(payload[start:])
        except ValueError:
            continue
        print(json.dumps(value, sort_keys=True))
        return 0
    print("extract_json.py: no JSON object after " + token + " in " + path, file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
PY

cat > "$PY_DIR/verify.py" <<'PY'
import hashlib
import json
import os
import re
import sys

ID_RE = re.compile(r"^[0-9a-f]{32}$")
CHECKSUM_RE = re.compile(r"^[0-9a-f]{64}$")
RECORD_SEP = re.compile(r"\r\n|\r|\n")
ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def usage():
    print(
        "usage: verify.py <prepared|restored|complete|authorized|store|receipt|"
        "corrupt|commit-outage|stale-probe|get|first> ...",
        file=sys.stderr,
    )
    return 2


def fail(message):
    print("verification failed: " + message, file=sys.stderr)
    raise SystemExit(1)


def expect(args, count):
    if len(args) != count:
        fail("expected %d arguments, got %d" % (count, len(args)))


def load_json(path):
    try:
        with open(path, "r", encoding="utf-8") as handle:
            value = json.load(handle)
    except FileNotFoundError:
        fail("missing file " + path)
    except OSError as error:
        fail("cannot read " + path + ": " + str(error))
    except ValueError as error:
        fail("invalid JSON in " + path + ": " + str(error))
    if not isinstance(value, dict):
        fail("expected a JSON object in " + path)
    return value


def field(mapping, key):
    if key not in mapping:
        fail("missing field " + key)
    return mapping[key]


def string_field(mapping, key):
    value = field(mapping, key)
    if not isinstance(value, str) or not value.strip():
        fail("field " + key + " must be a non-empty string")
    return value


def int_field(mapping, key, minimum):
    value = field(mapping, key)
    if isinstance(value, bool) or not isinstance(value, int):
        fail("field " + key + " must be an integer")
    if value < minimum:
        fail("field " + key + " must be >= " + str(minimum))
    return value


def bool_field(mapping, key):
    value = field(mapping, key)
    if not isinstance(value, bool):
        fail("field " + key + " must be a boolean")
    return value


def parse_int(text, name):
    try:
        return int(text, 10)
    except ValueError:
        fail(name + " must be an integer")


def check_region_fields(data, world, x, z):
    if string_field(data, "world") != world:
        fail("world does not match " + world)
    if int_field(data, "region_x", -2147483648) != x:
        fail("region_x does not match " + str(x))
    if int_field(data, "region_z", -2147483648) != z:
        fail("region_z does not match " + str(z))


def check_region_object(mapping, world, x, z):
    value = field(mapping, "region")
    if not isinstance(value, dict):
        fail("region must be an object")
    if value.get("world") != world:
        fail("region.world does not match " + world)
    if value.get("x") != x:
        fail("region.x does not match " + str(x))
    if value.get("z") != z:
        fail("region.z does not match " + str(z))


def command_prepared(args):
    expect(args, 6)
    path, source, target, source_address = args[0], args[1], args[2], args[3]
    x = parse_int(args[4], "region x")
    z = parse_int(args[5], "region z")
    data = load_json(path)
    checkpoint_id = string_field(data, "checkpoint_id")
    if not ID_RE.fullmatch(checkpoint_id):
        fail("checkpoint_id must be 32 lowercase hex characters")
    if string_field(data, "source_node_id") != source:
        fail("source_node_id does not match " + source)
    if string_field(data, "target_node_id") != target:
        fail("target_node_id does not match " + target)
    if string_field(data, "source_address") != source_address:
        fail("source_address does not match the source sidecar listen address")
    if not source_address.startswith("/ip4/127.0.0.1/udp/") or "/p2p/" not in source_address:
        fail("source_address is not an isolated loopback multiaddress")
    world = string_field(data, "world")
    check_region_fields(data, world, x, z)
    epoch = int_field(data, "epoch", 2)
    drain = int_field(data, "drain_until_ms", 1)
    stale = int_field(data, "stale_writes_discarded", 1)
    if string_field(data, "stale_outcome") != "STALE_DISCARDED":
        fail("stale_outcome must be STALE_DISCARDED")
    if data.get("stale_marker_absent") is not True:
        fail("stale_marker_absent must be true")
    print(json.dumps({
        "checkpoint_id": checkpoint_id,
        "source": source,
        "target": target,
        "world": world,
        "region_x": x,
        "region_z": z,
        "epoch": epoch,
        "drain_until_ms": drain,
        "stale_writes_discarded": stale,
    }, sort_keys=True))


def command_restored(args):
    expect(args, 6)
    path, target = args[0], args[2]
    epoch = parse_int(args[1], "expected epoch")
    x = parse_int(args[3], "region x")
    z = parse_int(args[4], "region z")
    world = args[5]
    data = load_json(path)
    if int_field(data, "epoch", 1) != epoch:
        fail("restored epoch does not match the prepared plan epoch")
    if bool_field(data, "fixture_verified") is not True:
        fail("fixture_verified must be true")
    if int_field(data, "chunks", 1) < 1:
        fail("chunks must be positive")
    if string_field(data, "commit_outcome") != "COMMITTED":
        fail("commit_outcome must be COMMITTED")
    if data.get("commit_marker_present") is not True:
        fail("commit_marker_present must be true")
    verified = [("commit_marker_present", True)]
    for key in ("target_node_id", "owner"):
        if key in data and data[key] != target:
            fail(key + " does not match " + target)
    check_region_fields(data, world, x, z)
    print(json.dumps({
        "epoch": epoch,
        "chunks": data["chunks"],
        "commit_outcome": data["commit_outcome"],
        "marker_field": verified[0][0],
        "marker_value": verified[0][1],
    }, sort_keys=True))


def command_complete(args):
    expect(args, 6)
    path, owner = args[0], args[2]
    epoch = parse_int(args[1], "expected epoch")
    x = parse_int(args[3], "region x")
    z = parse_int(args[4], "region z")
    world = args[5]
    data = load_json(path)
    if int_field(data, "epoch", 1) != epoch:
        fail("complete epoch does not match the prepared plan epoch")
    if string_field(data, "owner") != owner:
        fail("complete owner does not match " + owner)
    check_region_fields(data, world, x, z)
    print(json.dumps({"epoch": epoch, "owner": owner}, sort_keys=True))


def command_authorized(args):
    expect(args, 6)
    path, owner = args[0], args[2]
    epoch = parse_int(args[1], "expected epoch")
    x = parse_int(args[3], "region x")
    z = parse_int(args[4], "region z")
    world = args[5]
    data = load_json(path)
    if int_field(data, "epoch", 1) != epoch:
        fail("authorized epoch does not match the prepared plan epoch")
    if string_field(data, "owner") != owner:
        fail("authorized owner does not match " + owner)
    check_region_fields(data, world, x, z)
    print(json.dumps({"epoch": epoch, "owner": owner}, sort_keys=True))


def command_store(args):
    expect(args, 10)
    metadata_path, payload_path, checkpoint_id = args[0], args[1], args[2]
    epoch = parse_int(args[3], "expected checkpoint epoch")
    source, target = args[4], args[5]
    expected_match = args[6]
    world = args[7]
    x = parse_int(args[8], "region x")
    z = parse_int(args[9], "region z")
    if expected_match not in ("0", "1"):
        fail("expected_match must be 0 or 1")
    data = load_json(metadata_path)
    if int_field(data, "format_version", 1) < 1:
        fail("format_version must be positive")
    if string_field(data, "id") != checkpoint_id:
        fail("metadata id does not match " + checkpoint_id)
    if not ID_RE.fullmatch(checkpoint_id):
        fail("checkpoint id must be 32 lowercase hex characters")
    if int_field(data, "epoch", 1) != epoch:
        fail("metadata epoch does not match " + str(epoch))
    if string_field(data, "source") != source:
        fail("metadata source does not match " + source)
    if string_field(data, "target") != target:
        fail("metadata target does not match " + target)
    check_region_object(data, world, x, z)
    checksum = string_field(data, "checksum")
    if not CHECKSUM_RE.fullmatch(checksum):
        fail("metadata checksum must be 64 lowercase hex characters")
    try:
        with open(payload_path, "rb") as handle:
            payload = handle.read()
    except FileNotFoundError:
        fail("missing payload " + payload_path)
    except OSError as error:
        fail("cannot read " + payload_path + ": " + str(error))
    if int_field(data, "size", 1) != len(payload):
        fail("metadata size does not match the payload length")
    actual = hashlib.sha256(payload).hexdigest()
    if expected_match == "1":
        if actual != checksum:
            fail("payload checksum does not match metadata")
    else:
        if actual == checksum:
            fail("payload was not corrupted: checksum still matches metadata")
    print(json.dumps({
        "checkpoint_id": checkpoint_id,
        "epoch": epoch,
        "source": source,
        "target": target,
        "bytes": len(payload),
        "checksum_match": actual == checksum,
    }, sort_keys=True))


def command_receipt(args):
    expect(args, 9)
    path, checkpoint_id = args[0], args[1]
    source, target = args[2], args[3]
    epoch = parse_int(args[4], "expected receipt epoch")
    checksum = args[5]
    world = args[6]
    x = parse_int(args[7], "region x")
    z = parse_int(args[8], "region z")
    data = load_json(path)
    if int_field(data, "format_version", 1) < 1:
        fail("format_version must be positive")
    if string_field(data, "checkpoint_id") != checkpoint_id:
        fail("receipt checkpoint_id does not match " + checkpoint_id)
    check_region_object(data, world, x, z)
    if int_field(data, "epoch", 1) != epoch:
        fail("receipt epoch does not match " + str(epoch))
    if string_field(data, "source") != source:
        fail("receipt source does not match " + source)
    if string_field(data, "target") != target:
        fail("receipt target does not match " + target)
    if string_field(data, "checksum") != checksum:
        fail("receipt checksum does not match checkpoint metadata")
    string_field(data, "created_at")
    string_field(data, "restored_at")
    print(json.dumps({
        "checkpoint_id": checkpoint_id,
        "epoch": epoch,
        "source": source,
        "target": target,
    }, sort_keys=True))


def command_corrupt(args):
    expect(args, 1)
    path = args[0]
    try:
        with open(path, "r+b") as handle:
            payload = bytearray(handle.read())
            if not payload:
                fail("cannot corrupt an empty payload")
            before = hashlib.sha256(payload).hexdigest()
            payload[0] = payload[0] ^ 0xff
            handle.seek(0)
            handle.write(payload)
            handle.truncate()
            handle.flush()
            os.fsync(handle.fileno())
            after = hashlib.sha256(payload).hexdigest()
    except FileNotFoundError:
        fail("missing payload " + path)
    except OSError as error:
        fail("cannot corrupt " + path + ": " + str(error))
    if before == after:
        fail("payload bytes did not change")
    print(json.dumps({
        "path": path,
        "bytes": len(payload),
        "before": before,
        "after": after,
    }, sort_keys=True))


def read_records(path, start):
    try:
        with open(path, "rb") as handle:
            data = handle.read()
    except FileNotFoundError:
        fail("missing log " + path)
    except OSError as error:
        fail("cannot read " + path + ": " + str(error))
    if start < 0:
        start = 0
    if start > len(data):
        start = len(data)
    if 0 < start < len(data) and data[start - 1:start] not in (b"\n", b"\r"):
        while start < len(data) and data[start:start + 1] not in (b"\n", b"\r"):
            start += 1
        start += 1
    chunk = data[start:].decode("utf-8", "replace")
    records = RECORD_SEP.split(chunk)
    if chunk and chunk[-1] not in "\r\n":
        records = records[:-1]
    return records


def command_commit_outage(args):
    expect(args, 6)
    path = args[0]
    start = parse_int(args[1], "log cursor")
    expected_epoch = parse_int(args[2], "expected epoch")
    world = args[3]
    x = parse_int(args[4], "region x")
    z = parse_int(args[5], "region z")
    rejection = "LOOM_MIGRATION_COMMIT_REJECTED"
    probe = "LOOM_MIGRATION_COMMIT_PROBE"
    lease_expired = "region lease expired"
    forbidden = (
        "LOOM_MIGRATION_PROBE failed",
        "LOOM_MIGRATION_COMMITTED",
        "LOOM_MIGRATION_AUTHORIZED",
        "LOOM_MIGRATION_RESTORED",
        "LOOM_MIGRATION_COMPLETE",
    )
    accepted = []
    for record in read_records(path, start):
        cleaned = ANSI.sub("", record)
        if lease_expired in cleaned.lower():
            fail("commit outage was caused by a natural Region lease expiry, not lost authority: "
                 + cleaned.strip())
        if rejection in cleaned:
            accepted.append("REJECTED")
        elif probe in cleaned:
            index = cleaned.find(probe)
            tail = cleaned[index + len(probe):].strip()
            start_brace = tail.find("{")
            if start_brace < 0:
                fail("commit probe line has no JSON payload: " + cleaned.strip())
            try:
                payload, _ = json.JSONDecoder().raw_decode(tail[start_brace:])
            except ValueError as error:
                fail("invalid commit probe JSON: " + str(error))
            if not isinstance(payload, dict):
                fail("commit probe JSON must be an object")
            if payload.get("commit_outcome") != "AUTHORIZATION_FAILED":
                fail("commit probe outcome must be AUTHORIZATION_FAILED, got " + repr(payload.get("commit_outcome")))
            if payload.get("marker_absent") is not True:
                fail("commit probe must prove the write marker is absent: " + repr(payload.get("marker_absent")))
            if payload.get("stale_metric_unchanged") is not True:
                fail("commit probe must not change the stale discard metric")
            failures = payload.get("authorization_failures")
            if isinstance(failures, bool) or not isinstance(failures, int) or failures < 1:
                fail("commit probe must report at least one authorization failure")
            status = payload.get("authorization_status")
            if not isinstance(status, str) or not status.strip():
                fail("commit probe must report the authorization failure status")
            detail = payload.get("authorization_detail")
            if not isinstance(detail, str):
                fail("commit probe must report the authorization failure detail")
            if "lease expired" in detail.lower():
                fail("commit probe authorization failed because the Region lease expired naturally")
            if payload.get("authorization_lease_expired") is not False:
                fail("commit probe must prove the failure was not a natural Region lease expiry")
            if payload.get("epoch") != expected_epoch:
                fail("commit probe epoch does not match the prepared plan epoch")
            if payload.get("world") != world or payload.get("region_x") != x or payload.get("region_z") != z:
                fail("commit probe region does not match the prepared Region")
            accepted.append("AUTHORIZATION_FAILED/" + status)
        elif "LOOM_MIGRATION_COMMIT" in cleaned:
            fail("unexpected commit outcome: " + cleaned.strip())
        for token in forbidden:
            if token in cleaned:
                fail("commit outage produced " + token + ": " + cleaned.strip())
    if not accepted:
        fail("missing " + rejection + " or " + probe + " after the outage cursor")
    print(json.dumps({"commit_outcomes": accepted, "log": path}, sort_keys=True))


def command_stale_probe(args):
    expect(args, 5)
    path = args[0]
    expected_epoch = parse_int(args[1], "expected stale epoch")
    world = args[2]
    x = parse_int(args[3], "region x")
    z = parse_int(args[4], "region z")
    data = load_json(path)
    if int_field(data, "epoch", 1) != expected_epoch:
        fail("stale probe epoch does not match the retired local epoch")
    if string_field(data, "commit_outcome") != "STALE_DISCARDED":
        fail("stale probe outcome must be STALE_DISCARDED")
    if data.get("marker_absent") is not True:
        fail("stale probe must prove the write marker is absent")
    if int_field(data, "stale_writes_discarded", 1) < 1:
        fail("stale probe must report at least one discarded write")
    check_region_fields(data, world, x, z)
    int_field(data, "chunk_x", -2147483648)
    int_field(data, "chunk_z", -2147483648)
    print(json.dumps({
        "epoch": expected_epoch,
        "commit_outcome": data["commit_outcome"],
        "stale_writes_discarded": data["stale_writes_discarded"],
    }, sort_keys=True))


def command_get(args):
    expect(args, 2)
    data = load_json(args[0])
    value = field(data, args[1])
    if isinstance(value, str):
        print(value)
    else:
        print(json.dumps(value, sort_keys=True))


def command_first(args):
    expect(args, 2)
    data = load_json(args[0])
    value = field(data, args[1])
    if not isinstance(value, list) or not value:
        fail("field " + args[1] + " must be a non-empty list")
    item = value[0]
    if not isinstance(item, str) or not item.strip():
        fail("field " + args[1] + " must contain a non-empty string")
    print(item)


COMMANDS = {
    "prepared": command_prepared,
    "restored": command_restored,
    "complete": command_complete,
    "authorized": command_authorized,
    "store": command_store,
    "receipt": command_receipt,
    "corrupt": command_corrupt,
    "commit-outage": command_commit_outage,
    "stale-probe": command_stale_probe,
    "get": command_get,
    "first": command_first,
}


def main():
    if len(sys.argv) < 2:
        return usage()
    handler = COMMANDS.get(sys.argv[1])
    if handler is None:
        return usage()
    handler(sys.argv[2:])
    return 0


if __name__ == "__main__":
    sys.exit(main())
PY

# ---------------------------------------------------------------------------
# Build isolated Loom binaries and start the authority/sidecar topology.
# ---------------------------------------------------------------------------
section "building Loom binaries"
"$GO" -C "$LOOM_REPO" build -o "$BIN/loom-coordinator" ./cmd/loom-coordinator
"$GO" -C "$LOOM_REPO" build -o "$BIN/loom-sidecar" ./cmd/loom-sidecar
"$GO" -C "$LOOM_REPO" build -o "$BIN/loom-transport" ./cmd/loom-transport

section "creating node identities"
for node in coordinator a b; do
  "$BIN/loom-transport" id --identity "$KEYS/$node.key" > "$KEYS/$node.json"
done
PEER_A=$(json_get "$KEYS/a.json" node_id)
PEER_B=$(json_get "$KEYS/b.json" node_id)
[[ -n $PEER_A ]] || die "empty peer ID for node-a"
[[ -n $PEER_B ]] || die "empty peer ID for node-b"
ALLOW=(--allow-worker "$NODE_A=$PEER_A" --allow-worker "$NODE_B=$PEER_B")

section "starting shared Region authority"
"$BIN/loom-coordinator" serve-region-authority \
  --store "$AUTHORITY_DIR" \
  --identity "$KEYS/coordinator.key" \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  "${ALLOW[@]}" \
  > "$LOG_COORD" 2> "$ERR_COORD" &
PID_COORD=$!
PIDS+=("$PID_COORD")
if ! wait_json_ready "$LOG_COORD" "$PID_COORD" "$READY_TIMEOUT" "coordinator"; then
  dump_logs
  exit 1
fi
AUTHORITY=$(json_first "$LOG_COORD" listen_addresses)
[[ -n $AUTHORITY ]] || die "coordinator reported no listen address"

NODE_JSON_A="$WORK/sidecar-a.json"
NODE_JSON_B="$WORK/sidecar-b.json"
NODE_ERR_A="$ERR_SIDECAR_A"
NODE_ERR_B="$ERR_SIDECAR_B"
for node in a b; do
  if [[ $node == a ]]; then
    node_json=$NODE_JSON_A
    node_err=$NODE_ERR_A
  else
    node_json=$NODE_JSON_B
    node_err=$NODE_ERR_B
  fi
  "$BIN/loom-sidecar" \
    --identity "$KEYS/$node.key" \
    --node-id "node-$node" \
    --authority "$AUTHORITY" \
    --checkpoint-store "$WORK/store-$node" \
    "${ALLOW[@]}" \
    --listen /ip4/127.0.0.1/udp/0/quic-v1 \
    --grpc 127.0.0.1:0 \
    > "$node_json" 2> "$node_err" &
  pid=$!
  PIDS+=("$pid")
  if [[ $node == a ]]; then
    PID_SIDECAR_A=$pid
  else
    PID_SIDECAR_B=$pid
  fi
  if ! wait_json_ready "$node_json" "$pid" "$READY_TIMEOUT" "sidecar-$node"; then
    dump_logs
    exit 1
  fi
done

GRPC_A=$(json_get "$NODE_JSON_A" grpc_address)
GRPC_B=$(json_get "$NODE_JSON_B" grpc_address)
SOURCE_ADDRESS=$(json_first "$NODE_JSON_A" listen_addresses)
SOURCE_ADDRESS_B=$(json_first "$NODE_JSON_B" listen_addresses)
[[ $GRPC_A == 127.0.0.1:* ]] || die "sidecar-a gRPC address is not loopback: $GRPC_A"
[[ $GRPC_B == 127.0.0.1:* ]] || die "sidecar-b gRPC address is not loopback: $GRPC_B"
[[ $SOURCE_ADDRESS == /ip4/127.0.0.1/udp/* ]] || die "sidecar-a listen address is not loopback: $SOURCE_ADDRESS"
[[ $SOURCE_ADDRESS == *"/p2p/"* ]] || die "sidecar-a listen address has no peer ID: $SOURCE_ADDRESS"
[[ $SOURCE_ADDRESS_B == /ip4/127.0.0.1/udp/* ]] || die "sidecar-b listen address is not loopback: $SOURCE_ADDRESS_B"
[[ $SOURCE_ADDRESS_B == *"/p2p/"* ]] || die "sidecar-b listen address has no peer ID: $SOURCE_ADDRESS_B"
printf 'authority: %s\nsidecar-a: %s (%s)\nsidecar-b: %s\n' \
  "$AUTHORITY" "$GRPC_A" "$SOURCE_ADDRESS" "$GRPC_B"

# ---------------------------------------------------------------------------
# Start two disposable Minecraft servers with console FIFOs.
# ---------------------------------------------------------------------------
section "starting disposable servers"
start_server a a "$GRPC_A"
start_server b b "$GRPC_B"
mkfifo "$FIFO_A" "$FIFO_B"
exec 3<>"$FIFO_A"
FIFO_A_OPEN=1
exec 4<>"$FIFO_B"
FIFO_B_OPEN=1
(
  cd "$WORK/server-a"
  exec "$JAVA" -jar "$JAR" --nogui <&3 3<&- 4>&- > "$LOG_A" 2>&1
) &
PID_SERVER_A=$!
PIDS+=("$PID_SERVER_A")
SERVER_PIDS+=("$PID_SERVER_A")
(
  cd "$WORK/server-b"
  exec "$JAVA" -jar "$JAR" --nogui <&4 4<&- 3>&- > "$LOG_B" 2>&1
) &
PID_SERVER_B=$!
PIDS+=("$PID_SERVER_B")
SERVER_PIDS+=("$PID_SERVER_B")

if ! wait_event "$LOG_A" 0 "$STARTUP_TIMEOUT" "server-a startup" "$PID_SERVER_A" \
  --ok 'Done (' \
  --bad 'Exception in server tick loop' \
  --bad 'Failed to start the minecraft server'; then
  exit 1
fi
if ! wait_event "$LOG_B" 0 "$STARTUP_TIMEOUT" "server-b startup" "$PID_SERVER_B" \
  --ok 'Done (' \
  --bad 'Exception in server tick loop' \
  --bad 'Failed to start the minecraft server'; then
  exit 1
fi

# ---------------------------------------------------------------------------
# Scenario.
# ---------------------------------------------------------------------------
if (( CORRUPT == 1 )); then
  printf 'corruption mode enabled\n'
  section "1/8 preparing the source Region"
else
  printf 'normal mode\n'
  section "1/9 preparing the source Region"
fi

CURSOR_A=$(cursor_of "$LOG_A")
if ! send_command 3 "$PID_SERVER_A" \
  "loom-migration-probe prepare $REGION_X $REGION_Z $NODE_B $SOURCE_ADDRESS" "prepare"; then
  exit 1
fi
if ! wait_event "$LOG_A" "$CURSOR_A" "$COMMAND_TIMEOUT" "prepare" "$PID_SERVER_A" \
  --ok LOOM_MIGRATION_PREPARED \
  --bad 'LOOM_MIGRATION_PROBE failed'; then
  exit 1
fi
write_match_line "$WORK/match-prepare.txt"
extract_json "$WORK/match-prepare.txt" LOOM_MIGRATION_PREPARED "$WORK/prepared.json"
"$PYTHON" -I "$PY_DIR/verify.py" prepared \
  "$WORK/prepared.json" "$NODE_A" "$NODE_B" "$SOURCE_ADDRESS" "$REGION_X" "$REGION_Z"

CHECKPOINT_ID=$(json_get "$WORK/prepared.json" checkpoint_id)
PREPARED_EPOCH=$(json_get "$WORK/prepared.json" epoch)
DRAIN_UNTIL_MS=$(json_get "$WORK/prepared.json" drain_until_ms)
PREPARED_WORLD=$(json_get "$WORK/prepared.json" world)
PREPARED_SOURCE=$(json_get "$WORK/prepared.json" source_node_id)
PREPARED_TARGET=$(json_get "$WORK/prepared.json" target_node_id)
PREPARED_SOURCE_ADDRESS=$(json_get "$WORK/prepared.json" source_address)
PREV_EPOCH=$((PREPARED_EPOCH - 1))
META_A="$STORE_A/$CHECKPOINT_ID/metadata.json"
PAYLOAD_A="$STORE_A/$CHECKPOINT_ID/payload.nbt"
META_B="$STORE_B/$CHECKPOINT_ID/metadata.json"
PAYLOAD_B="$STORE_B/$CHECKPOINT_ID/payload.nbt"
[[ -f $META_A ]] || die "source checkpoint metadata was not written: $META_A"
[[ -f $PAYLOAD_A ]] || die "source checkpoint payload was not written: $PAYLOAD_A"
CHECKSUM_A=$(json_get "$META_A" checksum)
"$PYTHON" -I "$PY_DIR/verify.py" store \
  "$META_A" "$PAYLOAD_A" "$CHECKPOINT_ID" "$PREV_EPOCH" "$NODE_A" "$NODE_B" 1 \
  "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"
if [[ -e "$STORE_A/$CHECKPOINT_ID/receipt.json" ]]; then
  die "source receipt already exists before the target accepted the checkpoint"
fi
if [[ -e "$STORE_B/$CHECKPOINT_ID" ]]; then
  die "target store already contains the checkpoint before accept"
fi

if (( CORRUPT == 1 )); then
  CORRUPT_CURSOR_A=$(cursor_of "$LOG_A")
  CORRUPT_CURSOR_B=$(cursor_of "$LOG_B")

  section "2/8 corrupting the source checkpoint payload"
  "$PYTHON" -I "$PY_DIR/verify.py" corrupt "$PAYLOAD_A"
  "$PYTHON" -I "$PY_DIR/verify.py" store \
    "$META_A" "$PAYLOAD_A" "$CHECKPOINT_ID" "$PREV_EPOCH" "$NODE_A" "$NODE_B" 0 \
    "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"

  section "3/8 target accept must fail on the corrupted payload"
  CURSOR_B=$(cursor_of "$LOG_B")
  if ! send_command 4 "$PID_SERVER_B" \
    "loom-migration-probe accept $REGION_X $REGION_Z $PREPARED_SOURCE $PREPARED_SOURCE_ADDRESS $CHECKPOINT_ID $PREPARED_EPOCH $DRAIN_UNTIL_MS" \
    "corrupt accept"; then
    exit 1
  fi
  if ! wait_event "$LOG_B" "$CURSOR_B" "$COMMAND_TIMEOUT" "corrupt accept" "$PID_SERVER_B" \
    --ok 'LOOM_MIGRATION_PROBE failed' \
    --bad LOOM_MIGRATION_RESTORED; then
    exit 1
  fi
  sleep 0.5
  if ! assert_no_tokens "$LOG_B" "$CURSOR_B" "corrupt accept" \
    LOOM_MIGRATION_RESTORED LOOM_MIGRATION_COMMITTED; then
    exit 1
  fi
  if ! wait_for_text "$LOG_B" "$CURSOR_B" "$FAILURE_TIMEOUT" "corrupt accept failure reason" \
    'checkpoint integrity validation failed' DATA_LOSS DataLoss checksum; then
    exit 1
  fi
  if [[ -e "$STORE_B/$CHECKPOINT_ID" ]]; then
    die "target created a checkpoint after the corrupted payload was rejected"
  fi
  if [[ -e "$STORE_B/$CHECKPOINT_ID/receipt.json" ]]; then
    die "target wrote a receipt for the corrupted checkpoint"
  fi

  section "4/8 source complete must fail without a target receipt"
  CURSOR_A=$(cursor_of "$LOG_A")
  if ! send_command 3 "$PID_SERVER_A" \
    "loom-migration-probe complete $REGION_X $REGION_Z" "corrupt complete"; then
    exit 1
  fi
  if ! wait_event "$LOG_A" "$CURSOR_A" "$COMMAND_TIMEOUT" "corrupt complete" "$PID_SERVER_A" \
    --ok 'LOOM_MIGRATION_PROBE failed' \
    --bad LOOM_MIGRATION_COMPLETE; then
    exit 1
  fi
  sleep 0.5
  if ! assert_no_tokens "$LOG_A" "$CURSOR_A" "corrupt complete" LOOM_MIGRATION_COMPLETE; then
    exit 1
  fi
  if ! wait_for_text "$LOG_A" "$CURSOR_A" "$FAILURE_TIMEOUT" "corrupt complete failure reason" \
    'target has not confirmed' FailedPrecondition FAILED_PRECONDITION \
    'checkpoint integrity' checksum DATA_LOSS DataLoss; then
    exit 1
  fi
  if [[ -e "$STORE_A/$CHECKPOINT_ID/receipt.json" ]]; then
    die "source receipt exists after the corrupted handoff"
  fi
  if [[ -e "$STORE_B/$CHECKPOINT_ID" ]]; then
    die "target checkpoint exists after the corrupted handoff"
  fi

  section "5/8 source must not resume writes"
  CURSOR_A=$(cursor_of "$LOG_A")
  if ! send_command 3 "$PID_SERVER_A" \
    "loom-migration-probe authorize $REGION_X $REGION_Z $PREV_EPOCH" "source resumption check"; then
    exit 1
  fi
  if ! wait_event "$LOG_A" "$CURSOR_A" "$COMMAND_TIMEOUT" "source resumption check" "$PID_SERVER_A" \
    --ok 'LOOM_MIGRATION_PROBE failed' \
    --bad LOOM_MIGRATION_AUTHORIZED; then
    exit 1
  fi
  sleep 0.5
  if ! assert_no_tokens "$LOG_A" "$CURSOR_A" "source resumption check" LOOM_MIGRATION_AUTHORIZED; then
    exit 1
  fi
  if ! wait_for_text "$LOG_A" "$CURSOR_A" "$FAILURE_TIMEOUT" "source resumption rejection reason" \
    'not the authoritative' 'ErrNotOwner' 'epoch is stale' 'FAILED_PRECONDITION'; then
    exit 1
  fi

  section "6/8 real stale write fence on the stopped source"
  if ! assert_stale_probe 3 "$PID_SERVER_A" "$LOG_A" "source stale commit" "$PREPARED_EPOCH" \
    "$WORK/match-stale-source.txt" "$WORK/stale-source.json"; then
    exit 1
  fi
  if ! kill -0 "$PID_SERVER_A" 2>/dev/null; then
    die "source server exited during the stale commit probe"
  fi

  section "7/8 checking that no completion or write success escaped"
  if ! assert_no_tokens "$LOG_A" "$CORRUPT_CURSOR_A" "corrupted handoff" \
    LOOM_MIGRATION_RESTORED LOOM_MIGRATION_COMPLETE LOOM_MIGRATION_AUTHORIZED LOOM_MIGRATION_COMMITTED; then
    exit 1
  fi
  if ! assert_no_tokens "$LOG_B" "$CORRUPT_CURSOR_B" "corrupted handoff" \
    LOOM_MIGRATION_RESTORED LOOM_MIGRATION_COMPLETE LOOM_MIGRATION_AUTHORIZED LOOM_MIGRATION_COMMITTED; then
    exit 1
  fi

  section "8/8 result"
  printf 'Corrupted-checkpoint handoff rejected as expected.\n'
  printf '  checkpoint=%s prepared_epoch=%s checkpoint_epoch=%s\n' \
    "$CHECKPOINT_ID" "$PREPARED_EPOCH" "$PREV_EPOCH"
  grep -nE 'LOOM_MIGRATION_(PREPARED|PROBE failed)|LOOM_MIGRATION_(RESTORED|COMPLETE|AUTHORIZED|COMMITTED|COMMIT_REJECTED|STALE_PROBE)' \
    "$LOG_A" "$LOG_B" || true
  exit 0
fi

# ---------------------------------------------------------------------------
# Normal ordered handoff, including a premature complete and the outage probe.
# ---------------------------------------------------------------------------
section "2/9 premature source complete before accept must fail"
CURSOR_A=$(cursor_of "$LOG_A")
if ! send_command 3 "$PID_SERVER_A" \
  "loom-migration-probe complete $REGION_X $REGION_Z" "premature complete"; then
  exit 1
fi
if ! wait_event "$LOG_A" "$CURSOR_A" "$COMMAND_TIMEOUT" "premature complete" "$PID_SERVER_A" \
  --ok 'LOOM_MIGRATION_PROBE failed' \
  --bad LOOM_MIGRATION_COMPLETE; then
  exit 1
fi
sleep 0.5
if ! assert_no_tokens "$LOG_A" "$CURSOR_A" "premature complete" LOOM_MIGRATION_COMPLETE; then
  exit 1
fi
if ! wait_for_text "$LOG_A" "$CURSOR_A" "$FAILURE_TIMEOUT" "premature complete failure reason" \
  'target has not confirmed' FailedPrecondition FAILED_PRECONDITION; then
  exit 1
fi
if [[ -e "$STORE_A/$CHECKPOINT_ID/receipt.json" ]]; then
  die "premature complete created a source receipt"
fi

section "3/9 target accept and restore"
CURSOR_B=$(cursor_of "$LOG_B")
if ! send_command 4 "$PID_SERVER_B" \
  "loom-migration-probe accept $REGION_X $REGION_Z $PREPARED_SOURCE $PREPARED_SOURCE_ADDRESS $CHECKPOINT_ID $PREPARED_EPOCH $DRAIN_UNTIL_MS" \
  "accept"; then
  exit 1
fi
if ! wait_event "$LOG_B" "$CURSOR_B" "$COMMAND_TIMEOUT" "accept" "$PID_SERVER_B" \
  --ok LOOM_MIGRATION_RESTORED \
  --bad 'LOOM_MIGRATION_PROBE failed'; then
  exit 1
fi
write_match_line "$WORK/match-restored.txt"
extract_json "$WORK/match-restored.txt" LOOM_MIGRATION_RESTORED "$WORK/restored.json"
"$PYTHON" -I "$PY_DIR/verify.py" restored \
  "$WORK/restored.json" "$PREPARED_EPOCH" "$PREPARED_TARGET" "$REGION_X" "$REGION_Z" "$PREPARED_WORLD"
[[ -f $META_B ]] || die "target checkpoint metadata was not written: $META_B"
[[ -f $PAYLOAD_B ]] || die "target checkpoint payload was not written: $PAYLOAD_B"
CHECKSUM_B=$(json_get "$META_B" checksum)
[[ $CHECKSUM_A == "$CHECKSUM_B" ]] || die "source and target checkpoint checksums differ"
"$PYTHON" -I "$PY_DIR/verify.py" store \
  "$META_B" "$PAYLOAD_B" "$CHECKPOINT_ID" "$PREV_EPOCH" "$NODE_A" "$NODE_B" 1 \
  "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"
[[ -f "$STORE_A/$CHECKPOINT_ID/receipt.json" ]] || die "source receipt is missing after accept"
[[ -f "$STORE_B/$CHECKPOINT_ID/receipt.json" ]] || die "target receipt is missing after accept"
"$PYTHON" -I "$PY_DIR/verify.py" receipt \
  "$STORE_A/$CHECKPOINT_ID/receipt.json" "$CHECKPOINT_ID" "$NODE_A" "$NODE_B" \
  "$PREV_EPOCH" "$CHECKSUM_A" "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"
"$PYTHON" -I "$PY_DIR/verify.py" receipt \
  "$STORE_B/$CHECKPOINT_ID/receipt.json" "$CHECKPOINT_ID" "$NODE_A" "$NODE_B" \
  "$PREV_EPOCH" "$CHECKSUM_A" "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"

section "4/9 source complete transfers ownership"
CURSOR_A=$(cursor_of "$LOG_A")
if ! send_command 3 "$PID_SERVER_A" \
  "loom-migration-probe complete $REGION_X $REGION_Z" "complete"; then
  exit 1
fi
if ! wait_event "$LOG_A" "$CURSOR_A" "$COMMAND_TIMEOUT" "complete" "$PID_SERVER_A" \
  --ok LOOM_MIGRATION_COMPLETE \
  --bad 'LOOM_MIGRATION_PROBE failed'; then
  exit 1
fi
write_match_line "$WORK/match-complete.txt"
extract_json "$WORK/match-complete.txt" LOOM_MIGRATION_COMPLETE "$WORK/complete.json"
"$PYTHON" -I "$PY_DIR/verify.py" complete \
  "$WORK/complete.json" "$PREPARED_EPOCH" "$PREPARED_TARGET" "$REGION_X" "$REGION_Z" "$PREPARED_WORLD"

run_handoff "$NODE_B" "$NODE_A"
run_handoff "$NODE_A" "$NODE_B"

section "5/9 retired source write must be rejected at the real fence"
if ! assert_stale_probe 3 "$PID_SERVER_A" "$LOG_A" "retired source stale commit" "$PREPARED_EPOCH" \
  "$WORK/match-stale-retired.txt" "$WORK/stale-retired.json"; then
  exit 1
fi
if ! kill -0 "$PID_SERVER_A" 2>/dev/null; then
  die "retired source server exited during the stale commit probe"
fi

section "6/9 target still owns the completed epoch"
CURSOR_B=$(cursor_of "$LOG_B")
if ! send_command 4 "$PID_SERVER_B" \
  "loom-migration-probe authorize $REGION_X $REGION_Z $PREPARED_EPOCH" "authorize"; then
  exit 1
fi
if ! wait_event "$LOG_B" "$CURSOR_B" "$COMMAND_TIMEOUT" "authorize" "$PID_SERVER_B" \
  --ok LOOM_MIGRATION_AUTHORIZED \
  --bad 'LOOM_MIGRATION_PROBE failed'; then
  exit 1
fi
write_match_line "$WORK/match-authorized.txt"
extract_json "$WORK/match-authorized.txt" LOOM_MIGRATION_AUTHORIZED "$WORK/authorized.json"
"$PYTHON" -I "$PY_DIR/verify.py" authorized \
  "$WORK/authorized.json" "$PREPARED_EPOCH" "$PREPARED_TARGET" "$REGION_X" "$REGION_Z" "$PREPARED_WORLD"

section "7/9 stopping the shared authority"
if ! kill -0 "$PID_SERVER_A" 2>/dev/null || ! kill -0 "$PID_SERVER_B" 2>/dev/null; then
  die "a Minecraft server exited before the outage test"
fi
if ! kill -0 "$PID_SIDECAR_A" 2>/dev/null || ! kill -0 "$PID_SIDECAR_B" 2>/dev/null; then
  die "a sidecar exited before the outage test"
fi
stop_coordinator
sleep 1

section "8/9 real commit probe must be rejected without a write success"
CURSOR_B=$(cursor_of "$LOG_B")
if ! send_command 4 "$PID_SERVER_B" \
  "loom-migration-probe commit $REGION_X $REGION_Z" "commit outage"; then
  exit 1
fi
if ! wait_event "$LOG_B" "$CURSOR_B" "$FAILURE_TIMEOUT" "commit outage" "$PID_SERVER_B" \
  --ok LOOM_MIGRATION_COMMIT_REJECTED \
  --ok LOOM_MIGRATION_COMMIT_PROBE \
  --bad 'LOOM_MIGRATION_PROBE failed' \
  --bad LOOM_MIGRATION_COMMITTED \
  --bad LOOM_MIGRATION_AUTHORIZED; then
  exit 1
fi
sleep 1
"$PYTHON" -I "$PY_DIR/verify.py" commit-outage \
  "$LOG_B" "$CURSOR_B" "$PREPARED_EPOCH" "$PREPARED_WORLD" "$REGION_X" "$REGION_Z"
if ! kill -0 "$PID_SERVER_B" 2>/dev/null; then
  die "target server exited during the commit outage check"
fi
if ! kill -0 "$PID_SIDECAR_B" 2>/dev/null; then
  die "target sidecar exited during the commit outage check"
fi

section "9/9 result"
printf 'Two-JVM ordered checkpoint handoff passed with disposable worlds.\n'
printf '  checkpoint=%s prepared_epoch=%s checkpoint_epoch=%s owner=%s\n' \
  "$CHECKPOINT_ID" "$PREPARED_EPOCH" "$PREV_EPOCH" "$PREPARED_TARGET"
grep -nE 'LOOM_MIGRATION_(PREPARED|RESTORED|COMPLETE|AUTHORIZED|COMMIT_REJECTED|COMMIT_PROBE|STALE_PROBE)' \
  "$LOG_A" "$LOG_B" || true
