#!/usr/bin/env bash
# Disposable two-JVM concurrent Region ownership/tick harness.
# This proves ownership and real tick admission only, not shared world-store replication.
set -euo pipefail

if [[ $# -lt 2 || $# -gt 3 ]]; then
  printf 'usage: %s /path/to/paperclip.jar /path/to/loom-repo [java]\n' "$0" >&2
  exit 2
fi
JAR=$(realpath "$1")
LOOM_REPO=$(realpath "$2")
JAVA=${3:-java}
GO=${GO:-go}
PYTHON=${PYTHON:-python3}
WORK=$(mktemp -d /tmp/loom-online-ticks-XXXXXX)
PIDS=()
CLEANED=0
cleanup() {
  status=$?
  printf 'Loom online test cleanup entry status=%d\n' "$status"
  if (( CLEANED )); then return 0; fi
  CLEANED=1
  trap - EXIT INT TERM
  set +e
  printf 'stop\n' >&3 2>/dev/null || true
  printf 'stop\n' >&4 2>/dev/null || true
  for pid in "${PIDS[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
  for _ in {1..20}; do
    alive=0
    for pid in "${PIDS[@]}"; do kill -0 "$pid" 2>/dev/null && alive=1 || true; done
    (( alive == 0 )) && break
    sleep 0.2
  done
  for pid in "${PIDS[@]}"; do kill -KILL "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; done
  exec 3>&- 4>&- 2>/dev/null || true
  if rg -q 'Cannot execute main thread task off-main' "$WORK/server-a.log" "$WORK/server-b.log" 2>/dev/null; then
    printf 'Forbidden main-thread dispatch failure detected\n'
    rg -A 50 -B 8 -m 2 'Cannot execute main thread task off-main' "$WORK/server-a.log" "$WORK/server-b.log" || true
    status=1
  fi
  if ! "$PYTHON" -I -c '
import sys
for path, outage_marker in ((sys.argv[1], "probe=outage-coordinator"), (sys.argv[2], "probe=outage-sidecar")):
    text = open(path, errors="replace").read()
    marker = text.find(outage_marker)
    if marker < 0:
        raise SystemExit(f"missing outage phase marker {outage_marker} in {path}")
    early = text[:marker]
    failures = [line for line in early.splitlines() if "write epoch 0 reached a closed Region fence" in line]
    if failures:
        print(f"epoch-0 write reached a closed fence before intentional outage in {path}:")
        print("\n".join(failures[:20]))
        raise SystemExit(1)
' "$WORK/server-a.log" "$WORK/server-b.log"; then
    status=1
  fi
  printf 'Loom online test cleanup diagnostics status=%d\n' "$status"
  if (( status != 0 )); then
    for file in "$WORK/coordinator.err" "$WORK/sidecar-a.err" "$WORK/sidecar-b.err"; do
      if [[ -f $file ]]; then printf '\n--- %s ---\n' "${file##*/}"; tail -120 "$file"; fi
    done
    for file in "$WORK/server-a.log" "$WORK/server-b.log"; do
      if [[ -f $file ]]; then
        printf '\n--- %s diagnostics ---\n' "${file##*/}"
        rg 'LOOM|Loom|ERROR|WARN|Exception|Crash|crash|DEADLINE|UNAVAILABLE' "$file" | tail -140 || true
        printf '\n--- %s full tail ---\n' "${file##*/}"
        tail -160 "$file"
      fi
    done
  fi
  rm -rf -- "$WORK"
  printf 'Loom online test after-rm status=%d rm_exit=%d\n' "$status" "$?"
  printf 'Loom online test cleanup status=%d\n' "$status"
  exit "$status"
}
trap cleanup EXIT INT TERM
mkdir -p "$WORK/bin" "$WORK/keys" "$WORK/store-a" "$WORK/store-b" "$WORK/authority" "$WORK/py"
"$GO" -C "$LOOM_REPO" build -o "$WORK/bin/loom-coordinator" ./cmd/loom-coordinator
"$GO" -C "$LOOM_REPO" build -o "$WORK/bin/loom-sidecar" ./cmd/loom-sidecar
"$GO" -C "$LOOM_REPO" build -o "$WORK/bin/loom-transport" ./cmd/loom-transport
for node in coordinator a b; do "$WORK/bin/loom-transport" id --identity "$WORK/keys/$node.key" > "$WORK/keys/$node.json"; done
peer() { "$PYTHON" -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["node_id"])' "$WORK/keys/$1.json"; }
PEER_A=$(peer a)
PEER_B=$(peer b)
"$WORK/bin/loom-coordinator" serve-region-authority \
  --store "$WORK/authority" --identity "$WORK/keys/coordinator.key" \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --allow-worker "node-a=$PEER_A" --allow-worker "node-b=$PEER_B" \
  > "$WORK/coordinator.json" 2> "$WORK/coordinator.err" &
COORDINATOR_PID=$!
PIDS+=("$COORDINATOR_PID")
for _ in {1..100}; do [[ -s "$WORK/coordinator.json" ]] && break; sleep 0.1; done
AUTHORITY=$("$PYTHON" -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["listen_addresses"][0])' "$WORK/coordinator.json")
for node in a b; do
  "$WORK/bin/loom-sidecar" --identity "$WORK/keys/$node.key" --node-id "node-$node" \
    --authority "$AUTHORITY" --checkpoint-store "$WORK/store-$node" \
    --allow-worker "node-a=$PEER_A" --allow-worker "node-b=$PEER_B" \
    --listen /ip4/127.0.0.1/udp/0/quic-v1 --grpc 127.0.0.1:0 \
    > "$WORK/sidecar-$node.json" 2> "$WORK/sidecar-$node.err" &
  pid=$!
  PIDS+=("$pid")
  if [[ $node == a ]]; then SIDECAR_A_PID=$pid; else SIDECAR_B_PID=$pid; fi
done
for node in a b; do for _ in {1..100}; do [[ -s "$WORK/sidecar-$node.json" ]] && break; sleep 0.1; done; done
json_value() { "$PYTHON" -I -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$1" "$2"; }
GRPC_A=$(json_value "$WORK/sidecar-a.json" grpc_address)
GRPC_B=$(json_value "$WORK/sidecar-b.json" grpc_address)
write_server() {
  local name=$1 node=$2 grpc=$3 owned_regions=$4
  mkdir -p "$WORK/server-$name"
  printf 'eula=true\n' > "$WORK/server-$name/eula.txt"
  cat > "$WORK/server-$name/server.properties" <<PROPERTIES
server-ip=127.0.0.1
server-port=0
online-mode=false
enable-query=false
enable-rcon=false
level-name=world
level-seed=848269240
view-distance=2
simulation-distance=2
spawn-protection=0
max-players=1
PROPERTIES
  cat > "$WORK/server-$name/shreddedpaper.yml" <<YAML
loom:
  enabled: true
  tick-probe-enabled: true
  migration-probe-enabled: true
  owned-regions: $owned_regions
  node-id: node-$node
  sidecar-address: $grpc
  lease-duration-millis: 10000
  renewal-interval-millis: 500
  tick-safety-margin-millis: 250
  acquisition-timeout-millis: 5000
  rpc-timeout-millis: 3000
YAML
}
write_server a a "$GRPC_A" '["100,100", "104,100"]'
write_server b b "$GRPC_B" '["104,100"]'
mkfifo "$WORK/a.fifo" "$WORK/b.fifo"
mkdir -p "$WORK/barrier"
export LOOM_TICK_PROBE_BARRIER_DIR="$WORK/barrier"
export LOOM_TICK_PROBE_BARRIER_RUN=baseline
export LOOM_TICK_PROBE_BARRIER_PARTIES=2
exec 3<>"$WORK/a.fifo"
exec 4<>"$WORK/b.fifo"
(cd "$WORK/server-a" && "$JAVA" -jar "$JAR" --nogui > "$WORK/server-a.log" 2>&1 <&3) &
PIDS+=("$!")
(cd "$WORK/server-b" && "$JAVA" -jar "$JAR" --nogui > "$WORK/server-b.log" 2>&1 <&4) &
PIDS+=("$!")
wait_for() {
  local file=$1 pattern=$2 timeout=$3 elapsed=0
  while (( elapsed < timeout )); do
    if [[ -f $file ]] && rg -q "$pattern" "$file"; then return 0; fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  printf 'timed out waiting for %s in %s\n' "$pattern" "$file" >&2
  if [[ -f $file ]]; then
    rg -n 'LOOM|ERROR|Exception|Crash|crash|FAILED' "$file" | tail -80 || true
  fi
  return 1
}
stop_pid() {
  local pid=$1
  kill -TERM "$pid" 2>/dev/null || true
  for _ in {1..50}; do
    if ! kill -0 "$pid" 2>/dev/null; then wait "$pid" 2>/dev/null || true; return 0; fi
    sleep 0.1
  done
  kill -KILL "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}
verify_commit() {
  "$PYTHON" -I -c '
import json, re, sys
path, expected_region, expected_epoch = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
records = []
for line in open(path, errors="replace"):
    if "LOOM_MIGRATION_COMMIT_PROBE " not in line:
        continue
    match = re.search(r"\{.*\}", line)
    if match:
        result = json.loads(match.group(0))
        if result["region_x"] == expected_region:
            records.append(result)
if not records:
    raise SystemExit(f"no successful failure-probe result for Region {expected_region}")
result = records[-1]
assert result["commit_outcome"] == "AUTHORIZATION_FAILED", result
assert result["marker_absent"] is True and result["stale_metric_unchanged"] is True, result
assert result["authorization_lease_expired"] is False, result
assert result["epoch"] == expected_epoch, result
assert result["authorization_status"] in {"UNAVAILABLE", "DEADLINE_EXCEEDED", "REGION_CLOSED", "NO_AUTHORIZER"}, result
print(json.dumps(result))
' "$1" "$2" "$3"
}
wait_for "$WORK/server-a.log" 'Done \(' 180
wait_for "$WORK/server-b.log" 'Done \(' 180
cat > "$WORK/py/verify.py" <<'PY'
import json, re, sys
from pathlib import Path
expected = ((sys.argv[1], 100, "node-a"), (sys.argv[2], 104, "node-b"))
barrier_directory = sys.argv[3]
intervals = []
renewal_evidence = {}
pattern = re.compile(
    r"LOOM_TICK_PROBE (started|completed) .*?region=RegionPos\[(-?\d+), (-?\d+)\] probe=(\S+) "
    r"iteration=(\d+).*?owner=(\S+).*?epoch=(\d+) expiresAtMs=(\d+) nanoTime=(\d+) unixTimeNanos=(\d+)"
)
for path, expected_x, expected_owner in expected:
    pending = {}
    completed = set()
    for line in open(path, errors="replace"):
        if "LOOM_TICK_PROBE " not in line:
            continue
        match = pattern.search(line)
        if not match:
            continue
        kind, x, z, probe, iteration, owner, epoch, expiry, nano, wall = match.groups()
        x, z, iteration, epoch, expiry, nano, wall = map(int, (x, z, iteration, epoch, expiry, nano, wall))
        if (x, z) != (expected_x, 100):
            raise SystemExit(f"unexpected Region {x},{z} in {path}")
        if owner != expected_owner or epoch <= 0 or expiry <= 0:
            raise SystemExit(f"invalid owner/epoch/expiry in {path}: {line.strip()}")
        key = (probe, iteration)
        if kind == "started":
            if key in pending:
                raise SystemExit(f"duplicate started record for {key} in {path}")
            pending[key] = (wall, epoch, expiry)
        else:
            if key not in pending or key in completed:
                raise SystemExit(f"unmatched/duplicate completed record for {key} in {path}")
            started_wall, started_epoch, started_expiry = pending[key]
            if started_epoch != epoch:
                raise SystemExit(f"epoch changed inside tick {key}: {started_epoch} -> {epoch}")
            if wall < started_wall:
                raise SystemExit(f"non-monotonic wall clock inside tick {key}")
            if probe == "baseline":
                intervals.append((expected_x, iteration, started_wall, wall, nano, epoch, owner))
            completed.add(key)
    expected_keys = {("baseline", i) for i in range(1, 13)} | {("renewed", 1)}
    if set(pending) != expected_keys or completed != set(pending):
        raise SystemExit(f"missing started/completed pairs in {path}: started={len(pending)}, completed={len(completed)}")
    baseline_epochs = {pending[("baseline", i)][1] for i in range(1, 13)}
    baseline_max_expiry = max(pending[("baseline", i)][2] for i in range(1, 13))
    renewed_wall, renewed_epoch, renewed_expiry = pending[("renewed", 1)]
    if len(baseline_epochs) != 1 or renewed_epoch not in baseline_epochs:
        raise SystemExit(f"lease epoch changed during renewal in {path}: {baseline_epochs} -> {renewed_epoch}")
    if renewed_expiry <= baseline_max_expiry:
        raise SystemExit(f"no lease renewal evidence in {path}: {baseline_max_expiry} -> {renewed_expiry}")
    renewal_evidence[str(expected_x)] = {"epoch": renewed_epoch, "previous_expiry": baseline_max_expiry,
                                         "renewed_expiry": renewed_expiry}

overlap = False
for a in intervals:
    for b in intervals:
        if a[6] != b[6] and a[2] < b[3] and b[2] < a[3]:
            overlap = True
if not overlap:
    raise SystemExit("no overlapping actual post-admission Region tick intervals")
ready = list(Path(barrier_directory).glob("baseline-*.ready"))
if len(ready) != 2:
    raise SystemExit(f"expected two admitted barrier participants, got {len(ready)}")
print(json.dumps({
    "baseline_records": len(intervals) * 2,
    "baseline_completed_pairs": len(intervals),
    "overlap": True,
    "synchronized_barrier": True,
    "regions": sorted({i[0] for i in intervals}),
    "owners": sorted({i[6] for i in intervals}),
    "renewal": renewal_evidence,
}))
PY
printf 'loom-tick-probe 100 100 12 baseline\n' >&3
printf 'loom-tick-probe 104 100 12 baseline\n' >&4
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE completed.*probe=baseline.*iteration=12' 120
wait_for "$WORK/server-b.log" 'LOOM_TICK_PROBE completed.*probe=baseline.*iteration=12' 120
sleep 7
printf 'loom-tick-probe 100 100 1 renewed\n' >&3
printf 'loom-tick-probe 104 100 1 renewed\n' >&4
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE completed.*probe=renewed.*iteration=1' 120
wait_for "$WORK/server-b.log" 'LOOM_TICK_PROBE completed.*probe=renewed.*iteration=1' 120
"$PYTHON" -I "$WORK/py/verify.py" "$WORK/server-a.log" "$WORK/server-b.log" "$WORK/barrier"

# A is locally allowed to try 104,100, but B still holds its authority footprint.
# Acquisition must fail before chunk loading or any post-admission tick callback.
printf 'loom-tick-probe 104 100 1 contention\n' >&3
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE failed.*region=RegionPos\[104, 100\]' 30
if rg -q 'LOOM_TICK_PROBE started.*region=RegionPos\[104, 100\]' "$WORK/server-a.log"; then
  printf 'A started a tick for B-owned Region 104,100\n' >&2
  exit 1
fi

# A Region outside the local assignment must also fail without crashing the chunk system.
printf 'loom-tick-probe 108 100 1 unassigned\n' >&3
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE failed.*region=RegionPos\[108, 100\]' 30
if rg -q 'LOOM_TICK_PROBE started.*region=RegionPos\[108, 100\]' "$WORK/server-a.log"; then
  printf 'A started a tick for unassigned Region 108,100\n' >&2
  exit 1
fi
if rg -q 'Ticking thread crash while ticking region' "$WORK/server-a.log" "$WORK/server-b.log"; then
  printf 'An ownership failure crashed the chunk system\n' >&2
  exit 1
fi
printf 'save-all flush\n' >&3
printf 'save-all flush\n' >&4
wait_for "$WORK/server-a.log" 'Saved the game' 60
wait_for "$WORK/server-b.log" 'Saved the game' 60

EPOCH_A=$("$PYTHON" -I -c 'import re,sys; epochs={int(m.group(1)) for line in open(sys.argv[1],errors="replace") if "LOOM_TICK_PROBE started" in line and "probe=baseline" in line for m in [re.search(r"epoch=(\d+)",line)] if m}; assert len(epochs)==1, epochs; print(epochs.pop())' "$WORK/server-a.log")
EPOCH_B=$("$PYTHON" -I -c 'import re,sys; epochs={int(m.group(1)) for line in open(sys.argv[1],errors="replace") if "LOOM_TICK_PROBE started" in line and "probe=baseline" in line for m in [re.search(r"epoch=(\d+)",line)] if m}; assert len(epochs)==1, epochs; print(epochs.pop())' "$WORK/server-b.log")

# B loses only its local sidecar. Its tick/commit path must fail closed while A remains healthy.
stop_pid "$SIDECAR_B_PID"
sleep 12
printf 'loom-tick-probe 104 100 1 outage-sidecar\n' >&4
wait_for "$WORK/server-b.log" 'LOOM_TICK_PROBE failed.*probe=outage-sidecar' 30
if rg -q 'LOOM_TICK_PROBE started.*probe=outage-sidecar' "$WORK/server-b.log"; then
  printf 'B started a tick after its sidecar outage and lease expiry\n' >&2
  exit 1
fi
printf 'loom-tick-probe 100 100 1 survivor\n' >&3
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE completed.*probe=survivor.*iteration=1' 30
printf 'loom-migration-probe commit 104 100 %s\n' "$EPOCH_B" >&4
wait_for "$WORK/server-b.log" 'LOOM_MIGRATION_COMMIT_PROBE.*"region_x":104' 60
verify_commit "$WORK/server-b.log" 104 "$EPOCH_B"

# A retains its sidecar but loses the shared coordinator. There must be no local fallback.
stop_pid "$COORDINATOR_PID"
sleep 12
printf 'loom-tick-probe 100 100 1 outage-coordinator\n' >&3
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE failed.*probe=outage-coordinator' 30
if rg -q 'LOOM_TICK_PROBE started.*probe=outage-coordinator' "$WORK/server-a.log"; then
  printf 'A started a tick after coordinator outage and lease expiry\n' >&2
  exit 1
fi
printf 'loom-migration-probe commit 100 100 %s\n' "$EPOCH_A" >&3
wait_for "$WORK/server-a.log" 'LOOM_MIGRATION_COMMIT_PROBE.*"region_x":100' 60
verify_commit "$WORK/server-a.log" 100 "$EPOCH_A"

printf 'Disjoint ticks, renewal, contention rejection, and sidecar/coordinator fail-closed checks passed.\n'
