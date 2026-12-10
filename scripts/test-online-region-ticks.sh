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
  if (( status != 0 )); then
    for file in "$WORK/coordinator.err" "$WORK/sidecar-a.err" "$WORK/sidecar-b.err"; do
      if [[ -f $file ]]; then printf '\n--- %s ---\n' "${file##*/}" >&2; tail -120 "$file" >&2; fi
    done
    for file in "$WORK/server-a.log" "$WORK/server-b.log"; do
      if [[ -f $file ]]; then
        printf '\n--- %s diagnostics ---\n' "${file##*/}" >&2
        rg 'LOOM|Loom|ERROR|WARN|Exception|Crash|crash|DEADLINE|UNAVAILABLE' "$file" | tail -140 >&2 || true
      fi
    done
  fi
  rm -rf -- "$WORK"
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
PIDS+=("$!")
for _ in {1..100}; do [[ -s "$WORK/coordinator.json" ]] && break; sleep 0.1; done
AUTHORITY=$("$PYTHON" -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["listen_addresses"][0])' "$WORK/coordinator.json")
for node in a b; do
  "$WORK/bin/loom-sidecar" --identity "$WORK/keys/$node.key" --node-id "node-$node" \
    --authority "$AUTHORITY" --checkpoint-store "$WORK/store-$node" \
    --allow-worker "node-a=$PEER_A" --allow-worker "node-b=$PEER_B" \
    --listen /ip4/127.0.0.1/udp/0/quic-v1 --grpc 127.0.0.1:0 \
    > "$WORK/sidecar-$node.json" 2> "$WORK/sidecar-$node.err" &
  PIDS+=("$!")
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
  lease-duration-millis: 30000
  renewal-interval-millis: 1000
  tick-safety-margin-millis: 250
  acquisition-timeout-millis: 5000
  rpc-timeout-millis: 3000
YAML
}
write_server a a "$GRPC_A" '["100,100", "104,100"]'
write_server b b "$GRPC_B" '["104,100"]'
mkfifo "$WORK/a.fifo" "$WORK/b.fifo"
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
    rg -n 'LOOM|ERROR|Exception|Crash|crash|FAILED' "$file" | tail -80 >&2 || true
  fi
  return 1
}
wait_for "$WORK/server-a.log" 'Done \(' 180
wait_for "$WORK/server-b.log" 'Done \(' 180
cat > "$WORK/py/verify.py" <<'PY'
import json, re, sys
expected = ((sys.argv[1], 100, "node-a"), (sys.argv[2], 104, "node-b"))
intervals = []
pattern = re.compile(
    r"LOOM_TICK_PROBE (started|completed) .*?region=RegionPos\[(-?\d+), (-?\d+)\].*?"
    r"iteration=(\d+).*?owner=(\S+).*?epoch=(\d+).*?nanoTime=(\d+) unixTimeNanos=(\d+)"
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
        kind, x, z, iteration, owner, epoch, nano, wall = match.groups()
        x, z, iteration, epoch, nano, wall = map(int, (x, z, iteration, epoch, nano, wall))
        if (x, z) != (expected_x, 100):
            raise SystemExit(f"unexpected Region {x},{z} in {path}")
        if owner != expected_owner or epoch <= 0:
            raise SystemExit(f"invalid owner/epoch {owner}/{epoch} in {path}: {line.strip()}")
        key = (expected_x, iteration)
        if kind == "started":
            if key in pending:
                raise SystemExit(f"duplicate started record for {key} in {path}")
            pending[key] = (wall, epoch)
        else:
            if key not in pending or key in completed:
                raise SystemExit(f"unmatched/duplicate completed record for {key} in {path}")
            started_wall, started_epoch = pending[key]
            if started_epoch != epoch:
                raise SystemExit(f"epoch changed inside tick {key}: {started_epoch} -> {epoch}")
            if wall < started_wall:
                raise SystemExit(f"non-monotonic wall clock inside tick {key}")
            intervals.append((expected_x, iteration, started_wall, wall, nano, epoch, owner))
            completed.add(key)
    expected_iterations = set(range(1, 13))
    if set(pending) != {(expected_x, i) for i in expected_iterations} or completed != set(pending):
        raise SystemExit(f"missing started/completed pairs in {path}: started={len(pending)}, completed={len(completed)}")

overlap = False
for a in intervals:
    for b in intervals:
        if a[6] != b[6] and a[2] < b[3] and b[2] < a[3]:
            overlap = True
if not overlap:
    raise SystemExit("no overlapping actual post-admission Region tick intervals")
print(json.dumps({
    "records": len(intervals) * 2,
    "completed_pairs": len(intervals),
    "overlap": True,
    "regions": sorted({i[0] for i in intervals}),
    "owners": sorted({i[6] for i in intervals}),
    "epochs": {str(x): sorted({i[5] for i in intervals if i[0] == x}) for x in (100, 104)},
}))
PY
printf 'loom-tick-probe 100 100 12\n' >&3
printf 'loom-tick-probe 104 100 12\n' >&4
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE completed.*iteration=12' 120
wait_for "$WORK/server-b.log" 'LOOM_TICK_PROBE completed.*iteration=12' 120
"$PYTHON" -I "$WORK/py/verify.py" "$WORK/server-a.log" "$WORK/server-b.log"

# A is locally allowed to try 104,100, but B still holds its authority footprint.
# Acquisition must fail before chunk loading or any post-admission tick callback.
printf 'loom-tick-probe 104 100 1\n' >&3
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE failed.*region=RegionPos\[104, 100\]' 30
if rg -q 'LOOM_TICK_PROBE started.*region=RegionPos\[104, 100\]' "$WORK/server-a.log"; then
  printf 'A started a tick for B-owned Region 104,100\n' >&2
  exit 1
fi

# A Region outside the local assignment must also fail without crashing the chunk system.
printf 'loom-tick-probe 108 100 1\n' >&3
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE failed.*region=RegionPos\[108, 100\]' 30
if rg -q 'LOOM_TICK_PROBE started.*region=RegionPos\[108, 100\]' "$WORK/server-a.log"; then
  printf 'A started a tick for unassigned Region 108,100\n' >&2
  exit 1
fi
if rg -q 'Ticking thread crash while ticking region' "$WORK/server-a.log" "$WORK/server-b.log"; then
  printf 'An ownership failure crashed the chunk system\n' >&2
  exit 1
fi
printf 'Two-JVM disjoint ticks, overlapping-footprint rejection and unassigned-Region isolation passed.\n'
