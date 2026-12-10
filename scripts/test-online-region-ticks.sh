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
  local name=$1 node=$2 grpc=$3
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
  node-id: node-$node
  sidecar-address: $grpc
  lease-duration-millis: 30000
  renewal-interval-millis: 1000
  tick-safety-margin-millis: 250
  acquisition-timeout-millis: 5000
  rpc-timeout-millis: 3000
YAML
}
write_server a a "$GRPC_A"
write_server b b "$GRPC_B"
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
  return 1
}
wait_for "$WORK/server-a.log" 'Done \(' 180
wait_for "$WORK/server-b.log" 'Done \(' 180
cat > "$WORK/py/verify.py" <<'PY'
import json, re, sys
records = []
for path in sys.argv[1:3]:
    for line in open(path, errors="replace"):
        if "LOOM_TICK_PROBE " not in line:
            continue
        match = re.search(r"LOOM_TICK_PROBE (started|completed) .*?region=RegionPos\[(-?\d+), (-?\d+)\].*?iteration=(\d+).*?nanoTime=(\d+)", line)
        if match:
            records.append((match.group(1), int(match.group(2)), int(match.group(3)), int(match.group(4)), int(match.group(5)), line))
if not records:
    raise SystemExit("no tick probe records in " + ", ".join(sys.argv[1:]))
left = [r for r in records if r[1] == 100]
right = [r for r in records if r[1] == 104]
if len(left) < 12 or len(right) < 12:
    raise SystemExit("expected at least 12 records for both disjoint Regions")
if any(r[0] == "completed" and r[2] != 100 for r in left + right):
    raise SystemExit("tick completed for an unexpected Region")
intervals = []
for kind, x, z, iteration, nano, line in records:
    if kind == "started":
        intervals.append([nano, None, x, z, iteration])
    else:
        for interval in reversed(intervals):
            if interval[1] is None and interval[2] == x and interval[3] == z and interval[4] == iteration:
                interval[1] = nano
                break
complete = [i for i in intervals if i[1] is not None]
if len(complete) < 6:
    raise SystemExit("not enough started/completed pairs")
overlap = False
for a in complete:
    for b in complete:
        if a[2:] != b[2:] and a[0] < b[1] and b[0] < a[1]:
            overlap = True
if not overlap:
    raise SystemExit("no overlapping real tick intervals")
print(json.dumps({"records": len(records), "completed_pairs": len(complete), "overlap": True}))
PY
printf 'loom-tick-probe 100 100 12\n' >&3
printf 'loom-tick-probe 104 100 12\n' >&4
wait_for "$WORK/server-a.log" 'LOOM_TICK_PROBE completed.*iteration=12' 120
wait_for "$WORK/server-b.log" 'LOOM_TICK_PROBE completed.*iteration=12' 120
"$PYTHON" -I "$WORK/py/verify.py" "$WORK/server-a.log" "$WORK/server-b.log"
printf 'Two-JVM disjoint real tick ownership passed with overlapping intervals.\n'
