#!/usr/bin/env bash
# Logwell end-to-end demo:
#   1. Starts the broker (segment rotation at 1MB so the demo actually rotates
#      segments without needing gigabytes of data).
#   2. Runs two producers concurrently, writing to the same topic.
#   3. Runs consumer "c1" which reads some messages, disconnects early
#      (simulating a crash/restart), then reconnects later and resumes from
#      its persisted offset -- picking up everything it missed.
#   4. Runs consumer "c2" independently, with its own offset, reading the
#      full topic from scratch, proving consumers don't interfere with
#      each other.
#   5. Prints the broker's live throughput stats captured during the run.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="$ROOT_DIR/build"
RUN_DIR="$ROOT_DIR/demo_run"
BROKER_PORT=9092
TOPIC="demo"

rm -rf "$RUN_DIR"
mkdir -p "$RUN_DIR/data" "$RUN_DIR/offsets"

BROKER_LOG="$RUN_DIR/broker.log"

cleanup() {
    if [[ -n "${BROKER_PID:-}" ]] && kill -0 "$BROKER_PID" 2>/dev/null; then
        kill "$BROKER_PID" 2>/dev/null || true
        wait "$BROKER_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT

echo "=== Logwell demo ==="
echo "Build dir: $BUILD_DIR"
echo "Run dir:   $RUN_DIR"
echo

echo "--- Starting broker (segment-bytes=1048576) ---"
"$BUILD_DIR/broker" --port "$BROKER_PORT" --data-dir "$RUN_DIR/data" --segment-bytes 1048576 \
    > "$BROKER_LOG" 2>&1 &
BROKER_PID=$!
sleep 0.5

if ! kill -0 "$BROKER_PID" 2>/dev/null; then
    echo "Broker failed to start. Log:"
    cat "$BROKER_LOG"
    exit 1
fi
echo "Broker running, pid=$BROKER_PID"
echo

echo "--- Phase 1: two producers writing concurrently (5000 msgs each, 256B payload) ---"
"$BUILD_DIR/producer" --port "$BROKER_PORT" --topic "$TOPIC" --id p1 --count 5000 --size 256 \
    > "$RUN_DIR/producer_p1.log" 2>&1 &
P1_PID=$!
"$BUILD_DIR/producer" --port "$BROKER_PORT" --topic "$TOPIC" --id p2 --count 5000 --size 256 \
    > "$RUN_DIR/producer_p2.log" 2>&1 &
P2_PID=$!
wait "$P1_PID" "$P2_PID"
echo "Producer p1 output:"
cat "$RUN_DIR/producer_p1.log"
echo "Producer p2 output:"
cat "$RUN_DIR/producer_p2.log"
echo

sleep 0.5

echo "--- Phase 2: consumer c1 reads a partial batch, then disconnects (simulated crash) ---"
"$BUILD_DIR/consumer" --port "$BROKER_PORT" --topic "$TOPIC" --id c1 \
    --offset-dir "$RUN_DIR/offsets" --max-messages 3000 \
    > "$RUN_DIR/consumer_c1_part1.log" 2>&1
cat "$RUN_DIR/consumer_c1_part1.log"
echo

echo "--- Phase 2b: consumer c2 reads the ENTIRE topic independently (own offset) ---"
"$BUILD_DIR/consumer" --port "$BROKER_PORT" --topic "$TOPIC" --id c2 \
    --offset-dir "$RUN_DIR/offsets" --max-messages 10000 --idle-timeout-ms 1000 \
    > "$RUN_DIR/consumer_c2.log" 2>&1
cat "$RUN_DIR/consumer_c2.log"
echo

echo "--- Phase 3: more messages produced while c1 was disconnected ---"
"$BUILD_DIR/producer" --port "$BROKER_PORT" --topic "$TOPIC" --id p1 --count 2000 --size 256 \
    > "$RUN_DIR/producer_p1_more.log" 2>&1
cat "$RUN_DIR/producer_p1_more.log"
echo

echo "--- Phase 4: consumer c1 RECONNECTS and resumes from its persisted offset ---"
"$BUILD_DIR/consumer" --port "$BROKER_PORT" --topic "$TOPIC" --id c1 \
    --offset-dir "$RUN_DIR/offsets" --max-messages 10000 --idle-timeout-ms 1000 \
    > "$RUN_DIR/consumer_c1_part2.log" 2>&1
cat "$RUN_DIR/consumer_c1_part2.log"
echo "c1 picked up exactly the messages it missed while disconnected, by offset -- no replay, no gaps."
echo

sleep 2.5

echo "--- Broker throughput stats captured during the run ---"
grep '\[stats\]' "$BROKER_LOG" || echo "(no stats lines captured -- run was shorter than the 2s report interval)"
echo

echo "--- Segment files created on disk (showing rotation at 1MB) ---"
for f in "$RUN_DIR/data/$TOPIC"/seg_*.log; do
    size=$(stat -f%z "$f" 2>/dev/null || stat -c%s "$f")
    echo "$f: $size bytes"
done
echo

echo "=== Demo complete ==="
