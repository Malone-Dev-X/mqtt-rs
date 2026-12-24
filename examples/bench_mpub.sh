#!/bin/bash
# QoS 0 load test: run N independent publishers concurrently and aggregate throughput to measure broker capacity.
set -u
ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
BIN=${MQTT_BIN:-$ROOT_DIR/target/release/mqtt}
LOG_DIR=${MQTT_BENCH_LOG_DIR:-$ROOT_DIR/target/bench_mpub_logs}
N=${1:-8}
DUR=12
mkdir -p "$LOG_DIR"
pkill -9 -x mqtt 2>/dev/null; sleep 0.4
setsid "$BIN" broker --listen mqtt://127.0.0.1:1883 >"$LOG_DIR/bk1883.log" 2>&1 < /dev/null &
sleep 1.2
rm -f "$LOG_DIR"/b_*.log
i=1
while [ "$i" -le "$N" ]; do
  "$BIN" bench --qos 0 --connections 1 --payload-size 1024 --rate 1000000 --duration "$DUR" --uri mqtt://127.0.0.1:1883 >"$LOG_DIR/b_$i.log" 2>&1 &
  i=$((i+1))
done
sleep $((DUR + 3))
echo "=== per-publisher throughput (QoS0, 1KiB, fanout=1) ==="
sum=0
i=1
while [ "$i" -le "$N" ]; do
  t=$(grep "throughput:" "$LOG_DIR/b_$i.log" 2>/dev/null | grep -oE "[0-9.]+")
  d=$(grep "delivered:" "$LOG_DIR/b_$i.log" 2>/dev/null | grep -oE "[0-9]+")
  echo "pub$i: ${t:-ERR} msg/s (delivered ${d:-?})"
  i=$((i+1))
done
echo "=== p99 latency samples ==="
i=1
while [ "$i" -le "$N" ]; do
  echo "pub$i: $(grep 'p99' "$LOG_DIR/b_$i.log" 2>/dev/null)"
  i=$((i+1))
done
