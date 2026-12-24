#!/usr/bin/env bash
# Runnable CLI example. Prerequisite: cargo build -p rs-mqtt-cli.
# Start a broker, subscribe, publish, and inspect stdout (business data uses stdout; logs use stderr).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
MQTT="$ROOT/target/debug/mqtt"
[ -x "$MQTT" ] || cargo build -p rs-mqtt-cli && MQTT="$ROOT/target/debug/mqtt"

PORT=18851
URI="mqtt://127.0.0.1:$PORT"

# 1. Start the broker in the background.
"$MQTT" broker --listen "$URI" -q &
BROKER_PID=$!
trap 'kill "$BROKER_PID" 2>/dev/null || true' EXIT
sleep 1

# 2. Subscribe in the background; exit after one message with --count.
"$MQTT" sub "demo/+" -u "$URI" --qos 1 --count 1 &
SUB_PID=$!

# 3. Publish with QoS 1, retain, and properties.
"$MQTT" pub "demo/hello" "hi-from-cli" --qos 1 --retain -u "$URI"

# 4. Allow the subscriber to print the message, then clean up.
sleep 1
kill "$SUB_PID" 2>/dev/null || true
wait "$SUB_PID" 2>/dev/null || true
