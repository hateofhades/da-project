#!/usr/bin/env bash
# S1 Baseline: 3 peers, no delays.
# Expected: elenary message is delivered immediately; no BUFFERED elenants on any peer.
set -euo pipefail
source "$(dirname "$0")/common.sh"

echo "=== S1: Baseline (no delays) ==="
mkdir -p "$OUT/s1"
clean_peers_dir

"$BIN" --name Ana --port 9000 --headless --script "$SCRIPTS/s1/ana.txt" \
    >"$OUT/s1/ana.out" 2>&1 &
PID_A=$!

sleep 0.3
"$BIN" --name Bogdan --port 9001 --headless --script "$SCRIPTS/s1/bogdan.txt" \
    >"$OUT/s1/bogdan.out" 2>&1 &
PID_B=$!

sleep 0.3
"$BIN" --name Cristina --port 9002 --headless --script "$SCRIPTS/s1/cristina.txt" \
    >"$OUT/s1/cristina.out" 2>&1 &
PID_C=$!

wait $PID_A $PID_B $PID_C

assert_not_contains "$OUT/s1/ana.out" "BUFFERED" "Ana: no causality violations"
assert_not_contains "$OUT/s1/bogdan.out"   "BUFFERED" "Bogdan: no causality violations"
assert_not_contains "$OUT/s1/cristina.out" "BUFFERED" "Cristina: no causality violations"

assert_contains "$OUT/s1/ana.out" "DELIVERED name=Bogdan"   "Ana: received Bogdan's message"
assert_contains "$OUT/s1/ana.out" "DELIVERED name=Cristina" "Ana: received Cristina's message"
assert_contains "$OUT/s1/bogdan.out"   "DELIVERED name=Ana" "Bogdan: received Ana's message"
assert_contains "$OUT/s1/cristina.out" "DELIVERED name=Ana" "Cristina: received Ana's message"

summary
