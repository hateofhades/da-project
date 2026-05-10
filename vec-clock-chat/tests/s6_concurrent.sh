#!/usr/bin/env bash
# S6 Concurrent: Ana and Bogdan send simultaneously with no causal dependency.
# Cristina should deliver both without buffering regardless of arrival order.
set -euo pipefail
source "$(dirname "$0")/common.sh"

echo "=== S6: Concurrent messages (no causal dependency) ==="
mkdir -p "$OUT/s6"
clean_peers_dir

"$BIN" --name Ana --port 9000 --headless --script "$SCRIPTS/s6/ana.txt" \
    >"$OUT/s6/ana.out" 2>&1 &
PID_A=$!

sleep 0.3
"$BIN" --name Bogdan --port 9001 --headless --script "$SCRIPTS/s6/bogdan.txt" \
    >"$OUT/s6/bogdan.out" 2>&1 &
PID_B=$!

sleep 0.3
"$BIN" --name Cristina --port 9002 --headless --script "$SCRIPTS/s6/cristina.txt" \
    >"$OUT/s6/cristina.out" 2>&1 &
PID_C=$!

wait $PID_A $PID_B $PID_C

assert_not_contains "$OUT/s6/cristina.out" "BUFFERED" "Cristina: no causality violations"
assert_contains     "$OUT/s6/cristina.out" 'DELIVERED name=Ana' "Cristina: receives A1"
assert_contains     "$OUT/s6/cristina.out" 'DELIVERED name=Bogdan'   "Cristina: receives B1"

assert_not_contains "$OUT/s6/ana.out" "BUFFERED" "Ana: no violations"
assert_not_contains "$OUT/s6/bogdan.out"   "BUFFERED" "Bogdan: no violations"

summary
