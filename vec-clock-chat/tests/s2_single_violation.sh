#!/usr/bin/env bash
# S2 Single violation: Ana delays outgoing to Cristina by 3 s.
# Bogdan receives A1 (no delay) and sends B1 which causally depends on A1.
# Cristina receives B1 before A1 -> buffers B1, delivers when A1 arrives.
set -euo pipefail
source "$(dirname "$0")/common.sh"

echo "=== S2: Single causality violation ==="
mkdir -p "$OUT/s2"
clean_peers_dir

"$BIN" --name Ana --port 9000 --headless --script "$SCRIPTS/s2/ana.txt" \
    >"$OUT/s2/ana.out" 2>&1 &
PID_A=$!

sleep 0.3
"$BIN" --name Bogdan --port 9001 --headless --script "$SCRIPTS/s2/bogdan.txt" \
    >"$OUT/s2/bogdan.out" 2>&1 &
PID_B=$!

sleep 0.3
"$BIN" --name Cristina --port 9002 --headless --script "$SCRIPTS/s2/cristina.txt" \
    >"$OUT/s2/cristina.out" 2>&1 &
PID_C=$!

wait $PID_A $PID_B $PID_C

# Cristina must buffer B1 (it depends on A1 which is delayed)
assert_contains "$OUT/s2/cristina.out" 'BUFFERED name=Bogdan content="B1"'  "Cristina: buffers B1"
assert_contains "$OUT/s2/cristina.out" 'DEBUFFERED name=Bogdan content="B1"' "Cristina: debuffers B1 after A1"

# Cristina must deliver A1 before debuffering B1
assert_before "$OUT/s2/cristina.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Bogdan content="B1"' \
    "Cristina: A1 delivered before B1 debuffered"

# Ana and Bogdan should have no violations
assert_not_contains "$OUT/s2/ana.out" "BUFFERED" "Ana: no violations"
assert_not_contains "$OUT/s2/bogdan.out"   "BUFFERED" "Bogdan: no violations"

summary
