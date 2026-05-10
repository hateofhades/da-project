#!/usr/bin/env bash
# S4 Chain violation:
#   Ana delays to Cristina 4 s; Bogdan delays to Cristina 2 s.
#   Cristina receives B1 (depends on A1, 2 s delay) before A1 (4 s delay).
#   B1 must be buffered until A1 arrives.
set -euo pipefail
source "$(dirname "$0")/common.sh"

echo "=== S4: Chain violation (two independent delays) ==="
mkdir -p "$OUT/s4"
clean_peers_dir

"$BIN" --name Ana --port 9000 --headless --script "$SCRIPTS/s4/ana.txt" \
    >"$OUT/s4/ana.out" 2>&1 &
PID_A=$!

sleep 0.3
"$BIN" --name Bogdan --port 9001 --headless --script "$SCRIPTS/s4/bogdan.txt" \
    >"$OUT/s4/bogdan.out" 2>&1 &
PID_B=$!

sleep 0.3
"$BIN" --name Cristina --port 9002 --headless --script "$SCRIPTS/s4/cristina.txt" \
    >"$OUT/s4/cristina.out" 2>&1 &
PID_C=$!

wait $PID_A $PID_B $PID_C

assert_contains "$OUT/s4/cristina.out" 'BUFFERED name=Bogdan content="B1"'   "Cristina: buffers B1"
assert_contains "$OUT/s4/cristina.out" 'DEBUFFERED name=Bogdan content="B1"' "Cristina: debuffers B1"

assert_before "$OUT/s4/cristina.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Bogdan content="B1"' \
    "Cristina: A1 delivered before B1 debuffered"

assert_not_contains "$OUT/s4/ana.out" "BUFFERED" "Ana: no violations"
assert_not_contains "$OUT/s4/bogdan.out"   "BUFFERED" "Bogdan: no violations"

summary
