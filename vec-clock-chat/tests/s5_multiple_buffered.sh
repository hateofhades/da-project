#!/usr/bin/env bash
# S5 Multiple buffered:
#   Ana delays to Cristina 4 s; Bogdan delays to Cristina 1 s.
#   Bogdan sends B1 then B2 (both after A1).
#   Cristina buffers both, then delivers A1, B1, B2 in causal order.
set -euo pipefail
source "$(dirname "$0")/common.sh"

echo "=== S5: Multiple buffered messages ==="
mkdir -p "$OUT/s5"
clean_peers_dir

"$BIN" --name Ana --port 9000 --headless --script "$SCRIPTS/s5/ana.txt" \
    >"$OUT/s5/ana.out" 2>&1 &
PID_A=$!

sleep 0.3
"$BIN" --name Bogdan --port 9001 --headless --script "$SCRIPTS/s5/bogdan.txt" \
    >"$OUT/s5/bogdan.out" 2>&1 &
PID_B=$!

sleep 0.3
"$BIN" --name Cristina --port 9002 --headless --script "$SCRIPTS/s5/cristina.txt" \
    >"$OUT/s5/cristina.out" 2>&1 &
PID_C=$!

wait $PID_A $PID_B $PID_C

assert_contains "$OUT/s5/cristina.out" 'BUFFERED name=Bogdan content="B1"'   "Cristina: buffers B1"
assert_contains "$OUT/s5/cristina.out" 'BUFFERED name=Bogdan content="B2"'   "Cristina: buffers B2"
assert_contains "$OUT/s5/cristina.out" 'DEBUFFERED name=Bogdan content="B1"' "Cristina: debuffers B1"
assert_contains "$OUT/s5/cristina.out" 'DEBUFFERED name=Bogdan content="B2"' "Cristina: debuffers B2"

assert_before "$OUT/s5/cristina.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Bogdan content="B1"' \
    "Cristina: A1 before B1 debuffer"

assert_before "$OUT/s5/cristina.out" \
    'DEBUFFERED name=Bogdan content="B1"' \
    'DEBUFFERED name=Bogdan content="B2"' \
    "Cristina: B1 debuffered before B2"

assert_not_contains "$OUT/s5/ana.out" "BUFFERED" "Ana: no violations"
assert_not_contains "$OUT/s5/bogdan.out"   "BUFFERED" "Bogdan: no violations"

summary
