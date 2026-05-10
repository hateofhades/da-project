#!/usr/bin/env bash
# S7 Flat fan-out: 6 peers. Ana sleeps 2s then sends A1 with a 5s delay to Florin.
# Bogdan, Cristina, Dan, Elena sleep 2.5s (receive A1 at ~2s, so it's in their VC), then send
# their own messages with a 1s delay to Florin. The 2s pre-send sleep also ensures all
# JOIN exchanges complete with vc=[0,...] before any message is sent, prelenanting JOIN-VC
# contamination at Florin. B1/C1/D1/E1 arrive at Florin ~3.5s; A1 arrives at ~7s.
# Florin buffers all four, then releases them in one cascade when A1 arrives.
set -euo pipefail
source "$(dirname "$0")/common.sh"

echo "=== S7: Flat fan-out (4 messages buffered simultaneously) ==="
mkdir -p "$OUT/s7"
clean_peers_dir

"$BIN" --name Ana --port 9000 --headless --script "$SCRIPTS/s7/ana.txt" \
    >"$OUT/s7/ana.out" 2>&1 &
PID_A=$!

sleep 0.3
"$BIN" --name Bogdan --port 9001 --headless --script "$SCRIPTS/s7/bogdan.txt" \
    >"$OUT/s7/bogdan.out" 2>&1 &
PID_B=$!

sleep 0.3
"$BIN" --name Cristina --port 9002 --headless --script "$SCRIPTS/s7/cristina.txt" \
    >"$OUT/s7/cristina.out" 2>&1 &
PID_C=$!

sleep 0.3
"$BIN" --name Dan --port 9003 --headless --script "$SCRIPTS/s7/dan.txt" \
    >"$OUT/s7/dan.out" 2>&1 &
PID_D=$!

sleep 0.3
"$BIN" --name Elena --port 9004 --headless --script "$SCRIPTS/s7/elena.txt" \
    >"$OUT/s7/elena.out" 2>&1 &
PID_E=$!

sleep 0.3
"$BIN" --name Florin --port 9005 --headless --script "$SCRIPTS/s7/florin.txt" \
    >"$OUT/s7/florin.out" 2>&1 &
PID_F=$!

wait $PID_A $PID_B $PID_C $PID_D $PID_E $PID_F

# Florin must buffer all four (each depends on A1, which is delayed 5s)
assert_contains "$OUT/s7/florin.out" 'BUFFERED name=Bogdan content="B1"'   "Florin: buffers B1"
assert_contains "$OUT/s7/florin.out" 'BUFFERED name=Cristina content="C1"' "Florin: buffers C1"
assert_contains "$OUT/s7/florin.out" 'BUFFERED name=Dan content="D1"'  "Florin: buffers D1"
assert_contains "$OUT/s7/florin.out" 'BUFFERED name=Elena content="E1"'   "Florin: buffers E1"

# All four debuffered after A1 arrives
assert_contains "$OUT/s7/florin.out" 'DEBUFFERED name=Bogdan content="B1"'   "Florin: debuffers B1"
assert_contains "$OUT/s7/florin.out" 'DEBUFFERED name=Cristina content="C1"' "Florin: debuffers C1"
assert_contains "$OUT/s7/florin.out" 'DEBUFFERED name=Dan content="D1"'  "Florin: debuffers D1"
assert_contains "$OUT/s7/florin.out" 'DEBUFFERED name=Elena content="E1"'   "Florin: debuffers E1"

# A1 must be delivered before any debuffer
assert_before "$OUT/s7/florin.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Bogdan content="B1"' \
    "Florin: A1 delivered before B1 debuffered"

assert_before "$OUT/s7/florin.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Cristina content="C1"' \
    "Florin: A1 delivered before C1 debuffered"

assert_before "$OUT/s7/florin.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Dan content="D1"' \
    "Florin: A1 delivered before D1 debuffered"

assert_before "$OUT/s7/florin.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Elena content="E1"' \
    "Florin: A1 delivered before E1 debuffered"

# No violations on any sender
assert_not_contains "$OUT/s7/ana.out" "BUFFERED" "Ana: no violations"
assert_not_contains "$OUT/s7/bogdan.out"   "BUFFERED" "Bogdan: no violations"
assert_not_contains "$OUT/s7/cristina.out" "BUFFERED" "Cristina: no violations"
assert_not_contains "$OUT/s7/dan.out"  "BUFFERED" "Dan: no violations"
assert_not_contains "$OUT/s7/elena.out"   "BUFFERED" "Elena: no violations"

summary
