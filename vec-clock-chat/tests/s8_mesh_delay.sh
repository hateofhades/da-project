#!/usr/bin/env bash
# S8 Full-mesh delay: Ana, Bogdan, Cristina, Dan each delay 4s to all other active peers.
# They send A1/B1/C1/D1 concurrently (no deps on each other). Elena has no delays,
# receives all four at ~2s, and sends E1 depending on all four. The 4s mesh delays
# mean each active peer only has their own message when E1 arrives — all four buffer E1
# simultaneously, each waiting for a different set of three missing messages.
# Florin is the pure observer: no delays anywhere, delivers all 5 in order, no buffering.
# The 2s pre-send sleep ensures all JOIN exchanges complete with vc=[0,...] before any
# message is sent, prelenanting JOIN-VC contamination (same fix as S7).
set -euo pipefail
source "$(dirname "$0")/common.sh"

echo "=== S8: Full-mesh delay (4 peers buffer E1 simultaneously) ==="
mkdir -p "$OUT/s8"
clean_peers_dir

"$BIN" --name Ana --port 9000 --headless --script "$SCRIPTS/s8/ana.txt" \
    >"$OUT/s8/ana.out" 2>&1 &
PID_A=$!

sleep 0.3
"$BIN" --name Bogdan --port 9001 --headless --script "$SCRIPTS/s8/bogdan.txt" \
    >"$OUT/s8/bogdan.out" 2>&1 &
PID_B=$!

sleep 0.3
"$BIN" --name Cristina --port 9002 --headless --script "$SCRIPTS/s8/cristina.txt" \
    >"$OUT/s8/cristina.out" 2>&1 &
PID_C=$!

sleep 0.3
"$BIN" --name Dan --port 9003 --headless --script "$SCRIPTS/s8/dan.txt" \
    >"$OUT/s8/dan.out" 2>&1 &
PID_D=$!

sleep 0.3
"$BIN" --name Elena --port 9004 --headless --script "$SCRIPTS/s8/elena.txt" \
    >"$OUT/s8/elena.out" 2>&1 &
PID_E=$!

sleep 0.3
"$BIN" --name Florin --port 9005 --headless --script "$SCRIPTS/s8/florin.txt" \
    >"$OUT/s8/florin.out" 2>&1 &
PID_F=$!

wait $PID_A $PID_B $PID_C $PID_D $PID_E $PID_F

# All four active peers buffer E1 (depends on all four concurrent messages, three of
# which are delayed 4s to each respective peer)
assert_contains "$OUT/s8/ana.out" 'BUFFERED name=Elena content="E1"'   "Ana: buffers E1"
assert_contains "$OUT/s8/bogdan.out"   'BUFFERED name=Elena content="E1"'   "Bogdan: buffers E1"
assert_contains "$OUT/s8/cristina.out" 'BUFFERED name=Elena content="E1"'   "Cristina: buffers E1"
assert_contains "$OUT/s8/dan.out"  'BUFFERED name=Elena content="E1"'   "Dan: buffers E1"

# All four debuffer E1 once their missing messages arrive
assert_contains "$OUT/s8/ana.out" 'DEBUFFERED name=Elena content="E1"' "Ana: debuffers E1"
assert_contains "$OUT/s8/bogdan.out"   'DEBUFFERED name=Elena content="E1"' "Bogdan: debuffers E1"
assert_contains "$OUT/s8/cristina.out" 'DEBUFFERED name=Elena content="E1"' "Cristina: debuffers E1"
assert_contains "$OUT/s8/dan.out"  'DEBUFFERED name=Elena content="E1"' "Dan: debuffers E1"

# A missing dependency must be delivered before E1 can debuffer at each peer
assert_before "$OUT/s8/ana.out" \
    'DELIVERED name=Bogdan content="B1"' \
    'DEBUFFERED name=Elena content="E1"' \
    "Ana: B1 delivered before E1 debuffered"

assert_before "$OUT/s8/bogdan.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Elena content="E1"' \
    "Bogdan: A1 delivered before E1 debuffered"

assert_before "$OUT/s8/cristina.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Elena content="E1"' \
    "Cristina: A1 delivered before E1 debuffered"

assert_before "$OUT/s8/dan.out" \
    'DELIVERED name=Ana content="A1"' \
    'DEBUFFERED name=Elena content="E1"' \
    "Dan: A1 delivered before E1 debuffered"

# Florin delivers all 5 messages with no buffering
assert_not_contains "$OUT/s8/florin.out" "BUFFERED"                       "Florin: no causality violations"
assert_contains     "$OUT/s8/florin.out" 'DELIVERED name=Ana content="A1"' "Florin: receives A1"
assert_contains     "$OUT/s8/florin.out" 'DELIVERED name=Bogdan content="B1"'   "Florin: receives B1"
assert_contains     "$OUT/s8/florin.out" 'DELIVERED name=Cristina content="C1"' "Florin: receives C1"
assert_contains     "$OUT/s8/florin.out" 'DELIVERED name=Dan content="D1"'  "Florin: receives D1"
assert_contains     "$OUT/s8/florin.out" 'DELIVERED name=Elena content="E1"'   "Florin: receives E1"

summary
