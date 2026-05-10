#!/usr/bin/env bash
# S3 Late join: Bogdan starts 3 s after Ana.
# Both should discover each other and exchange JOIN messages.
# No causality violations expected.
set -euo pipefail
source "$(dirname "$0")/common.sh"

echo "=== S3: Late join ==="
mkdir -p "$OUT/s3"
clean_peers_dir

"$BIN" --name Ana --port 9000 --headless --script "$SCRIPTS/s3/ana.txt" \
    >"$OUT/s3/ana.out" 2>&1 &
PID_A=$!

# Bogdan starts 3 s later (Ana's script sleeps 3 s before wait_peers)
sleep 3
"$BIN" --name Bogdan --port 9001 --headless --script "$SCRIPTS/s3/bogdan.txt" \
    >"$OUT/s3/bogdan.out" 2>&1 &
PID_B=$!

wait $PID_A $PID_B

assert_contains "$OUT/s3/ana.out" "JOINED name=Bogdan"   "Ana: sees Bogdan's JOIN"
assert_contains "$OUT/s3/bogdan.out"   "JOINED name=Ana" "Bogdan: sees Ana's JOIN"

assert_contains "$OUT/s3/ana.out" "DELIVERED name=Bogdan"   "Ana: receives Bogdan's message"
assert_contains "$OUT/s3/bogdan.out"   "DELIVERED name=Ana" "Bogdan: receives Ana's message"

assert_not_contains "$OUT/s3/ana.out" "BUFFERED" "Ana: no violations"
assert_not_contains "$OUT/s3/bogdan.out"   "BUFFERED" "Bogdan: no violations"

summary
