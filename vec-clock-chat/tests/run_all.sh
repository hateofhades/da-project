#!/usr/bin/env bash
# Run all scenario tests. Build first, then execute each scenario.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export BIN="${BIN:-$REPO_ROOT/target/debug/vec-clock-chat}"

echo "Building..."
cargo build --manifest-path "$REPO_ROOT/Cargo.toml" 2>&1 | tail -3

echo ""
TOTAL_PASS=0
TOTAL_FAIL=0

run_scenario() {
    local script="$1"
    bash "$script"
    local exit_code=$?
    if [ $exit_code -eq 0 ]; then
        TOTAL_PASS=$((TOTAL_PASS + 1))
    else
        TOTAL_FAIL=$((TOTAL_FAIL + 1))
    fi
    echo ""
}

TESTS="$REPO_ROOT/tests"
run_scenario "$TESTS/s1_baseline.sh"
run_scenario "$TESTS/s2_single_violation.sh"
run_scenario "$TESTS/s3_late_join.sh"
run_scenario "$TESTS/s4_chain_violation.sh"
run_scenario "$TESTS/s5_multiple_buffered.sh"
run_scenario "$TESTS/s6_concurrent.sh"
run_scenario "$TESTS/s7_flat_fanout.sh"
run_scenario "$TESTS/s8_mesh_delay.sh"

echo "========================================"
echo "Total scenarios: $((TOTAL_PASS + TOTAL_FAIL))"
echo "  Passed : $TOTAL_PASS"
echo "  Failed : $TOTAL_FAIL"
echo "========================================"

[ "$TOTAL_FAIL" -eq 0 ]
