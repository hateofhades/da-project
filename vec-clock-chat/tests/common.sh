#!/usr/bin/env bash
# Shared helpers for all scenario tests.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${BIN:-$REPO_ROOT/target/debug/vec-clock-chat}"
SCRIPTS="$REPO_ROOT/tests/scripts"
OUT="/tmp/vcc-test"

PASS=0
FAIL=0

assert_contains() {
    local file="$1" pattern="$2" label="$3"
    if grep -q "$pattern" "$file"; then
        echo "  PASS: $label"
        PASS=$((PASS + 1))
    else
        echo "  FAIL: $label"
        echo "        pattern : $pattern"
        echo "        file    : $file"
        echo "        content :"
        sed 's/^/          /' "$file"
        FAIL=$((FAIL + 1))
    fi
}

assert_not_contains() {
    local file="$1" pattern="$2" label="$3"
    if ! grep -q "$pattern" "$file"; then
        echo "  PASS: $label"
        PASS=$((PASS + 1))
    else
        echo "  FAIL: $label (unexpected match)"
        echo "        pattern : $pattern"
        echo "        file    : $file"
        FAIL=$((FAIL + 1))
    fi
}

assert_before() {
    local file="$1" first="$2" second="$3" label="$4"
    local line_first line_second
    line_first=$(grep -n "$first" "$file" | head -1 | cut -d: -f1)
    line_second=$(grep -n "$second" "$file" | head -1 | cut -d: -f1)
    if [[ -n "$line_first" && -n "$line_second" && "$line_first" -lt "$line_second" ]]; then
        echo "  PASS: $label"
        PASS=$((PASS + 1))
    else
        echo "  FAIL: $label"
        echo "        '$first' (line $line_first) should appear before '$second' (line $line_second)"
        FAIL=$((FAIL + 1))
    fi
}

summary() {
    echo ""
    echo "Results: $PASS passed, $FAIL failed"
    [ "$FAIL" -eq 0 ]
}

kill_peers() {
    kill "$@" 2>/dev/null || true
    wait "$@" 2>/dev/null || true
}

clean_peers_dir() {
    rm -f /tmp/vcc-peers/900[0-5] 2>/dev/null || true
}
