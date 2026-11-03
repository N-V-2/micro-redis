#!/usr/bin/env bash
# Run the whole test suite many times in a row to shake out rare races.
# Any failure is a real bug: the failing test prints its seed, and
# `TEST_SEED=<seed> cargo test --test <file> <test name>` replays it.
#
# Usage: scripts/stress.sh [runs]     (default 20)
set -euo pipefail
cd "$(dirname "$0")/.."

runs="${1:-20}"
cargo build --tests -q
i=1
while [ "$i" -le "$runs" ]; do
    printf 'run %s/%s ... ' "$i" "$runs"
    if out=$(cargo test -q 2>&1); then
        echo ok
    else
        echo FAILED
        echo "$out"
        exit 1
    fi
    i=$((i + 1))
done
echo "all $runs runs passed"
