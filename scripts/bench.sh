#!/usr/bin/env bash
# Benchmarks the engine on a generated transactions file.
#
# Usage:
#   scripts/bench.sh [CONFIG...]
#
# Each CONFIG is `WORKERS:PARSERS`, or `default` to pass neither flag (the
# engine then splits the CPUs 25% workers / 75% parsers). With no CONFIG, a
# sweep of common splits is run.
#
# Environment:
#   ROWS         rows in the generated file            (default 20000000)
#   RUNS         runs per config; the best is reported  (default 3)
#   CHARGEBACKS  1 to include chargebacks               (default 0)
#
# Chargebacks are off by default: each one locks an account for good, and in
# long files the resulting rejections (each logged to stderr) end up
# dominating the time, which hides the pipeline itself.
#
# The input is generated once into target/bench/ and reused; the binary is
# rebuilt in release mode on every run.

set -euo pipefail
cd "$(dirname "$0")/.."

ROWS=${ROWS:-20000000}
RUNS=${RUNS:-3}
CHARGEBACKS=${CHARGEBACKS:-0}
CPUS=$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 1)

if [ $# -gt 0 ]; then
    CONFIGS=("$@")
else
    CONFIGS=(default 1:1 1:2 2:2 2:4 2:6 4:4)
fi

INPUT="target/bench/tx-${ROWS}-cb${CHARGEBACKS}.csv"
BIN=target/release/payment-engine

echo "Building release binary..." >&2
cargo build --quiet --release
if [ ! -f "$INPUT" ]; then
    echo "Generating $INPUT ($ROWS rows)..." >&2
    mkdir -p target/bench
    cargo run --quiet --release --example gen_transactions -- "$ROWS" 10000 "$CHARGEBACKS" > "$INPUT.tmp"
    mv "$INPUT.tmp" "$INPUT"
fi

# Rejections are printed to stderr; lots of them skew the numbers.
REJECTED=$("$BIN" "$INPUT" 2>&1 >/dev/null | wc -l | tr -d ' ')
echo "Input: $INPUT ($ROWS rows, $REJECTED rejected), $CPUS CPUs, best of $RUNS runs"
echo
printf '%-10s %8s %8s %9s %9s\n' config workers parsers wall cpu
printf '%-10s %8s %8s %9s %9s\n' ------ ------- ------- ---- ---

# Shown for `default`, mirroring `threads::split`.
DEFAULT_WORKERS=$(( CPUS / 4 > 0 ? CPUS / 4 : 1 ))
DEFAULT_PARSERS=$(( CPUS - DEFAULT_WORKERS > 0 ? CPUS - DEFAULT_WORKERS : 1 ))

TIMES=$(mktemp)
trap 'rm -f "$TIMES"' EXIT
TIMEFORMAT='%R %U %S'

for config in "${CONFIGS[@]}"; do
    if [ "$config" = default ]; then
        args=()
        workers=$DEFAULT_WORKERS parsers=$DEFAULT_PARSERS
    elif [[ "$config" =~ ^([0-9]+):([0-9]+)$ ]]; then
        workers=${BASH_REMATCH[1]} parsers=${BASH_REMATCH[2]}
        args=(--workers "$workers" --parsers "$parsers")
    else
        echo "bad config '$config': expected WORKERS:PARSERS or default" >&2
        exit 1
    fi

    : > "$TIMES"
    for _ in $(seq "$RUNS"); do
        # `time` writes "wall user sys" to the group's stderr; the engine's
        # own output is discarded inside.
        { time "$BIN" "$INPUT" ${args[@]+"${args[@]}"} >/dev/null 2>&1; } 2>> "$TIMES"
    done
    # Best run by wall time; cpu = user + sys of that run.
    read -r wall cpu < <(sort -n "$TIMES" | head -1 | awk '{ printf "%.2f %.2f\n", $1, $2 + $3 }')
    printf '%-10s %8s %8s %8ss %8ss\n' "$config" "$workers" "$parsers" "$wall" "$cpu"
done
