#!/usr/bin/env bash
# End-to-end test: runs the real binary on a sample input and checks that its
# stdout matches the expected accounts CSV exactly.
#
# Usage:
#   scripts/e2e.sh [ENGINE_ARGS...]
#
# ENGINE_ARGS are passed to the engine as-is, after the input path. With none,
# the engine runs with its defaults. Examples:
#   scripts/e2e.sh
#   scripts/e2e.sh --workers 1 --parsers 1
#   scripts/e2e.sh --workers 4 --parsers 2 --metrics-dump
#
# Environment:
#   INPUT     transactions CSV        (default samples/transactions.csv)
#   EXPECTED  expected accounts CSV   (default samples/transactions.expected.csv)
#   PROFILE   cargo profile to build  (default release)
#
# Both files are normalized before comparing, so only meaning counts: spaces
# around fields are trimmed, numbers lose trailing zeros (`0.0000` == `0`) and
# rows are sorted (the spec doesn't fix their order). The header stays first.
#
# Exits 0 when the output matches, 1 on a mismatch (a diff is printed), and
# non-zero on any build or run failure. The engine's stderr (logs,
# rejections) is kept out of the comparison and shown only on failure.

set -euo pipefail
cd "$(dirname "$0")/.."

INPUT=${INPUT:-samples/transactions.csv}
EXPECTED=${EXPECTED:-samples/transactions.expected.csv}
PROFILE=${PROFILE:-release}

case "$PROFILE" in
    dev | debug) BIN=target/debug/payment-engine ;;
    *) BIN=target/$PROFILE/payment-engine ;;
esac

for f in "$INPUT" "$EXPECTED"; do
    [ -r "$f" ] || { echo "e2e: missing file: $f" >&2; exit 2; }
done

echo "e2e: building ($PROFILE)..." >&2
cargo build --quiet --profile "$PROFILE"

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

ARGS_DESC=${*:-<defaults>}
echo "e2e: $INPUT with $ARGS_DESC" >&2

if ! "$BIN" "$INPUT" "$@" > "$TMP/actual.csv" 2> "$TMP/stderr.log"; then
    echo "e2e: FAIL: engine exited with an error" >&2
    cat "$TMP/stderr.log" >&2
    exit 1
fi

# Trim fields, strip trailing zeros from decimals, sort rows under the header.
normalize() {
    awk -F, -v OFS=, '{
        for (i = 1; i <= NF; i++) {
            gsub(/^[ \t]+|[ \t\r]+$/, "", $i)
            if ($i ~ /^-?[0-9]+\.[0-9]*$/) { sub(/0+$/, "", $i); sub(/\.$/, "", $i) }
            if ($i == "-0") $i = "0"
        }
        print
    }' "$1" | { IFS= read -r header; echo "$header"; sort -t, -k1,1n; }
}

normalize "$EXPECTED" > "$TMP/expected.norm"
normalize "$TMP/actual.csv" > "$TMP/actual.norm"

if diff -u --label expected --label actual "$TMP/expected.norm" "$TMP/actual.norm"; then
    echo "e2e: PASS ($(($(wc -l < "$EXPECTED") - 1)) accounts match)" >&2
else
    echo "e2e: FAIL: output differs from $EXPECTED (args: $ARGS_DESC)" >&2
    echo "--- engine stderr ---" >&2
    tail -n 20 "$TMP/stderr.log" >&2
    exit 1
fi
