#!/usr/bin/env bash
# Runs vector_test.dx. Arguments are passed on as VECTOR_ONLY:
#
#     ./test.sh            the suite
#     ./test.sh recall     one group of it
#     ./test.sh bench      the benchmark at 100,000 vectors
set -u
cd "$(dirname "$0")" || exit 1
DEX=${DEX:-dex}
mkdir -p build
if [ "${1:-}" = bench ]; then
    VECTOR_ONLY=bench VECTOR_BENCH=1 exec $DEX run vector_test.dx
fi
VECTOR_ONLY=${1:-} exec $DEX run vector_test.dx
