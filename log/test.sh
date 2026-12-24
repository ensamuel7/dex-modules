#!/usr/bin/env bash
# Builds log_test.dx and runs it from here: some groups run the binary again
# as a child, to read its stderr or what it leaves behind at exit.
#
#     ./test.sh            the suite
#     ./test.sh threads    one group of it
#     ./test.sh bench      the benchmark
set -u
cd "$(dirname "$0")" || exit 1
DEX=${DEX:-dex}

$DEX build log_test.dx >/dev/null || exit 1
LOG_ONLY=${1:-} ./build/log_test
