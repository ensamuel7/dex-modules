#!/usr/bin/env bash
# Runs metrics_test.dx. The http group scrapes and pushes to testdata/server.dx,
# started here on port 5694 and stopped afterwards.
#
#     ./test.sh          the suite
#     ./test.sh http     one group of it
#     ./test.sh bench    metrics_bench.dx
set -u
cd "$(dirname "$0")" || exit 1
DEX=${DEX:-dex}

if [ "${1:-}" = bench ]; then
    exec $DEX run metrics_bench.dx
fi

PORT=${METRICS_PORT:-5694}
(cd testdata && $DEX build server.dx >/dev/null) || exit 1
testdata/build/server "$PORT" > testdata/build/server.log 2>&1 &
server=$!
trap 'kill $server 2>/dev/null' EXIT
for _ in $(seq 1 50); do
    curl -s -o /dev/null "http://127.0.0.1:$PORT/metrics" 2>/dev/null && break
    sleep 0.1
done

METRICS_URL="http://127.0.0.1:$PORT" METRICS_ONLY=${1:-} $DEX run metrics_test.dx
