#!/usr/bin/env bash
# Runs mcp_test.dx against testdata/server.dx: started here over Streamable
# HTTP on port 5691 (with a token) and as a handshake-era server on 5692, and
# stopped afterwards. The stdio group starts its own.
#
#     ./test.sh        the suite
#     ./test.sh http   one group of it
set -u
cd "$(dirname "$0")" || exit 1
DEX=${DEX:-dex}
PORT=${MCP_PORT:-5691}
LEGACY_PORT=${MCP_LEGACY_PORT:-5692}

(cd testdata && $DEX build server.dx >/dev/null) || exit 1
MCP_TOKEN=secret-token testdata/build/server "$PORT" > testdata/build/server.log 2>&1 &
modern=$!
testdata/build/server --legacy "$LEGACY_PORT" > testdata/build/legacy.log 2>&1 &
legacy=$!
trap 'kill $modern $legacy 2>/dev/null' EXIT
for port in "$PORT" "$LEGACY_PORT"; do
    for _ in $(seq 1 50); do
        curl -s -o /dev/null "http://127.0.0.1:$port/mcp" 2>/dev/null && break
        sleep 0.1
    done
done

MCP_URL="http://127.0.0.1:$PORT/mcp" MCP_LEGACY_URL="http://127.0.0.1:$LEGACY_PORT/mcp" MCP_ONLY=${1:-} $DEX run mcp_test.dx
