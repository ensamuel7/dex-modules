#!/usr/bin/env bash
# Runs llm_test.dx against testdata/mock.dx, a stand-in for Anthropic and
# OpenAI started here on port 5690 and stopped afterwards.
#
#     ./test.sh            the suite
#     ./test.sh streaming  one group of it
#     ./test.sh live       llm_live_test.dx: real models, for each provider this
#                          machine can reach (API keys, a local Ollama)
set -u
cd "$(dirname "$0")" || exit 1
DEX=${DEX:-dex}

if [ "${1:-}" = live ]; then
    exec $DEX run llm_live_test.dx
fi

PORT=${MOCK_PORT:-5690}
(cd testdata && $DEX build mock.dx >/dev/null) || exit 1
MOCK_PORT=$PORT testdata/build/mock > testdata/build/mock.log 2>&1 &
mock=$!
trap 'kill $mock 2>/dev/null' EXIT
for _ in $(seq 1 50); do
    curl -s "http://127.0.0.1:$PORT/health" >/dev/null 2>&1 && break
    sleep 0.1
done

LLM_MOCK="http://127.0.0.1:$PORT" LLM_ONLY=${1:-} $DEX run llm_test.dx
