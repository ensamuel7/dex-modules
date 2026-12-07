# llm

One client for Anthropic's Messages API and for every server that speaks OpenAI's chat
completions: OpenAI itself, Ollama, vLLM, Groq, LM Studio, OpenRouter, a gateway. It does
plain calls, streaming, tool use with a ready-made tool loop, structured output, and
retries. It is pure Dex over the `http` and `json` modules, with no C library to install.

```sh
dex get github.com/ensamuel7/dex-modules/llm
```

```dex
import "github.com/ensamuel7/dex-modules/llm"

let c: llm.Client = llm.anthropic(os.env("ANTHROPIC_API_KEY"))   // claude-opus-5-5
let r: llm.Response = c.send(llm.request().system("Be brief.").user("Why is the sky blue?"))
fmt.println(r.text)
```

Needs **dex 0.9.62 or later**, which `dex.mod` records. Every failed call throws
`llm.LlmError`, which carries a `message` and a `code`. The code is the provider's HTTP
status, or one of `TRANSPORT`, `PARSE`, `STREAM`, `INVALID` and `TURNS`. The message
includes the provider's error type and request id, so it can be logged as is. Branch on
the code, not the message.

## Clients

| | |
|---|---|
| `llm.anthropic(key)` | Anthropic, `claude-opus-5-5` by default |
| `llm.openai(key)` | OpenAI. Name a model with `withModel` |
| `llm.ollama()` | A local Ollama at `localhost:11434` |
| `llm.compatible(baseUrl, key)` | Any OpenAI-compatible server. `baseUrl` is where `/chat/completions` goes, e.g. `https://api.groq.com/openai/v1` |
| `llm.fromEnv()` | `ANTHROPIC_API_KEY` or `ANTHROPIC_AUTH_TOKEN`, else `OPENAI_API_KEY`, else Ollama. The `*_BASE_URL` variables and `LLM_MODEL` are honoured |

Each returns a new client:

- **`withModel`**
- **`withBaseUrl`**
- **`withTimeout(ms)`**: 10 minutes by default.
- **`withRetries(n)`**: 2 by default.
- **`withHeader(k, v)`**
- **`withBeta(name)`**: an `anthropic-beta` feature.
- **`withAuthToken(token)`**: a bearer token in place of an API key, such as the one
  `ant auth print-credentials --access-token` prints.
- **`noFallback()`**

## Requests

A `Request` is a conversation plus its settings. Every method returns a new one and
leaves the old one as it was, so a base request can be shared between calls.

```dex
let base: llm.Request = llm.request()
    .system("You are a support agent for Acme.")
    .tool("lookup_order", "Find an order by id", {
        type: "object",
        properties: { id: { type: "string" } },
        required: ["id"]
    })
    .effort("medium")
    .cache()

let r: llm.Response = c.send(base.user("Where is order 1042?"))
```

| | |
|---|---|
| `system(text)` | The system prompt |
| `user(text)`, `userBlocks(json)` | A user turn. With `userBlocks`, the content blocks are written in the provider's own shape: images, documents, a `cache_control` on one block |
| `assistant(response)` | The model's reply, appended whole |
| `toolResult(id, content)`, `toolError(id, message)` | The outcome of a tool call |
| `tool(name, description, schema)` | A tool. `schema` is the JSON Schema of its input |
| `strictTool(...)` | A tool whose input is guaranteed to match its schema. The schema needs `additionalProperties: false` |
| `toolChoice("auto" \| "none")` | |
| `maxTokens(n)` | Default: 16000 for `send`, 64000 for `stream`. Unset on OpenAI-compatible servers |
| `effort("low" … "max")` | How hard the model thinks. It becomes `reasoning_effort` on OpenAI |
| `showThinking()` | Return a summary of the model's reasoning |
| `structured(schema)` | Make the reply JSON that matches `schema`. Read it with `r.parsed()` |
| `cache()` | Cache everything up to here. A follow-up then pays the cache-read price for it |
| `stopAt(sequence)` | |
| `option(key, json)` | Any other body field, sent as is |

`c.body(req, streaming)` returns the exact JSON a request would send.

## Responses

`Response` fields:

- `text`
- `thinking`
- `calls` (each `ToolCall` has `id`, `name`, `input`, and `arg(key)`)
- `stopReason`
- `refusalCategory`
- `usage`: `input`, `output`, `cacheRead`, `cacheWrite`
- `id`
- `model`
- `raw`

The methods are `refused()`, `wantsTools()` and `parsed()`.

`stopReason` uses Anthropic's names for both providers. OpenAI's are translated: `stop`
becomes `end_turn`, `tool_calls` becomes `tool_use`, `length` becomes `max_tokens`, and
`content_filter` becomes `refusal`. Check `refused()` before using the text. A declined
request returns 200 with no answer, not an error.

## Tool use

`run` is the tool loop:
1. Send the request.
2. Run every tool call in the reply through `handler`.
3. Send all the results back in one message.
4. Repeat until the model stops asking.

A handler that throws is reported to the model as a failed call, so the model can correct
itself and retry. A model still asking after `maxTurns` (10 by default) throws `TURNS`.

```dex
let done: llm.Run = c.run(base.user("Where is order 1042?"), fn(call: llm.ToolCall): string {
    if (call.name == "lookup_order") {
        return json.encode(orders.find(call.arg("id").asString()))
    }
    throw llm.LlmError("unknown tool " + call.name, 0)
})
fmt.println(done.response.text)
let next: llm.Request = done.request.user("Thanks! Can I change the address?")
```

`done.request` is the whole conversation, the final reply included, ready for the next
turn. To drive the loop yourself, check `r.wantsTools()`, then call `req.assistant(r)`,
and add a `toolResult` per call.

## Streaming

```dex
let r: llm.Response = c.stream(req, fn(e: llm.StreamEvent): bool {
    if (e.kind == llm.TEXT) {
        fmt.print(e.text)
    }
    return true            // false stops the stream
})
```

Event kinds:

- **`TEXT`**
- **`THINKING`**: only with `showThinking()`.
- **`TOOL_INPUT`**: part of a tool call's input as it is written, with its `name` and `id`.
- **`TOOL_CALL`**: a finished call in `e.call`.

`stream` returns the same `Response` that `send` would, assembled from the pieces, so it
can be passed to `assistant()` like any other. A stream stopped early has `stopReason`
`"aborted"`.

Tool input arriving in pieces is joined and parsed when its block ends. Input that never
becomes valid JSON throws `STREAM` rather than becoming a truncated call. So does a stream
that ends before the provider says it is finished.

## Retries

The following are retried with exponential backoff:

- a dropped connection or a timeout
- 408, 409 and 429
- every 5xx, including Anthropic's 529 "overloaded"

The backoff starts at half a second, is capped at 8 seconds, and has a quarter of jitter
either way. A `retry-after` or `retry-after-ms` header from the server is honoured, up to
a minute, and so is `x-should-retry`. Other 4xx errors are not retried, since sending the
same request again would fail the same way.

A stream is retried only if it fails before anything was handed to the callback. Once
events have been delivered they cannot be taken back, so a failure after that throws.

## On Anthropic

Changes are kept to what the API requires:

- **Replies are replayed exactly as they came back.** `assistant(r)` keeps Anthropic's
  content blocks as received, so thinking blocks and their signatures carry over between
  turns. Current models require this.
- **Thinking is never turned off and no thinking budget is sent.** Both are rejected by
  current models. `effort` is the control.
- **No forced tool choice and no sampling parameters.** These are refused too. Name the
  tool in the prompt, or use `strictTool` or `structured`.
- **Fallbacks are on by default.** On `claude-opus-5-5`, `claude-opus-5`,
  `claude-fable-5-x` and `claude-sonnet-5-5`, a request the safety classifiers decline is
  rerun on a model that accepts it, within the same call (`fallbacks: "default"`).
  `noFallback()` turns this off.

A reply from one provider can be replayed to the other: its text and tool calls are
converted to the other's shape. Thinking does not carry across providers.

## Testing

```sh
./test.sh             # the suite, against testdata/mock.dx (no network, no keys)
./test.sh streaming   # one group
./test.sh live        # real models: Anthropic and OpenAI when their keys are set,
                      # Ollama when it is running (OLLAMA_MODEL, default qwen3:4b)
```

The mock server plays both providers and injects faults:
- overloads
- rate limits with `retry-after`
- `x-should-retry: false`
- errors before and in the middle of a stream
- a stream cut short
- tool input that is not JSON
- malformed replies
- missing credentials
- refusals

The suite is clean under `DEX_MEM_CHECK=1 DEX_MEM_LEAKS=error`, `leaks`, and the address,
undefined-behaviour and thread sanitizers.

## Not yet

- Batches
- Files
- Embeddings
- Managed Agents
- Message threads
- Running tool calls in parallel inside `run` (they run in order)
- OpenAI's Responses API (chat completions only)
