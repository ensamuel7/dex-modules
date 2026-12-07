# mcp

[Model Context Protocol](https://modelcontextprotocol.io) servers and clients in Dex. A
server exposes a Dex service's functions, documents and prompt templates to agents such
as Claude Code, Claude Desktop, Cursor or the Agent SDK. A client lets a Dex program use
any MCP server's tools, for example to hand them to a model through the `llm` package.
It works over stdio and Streamable HTTP. A small C header starts stdio servers as child
processes; there is no C library to install.

```sh
dex get github.com/ensamuel7/dex-modules/mcp
```

```dex
import "json"
import "github.com/ensamuel7/dex-modules/mcp"

fn main(): void {
    let schema: json.Value = json.decode("{\"type\":\"object\",\"properties\":{\"city\":{\"type\":\"string\"}},\"required\":[\"city\"]}")
    mcp.server("weather", "1.0.0")
        .tool("get_weather", "Current weather for a city", schema, fn(c: mcp.Call): mcp.ToolResult {
            return mcp.text("Sunny in " + c.arg("city").asString())
        })
        .serveStdio()
}
```

Needs **dex 0.9.62 or later**, which `dex.mod` records.

## Protocol versions

The package speaks **MCP 2026-07-28**, the stateless revision. It has no `initialize`
handshake and no sessions: every request carries its protocol version and client
capabilities in `params._meta`, and a client learns about a server with `server/discover`.

Most servers and clients deployed today are older, so both sides handle that:

- **Server:** it also answers `initialize`, `ping` and requests without `_meta`, for the
  handshake-era revisions 2025-11-25, 2025-06-18, 2025-03-26 and 2024-11-05.
- **Client:** it sends `server/discover` first. If the server does not understand it, the
  client falls back to `initialize` and keeps the `Mcp-Session-Id` the server gives it.
  Over stdio, "does not understand" means no reply within 10 s; over HTTP, a 4xx that is
  not a 2026-07-28 error. `client.isLegacy()` and `client.protocolVersion()` report the
  outcome.

## Servers

`mcp.server(name, version)` starts a builder. Each method returns a new server.

| | |
|---|---|
| `.tool(name, description, schema, handler)` | A tool. `schema` is the JSON Schema of its arguments; `handler` is `fn(mcp.Call): mcp.ToolResult` |
| `.toolTitle(t)`, `.toolOutput(schema)`, `.toolAnnotations(json)` | Apply to the tool added last: a display title, the schema of its structured result, and hints such as `readOnlyHint` |
| `.resource(uri, name, mimeType, reader)` | A text resource. `reader` is `fn(string): string` and gets the URI |
| `.prompt(name, description, arguments, render)` | A prompt. `arguments` is `[{name, description, required}]`; `render` gets the arguments object and returns the user message |
| `.withInstructions(text)` | Guidance for the model, returned by discover and initialize |
| `.pageSize(n)` | Items per page of a list, 100 by default. Cursors are opaque |
| `.caching(ttlMs, scope)` | How long clients may cache lists and reads (60 s by default), and whether the cache is `"public"` or `"private"` |
| `.requireToken(t)` | Over HTTP, require `Authorization: Bearer <t>`. Anything else gets 401 |
| `.allowOrigin(o)` | Over HTTP, accept this browser `Origin` (`"*"` for any). Localhost origins are always accepted; others get 403, against DNS rebinding |
| `.at(path)` | The HTTP endpoint, `/mcp` by default |

A handler reads its arguments with `c.arg("city")`. It can also read `c.args` (all
arguments), `c.meta` (the request's `_meta`), `c.name` and `c.version`. It returns one of
these:

| | |
|---|---|
| `mcp.text(s)` | A text block |
| `mcp.structured(json)` | `structuredContent`, plus the same JSON as text for clients that read only text |
| `mcp.failure(message)` | A failed call (`isError: true`). The model sees the message and can try again |
| `mcp.image(base64, mimeType)`, `mcp.link(uri, name, mimeType)`, `mcp.block(json)` | Other content |

Combine results with `.and`: `mcp.text("Done").and(mcp.link(...))`.

Before calling a handler, the server checks the arguments against the schema:

- required properties are present;
- each property has its declared type (an `integer` must be whole);
- there are no extra properties when `additionalProperties` is `false`.

A failed check, or a handler that throws, becomes a failed tool result, not a protocol
error. That lets the model see what went wrong and correct itself. An unknown tool is a
protocol error (-32602).

### Transports

- **`s.serveStdio()`** reads newline-delimited JSON-RPC from stdin and answers on stdout
  until stdin closes. Nothing else may write to stdout, so log with `mcp.log(message)`,
  which writes to stderr. Requests are answered one at a time, in order.
- **`s.serveHttp(port)`** serves Streamable HTTP on `127.0.0.1:port`. Use
  **`s.serveHttpOn(host, port)`** to bind elsewhere, and set a token before exposing it
  beyond the machine. Behaviour:
  - Each POST is answered with `application/json`.
  - A notification gets 202.
  - GET and DELETE get 405: a stateless server has no stream to open and no session to end.
  - For 2026-07-28 requests, the HTTP headers that mirror the body must agree with it, or
    the request gets 400 with -32020:
    - `MCP-Protocol-Version`
    - `Mcp-Method`
    - `Mcp-Name` (for `tools/call`, `resources/read` and `prompts/get`)
    - `Mcp-Param-*` (for tool arguments marked `"x-mcp-header": "Name"` in the schema)

    Values that are not plain ASCII come base64-encoded as `=?base64?…?=`.
  - An unknown method gets 404. An unsupported version gets 400 with -32022 and the list
    of supported versions.
- **`s.serveRequest(req)`** handles one request inside your own `http.route`, so an
  application can serve MCP next to its other endpoints.
- **`s.handle(line)`** dispatches one message without any transport, and returns `""`
  for a notification. Tests use it.

To try a server, use the MCP Inspector:

```sh
npx @modelcontextprotocol/inspector --cli ./build/server --method tools/list
npx @modelcontextprotocol/inspector --cli http://127.0.0.1:8080/mcp --transport http \
    --method tools/call --tool-name get_weather --tool-arg city=Accra
```

## Clients

```dex
let c: mcp.Client = mcp.connectStdio(["npx", "-y", "@modelcontextprotocol/server-everything"])
foreach (c.listTools() as t) {
    fmt.println(t.name + ": " + t.description)
}
let r: mcp.CallResult = c.callTool("echo", json.decode("{\"message\":\"hi\"}"))
fmt.println(r.text)
c.close()
```

- **`mcp.connectStdio(argv, errPath = "")`** starts the server as a child process. It
  inherits this program's stderr, unless `errPath` is `"-"` (discard) or a file to append
  to. `close()` closes the server's stdin, waits, then sends SIGTERM and finally SIGKILL.
  It returns the server's exit code.
- **`mcp.connectHttp(url, headers = "")`** connects to a Streamable HTTP endpoint.
  `headers` go on every request, e.g. `http.header("", "authorization", "Bearer …")`.
  Replies may be JSON or SSE.

| | |
|---|---|
| `listTools()` | Every tool, following `nextCursor`. Over HTTP, tools with invalid `x-mcp-header` annotations are left out, as the spec requires |
| `callTool(name, args)` | A `CallResult`: `content`, `structured`, `text` (the text blocks joined) and `isError` |
| `listResources()`, `readResource(uri)`, `readText(uri)` | Resources. `readText` joins the text parts |
| `listPrompts()`, `getPrompt(name, args)` | Prompts. `getPrompt` returns the messages |
| `withTimeout(ms)` | A client that waits this long for each reply, 30 s by default |
| `serverName`, `serverVersion`, `instructions`, `hasTools()`, `hasResources()`, `hasPrompts()` | What the server said about itself |

Each method throws `mcp.McpError` with a `message` and a `code`. The code is one of:

- the server's JSON-RPC error code;
- an HTTP status;
- `TRANSPORT`: the server could not be reached or went away;
- `TIMEOUT`: no reply in time. Over stdio, the request is also cancelled with
  `notifications/cancelled`;
- `PROTOCOL`: the reply was not MCP;
- `INPUT_REQUIRED`: the server asked the user for input, which this client does not
  provide.

### Using MCP tools from a model

The two packages do not import each other. `dex-samples/packages/mcp/llm_with_mcp.dx`
shows the bridge, which is about 20 lines: each `ToolInfo` becomes `llm`'s
`.tool(t.name, t.description, t.inputSchema)`, and the tool loop's handler calls
`c.callTool(call.name, call.input)`.

## Testing

```sh
./test.sh          # the whole suite
./test.sh stdio    # one group: dispatch, validation, http, headers, stdio, legacy
```

`test.sh` builds `testdata/server.dx` and starts it twice:

- on port 5691 over Streamable HTTP, with a token;
- on port 5692 as a handshake-era server, which answers only `initialize`, issues a
  session, and replies over SSE.

The stdio group starts its own copy over pipes. Each group then runs the client against
these servers. The suite also passes under `DEX_MEM_CHECK=1 DEX_MEM_LEAKS=error`,
`DEX_SANITIZE=address,undefined` and `DEX_SANITIZE=thread`, and with `leaks --atExit`. The
MCP Inspector CLI, versions 1 and 2, lists, calls, reads and gets prompts from the test
server over both transports.

## Not yet

- **Server-to-client requests:** sampling, elicitation and roots, and the
  `input_required` results of 2026-07-28. The client reports `INPUT_REQUIRED` and stops.
- **Progress and logging notifications** from a server. Clients skip them.
- **Subscriptions:** `resources/subscribe` and list-changed notifications.
- **Resource templates:** the server answers `resources/templates/list` with an empty list.
- **Binary resources:** readers return text only.
- **OAuth:** a bearer token is checked, but this package does not run an authorization
  server or the OAuth flow.
- **Concurrent stdio requests:** each request on a stdio server is answered before the
  next is read.
