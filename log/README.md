# log

Structured logging for Dex. Each record has a level, a message and typed fields. It is
written as logfmt text or as JSON lines, to stderr, stdout or a file, either directly or
through a buffer that a background thread flushes. Levels follow Go's `log/slog`. Each
record goes out in one locked write, so lines from different threads never interleave.

```sh
dex get github.com/ensamuel7/dex-modules/log
```

```dex
import "github.com/ensamuel7/dex-modules/log"

let l: log.Logger = log.new().json().with(log.str("service", "api"))
l.info("request done", log.str("path", "/users").int("status", 200).ms("took", 12))
// {"time":"2026-12-24T10:00:00.123Z","level":"INFO","msg":"request done","service":"api","path":"/users","status":200,"took":12}
```

Needs **dex 0.9.62 or later**, which `dex.mod` records.

The writing is done by a small C header, `log_shim.h`, because Dex's standard library has
no stderr and no shared buffer. There is no C library to install.

## Loggers

`log.new()` makes a logger that writes text, at INFO and up, to stderr, unbuffered.
`log.fromEnv()` does the same, then applies `LOG_LEVEL` (`debug`, `info`, `warn`, `error`
or a number) and `LOG_FORMAT` (`text` or `json`). It throws `log.LogError` if either value
is not one of those.

A `Logger` is a value: each of these returns a new one. Copies share their destination,
so a logger can be handed to every thread.

| | |
|---|---|
| `json()`, `text()` | The format |
| `level(min)` | Drop records below `min`. Levels are `log.DEBUG` (-4), `INFO` (0), `WARN` (4) and `ERROR` (8), with room between them, as in slog |
| `toStderr()`, `toStdout()` | Where records go |
| `toFile(path)` | Append to a file, creating it with mode 0644 if needed. Throws `LogError` if it cannot be opened |
| `buffered(bytes, flushMs)` | Write through a buffer, written out when full, every `flushMs` (0 means only when full), on `flush()`, and at a normal exit, including `os.exit`. A crash loses what is still buffered |
| `with(fields)` | Fields added to every record. They are rendered once, here |
| `named(name)` | A `logger` field. Names nest: `named("db").named("pool")` is `db.pool` |
| `withoutTime()` | Leave out `time`, for when the destination adds its own (systemd, a container runtime), and in tests |
| `sample(first, thereafter, perMs)` | In each window of `perMs`, keep the first `first` records of each level and message, then one in every `thereafter` (none if 0). `dropped()` counts the rest |

And to log:

| | |
|---|---|
| `debug(msg, fields)`, `info(...)`, `warn(...)`, `error(...)` | A record. `fields` is optional |
| `log(level, msg, fields)` | At any level, such as `log.INFO + 2`, which is written `INFO+2` |
| `enabled(level)` | Whether a record at `level` would be written. Use it to skip building expensive fields |
| `render(level, msg, fields)` | The line a record would be written as, without writing it |
| `flush()` | Write out what is buffered, and sync a file to disk. Throws `LogError` if a write failed |
| `writeError()` | Why the last write failed, or `""`. Logging itself never throws, so a full disk shows up here |

## Fields

Start with `log.str(key, value)`, `log.num(key, int)`, `log.err(e)` or `log.fields()`,
then chain:

| | JSON | text |
|---|---|---|
| `.str(k, s)` | `"k":"s"` | `k=s`, quoted if needed |
| `.int(k, n)`, `.long(k, n)` | `"k":200` | `k=200` |
| `.double(k, d)` | the shortest decimal that reads back: `0.1`, not `0.10000000000000001`. NaN and the infinities as `"NaN"`, `"+Inf"`, `"-Inf"` | `k=0.1`, `k=NaN` |
| `.bool(k, b)` | `"k":true` | `k=true` |
| `.json(k, v)` | nested as is | compact JSON, quoted |
| `.err(e)` | `"error":"<message>"` | `error="<message>"` |
| `.ms(k, millis)` | `"k":12` | `k=12ms` |
| `.and(other)` | both sets of fields, in order | |

Text is logfmt: `time=… level=INFO logger=db msg="request done" path=/users`.

- A value is quoted when it is empty or contains a space, `"`, `=`, `\` or a control
  character.
- Inside quotes, `\"`, `\\`, `\n`, `\r` and `\t` are escaped, and any other control
  character becomes `\xHH`.
- Such characters in a key become `_`.

A JSON record is always one valid JSON object per line.

Duplicate keys are written as given, as slog does.

## Performance

These were measured on an M-series Mac. Each record is JSON with four fields, written to
a file:

| | ns/record |
|---|---|
| unbuffered (one `write(2)` per record) | ~3,500 |
| `buffered(262144, 200)` | ~1,400 |
| below the level | ~1,100 |

Arguments are evaluated before the level is checked, so most of the cost of a dropped
record is building its fields: about 180 ns each. For records that are usually off, check
`enabled(level)` first. Run `./test.sh bench` to measure on your own machine.

## Testing

```sh
./test.sh            # the suite
./test.sh threads    # one group: render, escaping, levels, files, buffered, sampling, env, threads
./test.sh bench      # the benchmark
```

Some groups run the test binary again as a child process. They do this to check `fromEnv`,
stdout and stderr, and what a buffered logger leaves behind when the program exits.

The threads group runs eight threads writing 2,000 records each, both unbuffered and
buffered, and checks that every line is whole and that none are lost.

The suite also passes under all of these:
- `DEX_MEM_CHECK=1 DEX_MEM_LEAKS=error`
- `leaks --atExit`
- `DEX_SANITIZE=address,undefined`
- `DEX_SANITIZE=thread`

## Not yet

- **Rotation.** Point `logrotate` at the file with `copytruncate`. Writes use `O_APPEND`,
  so a truncated file is written from its new end.
- **A context-carried logger.** Pass a `Logger` along, or put request fields in with
  `with`.
- **Lazy fields.** A field is built even when its record is dropped.
- **Source locations** (file and line).
- **Other outputs**, such as syslog, journald or a network collector. Write JSON to stdout
  and let the platform ship it.
