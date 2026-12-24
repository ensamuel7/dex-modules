# metrics

Prometheus metrics for Dex services: counters, gauges and histograms, with or without
labels, served in the text format Prometheus scrapes, or pushed to a Pushgateway. An update
is a lock-free atomic operation on a cell kept in C, a few nanoseconds, so metrics can be
updated from any thread. A small C header holds the cells; there is no C library to install.

```sh
dex get github.com/ensamuel7/dex-modules/metrics
```

```dex
import "fmt"
import "http"
import "time"
import "github.com/ensamuel7/dex-modules/metrics"

let reg: metrics.Registry = metrics.registry()

fn main(): void {
    try {
        reg.withProcessMetrics()
        let requests: metrics.CounterVec = reg.counterVec("http_requests_total", "Requests served.", ["path", "code"])
        let latency: metrics.Histogram = reg.histogram("http_request_seconds", "Request latency.", metrics.defaultBuckets())
        let hello: metrics.Counter = requests.with(["/hello", "200"])   // resolved once, used on every request

        http.route("GET", "/hello", fn(): http.HttpResponse {
            let start: long = time.nowNs()
            hello.inc()
            latency.since(start)
            return http.response(200, "hi", "text/plain")
        })
        reg.route("/metrics")
        http.listen(8080)
    } catch (e: metrics.MetricsError) {
        fmt.println(e.message)
    }
}
```

Needs **dex 0.9.58 or later**, which `dex.mod` records. Registering a metric, `with()`,
a counter's `add` and `push` throw `metrics.MetricsError`, which carries a `message` and a
`code`:

- `INVALID_NAME`
- `DUPLICATE`
- `LABEL_COUNT`
- `INVALID_BUCKETS`
- `NEGATIVE`
- `FULL`
- `PUSH`, or the Pushgateway's HTTP status

Every other update cannot fail.

## Registering

`metrics.registry()` makes a registry. Copies of it share everything, so keep one, usually in
a module-level variable, and pass it around freely.

| | |
|---|---|
| `reg.counter(name, help)` | A `Counter` with no labels |
| `reg.counterVec(name, help, labelNames)` | A `CounterVec`: one counter per set of label values |
| `reg.gauge(name, help)`, `reg.gaugeVec(...)` | The same for gauges |
| `reg.histogram(name, help, buckets)`, `reg.histogramVec(name, help, labelNames, buckets)` | Histograms. `buckets` are the upper bounds, finite and increasing; `+Inf` is added |
| `reg.gaugeFunc(name, help, f)`, `reg.counterFunc(name, help, f)` | A value read when scraped: `f` is called on each render. Use it for something another part of the program already keeps, such as a pool's size |
| `reg.withProcessMetrics()` | `process_cpu_seconds_total`, `process_resident_memory_bytes` and `process_start_time_seconds`. The start time is when this is called, so call it early |

Names are checked as Prometheus checks them:

- a metric name is `[a-zA-Z_:][a-zA-Z0-9_:]*`;
- a label name is `[a-zA-Z_][a-zA-Z0-9_]*`, may not start with `__`, and may not appear twice;
- `le` is reserved on histograms;
- a name registered twice is refused, including one that collides with a histogram's
  `_bucket`, `_sum` or `_count`.

Bucket helpers:

- `metrics.defaultBuckets()`: client_golang's, 5 ms to 10 s;
- `metrics.linearBuckets(start, width, count)`;
- `metrics.exponentialBuckets(start, factor, count)`.

## Updating

A `Vec`'s `with(values)` returns the child for one set of label values, in the order the
label names were given. It creates the child the first time those values are used. `with`
takes a lock and looks the values up, about 250 ns. The child's own methods are single
atomic operations, so resolve the children a hot path uses once and keep them.

| Type | Methods |
|---|---|
| `Counter` | `inc()`, `add(v)` (throws `NEGATIVE` for `v < 0`), `value()` |
| `Gauge` | `set(v)`, `inc()`, `dec()`, `add(v)`, `sub(v)`, `setToNow()` (Unix seconds), `value()` |
| `Histogram` | `observe(v)`, `since(startNs)` (the seconds since a `time.nowNs()` value), `count()`, `sum()` |

`metrics.inf()` and `metrics.nan()` give the values Dex has no literal for.

## Exposing

| | |
|---|---|
| `reg.render()` | Every metric in the text format, version 0.0.4 |
| `reg.route(path)` | Registers `GET path` with the `http` module, answering with `render()` and `text/plain; version=0.0.4; charset=utf-8` |
| `reg.serve(port)` | `route("/metrics")` on every interface, then listens. Blocks: `spawn` a function that calls it to serve beside other work |
| `reg.serveOn(host, port)` | The same on one interface |
| `reg.push(gatewayUrl, job)` | Replaces this job's metrics on a Pushgateway (`PUT /metrics/job/<job>`), for batch jobs that end before a scrape. A job name that is not safe in a path is sent in the gateway's base64 form |

The output follows these rules:

- families are sorted by name;
- a family's series appear in the order they were first used;
- label values are escaped (`\\`, `\"`, `\n`), and so is help text (`\\`, `\n`);
- values are the shortest decimal that reads back exactly, with `+Inf`, `-Inf` and `NaN`;
- a histogram's `_count` and its `+Inf` bucket are computed from the same bucket counts,
  so they always agree, even while observations arrive during a scrape.

A render copies the registry's bookkeeping under its lock, then reads the cells and calls
the funcs without it. A func may therefore update metrics itself.

## Testing

```sh
./test.sh          # the suite: render, validation, buckets, funcs, concurrency, http
./test.sh http     # one group
./test.sh bench    # nanoseconds per update
```

What the suite covers:

- **render** compares the whole exposition text against a fixed expected string, escapes
  included, and the formatting of awkward values.
- **concurrency** runs 8 threads that each add 50,000 to one counter and to one histogram,
  and resolve labelled children, while other threads render. No update is lost.
- **http** scrapes `testdata/server.dx`, which `test.sh` starts on 127.0.0.1:5694, and
  pushes to handlers in it that stand in for a Pushgateway.

The suite passes under `DEX_MEM_CHECK=1 DEX_MEM_LEAKS=error`, `DEX_SANITIZE=address,undefined`
and `DEX_SANITIZE=thread`, and with `leaks --atExit`. `promtool check metrics` accepts the
output.

On an Apple M-series machine, `./test.sh bench` gives (ranges are over runs on a busy machine):

| Operation | Time |
|---|---|
| `inc` on a child, one thread | 6 to 10 ns |
| `inc` from 8 threads on the same child | 40 to 110 ns per update: they contend for one cache line, so spread hot counters across children where you can |
| `observe` with 11 buckets | about 7 ns |
| `with([2 labels]).inc()` | 250 to 320 ns |

## Not yet

- **Summaries** (quantiles computed client-side). Use a histogram and `histogram_quantile`.
- **Native histograms** and the OpenMetrics or protobuf formats.
- **Exemplars.**
- **Removing a child** (`DeleteLabelValues`). A child, once used, is exported until the
  process ends, so keep label values bounded: never a user id or a raw URL.
- **Unregistering a metric.**
- **Grouping labels on push** beyond the job, and `POST` (merge) instead of `PUT` (replace).
- **Go-runtime-style metrics** beyond the three process metrics: open file descriptors,
  virtual memory, threads.
