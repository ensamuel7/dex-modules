# vector

Similarity search over embeddings, inside your process. You add vectors under ids, and
a search returns the nearest ones. The index is an HNSW graph, the structure behind
most vector databases. At 100,000 vectors a search takes about a tenth of a
millisecond, so semantic search and retrieval for a model don't need a separate vector
database. If your vectors already live in Postgres, the pgvector helpers write and read
them.

```sh
dex get github.com/ensamuel7/dex-modules/vector
```

```dex
import "github.com/ensamuel7/dex-modules/vector"

let idx: vector.Index = vector.index(768, vector.COSINE)
idx.add("doc-1", embedding, "The text the embedding came from")
foreach (idx.search(queryEmbedding, 5) as hit) {
    fmt.println("${hit.id} ${hit.score}: ${hit.payload}")
}
idx.save("docs.vec")
```

Needs **dex 0.9.33 or later**, which `dex.mod` records. The index is in C, in
`vector_shim.h`, so there is no library to install. It stores vectors as float32 and
uses NEON on ARM, and AVX2 on x86-64 when the CPU has it.

Each failure throws `vector.VectorError`, which has a `message` and a `code`. The code
is one of:

| Code | Meaning |
|---|---|
| `DIMENSION` | a vector of the wrong length |
| `ARGUMENT` | a setting out of range, or a NaN or infinity in a vector |
| `IO` | a file that can't be read or written |
| `FORMAT` | a file that isn't an index, or is corrupt |
| `MEMORY` | out of memory |

## Indexes

| | |
|---|---|
| `vector.index(dim, metric)` | An empty index for vectors of `dim` numbers |
| `vector.indexWith(dim, metric, options)` | The same, with build settings |
| `vector.load(path)` | An index written by `save` |

The metric decides what "near" means:

| Metric | `distance` | `score` | Use for |
|---|---|---|---|
| `COSINE` | 1 − cosine similarity | cosine similarity | Text embeddings. Vectors are normalized when stored |
| `DOT` | negative inner product | inner product | Vectors already normalized, or models trained for inner product |
| `L2` | euclidean distance | negative distance | Image features, coordinates |

`distance` is the same number pgvector's `<=>`, `<#>` and `<->` give, and lower is
nearer. `score` is higher-is-better.

`vector.options()` starts the build settings. Change them with these methods:

- **`.withM(m)`**: links per node, 16 by default. A higher value finds the true
  neighbours more often and uses more memory, about `m × 8` bytes per vector beyond the
  vector itself.
- **`.withEfConstruction(n)`**: how widely an add looks for neighbours, 200 by default.
  A higher value builds a better graph more slowly.
- **`.withEf(n)`**: how widely a search looks, 64 by default. You can change it later
  with `setEf`.
- **`.withSeed(s)`**: the same adds with the same seed build the same graph.

## Adding and searching

| | |
|---|---|
| `add(id, vector, payload = "")` | Add a vector, replacing any already under `id`. `payload` comes back with each hit: the source text, a JSON document, a row id |
| `remove(id)` | `false` if it wasn't there |
| `has(id)`, `get(id)`, `payloadOf(id)`, `len()`, `dim()`, `metric()` | |
| `search(query, k)` | The `k` nearest, nearest first, as `Hit`s: `id`, `payload`, `distance`, `score` |
| `searchWith(query, k, ef)` | The same, looking `ef` candidates wide |
| `exact(query, k)` | The `k` nearest by comparing with every vector. Always right, and linear in the index's size |
| `searchWhere(query, k, keep)` | The `k` nearest that `keep: fn(Hit): bool` accepts, such as one tenant's. The search widens until it has `k` or has seen everything |
| `setEf(ef)`, `ef()` | The search width used when none is given |

Searches run in parallel on as many threads as call them. An add, remove or compaction
waits for the searches running at that moment, and searches wait for it.

**Removing** marks a vector as gone. Its node stays in the graph as a waypoint, so
searches keep finding paths through it. `removed()` counts these nodes, and `compact()`
rebuilds the graph without them. Run `compact()` when `removed()` grows to a good share
of `len()`. Adding an id again counts as a removal plus an add.

## Saving

`save(path)` writes the whole index, graph included, so `load` doesn't rebuild it. It
writes to a temporary file and renames it into place, so a crash never leaves half a
file. The format uses the machine's byte order, which is little-endian on every
current platform. `load` checks every link, so a truncated or corrupt file is a
`FORMAT` error, never a crash.

## Arithmetic

`vector.dot(a, b)`, `vector.cosine(a, b)`, `vector.l2(a, b)` and `vector.normalize(v)`
work in double precision on `double[]`.

## pgvector

If the vectors live in Postgres:

```dex
let sql: string = "SELECT id FROM docs ORDER BY embedding " + vector.operator(vector.COSINE) + " $1::vector LIMIT 10"
// bind vector.literal(queryEmbedding) as $1; read an embedding column back with vector.parse(text)
```

| | |
|---|---|
| `vector.literal(v)` | `"[0.1,0.2,0.3]"`, each number the shortest text that reads back exactly |
| `vector.parse(text)` | The reverse |
| `vector.operator(metric)` | `<=>`, `<#>` or `<->` |
| `vector.opsClass(metric)` | `vector_cosine_ops`, `vector_ip_ops` or `vector_l2_ops`, for `CREATE INDEX ... USING hnsw (embedding vector_cosine_ops)` |

## Performance

These figures are from an Apple M1 Pro, on 100,000 cosine vectors of 128 dimensions,
with default settings. The data is embedding-like: 16 hidden factors projected to 128
dimensions, plus noise. Run `./test.sh bench`
to measure your own machine.

| | |
|---|---|
| build | about 320 µs per add, on one thread |
| search, k = 10, ef = 64 | about 130 µs |
| recall@10 | 0.91 at ef 16, 0.997 at ef 64, 1.0 at ef 200 |
| exact search | about 22 ns per vector compared |
| save / load | about 140 ms / 80 ms |

Memory is about `dim × 4 + m × 8` bytes per vector, plus the id and payload.

## Testing

```sh
./test.sh                                    # basics, metrics, recall, removal, files, filter, pgvector, threads
./test.sh recall                             # one group
./test.sh bench                              # the benchmark
```

The recall group checks every metric against exact search (recall@10 ≥ 0.95). The
threads group runs searches on four threads while adds and removes go on. The suite
passes under `DEX_MEM_CHECK=1 DEX_MEM_LEAKS=error`, `DEX_SANITIZE=address,undefined`,
`DEX_SANITIZE=thread` and `leaks --atExit`. The distance kernels were checked against
a double-precision reference for every length from 1 to 299: NEON on ARM, and the
portable kernel on x86-64 with clang and gcc. The AVX2 kernel compiles with both, but
has not been run, because no x86-64 machine with AVX2 was available. Run
`./test.sh` on one before relying on it.

## Not yet

- **Parallel building.** Adds take turns, so a large index builds on one thread.
- **Quantization** (int8, binary) to cut memory below 4 bytes per dimension.
- **Filters inside the graph search.** `searchWhere` filters the results, so a very
  selective filter costs extra searches.
- **Memory-mapped indexes** larger than RAM.
- **An embeddings client.** Get vectors from a model's embeddings API, for example
  OpenAI's `/v1/embeddings` or Ollama's `/api/embed`, with the `http` module.
