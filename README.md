<p align="center"><img src="docs/banner.svg" alt="talash" width="100%"></p>

# Talash

A storage and query engine for AI-agent traces, written in Rust as an
embeddable library. The name is the Urdu and Hindi word for a search.

An agent trace is the record of what an agent did: every model call and tool
call, the messages in and out, timings, token counts, cost and outcome.
Talash stores those records and answers the questions people ask of them
(the newest failed runs for a customer, token totals by model, everything in
one conversation, which conversations mention a term) in microseconds on hot
data.

> **Status: experimental.** This was built in one extended session by AI
> models directed by one person, and has not been reviewed line by line by a
> human or run in production. [`docs/BUILD_LOG.md`](docs/BUILD_LOG.md)
> records who wrote what and what review found.
> [`GOALS.md`](GOALS.md) lists what is finished and what is not.

## Why it is fast

- **Messages are stored once.** An agent re-sends its whole conversation with
  every model call. Bodies are kept once by content hash, and a run's message
  list is a path in a prefix tree, so a call that extends the previous one
  costs one node.
- **Starts and ends are merged as they arrive.** A run is written to
  immutable storage once, after it finishes, so queries never join events.
- **Every filterable value is indexed.** Each (project, field, value) has a
  ready-made set of rows, stored as an array or a bitset and read straight
  from the mapped file with no decoding.
- **Queries stop early.** Segments, rows and the result heap all carry bounds
  that let a "newest 50" query quit as soon as nothing older can qualify.
- **Housekeeping is off the write path.** Sealing, compaction and index
  building are self-contained jobs a host can run on any thread.

[`DESIGN.md`](DESIGN.md) has the full layout, the query paths, the
optimization history and the known limits.

## Results

Measured on a quiet machine, files on an internal NVMe drive read through
memory maps, hot cache, one query thread. Every query from both engines is
checked against a brute-force oracle before it is timed.

**Against a plain event log** (12,000 conversations, 475,896 runs, 954,203 events):

| Query | Event log p50 | Talash p50 | Talash p99 |
|---|---|---|---|
| Newest 50, rare filter | 3,798 µs | 3.1 µs | 9.2 µs |
| Newest 50, one customer | 366 µs | 0.9 µs | 1.0 µs |
| Newest 50, common filter | 8.7 µs | 0.8 µs | 0.9 µs |
| Newest 50 in a time window | 7.8 µs | 1.1 µs | 1.3 µs |
| Newest 50, slow runs | 144 µs | 2.7 µs | 4.2 µs |
| Aggregate over all time | 1,445 µs | 0.1 µs | 54.6 µs |
| Trace tree load | 0.8 µs | 0.2 µs | 0.3 µs |
| Trace load with payloads | 37.1 µs | 3.7 µs | 26.1 µs |
| Text search, rare term | 4.5 µs | 0.8 µs | 4.2 µs |
| Text search, common term | 2,204 µs | 176 µs | 229 µs |

Storage is 380 MB against 4,836 MB. Ingest is about 129,000 events per second
against 25,000.

**At four times the size** (48,000 conversations, 1,907,212 runs, 3,824,244
events, 1.6 GB on disk in 38 segments; Talash only, since the baseline would
need tens of gigabytes of memory):

| Query | p50 | p99 |
|---|---|---|
| Newest 50, rare filter | 3.3 µs | 19.0 µs |
| Newest 50, one customer | 0.9 µs | 1.0 µs |
| Newest 50, common filter | 1.3 µs | 1.7 µs |
| Newest 50 in a time window | 1.3 µs | 2.7 µs |
| Aggregate over all time | 0.2 µs | 424 µs |
| Trace tree load | 0.2 µs | 0.4 µs |
| Trace load with payloads | 4.2 µs | 31.9 µs |
| Text search, rare term | 3.2 µs | 45.9 µs |
| Text search, common term | 573 µs | 704 µs |

Queries that stop early stay flat as data grows. The ones that grow are those
whose work is proportional to the answer: an aggregate over two predicates
sums every matching row, and a common term returns thousands of
conversations. Ingest held at about 121,000 events per second.

**Ingest latency** (12,000 conversations, every call timed): the median call
is 3.6 µs. With housekeeping done inline the slowest call was 83 ms; with it
on two worker threads the slowest was 0.9 ms and none exceeded 1 ms.

**Through the HTTP server** (one shard, each batch of 100 events logged and
synced before the reply): about 32,000 events per second from one client and
49,000 from four; a batch is acknowledged in 2.9 ms at the median and 4.2 ms
at the 99th percentile with one client.

Read these with care:

- **The event log is this repository's own baseline**, a plain design given
  fair advantages. It is not any production system.
- **Hot cache only.** Cold-read latency was not measured.
- **Synthetic data**, generated to look like agent traffic.
- **The storage gap is partly an artefact:** the baseline compresses each
  payload separately. Deduplication's real gains are in the text index and in
  bytes read per trace.
- **A busy machine changes everything.** Runs taken while other builds were
  going were 1.5 to 2 times slower for both engines.

The full reports are in [`results/results.md`](results/results.md) and
[`results/large/results.md`](results/large/results.md).

## Build and run

Needs a recent stable Rust toolchain. All dependencies are pure Rust.

```
cargo test --workspace
cargo run --release -p talash-bench -- --threads 12000 --data data-rs --out results
cargo run --release -p talash-bench -- --threads 48000 --lake-only --data data-rs --out results/large
cargo run --release -p talash-probe -- 6000 32768
```

`.cargo/config.toml` builds for the local CPU (`target-cpu=native`); delete
it for a portable build. `Cargo.lock` pins `chrono` 0.4.39 and `ahash` 0.8.11
so the Arrow crate builds on the Windows GNU toolchain without `dlltool`.

## Running the server

```
cargo run --release -p talash-server -- --data ./talash-data
```

It listens on `127.0.0.1:4318` and accepts:

| Send | To |
|---|---|
| OpenTelemetry traces (OTLP/HTTP JSON) | `POST /v1/traces` |
| LangSmith-style runs | `POST /runs`, `POST /runs/batch`, `PATCH /runs/{id}` |
| Talash's own events, one JSON object per line | `POST /v1/events` |
| Feedback scores | `POST /v1/feedback` |
| Queries | `POST /v1/query` |

A `200` means the batch is on disk and visible to queries. Killing the
process is safe: the next start replays its log. **There is no authentication
and no TLS**, so anything beyond the local machine must go through a proxy
that provides both. It has been tested against fixtures, not yet against a
real SDK. See [`crates/talash-server/README.md`](crates/talash-server/README.md).

## Embedding

```rust
use std::sync::Arc;
use talash_core::{Config, Lake};
use talash_types::{Filter, FsStore, Stats, TraceEngine};

let store = Arc::new(FsStore::new("data")?);
let mut lake: Lake<talash_text::Store> = Lake::open(store, Config::default())?;
lake.ingest(&event)?;                       // single writer
let newest = lake.top_runs(&Filter::new("my-project").eq("status", "error"), 50, &mut Stats::default());
lake.seal_all()?;                           // clean shutdown
```

A `Lake` is one shard: one writer, any number of readers. It spawns no
threads and reads no clock. Swap `FsStore` for any `BlobStore` and
`talash_text::Store` for any `TextStore`. To keep ingest calls short, use
`talash_host::Shard`, or call `take_job` / `finish_job` from your own
executor. For crash safety use `talash_host::Durable`, which adds a
write-ahead log and replays it on open.

## Crates

| Crate | What it is |
|---|---|
| `talash-types` | Events, query types, the `TraceEngine`, `BlobStore` and `TextStore` traits, posting containers |
| `talash-core` | The engine: open-run table, zero-copy segments, background jobs, compaction, recovery, query executor |
| `talash-text` | Content-addressed message store, list prefix tree, full-text index |
| `talash-host` | A lake plus worker threads for its background jobs; `Durable` adds the log and crash recovery |
| `talash-intake` | Adapters from OpenTelemetry OTLP JSON, LangSmith-style runs and native JSON lines to events |
| `talash-wal` | Write-ahead log with per-file message dedup |
| `talash-server` | HTTP server: durable intake for the formats above, and queries |
| `talash-wire`, `talash-cli` | JSON wire format and a JSON-lines request/response process (`talash serve`) |
| `talash-ffi` | C ABI, JSON in and out (`include/talash.h`, Python example in `examples/smoke.py`) |
| `talash-arrow` | Export to Arrow record batches and IPC files |
| `talash-gen` | Synthetic workload and the brute-force oracle |
| `talash-baseline` | A plain event log, the comparison point |
| `talash-bench`, `talash-probe` | Verify-then-time benchmark; per-call ingest latency |

`prototype/` holds the standard-library Python prototype that came first.

## License

MIT. See [`LICENSE`](LICENSE).

The banner uses combination 140 (Slate Color, Antwerp Blue, Golden Yellow)
from Sanzo Wada's *A Dictionary of Color Combinations*, published by Seigensha.
