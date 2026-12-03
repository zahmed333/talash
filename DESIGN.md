# Talash: design and optimization plan

A storage and query core for agent traces, in Rust. The Python prototype in
`prototype/` validated the layout (selective queries 20–570x faster than an
event log); this is the real implementation.

## Goals

1. **Fast on the paths that matter:** selective filters, trace loads,
   aggregates and term search in microseconds on hot data.
2. **Embeddable anywhere:** a library with no threads, no clock, no async
   runtime and no file system assumptions. The host decides all of those.
3. **Correct by construction:** every engine answers the same `TraceEngine`
   trait and is checked against a brute-force oracle on every benchmark query.

## How it fits into any engine or harness

| Seam | Contract | What a host plugs in |
|---|---|---|
| Events in | `Event` (start, end, feedback) | `talash-intake` adapters, or the host's own |
| Durability | `ingest_at(seq)` and `replay_from()` | Any durable log (Kafka, a file, `talash-wal`) |
| Queries | `TraceEngine` trait | SQL planner, API server, agent tools |
| Bytes at rest | `BlobStore` (whole immutable blobs) | Memory, local NVMe via mmap, object-storage cache |
| Message bodies and search | `TextStore` trait | The built-in store, or the host's own |
| Concurrency | Single writer, many readers per shard | Thread-per-core, a lock, an actor |
| Background work | `take_job` / `finish_job` | Any thread pool or executor |
| Other languages | C ABI (`talash-ffi`), JSONL CLI | Python, Go, Node, C++ |
| Columnar engines | Arrow export (`talash-arrow`) | DataFusion, DuckDB, Polars |

A shard is one `Lake`. It owns a set of projects and is driven by one writer.
Hosts scale by running many shards; nothing is shared between them.

## Crates

| Crate | Owner | Contents |
|---|---|---|
| `talash-types` | lead | Events, query types, traits, posting containers, blob stores |
| `talash-core` | lead | Open-run table, segment format, query executor, recovery |
| `talash-text` | Opus | Content-addressed messages, list prefix tree, full-text index |
| `talash-gen` | Sonnet | Synthetic workload and brute-force oracle |
| `talash-bench` | Sonnet | Verify-then-time harness over any `TraceEngine` |
| `talash-baseline` | Sonnet | Event-log engine for apples-to-apples ratios |
| `talash-wire`, `-cli`, `-ffi` | Sonnet | JSON wire format, JSONL process, C ABI |
| `talash-arrow` | Sonnet | Arrow record batches and IPC files |
| `talash-host` | lead | A lake plus worker threads; `Durable` adds the log and crash recovery |
| `talash-probe` | lead | Clocks every ingest call of the core alone |
| `talash-intake` | Sonnet | OpenTelemetry, LangSmith and native formats to events |
| `talash-wal` | lead | Write-ahead log with per-file message dedup |
| `talash-server` | Sonnet | HTTP intake and query server over durable shards |

The lead writes the parts where a subtle bug corrupts data or silently returns
wrong answers: the on-disk format, the merge of start and end events, late-end
patches, and the top-k executor.

## Data layout

**Open-run table (mutable, in memory).** Rows are appended at `Start` and
updated in place at `End`. Start-time attributes are indexed immediately in
per-value row lists, so the newest data is as cheap to filter as sealed data.
Mutable fields (status, end, tokens, cost) are checked on candidates only.

**Freeze and seal.** When a trace's root closes and no run is open, the trace
becomes sealable; a trace silent past a timeout is sealable as it stands. Once
enough rows are sealable the open-run table is frozen: the few traces still in
progress are carried into a fresh table, and the old one becomes an immutable
batch that stays queryable. A seal job sorts the batch by (project, trace
start, trace id, run start) and writes segments of at most 65,536 rows; the
writer then swaps the batch for the segments in one step. An `End` for a run
that was frozen or sealed while open is kept as a patch beside the batch or
segment and applied at read time.

**Background jobs.** Sealing, compaction and the message store's slow work are
all handed out as self-contained jobs: `take_job` gives the host one, the host
runs it on any thread, and `finish_job` installs the result on the writer. A
job never touches lake state, and a failed job changes nothing: the work is
offered again. By default jobs run inside `ingest` (simple, but those calls
pause); `talash-host` runs them on worker threads instead. If a host stops
taking jobs, `ingest` seals a batch itself once a few are waiting, so memory
stays bounded.

**Compaction.** Segments are merged by level. Fresh segments are level 0; once
a level holds `compact_fanin` (default 8) batches' worth, they are merged into
the next level, up to `compact_max_rows` (default 4 million) per merge. A merge
applies every patch, rejoins traces that were split by a timeout, and re-sorts
all rows by (project, trace start), so a project's rows end up in as few
segments as possible and each segment covers a narrow time range. One merge
runs at a time, over a snapshot; ends that reach an input meanwhile follow the
run to its new segment.

**Commit.** Segments are usable as soon as they are installed, but durable
only after `checkpoint` (or `flush`), which flushes the message stores, writes
the manifest, and only then deletes the blobs of segments that were merged
away. On open, segment blobs the manifest does not name are removed.

**Segment (immutable, zero-copy).** Sections are 16-byte aligned and read as
typed slices straight from the mapping:

- Core columns: run id, parent id, start, end, status, kind, tokens, cost,
  trace ordinal, input and output list references.
- Trace directory: sorted trace ids with row range and thread id.
- Discrete fields (status, kind, name, tags, every attribute): one posting
  container per (project, field, value), found through an open-addressing
  hash table, so a predicate costs one probe per segment. A container is
  a sorted `u16` array below 1/64 density and a bitset above it: a bitset is
  probed in one load per row, while two arrays need a serial merge (measured
  at about 3 microseconds per segment before this rule and under half a
  microsecond after).
- Per-posting rollups (count, token sum, cost sum) so a one-predicate
  aggregate never touches a row.
- Time bounds: per project (row range, min and max start), plus two per-row
  columns, the running maximum and the suffix minimum of start within the
  project. They give an exact early stop for newest-first scans and bracket
  any time window with two binary searches.
- A split-block Bloom filter over (project, field, value) and trace ids. It is
  also held in memory, so most segments are rejected without touching them.

**Messages.** Each project has its own text store, so content is never
deduplicated across tenants. Bodies are stored once by content hash in LZ4
blocks, with one open block per conversation so a trace's messages sit
together (a trace load reads about 63 KB instead of 2 MB). A run's message list is a path in a prefix tree: a model call whose
input extends the previous call's input costs one node, which removes the
quadratic growth of re-sent history from run storage as well as body storage.

**Signals.** Feedback is kept apart from runs, ordered by feedback time.

## Query paths

- **Newest k with filters.** Resolve each predicate to (field, value hash)
  once. Walk the project's segments newest first; stop when the segment's max
  start is below the k-th best. Per segment: Bloom check, look up containers,
  intersect smallest first (then bitsets, then other arrays) inside the
  project's row range, and walk matches from the newest row down, stopping at
  the first row whose running-maximum start is below the k-th best.
- **Aggregate.** Zero or one predicate: sum stored rollups. More: intersect
  and sum columns over matching rows. Patches adjust either result.
- **Trace load.** Bloom and id-range check per segment, binary search the
  directory, read one contiguous row range. Payloads fetch each distinct
  message once.
- **Term search.** Per index chunk: one `fst` lookup, then one container.
  Terms seen in only one message live in a cheaper front-coded table.

## Optimization ladder

Done in this build:

1. Columnar, aligned, zero-copy segments; no decode step on read.
2. Posting containers with array/bitset choice, galloping intersection and
   word-wise AND that the compiler vectorizes (AVX2 here).
3. Three levels of early stop for top-k: segment, row (running maximum), heap.
   The heap is only built once k candidates exist.
4. Indexed open-run table, including by current status, so fresh data is not
   a scan.
5. Stored rollups for single-predicate aggregates.
6. Bloom summary per segment, plus each segment's per-project entry and
   trace-id range held in memory, so a rejected segment touches one cache
   line. A hash table replaces binary searches for value lookup.
7. Prefix-tree message lists and per-project content addressing.
8. No per-query allocation after warm-up (reused scratch buffers).
9. Build: `opt-level=3`, fat LTO, one codegen unit, `target-cpu=native`.

10. Sealing off the write path: freezing costs in proportion to the runs
    still open, not to the batch, and the segment is built elsewhere.
11. Tiered compaction that folds patches in and re-clusters rows by project
    and time.

Next, in order of expected payoff:

1. **Hierarchical summary:** one filter per time tier so segment pruning stays
   sub-millisecond past a million segments.
2. **Cold tier:** footer-first ranged reads with section coalescing so a
   selective query on object storage costs two or three requests.
3. **Cheaper commit:** the manifest is rewritten whole and grows with history
   (patches, runs sealed open, feedback); make it incremental.
4. **Parallel aggregates:** fan segment work out on the host's thread pool.
5. **Range indexes on numeric attributes** and block-level zone maps for them.
6. **Client-side dedup protocol:** send content hashes first so re-sent
   history is never transmitted, which removes ingest's dominant cost.
7. **Profile-guided optimization** and a faster allocator (both need a C
   toolchain this machine lacks). The allocator matters more now: worker
   threads freeing large buffers can briefly stall the writer's allocations.

Host-level, outside the core by design: the durable log itself, thread-per-core
scheduling, io_uring and direct I/O, replication, retention.

**Crash recovery.** The host numbers every event by its position in a durable
log and passes that number to `ingest_at`. Each commit records a watermark,
`replay_from`: the start of the oldest run not yet in a committed segment.
After a crash the host replays its log from there. Events in the replayed
range are applied only as far as their effects were lost: a start is skipped
if its run is already sealed, feedback is skipped because it is committed
with the manifest, and an end closes only runs that this replay re-created.
Everything below the watermark can be discarded.

**The durable shard and the log.** `talash-host::Durable` is the host side of
that contract. `append` writes a batch to the write-ahead log, syncs it, and
only then applies it, so a reply means durable and queryable. The log writes
each distinct message body once per file and refers to it by a seeded,
per-project hash afterwards, so re-sent conversation history costs 16 bytes
per message. Records carry a check over the payload and the sequence number,
are numbered consecutively, and files must continue one another; a log that
does not cover what recovery needs is refused, not partially replayed. After
each commit the log is cut back to the watermark.

**The server.** `talash-server` runs one durable shard per thread and routes
projects to shards by hash. It replies only after every shard a batch touched
has made it durable, enqueues a multi-shard batch all-or-nothing, and answers
503 with `Retry-After` when a shard's queue is full.

## Verification

- Posting containers: randomized tests against `BTreeSet`.
- Every engine: identical answers to the oracle for filters, aggregates, trace
  loads, term search and feedback; mid-stream as well as at the end; with crash
  and late-end rates turned up so timeout, forced seal and patch paths run.
- Reopen: answers are unchanged after dropping the engine and opening it again.
- Background work in every mode: run inline; taken and installed much later in
  random order; never taken; on a real worker thread; with injected write
  failures and retries. Each must match the oracle at every checkpoint, with
  ends observed arriving for frozen batches and for segments mid-compaction.
- Mutation checks: deliberate breakages of the freeze, compaction, replay
  and durable-shard paths. Where a breakage was not caught, a test was added.
- The log: round trip, replay from any point, torn tails, random bit flips
  (which must only ever shorten the log or raise an error), truncation.
- The durable shard and the server: killed at random points and reopened,
  compared with the oracle fed exactly the acknowledged events.
- Two independent reviews, each leaving failing tests for what it found;
  those tests are kept (`tests/review_*.rs`, `tests/review2_*.rs`).
- Benchmark: every timed query is verified first; a mismatch aborts.

## Known limits of this build

- **Not production-ready.** Written by AI models in one session and not
  reviewed line by line by a person. See `docs/BUILD_LOG.md`.
- **The server is a first version.** Queries run on each shard's writer
  thread; there is no authentication, TLS or gzip; the shard count is fixed
  per data directory; it has never received traces from a real SDK.
- **A shard stops on an apply failure.** If a logged event cannot be applied,
  the durable shard refuses further writes until it is reopened and replayed.
- **Delivery is at-least-once.** A batch whose reply was lost, or that failed
  after some shards accepted it, may be applied when retried or on restart.
- **Duplicate checks cost a lookup.** Every `Start` is checked against the
  project's sealed segments (`check_sealed_duplicates`), which grows with the
  number of segments when trace ids are not time-ordered.
- **Inline mode pauses.** With the default `inline_jobs = true`, sealing and
  compaction run inside `ingest` (measured up to about 200 ms at 12,000
  conversations, on a busy machine). With worker threads the slowest call
  was 4 to 5 ms.
- **Top level is never merged.** Batches larger than `compact_max_rows` are
  not compacted with each other, so their count grows with history.
- **Commit cost grows.** The manifest is rewritten whole and includes every
  patch, every run sealed open and all feedback. Segment ids are never
  reused, so some in-memory tables grow with every segment ever written.
- **Unprunable filters.** Values that are each common but rarely coincide
  cost about 0.2 microseconds per segment visited.
- **Trace lookup** checks every segment of the project (id range, then Bloom).
- **Text search** is single-term, with no phrases or ranking.
- **Message store:** bodies have no checksum; `put_list` panics on overflow
  (2^32 messages) instead of returning an error; opening re-tokenizes the
  messages of the unfinished index chunk; readers share one block cache.
- **Message ids are 32-bit per project.**
- **Toolchain pins.** `Cargo.lock` holds `chrono` 0.4.39 and `ahash` 0.8.11
  so the Arrow crate builds on the Windows GNU toolchain without `dlltool`.
- **Benchmarks are hot-cache only**, single-threaded, on synthetic data, and
  against this repository's own baseline.
