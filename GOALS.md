# Goals, status and open work

## Where this came from

The starting question was whether filtering and retrieval over AI-agent
traces could be made much faster than the "sub-second" figures published for
purpose-built trace stores, and what structure that would take. A Python
prototype answered "yes for selective queries"; this repository is the Rust
implementation of that structure, built to be embedded in other systems.

## Goals

1. **Microsecond queries on hot data** for the things an agent-observability
   product does constantly: the newest runs matching a filter, aggregates,
   loading one trace, finding conversations that mention a term.
2. **Fit into almost any engine or harness.** A library with no threads, no
   clock, no async runtime and no file-system assumptions; storage, message
   handling, scheduling and durability are all seams the host fills.
3. **Short, predictable ingest calls.** Housekeeping (sealing, compaction,
   index building) must not stall the path that accepts new events.
4. **Correct, and shown to be.** Every engine and adapter is checked against
   a brute-force oracle, in the middle of a stream as well as at the end,
   with background work outstanding, and across crashes.
5. **Usable from real agents.** Accept what agent SDKs actually emit
   (OpenTelemetry, LangSmith-style runs), durably, over the network.

## Non-goals, for now

- Replacing a production trace store. Nothing here has run in production.
- Semantic or model-based search. Only exact single-term text search exists.
- A cold tier on object storage, replication, retention, access control.
- Beating any named product. The comparison engine in this repository is our
  own plain event log, written to be a fair baseline, and nothing else.

## Status

| Goal | State |
|---|---|
| 1. Fast queries | Met on synthetic data, hot cache. See the README table. |
| 2. Embeddable | Met: traits for storage, messages and background work; CLI, C ABI, Arrow export. |
| 3. Short ingest calls | Met with worker threads. Not in the default inline mode. |
| 4. Correctness | Oracle, fuzz, mutation checks and two independent reviews, covering the engine, the log and crash recovery. |
| 5. Real intake | An HTTP server accepts OpenTelemetry, LangSmith-style and native traces durably and survives being killed. It has only ever seen test fixtures, not a real SDK. |

## Open work, in order

1. **Real traces.** Point an actual agent SDK (an OpenTelemetry-instrumented
   app, the LangSmith client) at the server. The adapters were written from
   the published formats and checked against fixtures written for the tests.
2. **A person reads the risky code.** `talash-core` (`lake.rs`, `seg.rs`,
   `jobs.rs`), `talash-wal` and `talash-host/src/durable.rs`. Two model
   reviews found thirteen defects between them; that is evidence the code
   needed review, not that it is now clean.
3. **Readers alongside the writer in the server.** Queries currently run on
   each shard's writer thread, so a slow query delays ingest. The lake
   already supports concurrent readers; the server does not use that yet.
4. **Authentication and TLS.** The server has neither and binds to loopback.
5. **Cheaper commits.** The manifest is rewritten whole and grows with every
   patch, sealed-open run and feedback signal.
6. **Power loss.** Blob writes and the log are synced, but nothing here can
   test a real power cut, and directories are only synced on Unix.
7. **Cold reads and scale.** Latency with a cold cache has never been
   measured, and the largest run so far is about two million runs.
8. Then the design document's list: hierarchical segment summary, cold tier
   on object storage, parallel aggregates, range indexes on numeric
   attributes, a client-side dedup protocol.

## Honest caveats

- Benchmarks are single-threaded, hot-cache, on generated data. Cold-read
  latency was never measured (the development disk was an external USB SSD).
- Much of the storage saving against the baseline comes from the baseline
  compressing each payload separately; a smarter baseline would close most of
  that gap on disk.
- The code was written by AI models and has had no line-by-line human
  review. `docs/BUILD_LOG.md` says who wrote what and what review found.
