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
| 3. Short ingest calls | Met with worker threads (slowest call 4–5 ms). Not in the default inline mode. |
| 4. Correctness | Oracle, fuzz, mutation and independent-review coverage of the core. Write-ahead log untested. |
| 5. Real intake | Format adapters done. No durable host or server yet. |

## Open work, in order

1. **Confirm the text search fix.** Common-term search became about 1.7–2x
   slower when the message store's ingest pauses were removed. A fix was
   started and interrupted before it reported. Measurements afterwards
   suggest it landed (159 µs against 143 µs originally, at 6,000
   conversations), and the tests pass, but nobody has read that change.
2. **Test the write-ahead log** (`talash-wal`): round trip, message
   dedup within a file, torn tail, truncation, corrupt records.
3. **Durable shard.** Combine the threaded host and the log: append and sync
   before applying, replay from `replay_from()` on open, commit and then
   truncate the log. Test by killing it at random points and comparing with
   the oracle.
4. **HTTP intake server** on top of the adapters and the durable shard:
   OpenTelemetry, LangSmith and native endpoints, query endpoints, batching,
   back-pressure, routing projects to shards.
5. **End-to-end test:** send traces over HTTP, crash, restart, query.
6. **Cheaper commits:** make the manifest incremental so it stops growing
   with every patch and feedback signal.
7. Then the design document's list: hierarchical segment summary, cold tier,
   parallel aggregates, range indexes on numeric attributes, a client-side
   dedup protocol.

## Honest caveats

- Benchmarks are single-threaded, hot-cache, on generated data. Cold-read
  latency was never measured (the development disk was an external USB SSD).
- Much of the storage saving against the baseline comes from the baseline
  compressing each payload separately; a smarter baseline would close most of
  that gap on disk.
- The code was written by AI models and has had no line-by-line human
  review. `docs/BUILD_LOG.md` says who wrote what and what review found.
