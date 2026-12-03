# How this was built

Talash was written in one extended working session by AI models, directed
by one person. A lead model (Claude Fable 5.2) designed the system, wrote the
contracts and the highest-risk code, and delegated the rest to subagents
(Claude Opus and Claude Sonnet), each given a written brief and a crate of its
own. No human has reviewed the code line by line. Treat it accordingly.

This file records who built what, what each piece was asked to do, and what
went wrong along the way.

## Method

1. **Prototype first.** A standard-library Python prototype (`prototype/`)
   tested the layout against a plain event log before any Rust was written.
   It confirmed the query-speed claims and refuted two others (see below).
2. **Contracts before code.** The lead wrote `talash-types` (events, query
   semantics, the `TraceEngine`, `BlobStore` and `TextStore` traits) before
   delegating anything, so every agent built against the same definitions.
3. **One oracle for everyone.** `talash-gen` contains a brute-force
   reference implementation. Every engine, adapter and benchmark query is
   checked against it; a mismatch fails the test or aborts the benchmark.
4. **Disjoint ownership.** Each agent was told to touch only its own crate
   and to run cargo scoped to its own package, so several could work at once.
5. **Risk decides who writes it.** Code where a subtle bug silently corrupts
   data or returns wrong answers was written by the lead; well-specified,
   testable components went to subagents.
6. **Mutation checks.** For the riskiest paths the lead deliberately broke
   the code to confirm the tests failed. Where they did not, a test was added.
7. **Independent review.** A separate agent, given the code and not the
   author's conclusions, reviewed the write path and left failing tests as
   evidence for each defect.

## Lead (Claude Fable 5.2)

- `talash-types`: the contracts, posting containers and blob stores.
- `talash-core`: segment format, open-run table, late-end patches,
  manifest and recovery, query executor; later the freeze/seal job hand-off,
  tiered compaction, and sequence-numbered ingest with a replay watermark.
- `talash-host`: a lake plus worker threads for its background jobs.
- `talash-probe`: clocks every ingest call of the core alone.
- `talash-wal`: write-ahead log with per-file message dedup, and its tests.
  The lead's own damage test (random bit flips) caught a real bug before
  review: a flipped bit in a record's sequence number went undetected
  because the check value did not cover all of it.
- `Durable` in `talash-host`: the log tied to the engine, with crash tests.
- The Python prototype, the design document, integration of every agent's
  work, and all benchmarking and profiling.

Profiling-driven changes made by the lead: bitsets instead of arrays for
mid-density postings (a three-way rare filter went from 14.5 to 1.6
microseconds), time-window bracketing with running-maximum and suffix-minimum
columns (5.5 to 0.9), a status index on the open table, a lazily built top-k
heap, a per-segment hash table for value lookup, and stored rollups for
single-predicate aggregates.

## Subagents

### Claude Opus: message store and text index (`talash-text`)

Brief: content-addressed message bodies, a prefix tree for message lists,
LZ4 body blocks, a chunked inverted index, full persistence.

Delivered that, and changed the design where measurement said to:

- One open body block per conversation instead of one shared block, because
  interleaved conversations scattered a trace's messages (a trace load read
  2 MB; it now reads about 63 KB).
- Terms that occur in a single message are kept out of the `fst` dictionary,
  which had made a flush take 219 ms.

Second task: remove its ingest pauses. Index chunks are now built by jobs off
the write path, a flush costs in proportion to what changed (about 1 ms after
1,000 messages, down from 20–100 ms), and metadata blobs are merged so they
stay bounded. The slowest write fell from 110–147 ms to about 2–4 ms.

Cost of that change: opening a store is slower (up to about 130 ms from 85),
the on-disk format changed, and common-term text search became about 1.7–2x
slower. A follow-up to fix the search regression was cut off before it
reported. Search times afterwards were back near the original and the tests
pass, but that last change is unreviewed; see `GOALS.md`.

### Claude Opus: independent review of the write path

Given the core's source and the intended behaviour, not the author's view of
its correctness. Result: no wrong-answer or data-loss bug on the normal path
after fuzzing interleavings and crash points against the oracle, and six
defects at the edges, each with a failing test:

1. A job that outlived its lake could overwrite a committed segment after a
   reopen (data loss). Fixed: blob names carry a per-instance random tag.
2. Search credited a run's outputs to the thread named on its end event.
3. The thread id was stored once per trace, not per run.
4. A malformed field table in a segment caused a panic, not an error.
5. `expire_every = 0` was accepted and then divided by zero.
6. A job that failed part-way left the segments it had written behind.

All six are fixed. The tests stay in `crates/talash-core/tests/review_*.rs`.

### Claude Sonnet: generator, oracle and benchmark (`talash-gen`, `talash-bench`)

A synthetic workload shaped like agent traffic (conversations, traces, model
and tool calls, re-sent history, crashes, late ends, feedback), the
brute-force oracle, and a harness that verifies every query before timing it.

### Claude Sonnet: comparison engine (`talash-baseline`)

A plain event log merged at query time, deliberately given project
partitioning, zone maps, a trace index and an inverted index so it is not a
strawman. It is this repository's own baseline and is **not** any production
system.

### Claude Sonnet: wire format, CLI and C interface (`talash-wire`, `-cli`, `-ffi`)

A JSON request/response format, a process that speaks it line by line, and a
C ABI with a hand-written header. A Python `ctypes` script exercises the
built library.

### Claude Sonnet: Arrow export (`talash-arrow`)

Record batches and IPC files, with one typed column per attribute key. Pinned
to Arrow 53 because newer releases need `dlltool`, which the Windows GNU
toolchain used here lacks.

### Claude Sonnet: intake adapters (`talash-intake`)

OpenTelemetry OTLP JSON (GenAI conventions), LangSmith-style runs, native
JSON lines and feedback, each turned into engine events. It checked the main
GenAI attribute names against the published conventions (operation name,
provider, request and response model, token usage, conversation id, input and
output messages, system instructions, tool name, arguments and result). It
could not verify, and implemented tolerantly: message part types for tool
calls, tool responses, reasoning and blobs; the older per-message span
events; `gen_ai.system`, `session.id`, `thread.id` and the deployment
environment attributes.

### Claude Sonnet: HTTP server (`talash-server`)

Endpoints for OpenTelemetry, LangSmith-style and native intake, read-only
queries, health and stats, over one durable shard per thread. It wrote its
own bounded queue so that a batch spanning shards is accepted all-or-nothing,
found and fixed a crash when its log output pipe was closed, and added a
read-only entry point to the wire crate. Its end-to-end tests compare HTTP
answers with the oracle through repeated kills.

### Claude Opus: second independent review (log, durable shard, message store)

Seven defects, six with failing tests:

1. A rejected or failed log append left message bodies marked as written, so
   a later record could refer to a body that was never in the file, and the
   log could not be replayed again (data loss).
2. A commit taken part-way through a replay moved the watermark past events
   not yet replayed (data loss, for hosts that commit during recovery).
3. A log with a file missing in the middle was accepted, silently dropping
   its events.
4. A failed background job aborted the apply loop, leaving a batch logged but
   partly applied; a crash then recovered it and a clean shutdown discarded it.
5. A `Start` re-sent after its run was sealed added a second row.
6. Message-store jobs piled up without bound when a host stopped taking them.
7. A damaged list reference could request a multi-gigabyte allocation.

It also pointed out, from reading, that blob writes were not synced to disk
before the log was cut on the strength of them. All of these are fixed. Two
of its tests asserted the faulty precondition itself (for example "the
failure surfaces through append") and were rewritten to assert the corrected
behaviour. Its passing fuzz tests are kept as evidence for what it checked
and found sound: the replay rules, the watermark with jobs in flight, crash
points inside a commit, and the message store's search and metadata paths.

## What the prototype got wrong, and what it got right

Right: selective filters, aggregates and trace loads are far cheaper with
merged rows and per-value indexes.

Wrong, or weaker than first claimed:

- **Storage saving.** Deduplicated payloads looked 11.6x smaller, but most of
  that was the baseline compressing each payload separately. A trace-sorted
  file with a long-window compressor recovers most of it on disk. The real
  gains from deduplication are in the text index and in bytes read per trace.
- **Common filters** gained nothing: every design stops after one segment.
- **"One contiguous read" for a trace** made little difference at that scale.

## Things that went wrong during the build

- The first engine passed its oracle tests on the first compile. That was
  treated as a reason to add mutation checks, not as proof.
- Two of four deliberate breakages of the crash-replay rules were not caught.
  One turned out to be harmless (duplicate feedback is invisible to queries);
  the other needed a targeted test, which was written and passes.
- Most benchmark numbers quoted during the build were taken while other
  agents were compiling on the same machine. A final run on a quiet machine
  was 1.5 to 2 times faster for both engines; that is the run in `results/`.
- Fixing a durability ordering issue (flush the message store before
  committing a segment) raised the worst ingest pause from 22 ms to 146 ms.
  That pause is what the background-job work then removed.
- The session hit its usage limit twice. Work was checkpointed mid-task; the
  open items are listed in `GOALS.md`.
