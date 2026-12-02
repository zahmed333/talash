# talash

A prototype storage core for agent traces, built to test whether a different
layout beats a plain event log for the queries an agent-observability product
runs. Standard-library Python only; nothing to install.

## Run

```
python -m unittest discover tests     # both engines against a brute-force oracle
python bench.py --threads 6000        # writes results/results.md and results.json
```

## Layout

| File | What it is |
|---|---|
| `talash/gen.py` | Synthetic threads, traces and runs, and the brute-force oracle |
| `talash/lake.py` | The design under test |
| `talash/baseline.py` | The comparison: an event log merged at query time |
| `bench.py` | Ingests both, verifies every query, reports timings and work counters |

## The design under test

- **Messages stored once.** Bodies are keyed by content hash; runs hold message
  ids. An agent re-sends its history on every model call, so raw payloads grow
  quadratically with conversation length.
- **Merge at write time.** Start and end events meet in a mutable open-run
  table. A trace is written to columnar storage once, when its root run closes,
  so sealed data has one row per run and a trace is one contiguous row range.
- **Timeout and patch.** A trace silent for 30 minutes is sealed as it stands.
  An end event arriving after that becomes a patch applied at read time.
- **Bitmaps per segment**, one per column value, and a trace directory.
- **Segment summary in memory:** (project, column, value) to the set of
  segments containing it.
- **Signals table** for feedback, separate from runs.
- **Text index over distinct messages**, with a message-to-threads membership
  map for messages shared between threads.

## Not built

Write-ahead log, replication, a cold tier on object storage, compaction,
phrase search, and anything involving a model. The baseline is my own event-log
implementation, not SmithDB.
