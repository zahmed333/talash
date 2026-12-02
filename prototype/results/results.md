# talash benchmark

6000 threads, 17028 traces, 239366 runs, 479940 events. Lake: 117 segments; baseline: 117 segments. 50 runs were sealed open and later patched; 2 were still open at the end.

Python 3.12.10 on Windows, 24 logical CPUs. Timings are hot-cache and pure Python: compare ratios, not absolutes. Every query result was checked against a brute-force oracle.

## Storage

| | Baseline | Lake | Ratio |
|---|---|---|---|
| Run columns and indexes | 43.2 MB | 35.0 MB | 1.2x |
| Payloads (zlib level 1) | 1168.6 MB | 100.4 MB | 11.6x |
| Full-text index | 708.2 MB | 86.9 MB | 8.2x |

Payload saving on a contiguous slice of 800 traces, to show what compression alone would recover:

| Layout | Size | vs raw |
|---|---|---|
| Raw payloads | 133.9 MB | 1.0x |
| Baseline: each payload zlib | 59.5 MB | 2.3x |
| Baseline sorted by trace, 2 MiB-window compressor | 6.8 MB | 19.6x |
| Lake: distinct messages, each zlib | 5.3 MB | 25.2x |
| Lake: distinct messages, 2 MiB-window compressor | 3.1 MB | 42.9x |

## Queries

| Query | Engine | p50 ms | p95 ms | Segments read | Rows read | Bytes read | Postings read |
|---|---|---|---|---|---|---|---|
| Trace tree load | baseline | 0.038 | 0.120 | 1.0 | 27.4 | 2026 | - |
| Trace tree load | lake | 0.024 | 0.067 | 1.0 | 13.7 | 944 | - |
| Trace load with payloads | baseline | 0.833 | 2.919 | 1.1 | 27.8 | 66565 | - |
| Trace load with payloads | lake | 0.274 | 0.707 | 1.0 | 13.9 | 14382 | - |
| Newest 50, common filter | baseline | 0.238 | 0.490 | 1.2 | 963 | 14074 | - |
| Newest 50, common filter | lake, no indexes | 0.203 | 0.559 | 1.4 | 256 | 209 | - |
| Newest 50, common filter | lake | 0.209 | 0.392 | 1.4 | 216 | 1727 | - |
| Newest 50, rare filter | baseline | 26.650 | 67.819 | 104 | 107760 | 1666388 | - |
| Newest 50, rare filter | lake, no indexes | 8.141 | 18.531 | 104 | 53908 | 121387 | - |
| Newest 50, rare filter | lake | 0.129 | 0.558 | 43.6 | 22.6 | 181 | - |
| Newest 50, one customer | baseline | 15.919 | 57.682 | 71.3 | 67438 | 1213875 | - |
| Newest 50, one customer | lake, no indexes | 3.856 | 16.954 | 71.4 | 33736 | 134944 | - |
| Newest 50, one customer | lake | 0.028 | 0.039 | 2.5 | 58.6 | 469 | - |
| Aggregate over all time | baseline | 9.185 | 75.989 | 114 | 59829 | 897435 | - |
| Aggregate over all time | lake, no indexes | 3.801 | 25.781 | 114 | 29920 | 44880 | - |
| Aggregate over all time | lake | 0.482 | 4.016 | 94.6 | 1493 | 11944 | - |
| Text search, rare term | baseline | 0.147 | 2.147 | 0.0 | 0.0 | 13965 | 3491 |
| Text search, rare term | lake | 0.019 | 0.373 | 0.0 | 0.0 | 1132 | 283 |
| Text search, common term | baseline | 36.604 | 60.377 | 0.0 | 0.0 | 1283633 | 320908 |
| Text search, common term | lake | 26.163 | 32.795 | 0.0 | 0.0 | 762132 | 190533 |
| Feedback filter joined to root run | lake | 0.750 | 0.913 | 38.4 | 38.4 | 0.0 | - |

Average result sizes: rare filter 22.5 runs, customer filter 46.6 runs, rare term 263.6 threads, common term 6000 threads.

Ingest wall time (not a fair throughput comparison; both are single-threaded Python): lake 35s, baseline 248s.
