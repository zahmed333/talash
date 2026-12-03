# talash benchmark (Rust)

48000 threads, 136459 traces, 1907212 runs, 3824244 events (seed 7). Generated in 10.60s. Timings are hot, in-process, per-draw minimum of 3 passes. Every query result was checked against the brute-force oracle.

## Storage

| Engine | Run columns and indexes | Payloads | Full-text index |
|---|---|---|---|
| lake | 298.1 MB | 955.0 MB | 260.5 MB |

## Queries

| Query | Engine | p50 us | p95 us | p99 us | Segments read | Rows read | Bytes read | Postings read |
|---|---|---|---|---|---|---|---|---|
| Trace tree load | lake | 0.2 | 0.4 | 0.4 | 1.0 | 14.4 | 894 | - |
| Trace load with payloads | lake | 4.2 | 25.1 | 31.9 | 1.0 | 15.2 | 20668 | - |
| Newest 50, common filter | lake | 1.3 | 1.7 | 1.7 | 1.0 | 69.0 | 3693 | 1015 |
| Newest 50, rare filter | lake | 3.3 | 17.3 | 19.0 | 8.2 | 44.1 | 38964 | 41874 |
| Newest 50, one customer | lake | 0.9 | 1.0 | 1.0 | 1.6 | 53.5 | 1469 | 85.4 |
| Newest 50, slow runs | lake | 3.6 | 4.3 | 4.4 | 1.2 | 616 | 14779 | - |
| Newest 50 in a time window | lake | 1.3 | 2.2 | 2.7 | 1.1 | 102 | 10933 | 21346 |
| Aggregate over all time | lake | 0.2 | 201 | 424 | 13.3 | 5956 | 108536 | 46525 |
| Text search, rare term | lake | 3.2 | 30.7 | 45.9 | 0.0 | 0.0 | 1307 | 554 |
| Text search, common term | lake | 573 | 704 | 704 | 0.0 | 0.0 | 179147 | 607936 |
| Feedback filter | lake | 4.1 | 5.5 | 5.5 | 0.0 | 107 | 0.0 | - |

## Average result sizes

| Query | Draws | Non-empty | Average result |
|---|---|---|---|
| Trace tree load | 300 | 300 | 14.4 runs |
| Trace load with payloads | 100 | 100 | 15.2 runs |
| Newest 50, common filter | 100 | 100 | 50.0 runs |
| Newest 50, rare filter | 100 | 100 | 42.9 runs |
| Newest 50, one customer | 100 | 100 | 48.2 runs |
| Newest 50, slow runs | 50 | 50 | 50.0 runs |
| Newest 50 in a time window | 50 | 47 | 47.0 runs |
| Aggregate over all time | 24 | 24 | 87359 runs counted |
| Text search, rare term | 60 | 60 | 518 threads |
| Text search, common term | 10 | 10 | 19335 threads |
| Feedback filter | 16 | 16 | 50.0 traces |

## Ingest

| Engine | Events | Wall time | Events/s |
|---|---|---|---|
| lake | 3824244 | 31.59s | 121070 |
