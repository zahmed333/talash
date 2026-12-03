# talash benchmark (Rust)

12000 threads, 34238 traces, 475896 runs, 954203 events (seed 7). Generated in 2.63s. Timings are hot, in-process, per-draw minimum of 3 passes. Every query result was checked against the brute-force oracle.

## Storage

| Engine | Run columns and indexes | Payloads | Full-text index |
|---|---|---|---|
| event-log | 143.7 MB | 3369.3 MB | 1322.8 MB |
| lake | 75.4 MB | 235.6 MB | 68.7 MB |

## Queries

| Query | Engine | p50 us | p95 us | p99 us | Segments read | Rows read | Bytes read | Postings read |
|---|---|---|---|---|---|---|---|---|
| Trace tree load | event-log | 0.8 | 1.3 | 1.3 | 1.0 | 29.2 | 2746 | - |
| Trace tree load | lake | 0.2 | 0.3 | 0.3 | 1.0 | 14.6 | 906 | - |
| Trace load with payloads | event-log | 37.1 | 141 | 194 | 1.0 | 27.9 | 107635 | - |
| Trace load with payloads | lake | 3.7 | 21.5 | 26.1 | 1.0 | 14.0 | 20844 | - |
| Newest 50, common filter | event-log | 8.7 | 151 | 153 | 1.0 | 5902 | 161958 | - |
| Newest 50, common filter | lake | 0.8 | 0.9 | 0.9 | 1.0 | 52.3 | 5545 | 2773 |
| Newest 50, rare filter | event-log | 3798 | 13164 | 13242 | 12.5 | 158138 | 5545248 | - |
| Newest 50, rare filter | lake | 3.1 | 7.9 | 9.2 | 7.6 | 27.7 | 31186 | 23268 |
| Newest 50, one customer | event-log | 366 | 1365 | 1704 | 7.6 | 53648 | 2959089 | - |
| Newest 50, one customer | lake | 0.9 | 1.0 | 1.0 | 1.4 | 50.4 | 1377 | 78.6 |
| Newest 50, slow runs | event-log | 144 | 147 | 147 | 1.1 | 9781 | 278772 | - |
| Newest 50, slow runs | lake | 2.7 | 4.1 | 4.2 | 1.1 | 505 | 12124 | - |
| Newest 50 in a time window | event-log | 7.8 | 28.4 | 33.1 | 1.0 | 6761 | 134546 | - |
| Newest 50 in a time window | lake | 1.1 | 1.3 | 1.3 | 1.0 | 58.5 | 8479 | 10919 |
| Aggregate over all time | event-log | 1445 | 6658 | 12138 | 15.0 | 118936 | 4043854 | - |
| Aggregate over all time | lake | 0.1 | 28.7 | 54.6 | 8.4 | 1459 | 31719 | 11574 |
| Text search, rare term | event-log | 4.5 | 118 | 167 | 15.0 | 7957 | 90754 | 7957 |
| Text search, rare term | lake | 0.8 | 4.1 | 4.2 | 0.0 | 0.0 | 332 | 140 |
| Text search, common term | event-log | 2204 | 2431 | 2431 | 15.0 | 637897 | 9223074 | 637897 |
| Text search, common term | lake | 176 | 229 | 229 | 0.0 | 0.0 | 46375 | 152749 |
| Feedback filter | event-log | 55.9 | 86.9 | 86.9 | 45.4 | 1601 | 130784 | - |
| Feedback filter | lake | 3.6 | 6.4 | 6.4 | 0.0 | 91.9 | 0.0 | - |

## Average result sizes

| Query | Draws | Non-empty | Average result |
|---|---|---|---|
| Trace tree load | 300 | 300 | 14.6 runs |
| Trace load with payloads | 100 | 100 | 14.0 runs |
| Newest 50, common filter | 100 | 100 | 50.0 runs |
| Newest 50, rare filter | 100 | 96 | 27.4 runs |
| Newest 50, one customer | 100 | 100 | 47.4 runs |
| Newest 50, slow runs | 50 | 50 | 50.0 runs |
| Newest 50 in a time window | 50 | 47 | 47.0 runs |
| Aggregate over all time | 24 | 24 | 21773 runs counted |
| Text search, rare term | 60 | 59 | 130 threads |
| Text search, common term | 10 | 10 | 4831 threads |
| Feedback filter | 16 | 16 | 45.4 traces |

## Ingest

| Engine | Events | Wall time | Events/s |
|---|---|---|---|
| event-log | 954203 | 37.90s | 25174 |
| lake | 954203 | 7.41s | 128802 |
