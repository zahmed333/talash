# talash-server

The HTTP front door for talash. It receives traces from agent SDKs (OTLP/JSON,
LangSmith-style runs, native JSON lines, feedback), makes them durable, and
answers queries in the talash-wire JSON format.

```
talash-server --data DIR [--listen 127.0.0.1:4318] [--shards 1] [--workers 2]
              [--http-threads 8] [--commit-every 50000] [--max-body-mb 32]
```

**Security: there is no authentication and no TLS.** It binds to loopback by
default. Anything reachable beyond the machine must sit behind a proxy that
provides both.

**Stopping.** The binary shuts down cleanly (drains queues, seals, commits, cuts
the log) when stdin reaches EOF or it reads a line `quit`. Run it with stdin
attached to something that stays open (a terminal, a pipe, a supervisor).
Killing the process is a crash: the next start replays the write-ahead log.

## How it works

- `--shards N` opens `N` `Durable<talash_text::Store>` under `<data>/shard-NN`.
  Each is owned by one OS thread, its single writer, fed by a bounded queue.
  A project is placed on a shard by a stable hash of its name, so **the shard
  count is fixed for a data directory** (a start with a different count is refused).
- `--workers` is background job threads (sealing, compaction) per shard.
  `--http-threads` is the HTTP pool; a slow client holds one thread, not the server.
- A request is answered only after every shard it touched has returned from
  `Durable::append`: a 200 means durable and queryable.
- A batch spanning shards is enqueued all-or-nothing, so a 503 never leaves half
  of it behind. If a shard fails after others succeeded the reply is a 500 and a
  retry may duplicate the part that landed (delivery is at-least-once).
- A shard whose append panics refuses further writes (500) until restart; reads
  keep working.

**Known limit:** queries go through the same shard thread as writes (simple and
correct, since a reply reflects every earlier acknowledged write). A long query
therefore delays ingest for its shard, and queries do not run in parallel
with each other within a shard.

## Routing project-less events

LangSmith updates, and some End events, name no project. The server remembers
run id -> shard for runs whose Start it saw (inserted at Start, removed at End,
oldest evicted beyond 1,000,000). An End with no project that is not in the map
is sent to every shard; the engine ignores an End for a run it does not hold. An
End that arrives before its Start and names no project is therefore lost, as it
would be on a single shard.

## Endpoints

Errors are `{"ok":false,"error":"..."}`. All bodies are JSON (or JSON lines).
`Content-Encoding` other than identity gets 415 (no gzip). A project default
comes from the `x-talash-project` header (else `default`).

| Method and path | Body | Reply |
|---|---|---|
| `POST /v1/traces` | OTLP/HTTP JSON | `{}`, or `{"partialSuccess":{"rejectedSpans":"n","errorMessage":"..."}}` |
| `POST /runs`, `POST /runs/batch` | LangSmith run(s); batch may be `{"post":[],"patch":[]}` | `{"accepted":n,"rejected":[{"index":i,"reason":"..."}]}` |
| `PATCH /runs/{id}` | LangSmith update object (id taken from the path) | same |
| `POST /feedback`, `POST /v1/feedback` | feedback object or array | same |
| `POST /v1/events` | native JSON lines | same |
| `POST /v1/query` | one talash-wire request (read ops only) | wire response `{"ok":true,"result":...,"stats":{...}}` |
| `GET /healthz` | | `{"ok":true}` |
| `GET /v1/stats` | | per-shard segments, unsealed rows, last sequence, log files, sizes |

`/api/v1` is accepted as a prefix (self-hosted LangSmith). `accepted` counts
events: a LangSmith create that carries an end time is two.

`/v1/query` takes `top_runs`, `aggregate`, `trace`, `search`, `feedback`, `scan`
and `stats`; `ingest`, `flush` and `seal_all` get 400. A query names one project
and goes to its shard; `stats` asks every shard and merges.

Status codes: 200 ok; 400 malformed body or query (the adapter's message);
404 unknown path; 405 wrong method (with `Allow`); 413 body over the limit;
415 compressed body; 500 internal failure (short message); 503 shard queue
full (with `Retry-After: 1`, the accept loop never blocks).
