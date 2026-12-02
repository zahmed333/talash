"""Benchmark the lake design against the event-log baseline on synthetic traces.

    python bench.py --threads 3000

Every timed query is first checked against the brute-force oracle; a mismatch
aborts the run. Timings are hot (files in the OS page cache) and come from a
pure-Python implementation, so read them as ratios. The work counters
(segments, rows, bytes, postings) do not depend on the runtime.
"""
import argparse
import json
import lzma
import os
import platform
import random
import shutil
import sys
import time
import zlib

from talash.baseline import Baseline
from talash.common import Stats
from talash.gen import PROJECT_W, PROJECTS, Oracle, generate
from talash.lake import Lake

HERE = os.path.dirname(os.path.abspath(__file__))


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def measure(fn, draws, expect):
    """Verify every draw, then time a second pass. Returns a dict of results."""
    for d, want in zip(draws, expect):
        got = fn(d, Stats())
        if got != want:
            raise SystemExit("MISMATCH on %r:\n got  %r\n want %r" % (d, str(got)[:300], str(want)[:300]))
    ms, tot = [], Stats()
    for d in draws:
        st = Stats()
        t0 = time.perf_counter()
        fn(d, st)
        ms.append((time.perf_counter() - t0) * 1000)
        for f in Stats.__slots__:
            setattr(tot, f, getattr(tot, f) + getattr(st, f))
    n = len(draws)
    return dict(n=n, p50=pct(ms, 0.5), p95=pct(ms, 0.95), segs=tot.segs / n, rows=tot.rows / n,
                bytes=tot.bytes / n, postings=tot.postings / n)


def compression_check(oracle, rng, n_traces=800):
    """How much of the dedup saving would a long-window compressor recover for the baseline?

    Takes a contiguous time slice of traces sorted by trace id (what one compacted,
    trace-sorted file would hold) and compresses it with lzma using a 2 MiB
    dictionary, as a stand-in for zstd.
    """
    order = sorted(oracle.by_trace)
    lo = rng.randrange(max(1, len(order) - n_traces))
    sample = order[lo:lo + n_traces]
    stream, per_payload, uniq = [], 0, {}
    for tid in sample:
        for r in sorted(oracle.by_trace[tid], key=lambda r: r["run_id"]):
            for side in ("inputs", "outputs"):
                b = json.dumps(r[side]).encode()
                stream.append(b)
                per_payload += len(zlib.compress(b, 1))
                for m in r[side]:
                    uniq[m] = None
    raw = b"".join(stream)
    filt = [{"id": lzma.FILTER_LZMA2, "preset": 2, "dict_size": 2 << 20}]
    page = 8 << 20
    long_window = sum(len(lzma.compress(raw[i:i + page], format=lzma.FORMAT_RAW, filters=filt))
                      for i in range(0, len(raw), page))
    umsgs = [m.encode() for m in uniq]
    return dict(traces=len(sample), raw=len(raw), baseline_zlib=per_payload,
                sorted_long_window=long_window,
                dedup_zlib=sum(len(zlib.compress(m, 1)) for m in umsgs),
                dedup_long_window=len(lzma.compress(b"".join(umsgs), format=lzma.FORMAT_RAW, filters=filt)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--threads", type=int, default=3000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--data", default=os.path.join(HERE, "data"))
    ap.add_argument("--out", default=os.path.join(HERE, "results"))
    a = ap.parse_args()
    rng = random.Random(a.seed)
    log = lambda *x: print(*x, file=sys.stderr, flush=True)

    if os.path.exists(a.data):
        shutil.rmtree(a.data)
    t0 = time.perf_counter()
    events, info = generate(a.threads, seed=a.seed)
    oracle = Oracle(events)
    n_runs, n_traces = len(oracle.runs), len(oracle.by_trace)
    log("generated %d events, %d runs, %d traces in %.0fs" % (len(events), n_runs, n_traces, time.perf_counter() - t0))

    lake, base = Lake(os.path.join(a.data, "lake")), Baseline(os.path.join(a.data, "base"))
    ingest = {}
    for name, eng in (("lake", lake), ("baseline", base)):
        t0 = time.perf_counter()
        for ev in events:
            eng.ingest(ev)
        eng.finish()
        ingest[name] = time.perf_counter() - t0
        log("ingested into %s in %.0fs" % (name, ingest[name]))

    # ------------------------------------------------------------- workloads
    proj = lambda: rng.choices(PROJECTS, PROJECT_W)[0]
    tids = rng.sample(sorted(oracle.by_trace), min(300, n_traces))
    common = [(proj(), rng.choice([{"type": "llm"}, {"env": "prod"}, {"status": "success"}, {}]))
              for _ in range(100)]
    rare = [(proj(), rng.choice([{"status": "error", "model": "tiny-rare"},
                                 {"status": "error", "tag": "vip", "type": "tool"},
                                 {"model": "tiny-rare", "env": "dev"},
                                 {"status": "open", "type": "llm"},
                                 {"status": "error", "env": "staging", "type": "llm"}]))
            for _ in range(100)]
    runs = rng.sample(sorted(oracle.runs), 100)
    cust = [(oracle.runs[r]["project"], {"customer": oracle.runs[r]["customer"]}) for r in runs]
    aggs = [(p, pr) for p in PROJECTS for pr in ({"status": "error"}, {"type": "llm", "model": "haiku-5"})]
    rare_terms = info["needles"] + info["vocab"][3000:3020]
    common_terms = info["vocab"][:10]
    truth = oracle.search(rare_terms + common_terms)
    fbs = [(p, mx) for p in PROJECTS for mx in (0.0, 1.0)]

    R = {}

    def run(title, draws, expect, variants):
        R[title] = {}
        for label, fn in variants:
            R[title][label] = measure(fn, draws, expect)
            log("  %-34s %-18s p50 %8.3f ms" % (title, label, R[title][label]["p50"]))

    flt = lambda eng, **kw: (lambda d, st: eng.filter(d[0], d[1], 50, st=st, **kw))
    three = lambda mk: [("baseline", mk(base)), ("lake, no indexes", mk(lake, use_index=False)), ("lake", mk(lake))]

    run("Trace tree load", tids, [oracle.trace(t) for t in tids],
        [("baseline", lambda t, st: base.trace(t, st=st)), ("lake", lambda t, st: lake.trace(t, st=st))])
    run("Trace load with payloads", tids[:100], [oracle.trace(t, True) for t in tids[:100]],
        [("baseline", lambda t, st: base.trace(t, True, st)), ("lake", lambda t, st: lake.trace(t, True, st))])
    run("Newest 50, common filter", common, [oracle.filter(p, pr, 50) for p, pr in common], three(flt))
    run("Newest 50, rare filter", rare, [oracle.filter(p, pr, 50) for p, pr in rare], three(flt))
    run("Newest 50, one customer", cust, [oracle.filter(p, pr, 50) for p, pr in cust], three(flt))
    run("Aggregate over all time", aggs, [oracle.agg(p, pr) for p, pr in aggs],
        three(lambda eng, **kw: (lambda d, st: eng.agg(d[0], d[1], st=st, **kw))))
    for title, terms in (("Text search, rare term", rare_terms), ("Text search, common term", common_terms)):
        run(title, terms, [truth[t] for t in terms],
            [("baseline", lambda t, st: base.search(t, st)), ("lake", lambda t, st: lake.search(t, st))])
    run("Feedback filter joined to root run", fbs, [oracle.feedback(p, "user_score", mx, 50) for p, mx in fbs],
        [("lake", lambda d, st: lake.feedback(d[0], "user_score", d[1], 50, st))])

    hits = dict(rare_filter=sum(len(oracle.filter(p, pr, 50)) for p, pr in rare) / len(rare),
                customer=sum(len(oracle.filter(p, pr, 50)) for p, pr in cust) / len(cust),
                rare_term_threads=sum(len(truth[t]) for t in rare_terms) / len(rare_terms),
                common_term_threads=sum(len(truth[t]) for t in common_terms) / len(common_terms))
    log("compression check...")
    comp = compression_check(oracle, rng)

    sizes = dict(lake=lake.sizes(), baseline=base.sizes())
    meta = dict(threads=a.threads, events=len(events), runs=n_runs, traces=n_traces,
                lake_segments=len(lake.segs), baseline_segments=len(base.segs),
                patches=sum(len(v) for v in lake.patches.values()),
                open_runs=len(lake.open_runs), python=platform.python_version(),
                machine="%s, %d logical CPUs" % (platform.system(), os.cpu_count()),
                ingest_seconds=ingest, avg_hits=hits)
    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, "results.json"), "w") as f:
        json.dump(dict(meta=meta, sizes=sizes, compression=comp, queries=R), f, indent=1)

    # ---------------------------------------------------------------- report
    mb = lambda b: "%.1f MB" % (b / 1e6)
    num = lambda x: "%.0f" % x if x >= 100 else "%.1f" % x
    L = ["# talash benchmark", "",
         "%d threads, %d traces, %d runs, %d events. Lake: %d segments; baseline: %d segments. "
         "%d runs were sealed open and later patched; %d were still open at the end."
         % (a.threads, n_traces, n_runs, len(events), len(lake.segs), len(base.segs),
            meta["patches"], meta["open_runs"]), "",
         "Python %s on %s. Timings are hot-cache and pure Python: compare ratios, not absolutes. "
         "Every query result was checked against a brute-force oracle." % (meta["python"], meta["machine"]), "",
         "## Storage", "", "| | Baseline | Lake | Ratio |", "|---|---|---|---|"]
    for key, label in (("core", "Run columns and indexes"), ("payload", "Payloads (zlib level 1)"),
                       ("fts", "Full-text index")):
        b, l = sizes["baseline"][key], sizes["lake"][key]
        L.append("| %s | %s | %s | %.1fx |" % (label, mb(b), mb(l), b / l))
    L += ["", "Payload saving on a contiguous slice of %d traces, to show what compression alone would recover:" % comp["traces"], "",
          "| Layout | Size | vs raw |", "|---|---|---|"]
    for key, label in (("raw", "Raw payloads"), ("baseline_zlib", "Baseline: each payload zlib"),
                       ("sorted_long_window", "Baseline sorted by trace, 2 MiB-window compressor"),
                       ("dedup_zlib", "Lake: distinct messages, each zlib"),
                       ("dedup_long_window", "Lake: distinct messages, 2 MiB-window compressor")):
        L.append("| %s | %s | %.1fx |" % (label, mb(comp[key]), comp["raw"] / comp[key]))
    L += ["", "## Queries", "",
          "| Query | Engine | p50 ms | p95 ms | Segments read | Rows read | Bytes read | Postings read |",
          "|---|---|---|---|---|---|---|---|"]
    for title, variants in R.items():
        for label, r in variants.items():
            L.append("| %s | %s | %.3f | %.3f | %s | %s | %s | %s |" % (
                title, label, r["p50"], r["p95"], num(r["segs"]), num(r["rows"]), num(r["bytes"]),
                num(r["postings"]) if r["postings"] else "-"))
    L += ["", "Average result sizes: rare filter %.1f runs, customer filter %.1f runs, rare term %.1f threads, "
          "common term %.0f threads." % (hits["rare_filter"], hits["customer"],
                                         hits["rare_term_threads"], hits["common_term_threads"]),
          "", "Ingest wall time (not a fair throughput comparison; both are single-threaded Python): "
          "lake %.0fs, baseline %.0fs." % (ingest["lake"], ingest["baseline"]), ""]
    with open(os.path.join(a.out, "results.md"), "w") as f:
        f.write("\n".join(L))
    print("\n".join(L))
    lake.close()
    base.close()


if __name__ == "__main__":
    main()
