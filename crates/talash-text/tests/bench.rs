//! Release-mode micro-benchmark:
//! `cargo test -p talash-text --release --test bench -- --ignored --nocapture`
//!
//! 200 threads x 40 model calls, round-robin across threads. Each call's input
//! is the thread's whole history (system prompt, then ~1 KB messages); its
//! output is a one-message list that joins the history.

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use talash_text::{Config, Store};
use talash_types::util::{for_each_token, hash128_seed, Rng};
use talash_types::{BlobStore, Id, ListRef, MemStore, Stats, TextStore};

const THREADS: usize = 200;
const CALLS: usize = 40;

type Call = (usize, Vec<Arc<str>>, Arc<str>);

fn word(rng: &mut Rng, vocab: &[String]) -> String {
    // Roughly Zipfian: low indexes are common.
    let i = ((vocab.len() as f64).powf(rng.f64()) as usize).saturating_sub(1);
    vocab[i.min(vocab.len() - 1)].clone()
}

fn message(rng: &mut Rng, vocab: &[String], tag: &str) -> Arc<str> {
    let target = 700 + rng.below(700) as usize;
    let mut s = String::with_capacity(target + 64);
    s.push_str(tag);
    while s.len() < target {
        if rng.chance(0.1) {
            s.push_str(&format!(" 0x{:012x}", rng.next_u64() & 0xffff_ffff_ffff));
        } else {
            s.push(' ');
            s.push_str(&word(rng, vocab));
        }
        if rng.chance(0.08) {
            s.push_str(".\n");
        }
    }
    Arc::from(s)
}

fn thread_id(t: usize) -> Id {
    1000 + t as Id
}

#[allow(clippy::needless_range_loop)]
fn workload() -> (Vec<Call>, u64, String) {
    let mut rng = Rng::new(42);
    let vocab: Vec<String> = (0..20_000)
        .map(|i| {
            let len = 2 + (i % 9);
            (0..len).map(|_| (b'a' + rng.below(26) as u8) as char).collect()
        })
        .collect();
    let system: Arc<str> = Arc::from("You are a coding agent. Use the tools provided. sysprompt");
    let mut hist: Vec<Vec<Arc<str>>> = (0..THREADS).map(|_| vec![system.clone()]).collect();
    let mut calls = Vec::with_capacity(THREADS * CALLS);
    let mut raw = 0u64;
    for c in 0..CALLS {
        for t in 0..THREADS {
            let tag = if c == 0 { format!("rare{t}") } else { String::new() };
            hist[t].push(message(&mut rng, &vocab, &tag));
            let out = message(&mut rng, &vocab, "");
            raw += hist[t].iter().map(|m| m.len() as u64).sum::<u64>() + out.len() as u64;
            calls.push((t, hist[t].clone(), out.clone()));
            hist[t].push(out);
        }
    }
    (calls, raw, vocab[0].clone())
}

fn ingest(cfg: &Config, calls: &[Call]) -> (Arc<dyn BlobStore>, Store, Vec<ListRef>, f64) {
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut s = Store::open_with(store.clone(), "bench", cfg.clone()).unwrap();
    let mut refs = Vec::with_capacity(calls.len() * 2);
    let t0 = Instant::now();
    for (t, input, out) in calls {
        refs.push(s.put_list(input, thread_id(*t)));
        refs.push(s.put_list(std::slice::from_ref(out), thread_id(*t)));
    }
    (store, s, refs, t0.elapsed().as_secs_f64())
}

fn run(name: &str, cfg: Config, calls: &[Call], raw: u64, common: &str) {
    // Best of three fresh ingests, to damp machine noise.
    let mut best = None;
    for _ in 0..3 {
        let r = ingest(&cfg, calls);
        if best.as_ref().is_none_or(|b: &(_, _, _, f64)| r.3 < b.3) {
            best = Some(r);
        }
    }
    let (store, mut s, refs, put) = best.unwrap();

    let tk = Instant::now();
    for (i, (t, input, _)) in calls.iter().enumerate() {
        assert_eq!(s.put_list(input, thread_id(*t)), refs[i * 2]);
    }
    let reput = tk.elapsed().as_secs_f64();
    let in_msgs: usize = calls.iter().map(|c| c.1.len()).sum();

    let t1 = Instant::now();
    s.flush().unwrap();
    let flush = t1.elapsed().as_secs_f64();
    let (body, index) = s.sizes();

    let mut rng = Rng::new(9);
    let n = s.msg_count() as u32;
    let mut st = Stats::default();
    let mut buf = Vec::new();
    let reps = 100_000;
    let t2 = Instant::now();
    for _ in 0..reps {
        buf.clear();
        s.get(rng.below(n as u64) as u32, &mut buf, &mut st).unwrap();
        black_box(&buf);
    }
    let get_rand = t2.elapsed().as_secs_f64() / reps as f64;
    // A trace load: every message of each thread's last input list.
    let mut ids = Vec::new();
    let mut tst = Stats::default();
    let mut loaded = 0;
    let t3 = Instant::now();
    for r in refs.iter().rev().skip(1).step_by(2).take(THREADS) {
        ids.clear();
        s.read_list(*r, &mut ids);
        for &id in &ids {
            buf.clear();
            s.get(id, &mut buf, &mut tst).unwrap();
            loaded += 1;
        }
    }
    let get_trace = t3.elapsed().as_secs_f64() / loaded as f64;

    let mut out = Vec::new();
    let mut time_search = |term: &str| {
        let reps = 2000;
        let mut st = Stats::default();
        let t = Instant::now();
        for _ in 0..reps {
            out.clear();
            s.search(term, &mut out, &mut st);
        }
        (t.elapsed().as_secs_f64() / reps as f64, out.len(), st.postings / reps)
    };
    let (rare_t, rare_n, _) = time_search("rare17");
    let (com_t, com_n, com_p) = time_search(common);
    assert_eq!(rare_n, 1);
    assert_eq!(com_n, THREADS);

    let t4 = Instant::now();
    let s2 = Store::open_with(store, "bench", cfg).unwrap();
    let reopen = t4.elapsed().as_secs_f64();
    assert_eq!(s2.msg_count(), s.msg_count());

    let mb = raw as f64 / 1e6;
    let distinct: f64 = (0..n).map(|i| s.msg_len(i) as f64).sum();
    println!("== {name}");
    println!("put_list   {:.0} MB/s raw, {:.0} calls/s ({:.0} ms)", mb / put, calls.len() as f64 / put, put * 1e3);
    println!("re-put     {:.0} ns/msg with every message known", reput * 1e9 / in_msgs as f64);
    println!("flush      {:.1} ms, reopen {:.1} ms", flush * 1e3, reopen * 1e3);
    println!(
        "get        random {:.2} us, trace load {:.2} us/msg ({:.1} KB compressed read per trace)",
        get_rand * 1e6,
        get_trace * 1e6,
        tst.bytes as f64 / THREADS as f64 / 1e3
    );
    println!("search     rare {:.2} us, common {:.1} us ({com_p} postings)", rare_t * 1e6, com_t * 1e6);
    println!(
        "stored     body {:.2} MB ({:.2} of distinct) + index {:.2} MB = {:.2}% of {:.0} MB raw",
        body as f64 / 1e6,
        body as f64 / distinct,
        index as f64 / 1e6,
        (body + index) as f64 / raw as f64 * 100.0,
        mb
    );
}

#[test]
#[ignore]
fn bench_put_get_search() {
    let (calls, raw, common) = workload();
    let in_msgs: usize = calls.iter().map(|c| c.1.len()).sum();
    let in_mb = calls.iter().map(|c| c.1.iter().map(|m| m.len()).sum::<usize>()).sum::<usize>() as f64 / 1e6;

    // Reference costs: hashing every input message, and tokenizing and
    // compressing every distinct message.
    let th = Instant::now();
    let mut acc = 0u128;
    for (_, input, _) in &calls {
        for m in input {
            acc ^= hash128_seed(m.as_bytes(), 7);
        }
    }
    black_box(acc);
    let hash_only = th.elapsed().as_secs_f64();
    let mut distinct: Vec<Arc<str>> = Vec::new();
    for (_, input, out) in &calls {
        distinct.push(input.last().unwrap().clone());
        distinct.push(out.clone());
    }
    let tt = Instant::now();
    let mut ntok = 0usize;
    let mut tb = String::new();
    for m in &distinct {
        for_each_token(m, &mut tb, |t| {
            ntok += 1;
            black_box(t);
        });
    }
    let tok_only = tt.elapsed().as_secs_f64();
    let all: Vec<u8> = distinct.iter().flat_map(|m| m.as_bytes().iter().copied()).collect();
    let tz = Instant::now();
    let zlen: usize = all.chunks(64 << 10).map(|b| lz4_flex::block::compress(b).len()).sum();
    let lz_only = tz.elapsed().as_secs_f64();
    black_box(zlen);
    println!(
        "workload   {} calls, {} input msgs ({:.0} MB), {} distinct msgs, {} tokens",
        calls.len(),
        in_msgs,
        in_mb,
        distinct.len() + 1,
        ntok
    );
    println!(
        "reference  hash all inputs {:.0} ms ({:.0} ns/msg), tokenize distinct {:.0} ms, lz4 distinct {:.0} ms",
        hash_only * 1e3,
        hash_only * 1e9 / in_msgs as f64,
        tok_only * 1e3,
        lz_only * 1e3
    );

    let d = Config::default();
    let only = std::env::var("TL_BENCH_CFG").ok();
    let run = |name: &str, cfg: Config, calls: &[Call], raw: u64, common: &str| {
        if only.as_deref().is_none_or(|o| name.contains(o)) {
            run(name, cfg, calls, raw, common)
        }
    };
    run("per-thread blocks, 1 MB budget (default)", d.clone(), &calls, raw, &common);
    run("single shared open block (open_blocks = 1)", Config { open_blocks: 1, ..d.clone() }, &calls, raw, &common);
    run("per-thread blocks, 4 MB budget", Config { open_bytes: 4 << 20, ..d.clone() }, &calls, raw, &common);
    run("per-thread blocks, 16 MB budget", Config { open_bytes: 16 << 20, ..d.clone() }, &calls, raw, &common);
    run("default, 2048-message index chunks (8 sealed)", Config { chunk_size: 2048, ..d.clone() }, &calls, raw, &common);
}

// ---- latency, flush, open and blob-count benchmarks ----
//
// `cargo test -p talash-text --release --test bench -- --ignored --nocapture latency`
// (or `flush_open`, `blob_count`). They stream the same kind of workload
// without holding it all in memory, so they can seal several 65,536-message
// index chunks.

/// Round-robin threads; each conversation restarts after `CALLS` calls.
struct Stream {
    rng: Rng,
    vocab: Vec<String>,
    system: Arc<str>,
    hist: Vec<Vec<Arc<str>>>,
    t: usize,
    out_next: bool,
    msgs: usize,
}

impl Stream {
    fn new(threads: usize) -> Stream {
        let mut rng = Rng::new(42);
        let vocab: Vec<String> = (0..20_000)
            .map(|i| {
                let len = 2 + (i % 9);
                (0..len).map(|_| (b'a' + rng.below(26) as u8) as char).collect()
            })
            .collect();
        let system: Arc<str> = Arc::from("You are a coding agent. Use the tools provided. sysprompt");
        Stream { rng, vocab, hist: vec![vec![system.clone()]; threads], system, t: 0, out_next: false, msgs: 1 }
    }

    /// The next `put_list` call: (thread, list). Adds one new message.
    fn next_call(&mut self) -> (Id, &[Arc<str>]) {
        let t = self.t;
        if !self.out_next && self.hist[t].len() > 2 * CALLS {
            self.hist[t] = vec![self.system.clone()];
        }
        let m = message(&mut self.rng, &self.vocab, "");
        self.msgs += 1;
        self.hist[t].push(m);
        let n = self.hist[t].len();
        if self.out_next {
            self.out_next = false;
            self.t = (t + 1) % self.hist.len();
            (thread_id(t), &self.hist[t][n - 1..])
        } else {
            self.out_next = true;
            (thread_id(t), &self.hist[t][..])
        }
    }
}

fn pct(sorted: &[u64], p: f64) -> u64 {
    sorted[((sorted.len() as f64 * p) as usize).min(sorted.len() - 1)]
}

/// Ingest `n` messages; returns sorted put_list latencies (ns), the slowest
/// finish_job (ns), flush times (ns) and the store.
fn latency_run(n: usize, jobs: bool) -> (Vec<u64>, u64, Vec<u64>, Store) {
    use std::sync::mpsc;
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut s = Store::open_with(store, "bench", Config::default()).unwrap();
    let mut g = Stream::new(THREADS);
    let (job_tx, job_rx) = mpsc::channel::<talash_types::TextJob>();
    let (done_tx, done_rx) = mpsc::channel::<talash_types::TextDone>();
    let worker = std::thread::spawn(move || {
        for j in job_rx {
            if done_tx.send(j()).is_err() {
                break;
            }
        }
    });
    let mut lat = Vec::with_capacity(n);
    let mut flushes = Vec::new();
    let mut finish_max = 0u64;
    let mut calls = 0usize;
    while g.msgs < n {
        let (tid, list) = g.next_call();
        let t0 = Instant::now();
        black_box(s.put_list(list, tid));
        lat.push(t0.elapsed().as_nanos() as u64);
        calls += 1;
        if jobs {
            while let Some(j) = s.take_job() {
                job_tx.send(j).unwrap();
            }
            while let Ok(d) = done_rx.try_recv() {
                let t1 = Instant::now();
                s.finish_job(d).unwrap();
                finish_max = finish_max.max(t1.elapsed().as_nanos() as u64);
            }
        }
        // A commit every ~1,000 new messages, as the engine flushes at commits.
        if calls.is_multiple_of(2000) {
            let t1 = Instant::now();
            s.flush().unwrap();
            flushes.push(t1.elapsed().as_nanos() as u64);
        }
    }
    drop(job_tx);
    if jobs {
        // Let the worker drain, then install what it built.
        for d in done_rx.iter() {
            s.finish_job(d).unwrap();
        }
    }
    worker.join().unwrap();
    lat.sort_unstable();
    flushes.sort_unstable();
    (lat, finish_max, flushes, s)
}

#[test]
#[ignore]
fn bench_latency() {
    // Enough distinct messages to seal at least 3 default (65,536) chunks.
    let n = 4 * 65_536 + 10_000;
    let runs: usize = std::env::var("TL_BENCH_RUNS").ok().and_then(|v| v.parse().ok()).unwrap_or(3);
    for jobs in [true, false] {
        for r in 0..runs {
            let t = Instant::now();
            let (lat, fin, fl, s) = latency_run(n, jobs);
            let total = t.elapsed().as_secs_f64();
            println!(
                "latency jobs={} run {r}: {} calls, {} msgs, p50 {:.1} us, p99.9 {:.0} us, p99.99 {:.0} us, max {:.2} ms; \
                 finish_job max {:.0} us; flush p50 {:.2} ms max {:.2} ms; total {:.1} s",
                if jobs { "worker" } else { "never" },
                lat.len(),
                s.msg_count(),
                pct(&lat, 0.5) as f64 / 1e3,
                pct(&lat, 0.999) as f64 / 1e3,
                pct(&lat, 0.9999) as f64 / 1e3,
                *lat.last().unwrap() as f64 / 1e6,
                fin as f64 / 1e3,
                pct(&fl, 0.5) as f64 / 1e6,
                *fl.last().unwrap() as f64 / 1e6,
                total
            );
        }
    }
}

/// The slowest `put_list` calls with where they happened, to find their cause.
#[test]
#[ignore]
fn bench_spikes() {
    let n: usize = std::env::var("TL_SPIKE_MSGS").ok().and_then(|v| v.parse().ok()).unwrap_or(300_000);
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut s = Store::open_with(store, "bench", Config::default()).unwrap();
    let mut g = Stream::new(THREADS);
    let mut rec = Vec::new();
    let mut ctl = Vec::new();
    while g.msgs < n {
        let (tid, list) = g.next_call();
        let len = list.len();
        let before = s.msg_count();
        let t0 = Instant::now();
        black_box(s.put_list(list, tid));
        let dt = t0.elapsed().as_nanos() as u64;
        rec.push((dt, before, s.msg_count() - before, len));
        // Control: the same call again does the same hashing and lookups but
        // stores nothing, so its tail is machine noise.
        let t0 = Instant::now();
        black_box(s.put_list(list, tid));
        ctl.push(t0.elapsed().as_nanos() as u64);
        while let Some(j) = s.take_job() {
            let d = j();
            s.finish_job(d).unwrap();
        }
    }
    ctl.sort_unstable();
    let mut lat: Vec<u64> = rec.iter().map(|r| r.0).collect();
    lat.sort_unstable();
    for (name, v) in [("put_list", &lat), ("re-put (control)", &ctl)] {
        println!(
            "{name}: p99.9 {:.0} us, p99.99 {:.0} us, max {:.0} us, calls > 1 ms: {}",
            pct(v, 0.999) as f64 / 1e3,
            pct(v, 0.9999) as f64 / 1e3,
            *v.last().unwrap() as f64 / 1e3,
            v.iter().filter(|&&x| x > 1_000_000).count()
        );
    }
    rec.sort_unstable_by_key(|r| std::cmp::Reverse(r.0));
    for r in rec.iter().take(15) {
        println!("{:>8.0} us  msgs {:>7} (+{}) list {}  msgs%16384={} msgs%65536={}", r.0 as f64 / 1e3, r.1, r.2, r.3, r.1 % 16384, r.1 % 65536);
    }
}

/// Search at engine scale: one term with >= 100K postings over several built
/// chunks and a partly full open chunk, returning thousands of threads.
/// `TL_SEARCH_SHARED=1` also re-puts histories under sub-agent threads, so
/// many messages belong to more than one thread.
#[test]
#[ignore]
fn bench_search_scale() {
    let shared = std::env::var("TL_SEARCH_SHARED").is_ok_and(|v| v == "1");
    for (convs, n) in [(6_000usize, 170_000usize), (12_000, 340_000)] {
        let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
        let mut s = Store::open_with(store, "bench", Config::default()).unwrap();
        let mut g = Stream::new(convs);
        let mut calls = 0u64;
        while g.msgs < n {
            let (tid, list) = g.next_call();
            s.put_list(list, tid);
            calls += 1;
            if shared && calls.is_multiple_of(7) && list.len() > 3 {
                // A sub-agent sees a prefix of its parent's history.
                let sub = tid + 1_000_000;
                s.put_list(&list[..list.len() / 2], sub);
            }
            while let Some(j) = s.take_job() {
                let d = j();
                s.finish_job(d).unwrap();
            }
        }
        s.flush().unwrap();
        let vocab = &g.vocab;
        let mut out = Vec::new();
        let mut time = |term: &str, reps: usize| {
            let mut ts = Vec::with_capacity(reps);
            let mut st = Stats::default();
            for _ in 0..reps {
                out.clear();
                st = Stats::default();
                let t = Instant::now();
                s.search(term, &mut out, &mut st);
                ts.push(t.elapsed().as_nanos() as u64);
            }
            ts.sort_unstable();
            (ts[reps / 2], st.postings, out.len())
        };
        let (c_ns, c_p, c_n) = time(&vocab[0], 300);
        let (r_ns, r_p, r_n) = time(&vocab[15_000], 20_000);
        println!(
            "{convs} convs, {} msgs (shared={shared}): common {:.0} us, {c_p} postings, {c_n} threads, {:.2} ns/posting; \
             rare {:.2} us, {r_p} postings, {r_n} threads, {:.2} ns/posting",
            s.msg_count(),
            c_ns as f64 / 1e3,
            c_ns as f64 / c_p as f64,
            r_ns as f64 / 1e3,
            r_ns as f64 / r_p.max(1) as f64,
        );
    }
}

#[test]
#[ignore]
fn bench_flush_open() {
    // Jobs run inline as soon as offered, so only the flush itself is timed.
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut s = Store::open_with(store.clone(), "bench", Config::default()).unwrap();
    let mut g = Stream::new(THREADS);
    let ingest = |s: &mut Store, g: &mut Stream, upto: usize| {
        while g.msgs < upto {
            let (tid, list) = g.next_call();
            s.put_list(list, tid);
            while let Some(j) = s.take_job() {
                let d = j();
                s.finish_job(d).unwrap();
            }
        }
    };
    for size in [10_000usize, 30_000, 60_000, 100_000, 200_000] {
        ingest(&mut s, &mut g, size);
        s.flush().unwrap();
        let mut fl = Vec::new();
        for _ in 0..3 {
            let to = g.msgs + 1000;
            ingest(&mut s, &mut g, to);
            let t = Instant::now();
            s.flush().unwrap();
            fl.push(t.elapsed().as_secs_f64() * 1e3);
        }
        let mut op = Vec::new();
        for _ in 0..3 {
            let t = Instant::now();
            let s2 = Store::open_with(store.clone(), "bench", Config::default()).unwrap();
            op.push(t.elapsed().as_secs_f64() * 1e3);
            assert_eq!(s2.msg_count(), s.msg_count());
        }
        let blobs = store.list("bench/").unwrap().len();
        println!(
            "store {:>7} msgs: flush after 1,000 new msgs {:?} ms; open {:?} ms; {} blobs",
            s.msg_count(),
            fl.iter().map(|x| (x * 100.0).round() / 100.0).collect::<Vec<_>>(),
            op.iter().map(|x| (x * 10.0).round() / 10.0).collect::<Vec<_>>(),
            blobs
        );
    }
}

#[test]
#[ignore]
fn bench_blob_count() {
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut s = Store::open_with(store.clone(), "bench", Config::default()).unwrap();
    let mut g = Stream::new(THREADS);
    for f in 1..=200 {
        let to = g.msgs + 50;
        while g.msgs < to {
            let (tid, list) = g.next_call();
            s.put_list(list, tid);
            while let Some(j) = s.take_job() {
                let d = j();
                s.finish_job(d).unwrap();
            }
        }
        s.flush().unwrap();
        if f % 50 == 0 {
            let t = Instant::now();
            let s2 = Store::open_with(store.clone(), "bench", Config::default()).unwrap();
            let open = t.elapsed().as_secs_f64() * 1e3;
            assert_eq!(s2.msg_count(), s.msg_count());
            let names = store.list("bench/").unwrap();
            let kinds: Vec<(char, usize)> = ['m', 'r', 'b', 't', 'c', 'p']
                .iter()
                .map(|&k| (k, names.iter().filter(|n| n.as_bytes()[6] == k as u8).count()))
                .collect();
            println!("after {f} flushes: {} blobs {:?}, open {:.1} ms", names.len(), kinds, open);
        }
    }
}
