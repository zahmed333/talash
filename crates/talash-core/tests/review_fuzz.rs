//! Review: a small-scale interleaving fuzzer. Hand-rolled events (trace ids
//! shared across projects, continuations of sealed traces, late and repeated
//! ends, long silences) mixed with jobs held and finished out of order,
//! failing jobs, flushes, compact_all and restarts. Every step is checked
//! against the oracle.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use talash_core::{Config, Done, Job, Lake, PlainText};
use talash_gen::Oracle;
use talash_types::util::Rng;
use talash_types::{
    BlobStore, Event, Feedback, Filter, Id, MemStore, NumField, RunEnd, RunKind, RunStart, Stats, Status,
    TraceEngine, Value,
};

struct Flaky {
    inner: MemStore,
    fail: AtomicBool,
}

impl BlobStore for Flaky {
    fn put(&self, name: &str, data: &[u8]) -> talash_types::Result<()> {
        if name.starts_with("seg/") && self.fail.load(Ordering::Relaxed) {
            return Err(talash_types::Error::Io(std::io::Error::other("disk full")));
        }
        self.inner.put(name, data)
    }
    fn get(&self, name: &str) -> talash_types::Result<Arc<dyn talash_types::Blob>> {
        self.inner.get(name)
    }
    fn list(&self, prefix: &str) -> talash_types::Result<Vec<String>> {
        self.inner.list(prefix)
    }
    fn delete(&self, name: &str) -> talash_types::Result<()> {
        self.inner.delete(name)
    }
    fn size(&self, name: &str) -> talash_types::Result<u64> {
        self.inner.size(name)
    }
}

const PROJECTS: [&str; 2] = ["pa", "pb"];

fn cfg(seed: u64) -> Config {
    Config {
        segment_rows: 2 + (seed % 4) as usize,
        timeout_micros: 1_000,
        expire_every: 1 + seed % 3,
        max_mem_rows: 40,
        inline_jobs: false,
        max_frozen: 2,
        compaction: true,
        compact_fanin: 2,
        compact_max_rows: 30,
        ..Default::default()
    }
}

struct TraceInfo {
    project: usize,
    id: Id,
    runs: Vec<Id>,
}

fn filters(p: &str) -> Vec<Filter> {
    let f = || Filter::new(p);
    vec![
        f(),
        f().eq("status", "open"),
        f().eq("status", "success"),
        f().eq("status", "error"),
        f().eq("kind", "llm"),
        f().eq("env", "x"),
        f().eq("env", "x").eq("status", "error"),
        f().eq("env", "y").eq("status", "open"),
        f().eq("name", "n1").eq("kind", "tool"),
        f().eq("tag", "t").eq("status", "success"),
        f().time(1_000, 6_000),
        f().time(2_000, 9_000).eq("status", "error"),
        f().range(NumField::Tokens, 1, 50),
        f().range(NumField::LatencyMicros, 0, 300).eq("env", "y"),
        f().eq("status", "open").range(NumField::Tokens, 0, 0),
    ]
}

fn check(lake: &Lake<PlainText>, oracle: &Oracle, traces: &[TraceInfo], payload: bool, label: &str) {
    let mut st = Stats::default();
    for p in PROJECTS {
        for f in filters(p) {
            for k in [1, 3, 1000] {
                assert_eq!(lake.top_runs(&f, k, &mut st), oracle.top_runs(&f, k, &mut st), "{label}: top {k} {f:?}");
            }
            assert_eq!(lake.aggregate(&f, &mut st), oracle.aggregate(&f, &mut st), "{label}: agg {f:?}");
        }
        for max in [0.3, 1.0] {
            assert_eq!(
                lake.feedback(p, "fb", max, 20, &mut st),
                oracle.feedback(p, "fb", max, 20, &mut st),
                "{label}: feedback {p}"
            );
        }
    }
    for t in traces {
        for p in PROJECTS {
            assert_eq!(
                lake.trace(p, t.id, payload, &mut st),
                oracle.trace(p, t.id, payload, &mut st),
                "{label}: trace {} in {p}",
                t.id
            );
        }
    }
}

fn run_seed(seed: u64, steps: usize, crash_at: Option<usize>) {
    let mut rng = Rng::new(seed);
    let store = Arc::new(Flaky { inner: MemStore::new(), fail: AtomicBool::new(false) });
    let mut lake: Lake<PlainText> = Lake::open(store.clone(), cfg(seed)).unwrap();
    let mut oracle = Oracle::default();
    let mut traces: Vec<TraceInfo> = Vec::new();
    let mut open: Vec<(Id, Id, usize)> = Vec::new(); // run, trace, project
    let mut ended: Vec<Event> = Vec::new();
    let mut held_jobs: Vec<Job> = Vec::new();
    let mut held_done: Vec<Done> = Vec::new();
    let mut now: u64 = 1_000;
    let mut next_run: Id = 1;
    let mut log: Vec<String> = Vec::new();
    // PlainText keeps messages in memory only, so payloads are not comparable after a restart.
    let mut restarted = false;

    for step in 0..steps {
        let label = format!("seed {seed} step {step}");
        if crash_at == Some(step) {
            // Crash: whatever was installed but not committed, held, or unsealed is gone.
            drop(held_jobs);
            drop(held_done);
            drop(lake);
            let a: Lake<PlainText> = Lake::open(store.clone(), cfg(seed)).unwrap();
            assert_eq!(store.inner.list("seg/").unwrap().len(), a.segment_count(), "{label}: orphans after crash");
            let b: Lake<PlainText> = Lake::open(store.clone(), cfg(seed)).unwrap();
            let mut st = Stats::default();
            for p in PROJECTS {
                for f in filters(p) {
                    assert_eq!(a.top_runs(&f, 1000, &mut st), b.top_runs(&f, 1000, &mut st), "{label}");
                    assert_eq!(a.aggregate(&f, &mut st), b.aggregate(&f, &mut st), "{label}");
                }
                let all = Filter::new(p);
                assert!(a.aggregate(&all, &mut st).count <= oracle.aggregate(&all, &mut st).count, "{label}");
                for t in &traces {
                    let _ = a.trace(p, t.id, false, &mut st);
                }
            }
            return;
        }
        let r = rng.below(100);
        let mut ev: Option<Event> = None;
        if r < 22 {
            // New trace (trace ids drawn from a small pool so they repeat across projects).
            let project = rng.below(2) as usize;
            let id = 1000 + rng.below(12) as Id;
            let run = next_run;
            next_run += 1;
            now += rng.range(1, 60);
            traces.push(TraceInfo { project, id, runs: vec![run] });
            open.push((run, id, project));
            ev = Some(start(run, id, 0, project, now, &mut rng));
        } else if r < 45 && !traces.is_empty() {
            // Child of an existing trace (maybe long sealed).
            let ti = rng.below(traces.len() as u64) as usize;
            let t = &mut traces[ti];
            let parent = t.runs[rng.below(t.runs.len() as u64) as usize];
            let run = next_run;
            next_run += 1;
            now += rng.range(1, 60);
            t.runs.push(run);
            open.push((run, t.id, t.project));
            ev = Some(start(run, t.id, parent, t.project, now, &mut rng));
        } else if r < 75 && !open.is_empty() {
            let i = rng.below(open.len() as u64) as usize;
            let (run, trace, project) = open.swap_remove(i);
            now += rng.range(1, 80);
            let e = Event::End(RunEnd {
                run_id: run,
                trace_id: trace,
                thread_id: 0,
                project: Arc::from(PROJECTS[project]),
                ts: now,
                status: if rng.chance(0.3) { Status::Error } else { Status::Success },
                tokens: rng.below(100) as u32,
                cost_nanos: rng.below(1000),
                outputs: vec![Arc::from(format!("out {run}"))],
            });
            ended.push(e.clone());
            ev = Some(e);
        } else if r < 79 && !ended.is_empty() {
            // A repeated end with different numbers: must be ignored.
            let mut e = ended[rng.below(ended.len() as u64) as usize].clone();
            if let Event::End(x) = &mut e {
                x.tokens += 7;
                x.status = Status::Error;
                x.ts = now;
            }
            ev = Some(e);
        } else if r < 83 && !traces.is_empty() {
            let t = &traces[rng.below(traces.len() as u64) as usize];
            now += 1;
            ev = Some(Event::Feedback(Feedback {
                trace_id: t.id,
                project: Arc::from(PROJECTS[t.project]),
                ts: now,
                key: Arc::from("fb"),
                score: rng.f64(),
            }));
        } else if r < 86 {
            now += rng.range(1_000, 3_000); // silence: traces time out
            // An event to carry the new time in.
            let project = rng.below(2) as usize;
            ev = Some(Event::Feedback(Feedback {
                trace_id: 1,
                project: Arc::from(PROJECTS[project]),
                ts: now,
                key: Arc::from("tick"),
                score: 0.0,
            }));
        } else if r < 93 {
            if let Some(job) = lake.take_job() {
                log.push(format!("take {}", job.kind()));
                if rng.chance(0.5) {
                    held_jobs.push(job);
                } else {
                    let fail = rng.chance(0.15);
                    store.fail.store(fail, Ordering::Relaxed);
                    held_done.push(job.run());
                    store.fail.store(false, Ordering::Relaxed);
                }
            }
        } else if r < 96 {
            if !held_jobs.is_empty() {
                let job = held_jobs.swap_remove(rng.below(held_jobs.len() as u64) as usize);
                let fail = rng.chance(0.15);
                store.fail.store(fail, Ordering::Relaxed);
                held_done.push(job.run());
                store.fail.store(false, Ordering::Relaxed);
            }
            if !held_done.is_empty() {
                let d = held_done.swap_remove(rng.below(held_done.len() as u64) as usize);
                let res = lake.finish_job(d);
                log.push(format!("finish {:?}", res.is_ok()));
            }
        } else if r < 99 && {
            let q = rng.below(20);
            if q < 3 {
                log.push("flush".into());
                lake.flush().unwrap();
            } else if q < 8 {
                log.push("checkpoint".into());
                lake.checkpoint().unwrap();
            } else if q < 10 {
                let res = lake.compact_all();
                log.push(format!("compact_all {:?}", res.is_ok()));
            } else {
                while let Some(job) = lake.take_job() {
                    log.push(format!("take {}", job.kind()));
                    held_jobs.push(job);
                }
            }
            true
        } {
        } else if rng.chance(0.25) {
            // Clean restart: finish everything, seal, reopen.
            for job in held_jobs.drain(..) {
                held_done.push(job.run());
            }
            for d in held_done.drain(..) {
                let _ = lake.finish_job(d);
            }
            while let Some(job) = lake.take_job() {
                let _ = lake.finish_job(job.run());
            }
            lake.seal_all().unwrap();
            drop(lake);
            log.push("reopen".into());
            restarted = true;
            lake = Lake::open(store.clone(), cfg(seed)).unwrap();
            assert_eq!(store.inner.list("seg/").unwrap().len(), lake.segment_count(), "{label}: orphans after reopen");
        }
        if let Some(ev) = ev {
            log.push(format!("{ev:?}").chars().take(160).collect());
            lake.ingest(&ev).unwrap();
            oracle.ingest(&ev).unwrap();
        }
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| check(&lake, &oracle, &traces, !restarted, &label)));
        if let Err(e) = res {
            let tail: Vec<&String> = log.iter().rev().take(25).collect();
            eprintln!("last ops (newest first): {tail:#?}");
            std::panic::resume_unwind(e);
        }
    }
    if std::env::var("REVIEW_VERBOSE").is_ok() {
        let n = |k: &str| log.iter().filter(|l| l.starts_with(k)).count();
        eprintln!(
            "seed {seed}: late {:?} segs {} patches {} levels {:?} take {} compact-takes {} fails {} reopen {}",
            lake.late_counts(),
            lake.segment_count(),
            lake.patch_count(),
            lake.levels(),
            n("take"),
            n("take compact"),
            n("finish false"),
            n("reopen")
        );
    }
}

fn start(run: Id, trace: Id, parent: Id, project: usize, ts: u64, rng: &mut Rng) -> Event {
    let kinds = [RunKind::Chain, RunKind::Llm, RunKind::Tool];
    Event::Start(RunStart {
        run_id: run,
        trace_id: trace,
        parent_id: parent,
        thread_id: 0,
        project: Arc::from(PROJECTS[project]),
        ts,
        kind: kinds[rng.below(3) as usize],
        name: Arc::from(if rng.chance(0.5) { "n1" } else { "n2" }),
        attrs: vec![(Arc::from("env"), Value::str(if rng.chance(0.5) { "x" } else { "y" }))],
        tags: if rng.chance(0.3) { vec![Arc::from("t")] } else { vec![] },
        inputs: vec![Arc::from(format!("in {run}"))],
    })
}

#[test]
fn fuzz_interleavings() {
    let seeds: u64 = std::env::var("REVIEW_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(40);
    for seed in 0..seeds {
        run_seed(seed, 1500, None);
    }
}

#[test]
fn fuzz_crash_points() {
    let seeds: u64 = std::env::var("REVIEW_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(40);
    for seed in 0..seeds {
        for crash in [97, 401, 777, 1203] {
            run_seed(seed, 1500, Some((crash + seed as usize * 13) % 1500));
        }
    }
}
