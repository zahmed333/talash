//! The lake must return exactly what the brute-force oracle returns, at every
//! point in the stream. Crash and late-end rates are turned up and segments
//! are kept small so timeouts, forced seals, patches and multi-segment queries
//! are all exercised.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use talash_core::{Config, Done, Job, Lake, PlainText};
use talash_gen::{generate, GenConfig, GenInfo, Oracle};
use talash_types::util::Rng;
use talash_types::{BlobStore, Event, Filter, FsStore, Id, MemStore, NumField, Stats, TextStore, TraceEngine, Value};

fn filters(project: &str, info: &GenInfo, rng: &mut Rng, t0: u64, t1: u64) -> Vec<Filter> {
    let f = || Filter::new(project);
    let from = rng.range(t0, t1);
    let mut v = vec![
        f(),
        f().eq("kind", "llm"),
        f().eq("status", "error"),
        f().eq("status", "open"),
        f().eq("status", "success").eq("env", "staging"),
        f().eq("status", "error").eq("kind", "tool"),
        f().eq("model", "tiny-rare"),
        f().eq("tag", "vip"),
        f().eq("tag", "beta").eq("status", "error"),
        f().eq("name", "shell"),
        f().eq("name", "agent").eq("status", "success"),
        f().eq("model", "nope"),
        f().eq("no_such_key", "x"),
        f().eq("status", "bogus"),
        f().eq("status", "open").eq("status", "error"),
        f().eq("status", "error").eq("status", "error"),
        f().eq_value("model", Value::Int(3)),
        f().time(from, from + 3_600_000_000),
        f().time(from, from + 900_000_000).eq("kind", "tool"),
        f().range(NumField::LatencyMicros, 5_000_000, u64::MAX),
        f().range(NumField::LatencyMicros, 0, 200_000).eq("status", "success"),
        f().range(NumField::Tokens, 1, 400).eq("kind", "llm"),
        f().range(NumField::Tokens, 0, 0),
        f().range(NumField::CostNanos, 1_000_000, u64::MAX).eq("status", "error"),
        f().eq("status", "open").range(NumField::Tokens, 0, 10),
    ];
    for _ in 0..3 {
        let m = &info.models[rng.below(info.models.len() as u64) as usize];
        v.push(f().eq("model", m).eq("status", "success"));
    }
    v
}

fn check<T: TextStore>(lake: &Lake<T>, oracle: &Oracle, events: &[Event], info: &GenInfo, seed: u64, label: &str) {
    let mut rng = Rng::new(seed);
    let mut st = Stats::default();
    let (t0, t1) = (events[0].ts(), events[events.len() - 1].ts() + 1);
    let mut nonempty = 0;
    for project in info.projects.iter().map(String::as_str).chain(["no-such-project"]) {
        for f in filters(project, info, &mut rng, t0, t1) {
            for k in [1, 20, 5000] {
                let want = oracle.top_runs(&f, k, &mut st);
                nonempty += !want.is_empty() as u32;
                assert_eq!(lake.top_runs(&f, k, &mut st), want, "{label}: top_runs k={k} {f:?}");
            }
            assert_eq!(lake.aggregate(&f, &mut st), oracle.aggregate(&f, &mut st), "{label}: aggregate {f:?}");
        }
        for max in [0.0, 0.5, 1.0] {
            for k in [1, 50] {
                assert_eq!(
                    lake.feedback(project, "user_score", max, k, &mut st),
                    oracle.feedback(project, "user_score", max, k, &mut st),
                    "{label}: feedback {project} {max} {k}"
                );
            }
        }
        assert!(lake.feedback(project, "other_key", 1.0, 5, &mut st).is_empty());
    }
    assert!(nonempty > 100, "{label}: too few non-empty results ({nonempty})");

    // Every customer of a sample of runs, and every trace seen so far.
    let mut traces: Vec<(Arc<str>, Id)> = Vec::new();
    for ev in events {
        if let Event::Start(s) = ev {
            if s.parent_id == 0 {
                traces.push((s.project.clone(), s.trace_id));
            }
            if rng.chance(0.01) {
                if let Some((_, c)) = s.attrs.iter().find(|(k, _)| &**k == "customer") {
                    let f = Filter::new(&s.project).eq_value("customer", c.clone());
                    assert_eq!(lake.top_runs(&f, 20, &mut st), oracle.top_runs(&f, 20, &mut st), "{label}: {f:?}");
                    assert_eq!(lake.aggregate(&f, &mut st), oracle.aggregate(&f, &mut st), "{label}: {f:?}");
                }
            }
        }
    }
    for (project, tid) in &traces {
        for payload in [false, true] {
            let want = oracle.trace(project, *tid, payload, &mut st);
            assert!(!want.runs.is_empty());
            assert_eq!(lake.trace(project, *tid, payload, &mut st), want, "{label}: trace {tid} payload={payload}");
        }
    }
    assert!(lake.trace("proj-a", 12345, true, &mut st).runs.is_empty());
    assert!(lake.trace(&traces[0].0, traces[0].1, false, &mut Stats::default()).runs.len() > 0);

    let terms = info.needles.iter().chain(&info.vocab[..3]).chain(&info.vocab[3000..3010]);
    for term in terms.map(String::as_str).chain(["absentterm"]) {
        for project in &info.projects[..3] {
            assert_eq!(
                lake.search(project, term, &mut st),
                oracle.search(project, term, &mut st),
                "{label}: search {project} {term}"
            );
        }
    }
}

/// How background work gets done in a test.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Mode {
    /// Jobs run inside `ingest` (the default), compaction included.
    Inline,
    /// As `Inline` but with compaction off, so segments and patches pile up.
    InlineNoCompaction,
    /// Jobs are taken at once but their results are installed much later and
    /// in random order, as if a slow worker pool were running them.
    Delayed,
    /// Nobody ever takes a job; the lake must fall back to sealing inline.
    Unpumped,
}

fn config(mode: Mode) -> Config {
    Config {
        segment_rows: 700,
        expire_every: 256,
        compact_fanin: 3,
        inline_jobs: matches!(mode, Mode::Inline | Mode::InlineNoCompaction),
        compaction: mode != Mode::InlineNoCompaction,
        ..Default::default()
    }
}

fn workload() -> (Vec<Event>, GenInfo) {
    generate(&GenConfig { threads: 260, seed: 3, p_crash: 0.06, p_late: 0.06, ..Default::default() })
}

/// A lake plus the test's stand-in for a host's worker pool.
struct Harness<T: TextStore> {
    lake: Lake<T>,
    mode: Mode,
    held: Vec<Done>,
    rng: Rng,
    kinds: std::collections::BTreeMap<&'static str, usize>,
}

impl<T: TextStore> Harness<T> {
    fn open(store: Arc<dyn BlobStore>, mode: Mode) -> Harness<T> {
        let lake = Lake::open(store, config(mode)).unwrap();
        Harness { lake, mode, held: Vec::new(), rng: Rng::new(77), kinds: Default::default() }
    }

    fn take_all(&mut self) {
        while let Some(job) = self.lake.take_job() {
            *self.kinds.entry(job.kind()).or_default() += 1;
            self.held.push(job.run());
        }
    }

    fn finish_one(&mut self) {
        if !self.held.is_empty() {
            let i = self.rng.below(self.held.len() as u64) as usize;
            let done = self.held.swap_remove(i);
            self.lake.finish_job(done).unwrap();
        }
    }

    fn ingest(&mut self, ev: &Event) {
        self.lake.ingest(ev).unwrap();
        if self.mode == Mode::Delayed {
            self.take_all();
            if self.rng.chance(0.002) {
                self.finish_one();
            }
        }
    }

    /// Finish everything outstanding, including work that finishing makes ready.
    fn drain(&mut self) {
        if self.mode != Mode::Delayed {
            return;
        }
        loop {
            self.take_all();
            if self.held.is_empty() {
                break;
            }
            self.finish_one();
        }
    }
}

/// Feed the whole stream with checks along the way; optionally drop the lake
/// and reopen it from the blob store at the end.
fn stream_test<T: TextStore>(store: Arc<dyn BlobStore>, mode: Mode, reopen: bool) {
    let (events, info) = workload();
    let mut h: Harness<T> = Harness::open(store.clone(), mode);
    let mut oracle = Oracle::default();
    let checkpoints = [events.len() / 5, events.len() / 2, events.len() * 4 / 5, events.len()];
    let (mut done, mut max_frozen, mut max_level) = (0, 0, 0);
    for (i, &upto) in checkpoints.iter().enumerate() {
        for ev in &events[done..upto] {
            h.ingest(ev);
            oracle.ingest(ev).unwrap();
            max_frozen = max_frozen.max(h.lake.frozen_batches());
        }
        done = upto;
        max_level = max_level.max(h.lake.levels().last().map_or(0, |l| l.0));
        check(&h.lake, &oracle, &events[..upto], &info, 10 + i as u64, &format!("{mode:?} checkpoint {i}"));
        if i == 1 {
            h.lake.flush().unwrap(); // flushing mid-stream must not change answers
            check(&h.lake, &oracle, &events[..upto], &info, 20, &format!("{mode:?} after mid flush"));
        }
    }
    assert!(h.lake.unsealed_rows() > 0, "nothing left open");
    match mode {
        Mode::InlineNoCompaction => {
            assert!(h.lake.segment_count() > 10, "only {} segments", h.lake.segment_count());
            assert!(h.lake.patch_count() > 0, "no late-end patches were created");
            assert_eq!(max_level, 0);
        }
        Mode::Inline => {
            assert!(max_level >= 2, "compaction only reached level {max_level}");
            assert_eq!(max_frozen, 0, "inline mode left a frozen batch behind");
        }
        Mode::Delayed => {
            let (to_frozen, to_compacting) = h.lake.late_counts();
            assert!(max_frozen >= 1, "jobs were never left outstanding");
            assert!(to_frozen > 0, "no end arrived for a run in a frozen batch");
            assert!(to_compacting > 0, "no end arrived for a run in a segment being compacted");
            assert!(h.kinds.get("seal").is_some_and(|&n| n > 5) && h.kinds.get("compact").is_some_and(|&n| n > 1));
        }
        Mode::Unpumped => {
            assert!(max_frozen > 0 && max_frozen <= config(mode).max_frozen + 1, "frozen batches: {max_frozen}");
            assert!(h.lake.segment_count() > 5);
        }
    }

    h.drain();
    check(&h.lake, &oracle, &events, &info, 29, &format!("{mode:?} drained"));
    h.lake.flush().unwrap();
    check(&h.lake, &oracle, &events, &info, 30, &format!("{mode:?} after flush"));
    h.lake.seal_all().unwrap();
    assert_eq!((h.lake.unsealed_rows(), h.lake.frozen_batches()), (0, 0));
    check(&h.lake, &oracle, &events, &info, 31, &format!("{mode:?} after seal_all"));

    // One sorted run: every patch is folded in and nothing is lost.
    h.lake.compact_all().unwrap();
    assert_eq!(h.lake.patch_count(), 0);
    assert_eq!(h.lake.levels().len(), 1);
    check(&h.lake, &oracle, &events, &info, 32, &format!("{mode:?} after compact_all"));
    h.lake.checkpoint().unwrap();
    assert_eq!(store.list("seg/").unwrap().len(), h.lake.segment_count(), "stale segment blobs were left behind");

    if reopen {
        let (segments, levels) = (h.lake.segment_count(), h.lake.levels());
        drop(h);
        let lake: Lake<T> = Lake::open(store, config(mode)).unwrap();
        assert_eq!((lake.segment_count(), lake.levels()), (segments, levels));
        check(&lake, &oracle, &events, &info, 33, &format!("{mode:?} after reopen"));
    }
}

/// Stop part-way with a clean shutdown, reopen, and carry on: ends for runs
/// that were sealed open must still land (including on segments that have
/// since been compacted), and new runs of old traces must join them.
fn restart_test<T: TextStore>(store: Arc<dyn BlobStore>, mode: Mode) {
    let (events, info) = workload();
    let mut oracle = Oracle::default();
    let cuts = [0, events.len() / 3, events.len() * 2 / 3, events.len()];
    for w in cuts.windows(2) {
        let mut h: Harness<T> = Harness::open(store.clone(), mode);
        for ev in &events[w[0]..w[1]] {
            h.ingest(ev);
            oracle.ingest(ev).unwrap();
        }
        check(&h.lake, &oracle, &events[..w[1]], &info, 50, "before shutdown");
        h.drain();
        h.lake.seal_all().unwrap();
    }
    let lake: Lake<T> = Lake::open(store.clone(), config(mode)).unwrap();
    check(&lake, &oracle, &events, &info, 51, "after two restarts");
    assert_eq!(store.list("seg/").unwrap().len(), lake.segment_count());
}

fn temp_store(tag: &str) -> (Arc<dyn BlobStore>, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("talash-core-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    (Arc::new(FsStore::new(&dir).unwrap()), dir)
}

fn mem() -> Arc<dyn BlobStore> {
    Arc::new(MemStore::new())
}

#[test]
fn inline_without_compaction() {
    stream_test::<PlainText>(mem(), Mode::InlineNoCompaction, false);
}

#[test]
fn inline_with_compaction() {
    stream_test::<talash_text::Store>(mem(), Mode::Inline, true);
}

#[test]
fn delayed_jobs_in_memory() {
    stream_test::<talash_text::Store>(mem(), Mode::Delayed, true);
}

#[test]
fn delayed_jobs_on_disk() {
    let (store, dir) = temp_store("delayed");
    stream_test::<talash_text::Store>(store, Mode::Delayed, true);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn jobs_never_taken() {
    stream_test::<talash_text::Store>(mem(), Mode::Unpumped, true);
}

#[test]
fn inline_on_disk_with_reopen() {
    let (store, dir) = temp_store("stream");
    stream_test::<talash_text::Store>(store, Mode::Inline, true);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn survives_restarts_in_memory() {
    restart_test::<talash_text::Store>(mem(), Mode::Delayed);
}

#[test]
fn survives_restarts_on_disk() {
    let (store, dir) = temp_store("restart");
    restart_test::<talash_text::Store>(store, Mode::Inline);
    let _ = std::fs::remove_dir_all(dir);
}

/// A blob store whose segment writes can be made to fail.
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

#[test]
fn failed_jobs_lose_nothing_and_can_be_retried() {
    let (events, info) = workload();
    let store = Arc::new(Flaky { inner: MemStore::new(), fail: AtomicBool::new(false) });
    let mut lake: Lake<PlainText> = Lake::open(store.clone(), config(Mode::Delayed)).unwrap();
    let mut oracle = Oracle::default();
    let (mut failed_seals, mut failed_compactions) = (0, 0);
    for (n, ev) in events.iter().enumerate() {
        lake.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
        while let Some(job) = lake.take_job() {
            // Fail the first few seals and the first few compactions.
            let kind = job.kind();
            let fail = (kind == "seal" && failed_seals < 3) || (kind == "compact" && failed_compactions < 3);
            store.fail.store(fail, Ordering::Relaxed);
            let result = lake.finish_job(job.run());
            store.fail.store(false, Ordering::Relaxed);
            assert_eq!(result.is_err(), fail, "{kind} job");
            if fail {
                failed_seals += (kind == "seal") as usize;
                failed_compactions += (kind == "compact") as usize;
                check(&lake, &oracle, &events[..=n], &info, 60, &format!("after a failed {kind}"));
            }
        }
    }
    assert_eq!((failed_seals, failed_compactions), (3, 3));
    assert!(lake.levels().last().is_some_and(|l| l.0 >= 2), "retries never succeeded");
    check(&lake, &oracle, &events, &info, 61, "after failures and retries");
    lake.seal_all().unwrap();
    assert_eq!(store.list("seg/").unwrap().len(), lake.segment_count());
}

/// Jobs really are independent of the lake: run them on another thread while
/// the writer keeps ingesting.
#[test]
fn jobs_run_on_a_worker_thread() {
    let (events, info) = workload();
    let mut lake: Lake<talash_text::Store> = Lake::open(mem(), config(Mode::Delayed)).unwrap();
    let mut oracle = Oracle::default();
    let (job_tx, job_rx) = std::sync::mpsc::channel::<Job>();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<Done>();
    let worker = std::thread::spawn(move || {
        for job in job_rx {
            if done_tx.send(job.run()).is_err() {
                break;
            }
        }
    });
    let mut outstanding = 0usize;
    for ev in &events {
        lake.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
        while let Some(job) = lake.take_job() {
            job_tx.send(job).unwrap();
            outstanding += 1;
        }
        for done in done_rx.try_iter() {
            lake.finish_job(done).unwrap();
            outstanding -= 1;
        }
    }
    check(&lake, &oracle, &events, &info, 70, "worker thread, jobs outstanding");
    loop {
        while let Some(job) = lake.take_job() {
            job_tx.send(job).unwrap();
            outstanding += 1;
        }
        if outstanding == 0 {
            break;
        }
        lake.finish_job(done_rx.recv().unwrap()).unwrap();
        outstanding -= 1;
    }
    drop(job_tx);
    worker.join().unwrap();
    assert!(lake.levels().last().is_some_and(|l| l.0 >= 1));
    check(&lake, &oracle, &events, &info, 71, "worker thread, drained");
}

#[test]
fn ignores_duplicate_and_orphan_events() {
    let (events, info) = workload();
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), config(Mode::Inline)).unwrap();
    let mut oracle = Oracle::default();
    let mut rng = Rng::new(5);
    let mut replay: Vec<&Event> = Vec::new();
    for ev in &events[..events.len() / 3] {
        lake.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
        // Re-deliver some events immediately (while the run is still unsealed)
        // and remember some ends to re-deliver much later.
        if rng.chance(0.05) {
            lake.ingest(ev).unwrap();
            oracle.ingest(ev).unwrap();
        }
        if matches!(ev, Event::End(_)) && rng.chance(0.05) {
            replay.push(ev);
        }
    }
    for ev in replay {
        lake.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
    }
    // An end for a run that never started.
    if let Some(Event::End(e)) = events.iter().find(|e| matches!(e, Event::End(_))) {
        let mut orphan = e.clone();
        orphan.run_id = 42;
        lake.ingest(&Event::End(orphan.clone())).unwrap();
        oracle.ingest(&Event::End(orphan)).unwrap();
    }
    check(&lake, &oracle, &events[..events.len() / 3], &info, 40, "duplicates");
}
