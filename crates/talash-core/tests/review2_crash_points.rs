//! Review 2: crash at every blob write of a commit (inside the message-store
//! flush, between it and the manifest, among the garbage deletes), and while
//! replaying, then recover and compare with the oracle. Background jobs are
//! held and finished out of order, so commits happen with frozen batches,
//! compactions and index jobs in flight. The stream has re-delivered events
//! (adjacent, as in `replay.rs`) and ends that arrive before their start.
//!
//! Evidence for "checked and found fine": this passes. It deliberately does
//! not commit in the middle of a replay (see `review2_lake.rs`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use talash_core::{Config, Done, Lake};
use talash_gen::{generate, GenConfig, GenInfo, Oracle};
use talash_types::util::Rng;
use talash_types::{
    Blob, BlobStore, Event, Filter, Id, ListRef, MemStore, MsgId, NumField, Result, Stats, TextDone, TextJob, TextStore,
    TraceEngine,
};

type Text = talash_text::Store;

/// The real store with small chunks, blocks and metadata limits, so index
/// jobs, inline builds, tail retirement and metadata merges all happen.
struct Small(Text);

impl TextStore for Small {
    fn open(store: Arc<dyn BlobStore>, prefix: &str) -> Result<Self> {
        let cfg = talash_text::Config {
            block_size: 2048,
            chunk_size: 64,
            open_blocks: 6,
            open_bytes: 8 << 10,
            max_frozen_chunks: 1,
            max_meta_blobs: 3,
            ..Default::default()
        };
        Ok(Small(Text::open_with(store, prefix, cfg)?))
    }
    fn put_list(&mut self, msgs: &[Arc<str>], thread: Id) -> ListRef {
        self.0.put_list(msgs, thread)
    }
    fn read_list(&self, list: ListRef, out: &mut Vec<MsgId>) {
        self.0.read_list(list, out)
    }
    fn msg_len(&self, id: MsgId) -> u32 {
        self.0.msg_len(id)
    }
    fn get(&self, id: MsgId, out: &mut Vec<u8>, st: &mut Stats) -> Result<()> {
        self.0.get(id, out, st)
    }
    fn search(&self, term: &str, out: &mut Vec<Id>, st: &mut Stats) {
        self.0.search(term, out, st)
    }
    fn flush(&mut self) -> Result<()> {
        self.0.flush()
    }
    fn sizes(&self) -> (u64, u64) {
        self.0.sizes()
    }
    fn take_job(&mut self) -> Option<TextJob> {
        self.0.take_job()
    }
    fn finish_job(&mut self, done: TextDone) -> Result<()> {
        self.0.finish_job(done)
    }
}
type Snapshot = Vec<(String, Vec<u8>)>;

#[derive(Default)]
struct SnapStore {
    inner: MemStore,
    on: AtomicBool,
    snaps: Mutex<Vec<Snapshot>>,
}

impl SnapStore {
    fn image(&self) -> Snapshot {
        let all = self.inner.list("").unwrap();
        all.into_iter().map(|n| (n.clone(), self.inner.get(&n).unwrap().bytes().to_vec())).collect()
    }
    fn snap(&self) {
        if self.on.load(Ordering::SeqCst) {
            let img = self.image();
            self.snaps.lock().unwrap().push(img);
        }
    }
}

impl BlobStore for SnapStore {
    fn put(&self, name: &str, data: &[u8]) -> Result<()> {
        self.inner.put(name, data)?;
        self.snap();
        Ok(())
    }
    fn get(&self, name: &str) -> Result<Arc<dyn Blob>> {
        self.inner.get(name)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix)
    }
    fn delete(&self, name: &str) -> Result<()> {
        self.inner.delete(name)?;
        self.snap();
        Ok(())
    }
    fn size(&self, name: &str) -> Result<u64> {
        self.inner.size(name)
    }
}

fn messy_stream(seed: u64) -> (Vec<Event>, GenInfo) {
    let (base, info) = generate(&GenConfig { threads: 160, seed, p_crash: 0.08, p_late: 0.08, ..Default::default() });
    let mut rng = Rng::new(seed ^ 77);
    let mut out = Vec::with_capacity(base.len() + base.len() / 10);
    let mut early = Vec::new();
    for (i, ev) in base.iter().enumerate() {
        if rng.chance(0.01) {
            if let Some(later) = base[i..].iter().skip(1).take(60).find(|e| matches!(e, Event::End(_))) {
                early.push(later.clone());
            }
        }
        out.append(&mut early);
        out.push(ev.clone());
        if rng.chance(0.03) {
            out.push(ev.clone());
        }
    }
    (out, info)
}

fn diff<T: TextStore>(lake: &Lake<T>, oracle: &Oracle, events: &[Event], info: &GenInfo) -> Option<String> {
    let mut st = Stats::default();
    for p in &info.projects {
        let f = || Filter::new(p);
        for flt in [
            f(),
            f().eq("status", "open"),
            f().eq("status", "error"),
            f().eq("status", "success").eq("kind", "llm"),
            f().range(NumField::LatencyMicros, 2_000_000, u64::MAX),
            f().range(NumField::Tokens, 1, u64::MAX),
        ] {
            if lake.top_runs(&flt, 5000, &mut st) != oracle.top_runs(&flt, 5000, &mut st) {
                return Some(format!("top_runs {flt:?}"));
            }
            let (a, b) = (lake.aggregate(&flt, &mut st), oracle.aggregate(&flt, &mut st));
            if a != b {
                return Some(format!("aggregate {flt:?}: {a:?} vs {b:?}"));
            }
        }
        for max in [0.0, 1.0] {
            if lake.feedback(p, "user_score", max, 1000, &mut st) != oracle.feedback(p, "user_score", max, 1000, &mut st) {
                return Some("feedback".into());
            }
        }
        for term in info.needles.iter().take(12) {
            if lake.search(p, term, &mut st) != oracle.search(p, term, &mut st) {
                return Some(format!("search {term}"));
            }
        }
    }
    let mut traces: Vec<(Arc<str>, Id)> = Vec::new();
    for ev in events {
        if let Event::Start(s) = ev {
            if s.parent_id == 0 {
                traces.push((s.project.clone(), s.trace_id));
            }
        }
    }
    for (p, t) in traces.iter().step_by(5) {
        if lake.trace(p, *t, true, &mut st) != oracle.trace(p, *t, true, &mut st) {
            return Some(format!("trace {t:x}"));
        }
    }
    None
}

fn store_from(img: &Snapshot) -> Arc<dyn BlobStore> {
    let ms = MemStore::new();
    for (n, b) in img {
        ms.put(n, b).unwrap();
    }
    Arc::new(ms)
}

/// Open on `store`, replay `events[from-1..seq]`, running jobs as a host would.
/// With `stop_at`, stop there (a crash mid-replay) and return `None`.
fn recover<T: TextStore>(
    store: &Arc<dyn BlobStore>,
    cfg: &Config,
    events: &[Event],
    seq: u64,
    stop_at: Option<u64>,
) -> Option<Lake<T>> {
    let mut lake: Lake<T> = Lake::open(store.clone(), cfg.clone()).unwrap();
    let from = lake.replay_from();
    assert!(from >= 1 && from <= seq + 1, "watermark {from} at {seq}");
    for s in from..=seq {
        if stop_at == Some(s) {
            return None;
        }
        lake.ingest_at(s, &events[s as usize - 1]).unwrap();
        if s % 97 == 0 {
            lake.run_jobs().unwrap();
        }
    }
    assert_eq!(lake.last_seq(), seq);
    Some(lake)
}

fn run<T: TextStore>(seed: u64) {
    let (events, info) = messy_stream(seed);
    let cfg = Config { segment_rows: 300, expire_every: 64, compact_fanin: 3, inline_jobs: false, ..Default::default() };
    let snaps = Arc::new(SnapStore::default());
    let store: Arc<dyn BlobStore> = snaps.clone();
    let mut lake: Lake<T> = Lake::open(store.clone(), cfg.clone()).unwrap();
    let mut oracle = Oracle::default();
    let mut rng = Rng::new(seed);
    let mut held: Vec<Done> = Vec::new();
    let (mut commits, mut points) = (0, 0);
    for (i, ev) in events.iter().enumerate() {
        let seq = i as u64 + 1;
        oracle.ingest(ev).unwrap();
        lake.ingest_at(seq, ev).unwrap();
        while let Some(job) = lake.take_job() {
            held.push(job.run());
        }
        while !held.is_empty() && rng.chance(0.2) {
            let d = held.swap_remove(rng.below(held.len() as u64) as usize);
            lake.finish_job(d).unwrap();
        }
        if !rng.chance(0.004) {
            continue;
        }
        commits += 1;
        let capture = commits <= 14;
        if capture {
            let before = snaps.image();
            snaps.on.store(true, Ordering::SeqCst);
            lake.checkpoint().unwrap();
            snaps.on.store(false, Ordering::SeqCst);
            let mut imgs = vec![before];
            imgs.extend(std::mem::take(&mut *snaps.snaps.lock().unwrap()));
            for (k, img) in imgs.iter().enumerate() {
                points += 1;
                let st = store_from(img);
                let label = format!("seed {seed}, commit {commits} at {seq}, crash point {k}/{}", imgs.len());
                if k % 3 == 1 {
                    // Crash while replaying, then replay again.
                    let mid = 1 + rng.below(seq);
                    let _ = recover::<T>(&st, &cfg, &events, seq, Some(mid));
                }
                let mut r = recover::<T>(&st, &cfg, &events, seq, None).unwrap();
                if let Some(d) = diff(&r, &oracle, &events[..=i], &info) {
                    panic!("{label}: {d}");
                }
                if k % 4 == 2 {
                    // A commit by the recovered instance, then another crash.
                    r.run_jobs().unwrap();
                    r.checkpoint().unwrap();
                    drop(r);
                    let r = recover::<T>(&st, &cfg, &events, seq, None).unwrap();
                    if let Some(d) = diff(&r, &oracle, &events[..=i], &info) {
                        panic!("{label}, after a commit by the recovered lake and a second crash: {d}");
                    }
                }
            }
        } else {
            lake.checkpoint().unwrap();
        }
    }
    assert!(commits >= 10 && points >= 100, "{commits} commits, {points} crash points");
}

#[test]
fn crash_at_every_blob_write_of_a_commit() {
    for seed in [61, 62] {
        run::<Text>(seed);
    }
}

#[test]
fn crash_at_every_blob_write_of_a_commit_small_text_store() {
    for seed in [63, 64, 65] {
        run::<Small>(seed);
    }
}
