//! Review 2: defects in the lake's durability path, each confirmed by a
//! failing test.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use talash_core::{Config, Lake, PlainText};
use talash_gen::Oracle;
use talash_types::{
    BlobStore, Event, Filter, Id, ListRef, MemStore, MsgId, Result, RunEnd, RunKind, RunStart, Stats, Status,
    TextDone, TextJob, TextStore, TraceEngine,
};

fn start(run: Id, trace: Id, parent: Id, ts: u64, inputs: Vec<Arc<str>>) -> Event {
    Event::Start(RunStart {
        run_id: run,
        trace_id: trace,
        parent_id: parent,
        thread_id: 0,
        project: Arc::from("p"),
        ts,
        kind: RunKind::Chain,
        name: Arc::from("n"),
        attrs: vec![],
        tags: vec![],
        inputs,
    })
}

fn end(run: Id, trace: Id, ts: u64) -> Event {
    Event::End(RunEnd {
        run_id: run,
        trace_id: trace,
        thread_id: 0,
        project: Arc::from("p"),
        ts,
        status: Status::Success,
        tokens: 3,
        cost_nanos: 3,
        outputs: vec![],
    })
}

fn same_runs(lake: &dyn TraceEngine, oracle: &Oracle, label: &str) {
    let mut st = Stats::default();
    for f in [Filter::new("p"), Filter::new("p").eq("status", "open"), Filter::new("p").eq("status", "success")] {
        assert_eq!(lake.top_runs(&f, 100, &mut st), oracle.top_runs(&f, 100, &mut st), "{label}: top_runs {f:?}");
        assert_eq!(lake.aggregate(&f, &mut st), oracle.aggregate(&f, &mut st), "{label}: aggregate {f:?}");
    }
}

/// `start` (lake.rs:516) ignores a Start whose run is in the open table or a
/// frozen batch, but checks sealed segments only when replaying. A re-sent
/// Start (at-least-once producers, or a caller retrying a failed
/// `Durable::append`) for a run that has already been sealed creates a
/// second row with the same run id. The oracle keeps the first Start.
/// After a crash the same Start is replayed with `replay = true` and skipped,
/// so the extra row also disappears or not depending on a crash.
#[test]
fn start_resent_after_its_run_was_sealed_adds_a_second_row() {
    let cfg = Config { segment_rows: 1, ..Default::default() };
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), cfg).unwrap();
    let mut oracle = Oracle::default();
    for ev in [start(1, 1, 0, 10, vec![]), end(1, 1, 20), start(1, 1, 0, 10, vec![])] {
        lake.ingest(&ev).unwrap();
        oracle.ingest(&ev).unwrap();
    }
    assert_eq!(lake.segment_count(), 1, "the run was sealed before the re-sent Start");
    same_runs(&lake, &oracle, "re-sent start");
}

/// `last_seq` is restored from the manifest as `committed_seq`, so while a
/// host is still replaying events below `committed_seq`, `checkpoint`
/// computes the watermark as "oldest unsealed run, else last_seq + 1" from a
/// state that has not yet seen the rest of the replay range. Any commit in
/// the middle of a replay (a host that commits every N events, a timer,
/// `flush` / `Shard::checkpoint`) can move `replay_from` past events that
/// have not been replayed yet; a crash after that loses them for good.
#[test]
fn commit_during_replay_moves_the_watermark_past_unreplayed_events() {
    let cfg = Config { segment_rows: 2, ..Default::default() };
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let events = vec![
        start(1, 1, 0, 10, vec![]), // trace 1: closed but not yet sealed at the commit
        end(1, 1, 20),
        start(2, 2, 0, 30, vec![]), // trace 2: still open at the commit
    ];
    let mut oracle = Oracle::default();
    let mut lake: Lake<PlainText> = Lake::open(store.clone(), cfg.clone()).unwrap();
    for (i, ev) in events.iter().enumerate() {
        oracle.ingest(ev).unwrap();
        lake.ingest_at(i as u64 + 1, ev).unwrap();
    }
    lake.checkpoint().unwrap();
    assert_eq!((lake.replay_from(), lake.last_seq()), (1, 3));
    drop(lake); // crash

    // Recovery, interrupted by a commit after the first two events.
    let mut lake: Lake<PlainText> = Lake::open(store.clone(), cfg.clone()).unwrap();
    assert_eq!(lake.replay_from(), 1);
    lake.ingest_at(1, &events[0]).unwrap();
    lake.ingest_at(2, &events[1]).unwrap();
    lake.flush().unwrap(); // seal what is sealable, commit
    let mark = lake.replay_from();
    drop(lake); // crash before the replay finished

    let mut lake: Lake<PlainText> = Lake::open(store, cfg).unwrap();
    for s in lake.replay_from()..=3 {
        lake.ingest_at(s, &events[s as usize - 1]).unwrap();
    }
    assert!(mark <= 3, "the commit mid-replay set the watermark to {mark}, past event 3 which was never replayed");
    same_runs(&lake, &oracle, "after the second recovery");
}

/// A message store wrapper that counts job closures still alive.
struct Counting(talash_text::Store);

static LIVE_JOBS: AtomicUsize = AtomicUsize::new(0);

struct Guard;
impl Drop for Guard {
    fn drop(&mut self) {
        LIVE_JOBS.fetch_sub(1, Ordering::SeqCst);
    }
}

impl TextStore for Counting {
    fn open(store: Arc<dyn BlobStore>, prefix: &str) -> Result<Self> {
        Ok(Counting(talash_text::Store::open(store, prefix)?))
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
        let job = self.0.take_job()?;
        LIVE_JOBS.fetch_add(1, Ordering::SeqCst);
        let g = Guard;
        Some(Box::new(move || {
            let _g = g;
            job()
        }))
    }
    fn finish_job(&mut self, done: TextDone) -> Result<()> {
        self.0.finish_job(done)
    }
}

/// The lake takes a message-store job after every write (`put_list`,
/// lake.rs:575) and parks it in `text_jobs` until the host takes it. With
/// `inline_jobs` off and a host that stops taking jobs, nothing bounds that
/// queue: the lake's own back-pressure (`max_frozen`) only covers frozen
/// run batches. Each parked index job holds its chunk's whole term map
/// (an `Arc<OpenChunk>` for 65,536 messages), and the store, believing the
/// job is in progress, also builds the chunk inline once
/// `max_frozen_chunks` are waiting, so the term maps are never freed.
/// DESIGN.md promises bounded memory when a host stops taking jobs.
#[test]
fn parked_text_jobs_pin_every_index_chunk_when_the_host_stops_taking_jobs() {
    let cfg = Config { inline_jobs: false, ..Default::default() };
    let mut lake: Lake<Counting> = Lake::open(Arc::new(MemStore::new()), cfg).unwrap();
    let per_chunk = 1 << 16;
    for k in 0..8u128 {
        let msgs: Vec<Arc<str>> = (0..per_chunk).map(|i| Arc::from(format!("chunk {k} message {i} tok{k}x{i}"))).collect();
        lake.ingest(&start(100 + k, 100 + k, 0, 10 + k as u64, msgs)).unwrap();
    }
    let live = LIVE_JOBS.load(Ordering::SeqCst);
    // talash_text::Config::default().max_frozen_chunks is 2.
    assert!(live <= 3, "{live} index jobs (each pinning a 65,536-message term map) are parked in the lake");
}
