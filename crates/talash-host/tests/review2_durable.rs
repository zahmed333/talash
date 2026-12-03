//! Review 2: defects in the durable shard, each confirmed by a failing test.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use talash_core::Config;
use talash_gen::{generate, GenConfig, GenInfo, Oracle};
use talash_host::{Durable, DurableOptions};
use talash_types::{
    BlobStore, Error, Event, Filter, Id, ListRef, MsgId, NumField, Result, RunKind, RunStart, Stats, TextDone,
    TextJob, TextStore, TraceEngine,
};
use talash_wal::WalConfig;

/// The real message store, plus one injected background job that fails when
/// installed: what a transient write error in an index-chunk or metadata job
/// looks like to the engine.
struct Flaky(talash_text::Store);

static FAIL_NEXT_JOB: AtomicBool = AtomicBool::new(false);

struct Boom;

impl TextStore for Flaky {
    fn open(store: Arc<dyn BlobStore>, prefix: &str) -> Result<Self> {
        Ok(Flaky(talash_text::Store::open(store, prefix)?))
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
        if FAIL_NEXT_JOB.swap(false, Ordering::SeqCst) {
            return Some(Box::new(|| Box::new(Boom) as TextDone));
        }
        self.0.take_job()
    }
    fn finish_job(&mut self, done: TextDone) -> Result<()> {
        if done.is::<Boom>() {
            return Err(Error::Invalid("injected: index job failed to write its blob".into()));
        }
        self.0.finish_job(done)
    }
}

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("talash-review2-durable-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let p = e.path();
        if e.file_type().unwrap().is_dir() {
            copy_tree(&p, &to.join(e.file_name()));
        } else if !p.extension().is_some_and(|x| x == "tmp") {
            fs::copy(&p, to.join(e.file_name())).unwrap();
        }
    }
}

fn cfg() -> Config {
    Config { segment_rows: 700, expire_every: 256, compact_fanin: 3, ..Default::default() }
}

fn opts(file_bytes: u64) -> DurableOptions {
    DurableOptions { workers: 1, wal: WalConfig { file_bytes }, commit_every_events: 0 }
}

/// First difference between two engines over a fixed query mix, if any.
fn diff(a: &dyn TraceEngine, b: &dyn TraceEngine, info: &GenInfo) -> Option<String> {
    let mut st = Stats::default();
    for p in &info.projects {
        let f = || Filter::new(p);
        for flt in [f(), f().eq("status", "open"), f().eq("status", "error"), f().range(NumField::Tokens, 1, u64::MAX)] {
            let (x, y) = (a.aggregate(&flt, &mut st), b.aggregate(&flt, &mut st));
            if x != y {
                return Some(format!("aggregate {flt:?}: {} gives {x:?}, {} gives {y:?}", a.name(), b.name()));
            }
            if a.top_runs(&flt, 5000, &mut st) != b.top_runs(&flt, 5000, &mut st) {
                return Some(format!("top_runs {flt:?}"));
            }
        }
        for term in info.needles.iter().take(10) {
            if a.search(p, term, &mut st) != b.search(p, term, &mut st) {
                return Some(format!("search {term}"));
            }
        }
        if a.feedback(p, "user_score", 1.0, 1000, &mut st) != b.feedback(p, "user_score", 1.0, 1000, &mut st) {
            return Some("feedback".into());
        }
    }
    None
}

/// `Durable::append` logs and syncs the whole batch, then applies it event
/// by event with `?`. `Shard::ingest_at` returns any error from installing a
/// finished background job (`pump`), so one failed job (a transient blob
/// write error; the lake itself says "nothing is lost") aborts the apply loop
/// part-way. The rest of the batch is durable in the log but not in the
/// lake. Whether it ever becomes visible then depends on luck: a crash before
/// the next commit replays it, while a commit (or a clean `close`) whose
/// watermark passes it truncates it away for good. Same acknowledged
/// history, two different end states.
#[test]
fn failed_job_mid_batch_makes_the_outcome_depend_on_a_crash() {
    let (events, info) = generate(&GenConfig { threads: 120, seed: 41, ..Default::default() });
    let d = dir("partial");
    let crashed = dir("partial-crashed");
    let mut shard: Durable<Flaky> = Durable::open(&d, cfg(), opts(64 << 10)).unwrap();
    let mut oracle = Oracle::default();

    let third = events.len() / 3;
    shard.append(&events[..third]).unwrap();
    for ev in &events[..third] {
        oracle.ingest(ev).unwrap();
    }

    // The next job the engine takes fails when installed. Its result is
    // installed by `pump` during some later `ingest_at` of the same batch.
    FAIL_NEXT_JOB.store(true, Ordering::SeqCst);
    let mut at = third;
    let mut failed = None;
    while at < 2 * third {
        let batch = &events[at..(at + 400).min(2 * third)];
        for ev in batch {
            oracle.ingest(ev).unwrap(); // every event of the batch is in the log
        }
        // As fixed: a failed background job no longer fails the append, so
        // no batch is ever left logged but only partly applied.
        shard.append(batch).expect("a background job failing is not the append failing");
        at += batch.len();
        assert_eq!(shard.lake().last_seq(), at as u64, "every logged event is applied");
        if let Some(e) = shard.take_maintenance_error() {
            failed = Some(e);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let err = failed.expect("the injected job failure is reported as a maintenance error");
    eprintln!("background job failed with {err}; nothing was lost");

    // The caller carries on.
    shard.append(&events[at..events.len() - third / 2]).unwrap();
    for ev in &events[at..events.len() - third / 2] {
        oracle.ingest(ev).unwrap();
    }

    // Snapshot the directory: this is what a crash right now would leave.
    copy_tree(&d, &crashed);
    // The other timeline: a clean shutdown, then reopen.
    shard.close().unwrap();
    let clean: Durable<Flaky> = Durable::open(&d, cfg(), opts(64 << 10)).unwrap();
    let after_crash: Durable<Flaky> = Durable::open(&crashed, cfg(), opts(64 << 10)).unwrap();

    let crash_vs_oracle = diff(&after_crash, &oracle, &info);
    let clean_vs_crash = diff(&clean, &after_crash, &info);
    drop((clean, after_crash));
    let _ = fs::remove_dir_all(&d);
    let _ = fs::remove_dir_all(&crashed);
    assert_eq!(crash_vs_oracle, None, "after a crash the log is replayed in full");
    assert_eq!(
        clean_vs_crash, None,
        "the same acknowledged history gives different answers after a clean shutdown than after a crash: \
         the logged-but-unapplied tail of the failed batch was truncated away by close()"
    );
}

fn start(run: u128, trace: u128, parent: u128, ts: u64, body: &str) -> Event {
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
        inputs: vec![Arc::from(body)],
    })
}

/// `Durable::open` checks only that replay starts exactly at the watermark
/// and reaches `committed_seq`. `Wal::replay` never checks that consecutive
/// files continue each other's numbering, so a log with a file missing in
/// the middle (lost by a bad restore, a sync tool, an operator cleaning up
/// "old" logs) passes the check, and every event in the missing file is
/// silently dropped from runs the lake must rebuild.
#[test]
fn open_accepts_a_log_with_a_hole_in_the_middle() {
    let d = dir("hole");
    let mut oracle = Oracle::default();
    {
        let mut shard: Durable<talash_text::Store> = Durable::open(&d, cfg(), opts(2 << 10)).unwrap();
        // One trace stays open throughout, holding the watermark at its start.
        let mut evs = vec![start(1, 1, 0, 1, "root")];
        for k in 0..400u128 {
            evs.push(start(10 + k, 1, 1, 2 + k as u64, &format!("child message number {k} with some padding text")));
        }
        shard.append(&evs).unwrap();
        for ev in &evs {
            oracle.ingest(ev).unwrap();
        }
        shard.commit().unwrap();
        assert_eq!(shard.lake().replay_from(), 1);
        assert!(shard.log_files() >= 4, "{} log files", shard.log_files());
    } // crash: dropped without close
    let mut logs: Vec<PathBuf> = fs::read_dir(d.join("wal"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .collect();
    logs.sort();
    fs::remove_file(&logs[logs.len() / 2]).unwrap();

    let reopened = Durable::<talash_text::Store>::open(&d, cfg(), opts(2 << 10));
    let detail = reopened.as_ref().ok().map(|s| {
        let mut st = Stats::default();
        let (have, want) = (s.aggregate(&Filter::new("p"), &mut st).count, oracle.aggregate(&Filter::new("p"), &mut st).count);
        format!("opened with {have} runs of {want}")
    });
    drop(reopened);
    let _ = fs::remove_dir_all(&d);
    assert!(detail.is_none(), "a log missing events needed for recovery was accepted: {}", detail.unwrap());
}
