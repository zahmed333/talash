//! Crash recovery: a lake that is dropped without warning and reopened must,
//! after the host replays its log from `replay_from()`, answer exactly like
//! the oracle fed every event once. Commits and crashes happen at random
//! points, with background jobs outstanding, and the stream includes
//! re-delivered events and ends that arrive before their start.

use std::sync::Arc;

use talash_core::{Config, Done, Lake, PlainText};
use talash_gen::{generate, GenConfig, GenInfo, Oracle};
use talash_types::util::Rng;
use talash_types::{BlobStore, Event, Filter, Id, MemStore, NumField, Stats, TextStore, TraceEngine};

fn check<T: TextStore>(lake: &Lake<T>, oracle: &Oracle, events: &[Event], info: &GenInfo, label: &str) {
    let mut st = Stats::default();
    for project in &info.projects {
        let f = || Filter::new(project);
        for flt in [
            f(),
            f().eq("status", "open"),
            f().eq("status", "error"),
            f().eq("status", "success").eq("kind", "llm"),
            f().eq("model", "haiku-5"),
            f().eq("tag", "vip").eq("status", "success"),
            f().range(NumField::LatencyMicros, 2_000_000, u64::MAX),
            f().range(NumField::Tokens, 1, u64::MAX).eq("status", "error"),
        ] {
            assert_eq!(lake.top_runs(&flt, 5000, &mut st), oracle.top_runs(&flt, 5000, &mut st), "{label}: top_runs {flt:?}");
            assert_eq!(lake.aggregate(&flt, &mut st), oracle.aggregate(&flt, &mut st), "{label}: aggregate {flt:?}");
        }
        for max in [0.0, 1.0] {
            assert_eq!(
                lake.feedback(project, "user_score", max, 1000, &mut st),
                oracle.feedback(project, "user_score", max, 1000, &mut st),
                "{label}: feedback"
            );
        }
        for term in info.needles.iter().take(12) {
            assert_eq!(lake.search(project, term, &mut st), oracle.search(project, term, &mut st), "{label}: search {term}");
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
    for (project, tid) in traces.iter().step_by(3) {
        assert_eq!(lake.trace(project, *tid, true, &mut st), oracle.trace(project, *tid, true, &mut st), "{label}: trace");
    }
}

/// The generated stream with some events delivered twice, and some ends
/// delivered (also) before their start, where they must be ignored.
fn messy_stream(seed: u64) -> (Vec<Event>, GenInfo) {
    let (base, info) = generate(&GenConfig { threads: 220, seed, p_crash: 0.06, p_late: 0.06, ..Default::default() });
    let mut rng = Rng::new(seed ^ 99);
    let mut out: Vec<Event> = Vec::with_capacity(base.len() + base.len() / 10);
    let mut early: Vec<Event> = Vec::new();
    for (i, ev) in base.iter().enumerate() {
        // Occasionally pull a later end forward so it arrives before its start.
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

fn run<T: TextStore>(seed: u64, delayed_jobs: bool) {
    let (events, info) = messy_stream(seed);
    let cfg = Config {
        segment_rows: 500,
        expire_every: 128,
        compact_fanin: 3,
        inline_jobs: !delayed_jobs,
        ..Default::default()
    };
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut rng = Rng::new(seed);
    let mut oracle = Oracle::default();
    let mut lake: Lake<T> = Lake::open(store.clone(), cfg.clone()).unwrap();
    let mut held: Vec<Done> = Vec::new();
    let (mut crashes, mut replayed, mut commits) = (0, 0u64, 0);

    for (i, ev) in events.iter().enumerate() {
        let seq = i as u64 + 1; // the host's log position of this event
        oracle.ingest(ev).unwrap();
        lake.ingest_at(seq, ev).unwrap();
        if delayed_jobs {
            while let Some(job) = lake.take_job() {
                held.push(job.run());
            }
            if !held.is_empty() && rng.chance(0.004) {
                let done = held.swap_remove(rng.below(held.len() as u64) as usize);
                lake.finish_job(done).unwrap();
            }
        }
        if rng.chance(0.002) {
            if rng.chance(0.5) {
                lake.checkpoint().unwrap(); // commits whatever is installed
            } else {
                lake.flush().unwrap(); // also seals what is sealable first
            }
            commits += 1;
            assert!(lake.replay_from() <= seq + 1);
        }
        if rng.chance(0.0015) {
            // Crash: no warning, jobs in flight are abandoned.
            crashes += 1;
            held.clear();
            drop(lake);
            lake = Lake::open(store.clone(), cfg.clone()).unwrap();
            let from = lake.replay_from();
            assert!(from >= 1 && from <= seq + 1, "watermark {from} at {seq}");
            for s in from..=seq {
                lake.ingest_at(s, &events[s as usize - 1]).unwrap();
                replayed += 1;
            }
            assert_eq!(lake.last_seq(), seq);
            if crashes % 4 == 1 {
                check(&lake, &oracle, &events[..=i], &info, &format!("seed {seed} after crash {crashes} at {seq}"));
            }
        }
    }
    assert!(crashes >= 5 && commits >= 5, "crashes {crashes}, commits {commits}");
    assert!(replayed > 0);
    // Replay must be bounded by the watermark, not start from the beginning each time.
    assert!(replayed < crashes as u64 * events.len() as u64 / 2, "replayed {replayed} events over {crashes} crashes");
    check(&lake, &oracle, &events, &info, &format!("seed {seed} end of stream"));

    // A clean shutdown leaves nothing to replay.
    for done in held.drain(..) {
        lake.finish_job(done).unwrap();
    }
    lake.run_jobs().unwrap();
    lake.seal_all().unwrap();
    assert_eq!(lake.replay_from(), events.len() as u64 + 1);
    drop(lake);
    let lake: Lake<T> = Lake::open(store, cfg).unwrap();
    assert_eq!((lake.replay_from(), lake.last_seq()), (events.len() as u64 + 1, events.len() as u64));
    check(&lake, &oracle, &events, &info, &format!("seed {seed} after clean shutdown"));
}

#[test]
fn crash_and_replay_inline_jobs() {
    for seed in [1, 2, 3] {
        run::<talash_text::Store>(seed, false);
    }
}

#[test]
fn crash_and_replay_delayed_jobs() {
    for seed in [4, 5, 6] {
        run::<talash_text::Store>(seed, true);
    }
}

#[test]
fn crash_and_replay_plain_text_never_persisted() {
    // PlainText keeps nothing across a reopen, so only run-level answers can
    // be compared; this isolates the engine's own recovery from the message store's.
    let (events, info) = messy_stream(11);
    let cfg = Config { segment_rows: 500, expire_every: 128, compact_fanin: 3, ..Default::default() };
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut oracle = Oracle::default();
    let mut lake: Lake<PlainText> = Lake::open(store.clone(), cfg.clone()).unwrap();
    let mut rng = Rng::new(11);
    for (i, ev) in events.iter().enumerate() {
        let seq = i as u64 + 1;
        oracle.ingest(ev).unwrap();
        lake.ingest_at(seq, ev).unwrap();
        if rng.chance(0.003) {
            lake.checkpoint().unwrap();
        }
        if rng.chance(0.002) {
            drop(lake);
            lake = Lake::open(store.clone(), cfg.clone()).unwrap();
            for s in lake.replay_from()..=seq {
                lake.ingest_at(s, &events[s as usize - 1]).unwrap();
            }
        }
    }
    let mut st = Stats::default();
    for project in &info.projects {
        for flt in [Filter::new(project), Filter::new(project).eq("status", "open"), Filter::new(project).eq("status", "error")] {
            assert_eq!(lake.top_runs(&flt, 5000, &mut st), oracle.top_runs(&flt, 5000, &mut st), "{flt:?}");
            assert_eq!(lake.aggregate(&flt, &mut st), oracle.aggregate(&flt, &mut st), "{flt:?}");
        }
    }
}

#[test]
fn sequence_numbers_must_increase() {
    let (events, _) = generate(&GenConfig { threads: 3, ..Default::default() });
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), Config::default()).unwrap();
    lake.ingest_at(10, &events[0]).unwrap();
    assert!(lake.ingest_at(10, &events[1]).is_err());
    assert!(lake.ingest_at(4, &events[1]).is_err());
    lake.ingest_at(11, &events[1]).unwrap();
    lake.ingest(&events[2]).unwrap(); // takes the next number itself
    assert_eq!(lake.last_seq(), 12);
}

fn start_ev(run: Id, trace: Id, parent: Id, ts: u64) -> Event {
    Event::Start(talash_types::RunStart {
        run_id: run,
        trace_id: trace,
        parent_id: parent,
        thread_id: 0,
        project: Arc::from("p"),
        ts,
        kind: talash_types::RunKind::Chain,
        name: Arc::from("n"),
        attrs: vec![],
        tags: vec![],
        inputs: vec![],
    })
}

fn end_ev(run: Id, trace: Id, ts: u64) -> Event {
    Event::End(talash_types::RunEnd {
        run_id: run,
        trace_id: trace,
        thread_id: 0,
        project: Arc::from("p"),
        ts,
        status: talash_types::Status::Success,
        tokens: 5,
        cost_nanos: 5,
        outputs: vec![],
    })
}

/// An end that arrives before its start is ignored. If that run is later
/// sealed open and committed while an older trace is still unsealed, the
/// early end falls inside the replay range after a crash, where it must be
/// ignored again and not close the run.
#[test]
fn replayed_early_end_does_not_close_a_committed_open_run() {
    const MIN: u64 = 60 * 1_000_000;
    let cfg = Config { segment_rows: 1, expire_every: 1, ..Default::default() };
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut events = vec![
        start_ev(1, 1, 0, 0),   // a long-lived trace keeps the watermark low
        end_ev(50, 50, 10),     // early end for run 50: ignored
        start_ev(50, 50, 0, 20), // run 50 starts, and never ends
    ];
    // Keep trace 1 busy for over an hour so only trace 50 times out.
    for k in 0..8u64 {
        events.push(start_ev(100 + k as u128, 1, 1, (k + 1) * 10 * MIN));
        events.push(end_ev(100 + k as u128, 1, (k + 1) * 10 * MIN + 1));
    }
    let mut oracle = Oracle::default();
    let mut lake: Lake<PlainText> = Lake::open(store.clone(), cfg.clone()).unwrap();
    for (i, ev) in events.iter().enumerate() {
        oracle.ingest(ev).unwrap();
        lake.ingest_at(i as u64 + 1, ev).unwrap();
    }
    assert!(lake.segment_count() >= 1, "run 50 was not sealed");
    lake.checkpoint().unwrap();
    assert_eq!(lake.replay_from(), 1, "the long-lived trace should hold the watermark at its start");
    drop(lake);

    let mut lake: Lake<PlainText> = Lake::open(store, cfg).unwrap();
    for s in lake.replay_from()..=events.len() as u64 {
        lake.ingest_at(s, &events[s as usize - 1]).unwrap();
    }
    let mut st = Stats::default();
    for flt in [Filter::new("p"), Filter::new("p").eq("status", "open"), Filter::new("p").eq("status", "success")] {
        assert_eq!(lake.top_runs(&flt, 100, &mut st), oracle.top_runs(&flt, 100, &mut st), "{flt:?}");
        assert_eq!(lake.aggregate(&flt, &mut st), oracle.aggregate(&flt, &mut st), "{flt:?}");
    }
    assert_eq!(lake.trace("p", 50, false, &mut st), oracle.trace("p", 50, false, &mut st));
}
