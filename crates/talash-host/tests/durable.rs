//! A durable shard must answer exactly like the oracle fed every acknowledged
//! event, however often it is killed without warning and reopened.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use talash_core::Config;
use talash_gen::{generate, GenConfig, GenInfo, Oracle};
use talash_host::{Durable, DurableOptions};
use talash_types::util::Rng;
use talash_types::{Event, Filter, NumField, Stats, TraceEngine};
use talash_wal::WalConfig;

type Text = talash_text::Store;

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("talash-durable-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn cfg() -> Config {
    Config { segment_rows: 700, expire_every: 256, compact_fanin: 3, ..Default::default() }
}

fn opts(commit_every_events: u64) -> DurableOptions {
    DurableOptions { workers: 2, wal: WalConfig { file_bytes: 256 << 10 }, commit_every_events }
}

fn same(a: &dyn TraceEngine, b: &dyn TraceEngine, info: &GenInfo, label: &str) {
    let mut st = Stats::default();
    for p in &info.projects {
        let f = || Filter::new(p);
        for flt in [
            f(),
            f().eq("status", "open"),
            f().eq("status", "error"),
            f().eq("kind", "llm").eq("status", "success"),
            f().eq("model", "haiku-5"),
            f().range(NumField::LatencyMicros, 2_000_000, u64::MAX),
        ] {
            assert_eq!(a.top_runs(&flt, 5000, &mut st), b.top_runs(&flt, 5000, &mut st), "{label}: top_runs {flt:?}");
            assert_eq!(a.aggregate(&flt, &mut st), b.aggregate(&flt, &mut st), "{label}: aggregate {flt:?}");
        }
        for term in info.needles.iter().take(10) {
            assert_eq!(a.search(p, term, &mut st), b.search(p, term, &mut st), "{label}: search {term}");
        }
        assert_eq!(
            a.feedback(p, "user_score", 1.0, 1000, &mut st),
            b.feedback(p, "user_score", 1.0, 1000, &mut st),
            "{label}: feedback"
        );
        for r in b.top_runs(&f(), 25, &mut st) {
            assert_eq!(a.trace(p, r.run_id, true, &mut st), b.trace(p, r.run_id, true, &mut st), "{label}: trace");
        }
    }
}

fn newest_log(d: &Path) -> Option<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(d.join("wal"))
        .ok()?
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .collect();
    files.sort();
    files.pop()
}

/// Feed the stream in batches, killing and reopening the shard at random.
fn crash_run(tag: &str, seed: u64, commit_every: u64, torn_tails: bool) {
    let (events, info): (Vec<Event>, GenInfo) =
        generate(&GenConfig { threads: 260, seed, p_crash: 0.06, p_late: 0.06, ..Default::default() });
    let d = dir(tag);
    let mut rng = Rng::new(seed);
    let mut oracle = Oracle::default();
    let mut shard: Durable<Text> = Durable::open(&d, cfg(), opts(commit_every)).unwrap();
    let (mut at, mut crashes, mut replayed, mut checks) = (0usize, 0, 0u64, 0);
    while at < events.len() {
        let n = (rng.range(1, 200) as usize).min(events.len() - at);
        let batch = &events[at..at + n];
        let last = shard.append(batch).unwrap();
        for ev in batch {
            oracle.ingest(ev).unwrap();
        }
        at += n;
        assert_eq!(last, at as u64, "sequence numbers are log positions");
        if commit_every == 0 && rng.chance(0.05) {
            shard.commit().unwrap();
        }
        if rng.chance(0.04) {
            // Killed: no close, no commit, background jobs abandoned.
            crashes += 1;
            drop(shard);
            if torn_tails {
                // A write that was in flight when the power went: junk past the last sync.
                if let Some(log) = newest_log(&d) {
                    let mut junk = vec![0u8; rng.range(1, 300) as usize];
                    junk.iter_mut().for_each(|b| *b = rng.below(256) as u8);
                    fs::OpenOptions::new().append(true).open(log).unwrap().write_all(&junk).unwrap();
                }
            }
            shard = Durable::open(&d, cfg(), opts(commit_every)).unwrap();
            replayed += shard.replayed().applied;
            assert_eq!(shard.lake().last_seq(), at as u64, "an acknowledged event was lost");
            if crashes % 3 == 1 {
                checks += 1;
                same(&shard, &oracle, &info, &format!("{tag}: after crash {crashes} at {at}"));
            }
        }
    }
    assert!(crashes >= 6 && checks >= 2, "crashes {crashes}, checks {checks}");
    assert!(replayed > 0, "no crash ever needed a replay");
    // Commits must keep replay short: nowhere near the whole stream each time.
    assert!(replayed < crashes as u64 * events.len() as u64 / 3, "replayed {replayed} events over {crashes} crashes");
    same(&shard, &oracle, &info, &format!("{tag}: end of stream"));

    shard.commit().unwrap();
    // After a commit no file lies wholly below the watermark: the second
    // file, if any, must start after it (else the first would be deletable).
    let (starts, mark) = (shard.log_starts(), shard.lake().replay_from());
    assert!(starts.len() < 2 || starts[1] > mark, "log was not cut back: files start at {starts:?}, watermark {mark}");
    assert!(starts.first().is_none_or(|&s| s > 1), "the log still starts at the very first event");
    shard.close().unwrap();
    let shard: Durable<Text> = Durable::open(&d, cfg(), opts(commit_every)).unwrap();
    assert_eq!(shard.replayed().applied, 0, "a clean shutdown left something to replay");
    assert_eq!(shard.log_files(), 0);
    same(&shard, &oracle, &info, &format!("{tag}: after clean shutdown"));
    drop(shard);
    let _ = fs::remove_dir_all(d);
}

#[test]
fn survives_crashes_with_manual_commits() {
    crash_run("manual", 31, 0, false);
}

#[test]
fn survives_crashes_with_automatic_commits() {
    crash_run("auto", 32, 2500, false);
}

#[test]
fn survives_crashes_that_tear_the_log_tail() {
    crash_run("torn", 33, 1500, true);
}

#[test]
fn survives_crashes_without_ever_committing() {
    // Nothing is ever committed, so every restart replays the whole log.
    let (events, info) = generate(&GenConfig { threads: 80, seed: 34, ..Default::default() });
    let d = dir("nocommit");
    let mut oracle = Oracle::default();
    for chunk in events.chunks(events.len() / 4 + 1) {
        let mut shard: Durable<Text> = Durable::open(&d, cfg(), opts(0)).unwrap();
        shard.append(chunk).unwrap();
        for ev in chunk {
            oracle.ingest(ev).unwrap();
        }
        same(&shard, &oracle, &info, "nocommit: before kill");
    }
    let shard: Durable<Text> = Durable::open(&d, cfg(), opts(0)).unwrap();
    assert_eq!(shard.replayed().applied, events.len() as u64);
    same(&shard, &oracle, &info, "nocommit: after final reopen");
    drop(shard);
    let _ = fs::remove_dir_all(d);
}

#[test]
fn refuses_to_open_when_the_log_needed_for_recovery_is_gone() {
    let (events, _) = generate(&GenConfig { threads: 120, seed: 35, p_crash: 0.2, ..Default::default() });
    let d = dir("missing");
    {
        let mut shard: Durable<Text> = Durable::open(&d, cfg(), opts(0)).unwrap();
        shard.append(&events).unwrap();
        shard.commit().unwrap();
        // Runs are still open or unsealed, so recovery needs part of the log.
        assert!(shard.lake().unsealed_rows() > 0);
        assert!(shard.lake().replay_from() <= shard.lake().last_seq());
    }
    for e in fs::read_dir(d.join("wal")).unwrap() {
        fs::remove_file(e.unwrap().path()).unwrap();
    }
    let reopened = Durable::<Text>::open(&d, cfg(), opts(0));
    assert!(reopened.is_err(), "opened a lake whose unsealed runs can no longer be recovered");
    let _ = fs::remove_dir_all(d);
}
