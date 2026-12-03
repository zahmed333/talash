//! Review 2: randomized crash / reopen / clean-close fuzzer for `Durable`
//! against the oracle, with re-delivered (adjacent) events, ends before
//! their start, feedback, torn log tails, tiny log files, and clean closes
//! (full log truncation) followed by more appends.
//!
//! Evidence for "checked and found fine": this passes.

use std::fs;
use std::io::Write;
use std::path::PathBuf;

use talash_core::Config;
use talash_gen::{generate, GenConfig, GenInfo, Oracle};
use talash_host::{Durable, DurableOptions};
use talash_types::util::Rng;
use talash_types::{Event, Filter, NumField, Stats, TraceEngine};
use talash_wal::WalConfig;

type Text = talash_text::Store;

fn messy_stream(seed: u64) -> (Vec<Event>, GenInfo) {
    let (base, info) = generate(&GenConfig { threads: 200, seed, p_crash: 0.08, p_late: 0.08, ..Default::default() });
    let mut rng = Rng::new(seed ^ 5);
    let mut out = Vec::new();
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

fn diff(a: &dyn TraceEngine, b: &dyn TraceEngine, info: &GenInfo) -> Option<String> {
    let mut st = Stats::default();
    for p in &info.projects {
        let f = || Filter::new(p);
        for flt in [f(), f().eq("status", "open"), f().eq("status", "error"), f().range(NumField::LatencyMicros, 1, u64::MAX)] {
            if a.top_runs(&flt, 5000, &mut st) != b.top_runs(&flt, 5000, &mut st) {
                return Some(format!("top_runs {flt:?}"));
            }
            if a.aggregate(&flt, &mut st) != b.aggregate(&flt, &mut st) {
                return Some(format!("aggregate {flt:?}"));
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
        for r in b.top_runs(&f(), 30, &mut st) {
            if a.trace(p, r.run_id, true, &mut st) != b.trace(p, r.run_id, true, &mut st) {
                return Some("trace".into());
            }
        }
    }
    None
}

#[test]
fn durable_crash_close_fuzz() {
    for seed in [71u64, 72] {
        let (events, info) = messy_stream(seed);
        let d: PathBuf = std::env::temp_dir().join(format!("talash-review2-dfuzz-{seed}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let cfg = Config { segment_rows: 400, expire_every: 128, compact_fanin: 3, ..Default::default() };
        let opts = |rng: &mut Rng| DurableOptions {
            workers: 1 + rng.below(3) as usize,
            wal: WalConfig { file_bytes: [4 << 10, 64 << 10, 1 << 20][rng.below(3) as usize] },
            commit_every_events: [0, 300, 2000][rng.below(3) as usize],
        };
        let mut rng = Rng::new(seed);
        let mut oracle = Oracle::default();
        let mut shard: Durable<Text> = Durable::open(&d, cfg.clone(), opts(&mut rng)).unwrap();
        let (mut at, mut reopens) = (0usize, 0);
        while at < events.len() {
            let n = (rng.range(1, 150) as usize).min(events.len() - at);
            let last = shard.append(&events[at..at + n]).unwrap();
            for ev in &events[at..at + n] {
                oracle.ingest(ev).unwrap();
            }
            at += n;
            assert_eq!(last, at as u64);
            if rng.chance(0.05) {
                shard.commit().unwrap();
            }
            let r = rng.f64();
            if r < 0.09 {
                reopens += 1;
                if r < 0.03 {
                    shard.close().unwrap();
                } else {
                    drop(shard);
                    if rng.chance(0.5) {
                        let mut logs: Vec<PathBuf> =
                            fs::read_dir(d.join("wal")).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|x| x == "log")).collect();
                        logs.sort();
                        if let Some(log) = logs.pop() {
                            let mut junk = vec![0u8; rng.range(1, 64) as usize];
                            junk.iter_mut().for_each(|b| *b = rng.below(256) as u8);
                            fs::OpenOptions::new().append(true).open(log).unwrap().write_all(&junk).unwrap();
                        }
                    }
                }
                shard = Durable::open(&d, cfg.clone(), opts(&mut rng)).unwrap();
                assert_eq!(shard.lake().last_seq(), at as u64);
                if let Some(x) = diff(&shard, &oracle, &info) {
                    panic!("seed {seed}, reopen {reopens} at {at}: {x}");
                }
            }
        }
        assert!(reopens >= 8, "{reopens} reopens");
        if let Some(x) = diff(&shard, &oracle, &info) {
            panic!("seed {seed}, end: {x}");
        }
        drop(shard);
        let _ = fs::remove_dir_all(&d);
    }
}
