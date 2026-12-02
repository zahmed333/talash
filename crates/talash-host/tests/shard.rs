//! A shard with worker threads must answer exactly like the oracle while
//! jobs are in flight, after draining, and after closing and reopening.

use std::sync::Arc;

use talash_core::{Config, Lake};
use talash_gen::{generate, GenConfig, Oracle};
use talash_host::Shard;
use talash_types::{BlobStore, Filter, MemStore, NumField, Stats, TraceEngine};

type Text = talash_text::Store;

fn same(a: &dyn TraceEngine, b: &dyn TraceEngine, projects: &[String], label: &str) {
    let mut st = Stats::default();
    for p in projects {
        let f = || Filter::new(p);
        for flt in [
            f(),
            f().eq("status", "error"),
            f().eq("status", "open"),
            f().eq("kind", "llm").eq("env", "prod"),
            f().eq("model", "haiku-5").eq("status", "success"),
            f().range(NumField::LatencyMicros, 3_000_000, u64::MAX),
        ] {
            assert_eq!(a.top_runs(&flt, 40, &mut st), b.top_runs(&flt, 40, &mut st), "{label}: top_runs {flt:?}");
            assert_eq!(a.aggregate(&flt, &mut st), b.aggregate(&flt, &mut st), "{label}: aggregate {flt:?}");
        }
        for term in ["needle003", "needle017"] {
            assert_eq!(a.search(p, term, &mut st), b.search(p, term, &mut st), "{label}: search {term}");
        }
        assert_eq!(a.feedback(p, "user_score", 1.0, 30, &mut st), b.feedback(p, "user_score", 1.0, 30, &mut st));
        for r in b.top_runs(&f(), 15, &mut st) {
            // Run ids of roots double as trace ids in the generated workload; a
            // non-root id simply finds nothing in both.
            assert_eq!(a.trace(p, r.run_id, true, &mut st), b.trace(p, r.run_id, true, &mut st), "{label}: trace");
        }
    }
}

#[test]
fn shard_matches_oracle_with_workers() {
    let (events, info) = generate(&GenConfig { threads: 400, seed: 21, p_crash: 0.05, p_late: 0.05, ..Default::default() });
    let cfg = Config { segment_rows: 900, expire_every: 256, compact_fanin: 3, ..Default::default() };
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut shard: Shard<Text> = Shard::open(store.clone(), cfg.clone(), 3).unwrap();
    assert!(!shard.lake().config().inline_jobs);
    let mut oracle = Oracle::default();
    let mut saw_outstanding = false;
    for (n, ev) in events.iter().enumerate() {
        shard.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
        saw_outstanding |= shard.outstanding() > 0;
        if n % (events.len() / 6) == 0 {
            same(&shard, &oracle, &info.projects, "mid-stream");
        }
    }
    assert!(saw_outstanding, "no job was ever handed to a worker");
    same(&shard, &oracle, &info.projects, "end of stream");
    shard.drain().unwrap();
    assert_eq!((shard.outstanding(), shard.lake().frozen_batches()), (0, 0));
    assert!(shard.lake().levels().last().is_some_and(|l| l.0 >= 2), "levels: {:?}", shard.lake().levels());
    same(&shard, &oracle, &info.projects, "drained");
    shard.checkpoint().unwrap();
    same(&shard, &oracle, &info.projects, "after checkpoint");

    let lake = shard.close().unwrap();
    assert_eq!(lake.unsealed_rows(), 0);
    same(&lake, &oracle, &info.projects, "closed");
    drop(lake);
    let reopened: Lake<Text> = Lake::open(store, cfg).unwrap();
    same(&reopened, &oracle, &info.projects, "reopened");
}
