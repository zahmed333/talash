//! A lake is one writer and many readers: queries take `&self` and must give
//! the same answers from any number of threads at once.

use std::sync::Arc;

use talash_core::{Config, Lake, PlainText};
use talash_gen::{generate, GenConfig, Oracle};
use talash_types::{Filter, MemStore, Stats, TraceEngine};

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn concurrent_readers_agree_with_the_oracle() {
    assert_send_sync::<Lake<PlainText>>();
    let (events, info) = generate(&GenConfig { threads: 200, seed: 11, ..Default::default() });
    let cfg = Config { segment_rows: 900, ..Default::default() };
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), cfg).unwrap();
    let mut oracle = Oracle::default();
    for ev in &events {
        lake.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
    }
    let mut filters = Vec::new();
    for p in &info.projects {
        filters.push(Filter::new(p));
        filters.push(Filter::new(p).eq("kind", "llm").eq("status", "success"));
        filters.push(Filter::new(p).eq("status", "error"));
        filters.push(Filter::new(p).eq("model", "haiku-5").eq("env", "prod"));
    }
    let mut st = Stats::default();
    let want: Vec<_> = filters.iter().map(|f| (oracle.top_runs(f, 25, &mut st), oracle.aggregate(f, &mut st))).collect();
    let (lake, filters, want) = (&lake, &filters, &want);
    std::thread::scope(|s| {
        for t in 0..8 {
            s.spawn(move || {
                let mut st = Stats::default();
                for round in 0..40 {
                    for i in 0..filters.len() {
                        let j = (i + t * 7 + round) % filters.len();
                        assert_eq!(lake.top_runs(&filters[j], 25, &mut st), want[j].0);
                        assert_eq!(lake.aggregate(&filters[j], &mut st), want[j].1);
                    }
                }
            });
        }
    });
}
