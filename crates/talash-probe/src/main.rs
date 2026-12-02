//! Times the engine core's write path on its own: every `ingest` call is
//! clocked, with a message store that stores nothing, first with background
//! work done inline and then with it handed to worker threads.
//!
//!     cargo run --release -p talash-probe -- 6000 32768

use std::sync::Arc;
use std::time::Instant;

use talash_core::{Config, Lake};
use talash_gen::{generate, GenConfig};
use talash_host::Shard;
use talash_types::{
    BlobStore, Event, Filter, Id, ListRef, MemStore, MsgId, Result, Stats, TextStore, TraceEngine,
};

/// A message store that stores nothing.
struct NullText;

impl TextStore for NullText {
    fn open(_: Arc<dyn BlobStore>, _: &str) -> Result<Self> {
        Ok(NullText)
    }
    fn put_list(&mut self, _: &[Arc<str>], _: Id) -> ListRef {
        ListRef::EMPTY
    }
    fn read_list(&self, _: ListRef, _: &mut Vec<MsgId>) {}
    fn msg_len(&self, _: MsgId) -> u32 {
        0
    }
    fn get(&self, _: MsgId, _: &mut Vec<u8>, _: &mut Stats) -> Result<()> {
        Ok(())
    }
    fn search(&self, _: &str, _: &mut Vec<Id>, _: &mut Stats) {}
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
    fn sizes(&self) -> (u64, u64) {
        (0, 0)
    }
}

fn report(label: &str, mut us: Vec<f64>, tail: &str) {
    let total: f64 = us.iter().sum();
    us.sort_by(|a, b| a.total_cmp(b));
    let q = |p: f64| us[((us.len() as f64 * p) as usize).min(us.len() - 1)];
    // The five slowest calls, so one-off scheduler hiccups can be told apart
    // from pauses that recur with every seal or compaction.
    let worst: Vec<String> = us.iter().rev().take(5).map(|x| format!("{x:.0}")).collect();
    println!(
        "{label:22} {:>8.0} ev/s  p50 {:.2}  p99.9 {:.1}  p99.99 {:.0}  over 1ms: {:<3} over 5ms: {:<3} slowest (us): {}  {tail}",
        us.len() as f64 / (total / 1e6),
        q(0.5),
        q(0.999),
        q(0.9999),
        us.iter().filter(|&&x| x > 1000.0).count(),
        us.iter().filter(|&&x| x > 5000.0).count(),
        worst.join(" "),
    );
}

fn main() {
    let arg = |i: usize, d: usize| std::env::args().nth(i).and_then(|s| s.parse().ok()).unwrap_or(d);
    let (threads, segment_rows) = (arg(1, 6000), arg(2, 32_768));
    let (events, info): (Vec<Event>, _) = generate(&GenConfig { threads, ..Default::default() });
    println!("{} events, segment_rows {segment_rows}; times in microseconds per ingest call", events.len());
    let cfg = Config { segment_rows, ..Default::default() };
    let check = Filter::new(&info.projects[0]).eq("status", "error");

    for round in 0..3 {
        let mut lake: Lake<NullText> = Lake::open(Arc::new(MemStore::new()), cfg.clone()).unwrap();
        let mut us = Vec::with_capacity(events.len());
        for ev in &events {
            let t = Instant::now();
            lake.ingest(ev).unwrap();
            us.push(t.elapsed().as_nanos() as f64 / 1000.0);
        }
        let inline_answer = lake.aggregate(&check, &mut Stats::default());
        report("inline", us, &format!("levels {:?}", lake.levels()));

        let mut shard: Shard<NullText> = Shard::open(Arc::new(MemStore::new()), cfg.clone(), 2).unwrap();
        let mut us = Vec::with_capacity(events.len());
        for ev in &events {
            let t = Instant::now();
            shard.ingest(ev).unwrap();
            us.push(t.elapsed().as_nanos() as f64 / 1000.0);
        }
        let t = Instant::now();
        shard.drain().unwrap();
        let drain = t.elapsed().as_secs_f64() * 1e3;
        let t = Instant::now();
        shard.checkpoint().unwrap();
        let commit = t.elapsed().as_secs_f64() * 1e3;
        assert_eq!(shard.lake().aggregate(&check, &mut Stats::default()), inline_answer, "modes disagree");
        report(
            "worker threads",
            us,
            &format!("levels {:?}  drain {drain:.0} ms  commit {commit:.1} ms", shard.lake().levels()),
        );
        if round == 0 {
            println!("(first round includes warm-up)");
        }
    }
}
