//! Diagnostic: print the slowest draws of each workload for the lake engine.
//!
//!     cargo run --release -p talash-bench --example probe -- 3000

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use talash_bench::{build_workloads, execute};
use talash_core::{Config, Lake};
use talash_gen::{generate, GenConfig};
use talash_types::{MemStore, Stats, TraceEngine};

/// Slowest and 99.99th-percentile ingest call, to expose seal pauses.
fn ingest_tail<T: talash_types::TextStore>(label: &str, events: &[talash_types::Event], segment_rows: usize) {
    let cfg = Config { segment_rows, ..Default::default() };
    let mut lake: Lake<T> = Lake::open(Arc::new(MemStore::new()), cfg).unwrap();
    let mut us: Vec<f64> = Vec::with_capacity(events.len());
    for ev in events {
        let t = Instant::now();
        lake.ingest(ev).unwrap();
        us.push(t.elapsed().as_nanos() as f64 / 1000.0);
    }
    let total: f64 = us.iter().sum();
    us.sort_by(|a, b| a.total_cmp(b));
    let q = |p: f64| us[((us.len() as f64 * p) as usize).min(us.len() - 1)];
    println!(
        "ingest [{label}] {:.0} events/s  p50 {:.2} us  p99 {:.1} us  p99.9 {:.1} us  p99.99 {:.0} us  max {:.0} us  calls over 1 ms: {}  ({} segments)",
        events.len() as f64 / (total / 1e6), q(0.5), q(0.99), q(0.999), q(0.9999), us[us.len() - 1],
        us.iter().filter(|&&x| x > 1000.0).count(), lake.segment_count()
    );
}

/// A message store that stores nothing, to time the engine core alone.
struct NullText;

impl talash_types::TextStore for NullText {
    fn open(_: Arc<dyn talash_types::BlobStore>, _: &str) -> talash_types::Result<Self> {
        Ok(NullText)
    }
    fn put_list(&mut self, _: &[Arc<str>], _: talash_types::Id) -> talash_types::ListRef {
        talash_types::ListRef::EMPTY
    }
    fn read_list(&self, _: talash_types::ListRef, _: &mut Vec<talash_types::MsgId>) {}
    fn msg_len(&self, _: talash_types::MsgId) -> u32 {
        0
    }
    fn get(&self, _: talash_types::MsgId, _: &mut Vec<u8>, _: &mut Stats) -> talash_types::Result<()> {
        Ok(())
    }
    fn search(&self, _: &str, _: &mut Vec<talash_types::Id>, _: &mut Stats) {}
    fn flush(&mut self) -> talash_types::Result<()> {
        Ok(())
    }
    fn sizes(&self) -> (u64, u64) {
        (0, 0)
    }
}

/// The same measurement with background jobs on worker threads.
fn ingest_tail_bg<T: talash_types::TextStore>(label: &str, events: &[talash_types::Event], segment_rows: usize) {
    let cfg = Config { segment_rows, ..Default::default() };
    let mut shard: talash_host::Shard<T> = talash_host::Shard::open(Arc::new(MemStore::new()), cfg, 2).unwrap();
    let mut us: Vec<f64> = Vec::with_capacity(events.len());
    for ev in events {
        let t = Instant::now();
        shard.ingest(ev).unwrap();
        us.push(t.elapsed().as_nanos() as f64 / 1000.0);
    }
    let total: f64 = us.iter().sum();
    let t = Instant::now();
    shard.drain().unwrap();
    let drain_ms = t.elapsed().as_secs_f64() * 1000.0;
    let t = Instant::now();
    shard.checkpoint().unwrap();
    let commit_ms = t.elapsed().as_secs_f64() * 1000.0;
    us.sort_by(|a, b| a.total_cmp(b));
    let q = |p: f64| us[((us.len() as f64 * p) as usize).min(us.len() - 1)];
    println!(
        "ingest [{label}] {:.0} events/s  p50 {:.2} us  p99 {:.1} us  p99.9 {:.1} us  p99.99 {:.0} us  max {:.0} us  calls over 1 ms: {}  (levels {:?}; drain {:.0} ms, commit {:.1} ms)",
        events.len() as f64 / (total / 1e6), q(0.5), q(0.99), q(0.999), q(0.9999), us[us.len() - 1],
        us.iter().filter(|&&x| x > 1000.0).count(), shard.lake().levels(), drain_ms, commit_ms
    );
}

fn main() {
    let threads: usize = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(1000);
    let (events, info) = generate(&GenConfig { threads, ..Default::default() });
    let segment_rows: usize = std::env::args().nth(2).and_then(|s| s.parse().ok()).unwrap_or(32_768);
    for _ in 0..2 {
        ingest_tail::<NullText>("inline, core only", &events, segment_rows);
        ingest_tail_bg::<NullText>("workers, core only", &events, segment_rows);
    }
    ingest_tail::<talash_text::Store>("inline, real text store", &events, segment_rows);
    ingest_tail_bg::<talash_text::Store>("workers, real text store", &events, segment_rows);
    if std::env::args().nth(3).as_deref() == Some("ingest-only") {
        return;
    }
    let cfg = Config { segment_rows, ..Default::default() };
    let mut lake: Lake<talash_text::Store> = Lake::open(Arc::new(MemStore::new()), cfg).unwrap();
    let t0 = Instant::now();
    let mut worst = 0u128;
    for ev in &events {
        let t = Instant::now();
        lake.ingest(ev).unwrap();
        worst = worst.max(t.elapsed().as_micros());
    }
    println!("ingest {:.2}s, {:.0} events/s, slowest single ingest call {} us", t0.elapsed().as_secs_f64(),
        events.len() as f64 / t0.elapsed().as_secs_f64(), worst);
    lake.flush().unwrap();
    println!("{} segments, {} unsealed rows", lake.segment_count(), lake.unsealed_rows());
    {
        use talash_types::Filter;
        let f = || Filter::new("proj-a");
        let cases = vec![
            ("error", f().eq("status", "error")),
            ("staging", f().eq("env", "staging")),
            ("llm", f().eq("kind", "llm")),
            ("error+staging", f().eq("status", "error").eq("env", "staging")),
            ("error+llm", f().eq("status", "error").eq("kind", "llm")),
            ("staging+llm", f().eq("env", "staging").eq("kind", "llm")),
            ("all three", f().eq("status", "error").eq("env", "staging").eq("kind", "llm")),
            ("dev+llm", f().eq("env", "dev").eq("kind", "llm")),
            ("tiny-rare", f().eq("model", "tiny-rare")),
        ];
        for (name, flt) in cases {
            for k in [50usize, 100_000] {
                let mut best = f64::MAX;
                let mut st = Stats::default();
                let mut n = 0;
                for _ in 0..5 {
                    st = Stats::default();
                    let t0 = Instant::now();
                    for _ in 0..50 {
                        n = black_box(lake.top_runs(black_box(&flt), k, &mut st)).len();
                    }
                    best = best.min(t0.elapsed().as_nanos() as f64 / 50_000.0);
                }
                println!("  {name:14} k={k:<6} {best:8.2} us  hits {n:5} segs {} rows {} postings {}", st.segs / 50, st.rows / 50, st.postings / 50);
            }
        }
    }
    for w in build_workloads(&events, &info, 7) {
        if false {
            continue;
        }
        let mut timed: Vec<(f64, usize, Stats)> = Vec::new();
        for (i, d) in w.draws.iter().enumerate() {
            let mut best = f64::MAX;
            let mut st = Stats::default();
            for _ in 0..5 {
                st = Stats::default();
                let t0 = Instant::now();
                for _ in 0..50 {
                    black_box(execute(&lake, black_box(d), &mut st));
                }
                best = best.min(t0.elapsed().as_nanos() as f64 / 50_000.0);
            }
            st.rows /= 50;
            st.segs /= 50;
            st.postings /= 50;
            timed.push((best, i, st));
        }
        timed.sort_by(|a, b| b.0.total_cmp(&a.0));
        println!("\n== {} (median {:.2} us)", w.title, timed[timed.len() / 2].0);
        for (us, i, st) in timed.iter().take(3) {
            let d = format!("{:?}", w.draws[*i]);
            println!("  {us:8.2} us  segs {} rows {} postings {}  {}", st.segs, st.rows, st.postings, &d[..d.len().min(230)]);
        }
    }
}
