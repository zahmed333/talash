use std::path::PathBuf;
use std::time::Instant;

use talash_bench::{
    render_json, render_markdown, run_suite, timed_ingest, Engines, Meta, Report,
};
use talash_gen::{generate, GenConfig, Oracle};
use talash_types::TraceEngine;

struct Args {
    threads: usize,
    seed: u64,
    out: PathBuf,
    data: Option<PathBuf>,
    /// Skip the event-log baseline, which needs many gigabytes at large scale.
    lake_only: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut a = Args { threads: 3000, seed: 7, out: PathBuf::from("results-rs"), data: None, lake_only: false };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut val = || it.next().ok_or(format!("{flag} needs a value"));
        match flag.as_str() {
            "--lake-only" => a.lake_only = true,
            "--threads" => a.threads = val()?.parse().map_err(|e| format!("--threads: {e}"))?,
            "--seed" => a.seed = val()?.parse().map_err(|e| format!("--seed: {e}"))?,
            "--out" => a.out = val()?.into(),
            "--data" => a.data = Some(val()?.into()),
            _ => return Err(format!("unknown argument {flag}")),
        }
    }
    Ok(a)
}

/// Engines under test. Each is built empty; add more with one line.
/// Engines that persist data get `data` (the `--data` directory).
fn engines(data: Option<&PathBuf>, lake_only: bool) -> Engines {
    use std::sync::Arc;
    use talash_types::BlobStore;
    // With --data the lake writes real files and reads them back through mmap.
    let store: Arc<dyn BlobStore> = match data {
        Some(dir) => {
            let _ = std::fs::remove_dir_all(dir);
            Arc::new(talash_types::FsStore::new(dir).expect("create data dir"))
        }
        None => Arc::new(talash_types::MemStore::new()),
    };
    let lake: talash_core::Lake<talash_text::Store> =
        talash_core::Lake::open(store, talash_core::Config::default()).expect("open lake");
    let mut all: Engines = Vec::new();
    if !lake_only {
        all.push(("event-log".to_string(), Box::new(talash_baseline::Baseline::new()) as Box<dyn TraceEngine>));
    }
    all.push(("lake".to_string(), Box::new(lake) as Box<dyn TraceEngine>));
    all
}

fn run() -> Result<(), String> {
    let a = parse_args()?;
    let t0 = Instant::now();
    let (events, info) = generate(&GenConfig { threads: a.threads, seed: a.seed, ..Default::default() });
    let gen_secs = t0.elapsed().as_secs_f64();

    let mut oracle = Oracle::default();
    for ev in &events {
        oracle.ingest(ev).map_err(|e| e.to_string())?;
    }
    let meta = Meta {
        threads: a.threads,
        seed: a.seed,
        events: events.len(),
        runs: oracle.run_count(),
        traces: oracle.trace_count(),
        gen_secs,
    };
    eprintln!(
        "generated {} events, {} runs, {} traces in {:.2}s",
        meta.events, meta.runs, meta.traces, gen_secs
    );

    let mut engines = engines(a.data.as_ref(), a.lake_only);
    let mut ingest = Vec::new();
    for (label, e) in engines.iter_mut() {
        let t = timed_ingest(e.as_mut(), &events).map_err(|e| e.to_string())?;
        eprintln!("ingested into {label}: {:.0} events/s", t.events_per_sec);
        ingest.push((label.clone(), t));
    }
    let sizes = engines.iter().map(|(l, e)| (l.clone(), e.sizes())).collect();

    let workloads = run_suite(&events, &info, &oracle, &engines, a.seed).map_err(|e| e.to_string())?;
    let report = Report { meta, sizes, ingest, workloads };

    let md = render_markdown(&report);
    std::fs::create_dir_all(&a.out).map_err(|e| e.to_string())?;
    std::fs::write(a.out.join("results.md"), &md).map_err(|e| e.to_string())?;
    let json = serde_json::to_string_pretty(&render_json(&report)).map_err(|e| e.to_string())?;
    std::fs::write(a.out.join("results.json"), json).map_err(|e| e.to_string())?;
    println!("{md}");
    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
