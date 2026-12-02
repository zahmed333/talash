//! `talash`: serve JSONL requests, import event files, generate demo data.

use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;

use serde_json::json;
use talash_core::{Config, Lake};
use talash_gen::{generate, GenConfig};
use talash_types::{BlobStore, FsStore, MemStore, TraceEngine};

// switch to talash_text::Store when available
type Text = talash_text::Store;

const USAGE: &str = "usage:
  talash serve [--data DIR]
  talash import [--data DIR] FILE.jsonl
  talash gen --threads N [--seed S]";

fn open(data: Option<&PathBuf>) -> Result<Lake<Text>, String> {
    let store: Arc<dyn BlobStore> = match data {
        Some(dir) => Arc::new(FsStore::new(dir).map_err(|e| format!("{}: {e}", dir.display()))?),
        None => Arc::new(MemStore::new()),
    };
    Lake::open(store, Config::default()).map_err(|e| e.to_string())
}

struct Args {
    data: Option<PathBuf>,
    threads: Option<usize>,
    seed: Option<u64>,
    positional: Vec<String>,
}

fn parse_args(raw: &[String]) -> Result<Args, String> {
    let mut a = Args { data: None, threads: None, seed: None, positional: Vec::new() };
    let mut it = raw.iter();
    while let Some(arg) = it.next() {
        let mut value = |name: &str| it.next().cloned().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            "--data" => a.data = Some(PathBuf::from(value("--data")?)),
            "--threads" => {
                a.threads = Some(value("--threads")?.parse().map_err(|_| "--threads must be a number")?)
            }
            "--seed" => a.seed = Some(value("--seed")?.parse().map_err(|_| "--seed must be a number")?),
            s if s.starts_with("--") => return Err(format!("unknown option {s}")),
            _ => a.positional.push(arg.clone()),
        }
    }
    Ok(a)
}

fn serve(data: Option<&PathBuf>) -> Result<(), String> {
    let mut lake = open(data)?;
    let mut input = io::stdin().lock();
    let mut out = BufWriter::new(io::stdout().lock());
    let mut buf = Vec::new();
    loop {
        buf.clear();
        // Bytes, not `lines()`, so invalid UTF-8 becomes an error reply instead of ending the loop.
        if input.read_until(b'\n', &mut buf).map_err(|e| e.to_string())? == 0 {
            break;
        }
        let reply = match std::str::from_utf8(&buf) {
            Ok(line) if line.trim().is_empty() => continue,
            Ok(line) => talash_wire::handle(&mut lake, line),
            Err(_) => json!({"ok": false, "error": "request is not valid UTF-8"}).to_string(),
        };
        out.write_all(reply.as_bytes()).and_then(|_| out.write_all(b"\n")).map_err(|e| e.to_string())?;
        out.flush().map_err(|e| e.to_string())?;
    }
    lake.flush().map_err(|e| e.to_string())
}

fn import(data: Option<&PathBuf>, file: &str) -> Result<(), String> {
    let mut lake = open(data)?;
    let reader = BufReader::new(File::open(file).map_err(|e| format!("{file}: {e}"))?);
    let t0 = Instant::now();
    let mut n = 0u64;
    for (i, line) in reader.lines().enumerate() {
        let line = line.map_err(|e| format!("{file}:{}: {e}", i + 1))?;
        if line.trim().is_empty() {
            continue;
        }
        let ev = talash_wire::parse_event_str(&line).map_err(|e| format!("{file}:{}: {e}", i + 1))?;
        lake.ingest(&ev).map_err(|e| format!("{file}:{}: {e}", i + 1))?;
        n += 1;
    }
    // An import is a batch: persist open runs too, later ends patch them.
    lake.seal_all().map_err(|e| e.to_string())?;
    lake.flush().map_err(|e| e.to_string())?;
    let secs = t0.elapsed().as_secs_f64();
    let rate = if secs > 0.0 { n as f64 / secs } else { 0.0 };
    println!(
        "{}",
        json!({"events": n, "seconds": secs, "events_per_sec": rate, "segments": lake.segment_count()})
    );
    Ok(())
}

fn gen(threads: Option<usize>, seed: Option<u64>) -> Result<(), String> {
    let defaults = GenConfig::default();
    let cfg = GenConfig {
        threads: threads.ok_or("gen needs --threads N")?,
        seed: seed.unwrap_or(defaults.seed),
        ..defaults
    };
    let (events, _) = generate(&cfg);
    let mut out = BufWriter::new(io::stdout().lock());
    for ev in &events {
        writeln!(out, "{}", talash_wire::event_to_json(ev)).map_err(|e| e.to_string())?;
    }
    out.flush().map_err(|e| e.to_string())
}

fn run() -> Result<(), String> {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let Some((cmd, rest)) = raw.split_first() else { return Err(USAGE.into()) };
    let a = parse_args(rest)?;
    match cmd.as_str() {
        "serve" if a.positional.is_empty() => serve(a.data.as_ref()),
        "import" if a.positional.len() == 1 => import(a.data.as_ref(), &a.positional[0]),
        "gen" if a.positional.is_empty() => gen(a.threads, a.seed),
        _ => Err(USAGE.into()),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        // A closed pipe (e.g. `gen | head`) is not worth a message.
        Err(e) if e.contains("os error 232") || e.contains("Broken pipe") => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("talash: {e}");
            ExitCode::from(2)
        }
    }
}
