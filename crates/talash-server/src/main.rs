//! `talash-server`: HTTP ingest and query front door. See the crate docs.
//!
//! Stops cleanly (drains, seals, commits) when stdin reaches EOF or a line
//! `quit` is read. Run it with stdin attached to something that stays open.

use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::process::exit;

use talash_server::{Server, ServerConfig};

const USAGE: &str = "usage: talash-server --data DIR [--listen ADDR] [--shards N] [--workers N] [--http-threads N] \
[--commit-every N] [--max-body-mb N]\n\
  --data DIR         data directory (required)\n\
  --listen ADDR      default 127.0.0.1:4318 (no auth or TLS: keep it on loopback or behind a proxy)\n\
  --shards N         shards, one writer thread each; fixed for a data directory (default 1)\n\
  --workers N        background job threads per shard (default 2)\n\
  --http-threads N   HTTP worker threads (default 8)\n\
  --commit-every N   commit and cut the log every N events per shard, 0 = never (default 50000)\n\
  --max-body-mb N    request body limit in MiB (default 32)\n\
Stops cleanly when stdin reaches EOF or receives a line `quit`.";

/// eprintln! panics when stderr is a closed pipe; a server should not.
fn log(msg: &str) {
    let _ = writeln!(std::io::stderr(), "{msg}");
}

fn die(msg: &str) -> ! {
    eprintln!("talash-server: {msg}\n{USAGE}");
    exit(2)
}

fn main() {
    let mut args = std::env::args().skip(1);
    let mut data: Option<PathBuf> = None;
    let mut cfg = ServerConfig::new("");
    while let Some(a) = args.next() {
        if a == "-h" || a == "--help" {
            println!("{USAGE}");
            return;
        }
        let Some(v) = args.next() else { die(&format!("{a} needs a value")) };
        let num = |v: &str| v.parse::<u64>().unwrap_or_else(|_| die(&format!("{a}: {v:?} is not a number")));
        match a.as_str() {
            "--data" => data = Some(v.into()),
            "--listen" => cfg.listen = v,
            "--shards" => cfg.shards = num(&v) as usize,
            "--workers" => cfg.workers = num(&v) as usize,
            "--http-threads" => cfg.http_threads = num(&v) as usize,
            "--commit-every" => cfg.commit_every_events = num(&v),
            "--max-body-mb" => cfg.max_body_bytes = (num(&v) as usize).saturating_mul(1 << 20),
            _ => die(&format!("unknown flag {a}")),
        }
    }
    cfg.data_dir = data.unwrap_or_else(|| die("--data is required"));
    let server = match Server::start(cfg) {
        Ok(s) => s,
        Err(e) => {
            log(&format!("talash-server: {e}"));
            exit(1);
        }
    };
    log(&format!("talash-server listening on http://{}", server.local_addr()));
    for line in std::io::stdin().lock().lines() {
        match line {
            Ok(l) if l.trim() == "quit" => break,
            Ok(_) => {}
            Err(_) => break,
        }
    }
    log("talash-server: shutting down");
    if let Err(e) = server.shutdown() {
        log(&format!("talash-server: shutdown: {e}"));
        exit(1);
    }
}
