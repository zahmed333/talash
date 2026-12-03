#![allow(dead_code)]
//! Test helpers: a tiny HTTP/1.1 client on `TcpStream` and oracle comparison.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Value as J};
use talash_core::Config as LakeConfig;
use talash_gen::{GenInfo, Oracle};
use talash_server::{Server, ServerConfig};
use talash_types::{Event, Filter, NumField, RunRow, Stats, TraceEngine};
use talash_wire::{event_to_json, filter_to_json, id_to_hex};

pub struct Resp {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Resp {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
    pub fn json(&self) -> J {
        serde_json::from_str(&self.body).unwrap_or_else(|e| panic!("reply is not JSON ({e}): {:?}", self.body))
    }
}

pub fn request(addr: SocketAddr, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> std::io::Result<Resp> {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(5))?;
    s.set_read_timeout(Some(Duration::from_secs(60)))?;
    s.set_write_timeout(Some(Duration::from_secs(60)))?;
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n", body.len());
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    s.write_all(head.as_bytes())?;
    s.write_all(body)?;
    let mut raw = Vec::new();
    s.read_to_end(&mut raw)?;
    parse_response(&raw)
}

fn parse_response(raw: &[u8]) -> std::io::Result<Resp> {
    let bad = |m: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("{m}: {:?}", String::from_utf8_lossy(&raw[..raw.len().min(200)])));
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").ok_or_else(|| bad("no header end"))?;
    let head = std::str::from_utf8(&raw[..split]).map_err(|_| bad("non-utf8 head"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().ok_or_else(|| bad("empty"))?;
    let status: u16 = status_line.split(' ').nth(1).and_then(|s| s.parse().ok()).ok_or_else(|| bad("status line"))?;
    let headers: Vec<(String, String)> =
        lines.filter_map(|l| l.split_once(':')).map(|(k, v)| (k.trim().to_string(), v.trim().to_string())).collect();
    let body = &raw[split + 4..];
    let chunked = headers.iter().any(|(k, v)| k.eq_ignore_ascii_case("transfer-encoding") && v.eq_ignore_ascii_case("chunked"));
    let len = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("content-length")).and_then(|(_, v)| v.parse::<usize>().ok());
    let decoded;
    let body: &[u8] = if chunked {
        let (mut out, mut rest) = (Vec::new(), body);
        loop {
            let eol = rest.windows(2).position(|w| w == [13u8, 10]).ok_or_else(|| bad("chunk size"))?;
            let n = usize::from_str_radix(std::str::from_utf8(&rest[..eol]).unwrap_or("").trim(), 16).map_err(|_| bad("chunk size"))?;
            rest = &rest[eol + 2..];
            if n == 0 {
                break;
            }
            if rest.len() < n + 2 {
                return Err(bad("short chunk"));
            }
            out.extend_from_slice(&rest[..n]);
            rest = &rest[n + 2..];
        }
        decoded = out;
        &decoded
    } else {
        match len {
            Some(n) if n <= body.len() => &body[..n],
            Some(_) => return Err(bad("short body")),
            None => body,
        }
    };
    Ok(Resp { status, headers, body: String::from_utf8_lossy(body).into_owned() })
}

#[derive(Clone, Copy)]
pub struct Client(pub SocketAddr);

impl Client {
    pub fn post(&self, path: &str, body: &[u8]) -> Resp {
        request(self.0, "POST", path, &[], body).unwrap_or_else(|e| panic!("POST {path}: {e}"))
    }
    pub fn try_post(&self, path: &str, body: &[u8]) -> std::io::Result<Resp> {
        request(self.0, "POST", path, &[], body)
    }
    pub fn get(&self, path: &str) -> Resp {
        request(self.0, "GET", path, &[], b"").unwrap_or_else(|e| panic!("GET {path}: {e}"))
    }
    pub fn with(&self, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Resp {
        request(self.0, method, path, headers, body).unwrap_or_else(|e| panic!("{method} {path}: {e}"))
    }
    /// POST /v1/query; the reply must be a 200 with ok = true.
    pub fn query(&self, q: J) -> J {
        let r = self.post("/v1/query", q.to_string().as_bytes());
        assert_eq!(r.status, 200, "query {q} -> {} {}", r.status, r.body);
        let v = r.json();
        assert_eq!(v["ok"], true, "{v}");
        v["result"].clone()
    }
}

pub fn temp_dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("talash-server-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

/// Small segments so compaction and sealing happen on a few thousand events.
pub fn small_config(dir: &std::path::Path, shards: usize) -> ServerConfig {
    let mut c = ServerConfig::new(dir);
    c.listen = "127.0.0.1:0".into();
    c.shards = shards;
    c.http_threads = 8;
    c.workers = 1;
    c.commit_every_events = 2500;
    c.lake = LakeConfig { segment_rows: 700, expire_every: 256, compact_fanin: 3, ..Default::default() };
    c.wal.file_bytes = 256 << 10;
    c
}

pub fn start(cfg: ServerConfig) -> (Server, Client) {
    let s = Server::start(cfg).expect("server starts");
    let c = Client(s.local_addr());
    (s, c)
}

pub fn jsonl(events: &[Event]) -> Vec<u8> {
    let mut out = Vec::new();
    for e in events {
        out.extend_from_slice(event_to_json(e).to_string().as_bytes());
        out.push(b'\n');
    }
    out
}

pub fn feed_oracle(o: &mut Oracle, events: &[Event]) {
    for e in events {
        o.ingest(e).unwrap();
    }
}

fn row_json(r: &RunRow) -> J {
    json!({
        "start": r.start, "run_id": id_to_hex(r.run_id), "parent_id": id_to_hex(r.parent_id),
        "end": r.end, "status": r.status.as_str(), "kind": r.kind.as_str(),
        "tokens": r.tokens, "cost_nanos": r.cost_nanos,
    })
}

fn same(label: &str, what: &str, got: J, want: J) -> Result<(), String> {
    if got == want {
        return Ok(());
    }
    let (g, w) = (got.to_string(), want.to_string());
    let cut = |s: &str| s.chars().take(400).collect::<String>();
    Err(format!("{label}: {what} differs\n  got:  {}\n  want: {}", cut(&g), cut(&w)))
}

#[derive(Debug)]
pub struct Compared {
    pub runs: usize,
    pub search_hits: usize,
    pub feedback: usize,
}

/// Compare the server's answers with the oracle's, over several filters,
/// aggregates, traces (with payloads), searches and feedback.
pub fn compare(c: Client, o: &Oracle, info: &GenInfo, label: &str) -> Result<Compared, String> {
    let mut st = Stats::default();
    let (mut runs, mut hits, mut fb, mut traced) = (0, 0, 0, 0);
    for p in &info.projects {
        let f = || Filter::new(p);
        let filters = [
            f(),
            f().eq("status", "open"),
            f().eq("status", "error"),
            f().eq("kind", "llm").eq("status", "success"),
            f().eq("model", "haiku-5"),
            f().range(NumField::LatencyMicros, 2_000_000, u64::MAX),
        ];
        for flt in &filters {
            let want: Vec<J> =
                o.top_runs(flt, 5000, &mut st).iter().map(|r| json!({"start": r.start, "run_id": id_to_hex(r.run_id)})).collect();
            let got = c.query(json!({"op": "top_runs", "filter": filter_to_json(flt), "k": 5000}));
            runs += want.len();
            runs += want.len();
            same(label, &format!("top_runs {flt:?}"), got, J::Array(want))?;
            let a = o.aggregate(flt, &mut st);
            let got = c.query(json!({"op": "aggregate", "filter": filter_to_json(flt)}));
            same(label, &format!("aggregate {flt:?}"), got, json!({"count": a.count, "tokens": a.tokens, "cost_nanos": a.cost_nanos}))?;
        }
        for term in info.needles.iter().take(8) {
            let want: Vec<J> = o.search(p, term, &mut st).into_iter().map(|i| J::String(id_to_hex(i))).collect();
            let got = c.query(json!({"op": "search", "project": p, "term": term}));
            hits += want.len();
            same(label, &format!("search {term}"), got, J::Array(want))?;
        }
        let want: Vec<J> = o
            .feedback(p, "user_score", 1.0, 1000, &mut st)
            .into_iter()
            .map(|(t, s)| json!({"trace_id": id_to_hex(t), "status": s.as_str()}))
            .collect();
        let got = c.query(json!({"op": "feedback", "project": p, "key": "user_score", "max_score": 1.0, "k": 1000}));
        fb += want.len();
        fb += want.len();
        same(label, "feedback", got, J::Array(want))?;
        for r in o.top_runs(&f(), 12, &mut st) {
            let v = o.trace(p, r.run_id, true, &mut st);
            let want = json!({"runs": v.runs.iter().map(row_json).collect::<Vec<_>>(), "payload_bytes": v.payload_bytes});
            let got = c.query(json!({"op": "trace", "project": p, "trace_id": id_to_hex(r.run_id), "payload": true}));
            traced += v.runs.len();
            same(label, "trace", got, want)?;
        }
    }
    // Guard against comparing two empty answers.
    if runs == 0 || traced == 0 {
        return Err(format!("{label}: nothing to compare (runs {runs}, traced runs {traced})"));
    }
    Ok(Compared { runs, search_hits: hits, feedback: fb })
}

/// Post events to /v1/events in batches of `n`; every reply must be a 200 that accepted them all.
pub fn post_events(c: Client, events: &[Event], n: usize) {
    for batch in events.chunks(n) {
        let r = c.post("/v1/events", &jsonl(batch));
        assert_eq!(r.status, 200, "{}", r.body);
        let v = r.json();
        assert_eq!(v["accepted"], batch.len(), "{v}");
        assert_eq!(v["rejected"], json!([]), "{v}");
    }
}

/// The thread each event belongs to, so slices can be split without
/// separating events that must stay in order.
pub fn thread_keys(events: &[Event]) -> Vec<u128> {
    let mut by_run: HashMap<u128, u128> = HashMap::new();
    let mut by_trace: HashMap<u128, u128> = HashMap::new();
    for e in events {
        if let Event::Start(s) = e {
            by_run.insert(s.run_id, s.thread_id);
            by_trace.insert(s.trace_id, s.thread_id);
        }
    }
    events
        .iter()
        .map(|e| match e {
            Event::Start(s) => s.thread_id,
            Event::End(x) => by_run.get(&x.run_id).copied().unwrap_or(x.thread_id),
            Event::Feedback(f) => by_trace.get(&f.trace_id).copied().unwrap_or(f.trace_id),
        })
        .collect()
}
