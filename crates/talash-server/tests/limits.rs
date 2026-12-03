//! Error paths, limits, back-pressure and robustness.

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use common::*;
use serde_json::json;
use talash_server::{Server, ServerConfig};

fn one_event() -> Vec<u8> {
    br#"{"type":"start","run_id":"1","project":"p","ts":1000,"name":"x"}"#.to_vec()
}

#[test]
fn health_stats_routes_and_errors() {
    let dir = temp_dir("errors");
    let mut cfg = small_config(&dir, 2);
    cfg.max_body_bytes = 1024;
    let (server, c) = start(cfg);

    let r = c.get("/healthz");
    assert_eq!((r.status, r.json()), (200, json!({"ok": true})));
    assert_eq!(r.header("content-type"), Some("application/json"));
    let s = c.get("/v1/stats");
    assert_eq!(s.status, 200);
    let s = s.json();
    assert_eq!(s["shards"].as_array().unwrap().len(), 2);
    for k in ["segments", "unsealed_rows", "last_seq", "log_files", "sizes"] {
        assert!(s["shards"][0].get(k).is_some(), "{k} missing in {s}");
    }

    // 404 and 405.
    assert_eq!(c.get("/nope").status, 404);
    assert_eq!(c.post("/v1/nope", b"{}").status, 404);
    let r = c.get("/v1/events");
    assert_eq!((r.status, r.header("allow")), (405, Some("POST")));
    assert_eq!(c.post("/healthz", b"").status, 405);
    assert_eq!(c.with("GET", "/runs/abc", &[], b"").status, 405);

    // 413: declared length over the limit, and a chunked body over it.
    let big = vec![b' '; 4000];
    let r = c.post("/v1/events", &big);
    assert_eq!(r.status, 413, "{}", r.body);
    assert!(r.body.contains("1024"));
    let mut sock = TcpStream::connect(c.0).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut req = b"POST /v1/events HTTP/1.1\r\nHost: x\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    for _ in 0..4 {
        req.extend_from_slice(b"400\r\n");
        req.extend_from_slice(&[b' '; 0x400]);
        req.extend_from_slice(b"\r\n");
    }
    req.extend_from_slice(b"0\r\n\r\n");
    sock.write_all(&req).unwrap();
    let mut out = String::new();
    let _ = sock.read_to_string(&mut out);
    assert!(out.starts_with("HTTP/1.1 413"), "{out}");

    // 400: bad JSON, wrong content, wrong shape.
    for (path, body) in [
        ("/v1/traces", &b"this is not json"[..]),
        ("/v1/traces", b"[1,2,3]"),
        ("/runs", b"\"just a string\""),
        ("/runs/batch", b"{\"post\": 5}"),
        ("/feedback", b"{{{"),
        ("/v1/query", b"not json"),
        ("/v1/query", b"[]"),
        ("/v1/query", br#"{"op":"top_runs"}"#),
        ("/v1/query", br#"{"op":"frobnicate"}"#),
    ] {
        let r = c.post(path, body);
        assert_eq!(r.status, 400, "{path} {:?} -> {}", String::from_utf8_lossy(body), r.body);
        let v = r.json();
        assert_eq!(v["ok"], false);
        assert!(!v["error"].as_str().unwrap().is_empty());
    }
    let r = c.with("PATCH", "/runs/abc", &[], b"[1]");
    assert_eq!(r.status, 400, "{}", r.body);
    // One bad line is a per-item rejection, not a failed request.
    let r = c.post("/v1/events", b"not an event\n");
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.json()["rejected"][0]["index"], 0);
    assert_eq!(r.json()["accepted"], 0);

    // 415: compressed bodies are not understood.
    let r = c.with("POST", "/v1/traces", &[("Content-Encoding", "gzip")], b"\x1f\x8b");
    assert_eq!(r.status, 415, "{}", r.body);
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn query_endpoint_is_read_only() {
    let dir = temp_dir("readonly");
    let (server, c) = start(small_config(&dir, 1));
    assert_eq!(c.post("/v1/events", &one_event()).status, 200);
    for q in [
        json!({"op": "ingest", "events": []}),
        json!({"op": "ingest", "events": [{"type": "start", "run_id": "2", "project": "p", "ts": 5}]}),
        json!({"op": "flush"}),
        json!({"op": "seal_all"}),
    ] {
        let r = c.post("/v1/query", q.to_string().as_bytes());
        assert_eq!(r.status, 400, "{q}: {}", r.body);
        assert!(r.json()["error"].as_str().unwrap().contains("ingest endpoints"), "{}", r.body);
    }
    // Nothing leaked in: still exactly one run.
    assert_eq!(c.query(json!({"op": "aggregate", "filter": {"project": "p"}}))["count"], 1);
    // Every read op is accepted.
    for q in [
        json!({"op": "top_runs", "filter": {"project": "p"}}),
        json!({"op": "aggregate", "filter": {"project": "p"}}),
        json!({"op": "trace", "project": "p", "trace_id": "1"}),
        json!({"op": "search", "project": "p", "term": "x"}),
        json!({"op": "feedback", "project": "p", "key": "k"}),
        json!({"op": "scan", "filter": {"project": "p"}}),
        json!({"op": "stats"}),
    ] {
        c.query(q);
    }
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_full_shard_queue_answers_503_without_blocking() {
    let dir = temp_dir("busy");
    let mut cfg = small_config(&dir, 1);
    cfg.queue_capacity = 1;
    cfg.shard_delay = Duration::from_millis(700);
    let (server, c) = start(cfg);
    let (a, b) = std::thread::scope(|s| {
        // A is taken by the shard thread, which then sleeps on it.
        let a = s.spawn(|| c.post("/v1/events", &one_event()));
        std::thread::sleep(Duration::from_millis(250));
        // B waits in the queue (capacity 1).
        let b = s.spawn(|| c.post("/v1/events", &one_event()));
        std::thread::sleep(Duration::from_millis(250));
        // C finds the queue full, and is turned away at once.
        let t = std::time::Instant::now();
        let r = c.post("/v1/events", &one_event());
        assert_eq!(r.status, 503, "{}", r.body);
        assert_eq!(r.header("retry-after"), Some("1"));
        assert!(t.elapsed() < Duration::from_millis(400), "503 took {:?}", t.elapsed());
        // Health checks do not go through the shard and stay responsive.
        assert_eq!(c.get("/healthz").status, 200);
        (a.join().unwrap(), b.join().unwrap())
    });
    assert_eq!((a.status, b.status), (200, 200));
    // Once drained, requests are accepted again.
    assert_eq!(c.post("/v1/events", &one_event()).status, 200);
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_multi_shard_batch_is_never_half_enqueued() {
    // Fill shard queues, then send a batch that spans every shard: all or nothing.
    let dir = temp_dir("busy3");
    let mut cfg = small_config(&dir, 3);
    cfg.queue_capacity = 1;
    cfg.shard_delay = Duration::from_millis(500);
    let (server, c) = start(cfg);
    let projects: Vec<String> = (0..30).map(|i| format!("p{i}")).collect();
    let line = |p: &str, id: u32| format!("{{\"type\":\"start\",\"run_id\":\"{id:x}\",\"project\":\"{p}\",\"ts\":1000}}\n");
    let spanning: String = projects.iter().enumerate().map(|(i, p)| line(p, i as u32 + 1)).collect();
    std::thread::scope(|s| {
        // Occupy shard threads and fill their queues with project-less probes.
        let hs: Vec<_> = (0..3).map(|_| s.spawn(|| c.post("/v1/events", spanning.as_bytes()))).collect();
        std::thread::sleep(Duration::from_millis(250));
        let more: Vec<_> = (0..2).map(|_| s.spawn(|| c.post("/v1/events", spanning.as_bytes()))).collect();
        std::thread::sleep(Duration::from_millis(250));
        let r = c.post("/v1/events", spanning.as_bytes());
        assert_eq!(r.status, 503, "{}", r.body);
        for h in hs.into_iter().chain(more) {
            let r = h.join().unwrap();
            assert!(r.status == 200 || r.status == 503, "{}", r.status);
        }
    });
    // Only whole batches landed: every shard holds the same number of copies
    // of its share of the batch (events per shard = last_seq).
    let stats = c.get("/v1/stats").json();
    let mut copies = Vec::new();
    for (i, sh) in stats["shards"].as_array().unwrap().iter().enumerate() {
        let share = projects.iter().filter(|p| talash_server::shard_of(p, 3) == i).count() as u64;
        assert!(share > 0);
        let seq = sh["last_seq"].as_u64().unwrap();
        assert_eq!(seq % share, 0, "shard {i} holds a partial batch: {seq} events, share {share}");
        copies.push(seq / share);
    }
    assert!(copies[0] >= 1 && copies.iter().all(|&n| n == copies[0]), "uneven copies: {copies:?}");
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn garbage_on_the_wire_does_not_hurt_the_server() {
    let dir = temp_dir("garbage");
    let (server, c) = start(small_config(&dir, 1));
    for junk in [
        &b"\x00\x01\x02\xff\xfe garbage\r\n\r\n"[..],
        b"GET\r\n\r\n",
        b"POST /v1/events HTTP/1.1\r\nContent-Length: 99999999999999999999\r\n\r\n",
        b"POST /v1/events HTTP/1.1\r\nContent-Length: 50\r\n\r\nshort",
    ] {
        let mut s = TcpStream::connect(c.0).unwrap();
        s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
        let _ = s.write_all(junk);
        let mut sink = Vec::new();
        let _ = s.read_to_end(&mut sink);
    }
    // Invalid UTF-8 in a body is a 400-class answer or a per-line rejection, never a crash.
    let r = c.post("/v1/events", b"\xff\xfe\xfd\n");
    assert!(r.status == 200 || r.status == 400, "{}", r.status);
    let r = c.post("/v1/query", b"\xff\xfe\xfd");
    assert_eq!(r.status, 400);
    // Deeply nested JSON must not overflow the stack.
    let deep = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
    for path in ["/v1/traces", "/runs", "/v1/query", "/feedback"] {
        let r = c.post(path, deep.as_bytes());
        assert!(r.status == 400 || r.status == 200, "{path} -> {}", r.status);
    }
    assert_eq!(c.get("/healthz").status, 200);
    assert_eq!(c.post("/v1/events", &one_event()).status, 200);
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn shard_count_is_fixed_per_data_directory() {
    let dir = temp_dir("shardcount");
    let (server, c) = start(small_config(&dir, 3));
    assert_eq!(c.post("/v1/events", &one_event()).status, 200);
    server.shutdown().unwrap();
    for n in [1, 2, 4] {
        let e = Server::start(small_config(&dir, n)).err().expect("must refuse");
        assert!(e.contains("shard"), "{e}");
    }
    let (server, c) = start(small_config(&dir, 3));
    assert_eq!(c.query(json!({"op": "aggregate", "filter": {"project": "p"}}))["count"], 1);
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn bad_configuration_is_refused() {
    let dir = temp_dir("badcfg");
    let mut cfg = small_config(&dir, 0);
    assert!(Server::start(cfg.clone()).is_err());
    cfg.shards = 1;
    cfg.listen = "256.1.1.1:99999".into();
    assert!(Server::start(cfg).is_err());
    let _ = ServerConfig::new(&dir);
    let _ = std::fs::remove_dir_all(dir);
}
