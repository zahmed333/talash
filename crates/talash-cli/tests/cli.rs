//! Drives the built binary over its JSONL protocol and checks every answer
//! against the brute-force oracle fed the same events.

use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};

use serde_json::{json, Value as J};
use talash_gen::{generate, GenConfig, GenInfo, Oracle};
use talash_types::{Event, Filter, NumField, Stats, Status, TraceEngine};
use talash_wire::{event_to_json, filter_to_json, id_to_hex};

const BIN: &str = env!("CARGO_BIN_EXE_talash");

fn workload() -> (Vec<Event>, GenInfo) {
    generate(&GenConfig { threads: 40, seed: 11, p_crash: 0.05, p_late: 0.05, ..Default::default() })
}

fn oracle_of(events: &[Event]) -> Oracle {
    let mut o = Oracle::default();
    for e in events {
        o.ingest(e).unwrap();
    }
    o
}

/// Run `talash <args>` with `lines` on stdin; returns stdout lines.
fn run(args: &[&str], lines: Vec<String>) -> Vec<String> {
    let mut child = Command::new(BIN)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    // Write from a thread so a full stdout pipe can never deadlock us.
    let writer = std::thread::spawn(move || {
        for l in lines {
            stdin.write_all(l.as_bytes()).unwrap();
            stdin.write_all(b"\n").unwrap();
        }
    });
    let out: Vec<String> = BufReader::new(child.stdout.take().unwrap()).lines().map(|l| l.unwrap()).collect();
    writer.join().unwrap();
    assert!(child.wait().unwrap().success());
    out
}

fn tmp(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("talash-cli-test-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn row_json(r: &talash_types::RunRow) -> J {
    json!({"start": r.start, "run_id": id_to_hex(r.run_id), "parent_id": id_to_hex(r.parent_id),
        "end": r.end, "status": r.status.as_str(), "kind": r.kind.as_str(), "tokens": r.tokens,
        "cost_nanos": r.cost_nanos})
}

fn filters(info: &GenInfo) -> Vec<Filter> {
    let mut v = Vec::new();
    for p in &info.projects[..3] {
        v.push(Filter::new(p));
        v.push(Filter::new(p).eq("status", "error"));
        v.push(Filter::new(p).eq("kind", "llm").eq("status", "success"));
        v.push(Filter::new(p).eq("tag", "vip"));
        v.push(Filter::new(p).eq("model", &info.models[0]));
        v.push(Filter::new(p).range(NumField::Tokens, 1, 400));
        v.push(Filter::new(p).range(NumField::LatencyMicros, 100_000, u64::MAX));
    }
    v.push(Filter::new("no-such-project"));
    v
}

/// (request, expected result) pairs.
fn queries(events: &[Event], info: &GenInfo, oracle: &Oracle) -> Vec<(J, J)> {
    let mut st = Stats::default();
    let mut q = Vec::new();
    for f in filters(info) {
        let fj = filter_to_json(&f);
        let top = oracle.top_runs(&f, 20, &mut st);
        q.push((
            json!({"op": "top_runs", "filter": fj, "k": 20}),
            J::Array(top.iter().map(|r| json!({"start": r.start, "run_id": id_to_hex(r.run_id)})).collect()),
        ));
        let a = oracle.aggregate(&f, &mut st);
        q.push((
            json!({"op": "aggregate", "filter": fj}),
            json!({"count": a.count, "tokens": a.tokens, "cost_nanos": a.cost_nanos}),
        ));
    }
    let traces: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            Event::Start(s) if s.parent_id == 0 => Some((s.project.to_string(), s.trace_id)),
            _ => None,
        })
        .step_by(7)
        .take(10)
        .chain([("proj-a".to_string(), 12345)])
        .collect();
    for (project, tid) in traces {
        for payload in [false, true] {
            let v = oracle.trace(&project, tid, payload, &mut st);
            q.push((
                json!({"op": "trace", "project": project, "trace_id": id_to_hex(tid), "payload": payload}),
                json!({"runs": v.runs.iter().map(row_json).collect::<Vec<_>>(), "payload_bytes": v.payload_bytes}),
            ));
        }
    }
    for max in [0.0, 0.5, 1.0] {
        for p in &info.projects[..3] {
            let fb = oracle.feedback(p, "user_score", max, 10, &mut st);
            q.push((
                json!({"op": "feedback", "project": p, "key": "user_score", "max_score": max, "k": 10}),
                J::Array(fb.iter().map(|(t, s): &(u128, Status)| json!({"trace_id": id_to_hex(*t), "status": s.as_str()})).collect()),
            ));
        }
    }
    for term in info.needles.iter().take(6).chain(&info.vocab[..2]) {
        for p in &info.projects[..3] {
            let ids = oracle.search(p, term, &mut st);
            q.push((
                json!({"op": "search", "project": p, "term": term}),
                J::Array(ids.iter().map(|i| J::String(id_to_hex(*i))).collect()),
            ));
        }
    }
    q
}

fn check(responses: &[String], qs: &[(J, J)]) {
    assert_eq!(responses.len(), qs.len());
    let mut nonempty = 0;
    for (line, (req, want)) in responses.iter().zip(qs) {
        let r: J = serde_json::from_str(line).unwrap();
        assert_eq!(r["ok"], true, "{req} -> {line}");
        assert_eq!(&r["result"], want, "{req}");
        nonempty += (want != &json!([]) && want["count"] != json!(0)) as u32;
    }
    assert!(nonempty > 20, "too few non-trivial answers: {nonempty}");
}

#[test]
fn serve_matches_oracle() {
    let (events, info) = workload();
    let oracle = oracle_of(&events);
    let qs = queries(&events, &info, &oracle);

    let mut lines = vec![String::new(), "   ".to_string()]; // blank lines are skipped
    let n_ingest = events.chunks(300).count();
    for chunk in events.chunks(300) {
        lines.push(json!({"op": "ingest", "events": chunk.iter().map(event_to_json).collect::<Vec<_>>()}).to_string());
    }
    lines.extend(qs.iter().map(|(r, _)| r.to_string()));
    lines.push("this is not json".into());
    lines.push(json!({"op": "stats"}).to_string());

    let out = run(&["serve"], lines);
    assert_eq!(out.len(), n_ingest + qs.len() + 2);
    let total: u64 = out[..n_ingest]
        .iter()
        .map(|l| serde_json::from_str::<J>(l).unwrap()["result"]["ingested"].as_u64().unwrap())
        .sum();
    assert_eq!(total as usize, events.len());
    check(&out[n_ingest..n_ingest + qs.len()], &qs);

    let bad: J = serde_json::from_str(&out[out.len() - 2]).unwrap();
    assert_eq!(bad["ok"], false);
    let stats: J = serde_json::from_str(&out[out.len() - 1]).unwrap();
    assert_eq!(stats["ok"], true);
    assert!(stats["result"]["projects"].as_array().unwrap().len() >= 3);
}

#[test]
fn gen_import_and_persistent_serve() {
    let (events, info) = workload();
    let oracle = oracle_of(&events);

    // `gen` emits exactly the generator's events, one JSON object per line.
    let out = run(&["gen", "--threads", "40", "--seed", "11"], vec![]);
    let (want, _) = generate(&GenConfig { threads: 40, seed: 11, ..Default::default() });
    let want: Vec<String> = want.iter().map(|e| event_to_json(e).to_string()).collect();
    assert!(want.len() > 100);
    assert_eq!(out, want);

    // Import our own (oracle-matching) events from a file into a data dir.
    let dir = tmp("data");
    let file = tmp("events.jsonl");
    let body: String = events.iter().map(|e| event_to_json(e).to_string() + "\n").collect();
    std::fs::write(&file, body).unwrap();
    let summary = Command::new(BIN)
        .args(["import", "--data", dir.to_str().unwrap(), file.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(summary.status.success(), "{}", String::from_utf8_lossy(&summary.stderr));
    let s: J = serde_json::from_slice(&summary.stdout).unwrap();
    assert_eq!(s["events"].as_u64().unwrap() as usize, events.len());
    assert!(s["segments"].as_u64().unwrap() >= 1);
    assert!(s["events_per_sec"].as_f64().unwrap() > 0.0);

    // A fresh process over the same directory sees the structured data.
    let qs: Vec<(J, J)> = queries(&events, &info, &oracle)
        .into_iter()
        .filter(|(r, _)| r["op"] != "search" && r["payload"] != json!(true))
        .collect();
    let lines = qs.iter().map(|(r, _)| r.to_string()).collect();
    let out = run(&["serve", "--data", dir.to_str().unwrap()], lines);
    check(&out, &qs);

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&file);
}

#[test]
fn bad_usage_and_bad_import() {
    let o = Command::new(BIN).output().unwrap();
    assert!(!o.status.success());
    assert!(String::from_utf8_lossy(&o.stderr).contains("usage"));
    let o = Command::new(BIN).args(["gen"]).output().unwrap();
    assert!(!o.status.success());
    let file = tmp("bad.jsonl");
    std::fs::write(&file, "{\"type\":\"nope\"}\n").unwrap();
    let o = Command::new(BIN).args(["import", file.to_str().unwrap()]).output().unwrap();
    assert!(!o.status.success());
    assert!(String::from_utf8_lossy(&o.stderr).contains(":1:"));
    let _ = std::fs::remove_file(&file);
}
