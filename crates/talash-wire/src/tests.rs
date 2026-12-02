use std::sync::Arc;

use serde_json::{json, Value as J};
use talash_core::{Config, Lake, PlainText};
use talash_gen::{generate, GenConfig, Oracle};
use talash_types::{Event, MemStore, NumField, Stats, TraceEngine, Value};

use crate::*;

fn lake() -> Lake<PlainText> {
    Lake::open(Arc::new(MemStore::new()), Config::default()).unwrap()
}

fn call(l: &mut Lake<PlainText>, req: J) -> J {
    serde_json::from_str(&handle(l, &req.to_string())).unwrap()
}

fn ok(l: &mut Lake<PlainText>, req: J) -> J {
    let r = call(l, req);
    assert_eq!(r["ok"], true, "{r}");
    r["result"].clone()
}

fn err(l: &mut Lake<PlainText>, req: &str) -> String {
    let r: J = serde_json::from_str(&handle(l, req)).unwrap();
    assert_eq!(r["ok"], false, "{r}");
    assert!(r.get("result").is_none());
    r["error"].as_str().unwrap().to_string()
}

#[test]
fn ids() {
    assert_eq!(parse_id(&json!("ff")).unwrap(), 255);
    assert_eq!(parse_id(&json!("00000000000000000000000000000001")).unwrap(), 1);
    assert_eq!(
        parse_id(&json!("123e4567-e89b-12d3-a456-426614174000")).unwrap(),
        0x123e4567e89b12d3a456426614174000
    );
    assert_eq!(parse_id(&json!(42)).unwrap(), 42);
    assert_eq!(parse_id(&json!(u64::MAX)).unwrap(), u64::MAX as u128);
    assert_eq!(parse_id(&J::Null).unwrap(), 0);
    for bad in [
        json!("xyz"),
        json!(""),
        json!("-"),
        json!("1".repeat(33)),
        json!(-1),
        json!(1.5),
        json!(true),
        json!([1]),
    ] {
        assert!(parse_id(&bad).is_err(), "{bad}");
    }
    assert_eq!(id_to_hex(u128::MAX), "f".repeat(32));
    assert_eq!(id_to_hex(1), format!("{}1", "0".repeat(31)));
    for id in [0u128, 1, 0xdead_beef << 70, u128::MAX] {
        assert_eq!(parse_id(&json!(id_to_hex(id))).unwrap(), id);
    }
}

#[test]
fn start_event_round_trip() {
    let src = r#"{"type":"start","run_id":"a","trace_id":"b","parent_id":"c","thread_id":7,
        "project":"p","ts":1000,"kind":"llm","name":"chat",
        "attrs":{"model":"x","n":3,"ok":true,"f":1.5,"whole":2.0},"tags":["a","b"],"inputs":["hi","there"]}"#;
    let ev = parse_event_str(src).unwrap();
    let Event::Start(s) = &ev else { panic!() };
    assert_eq!((s.run_id, s.trace_id, s.parent_id, s.thread_id), (10, 11, 12, 7));
    assert_eq!((&*s.project, s.ts, &*s.name), ("p", 1000, "chat"));
    assert_eq!(s.kind.as_str(), "llm");
    assert_eq!(s.tags.len(), 2);
    assert_eq!(s.inputs.iter().map(|x| &**x).collect::<Vec<_>>(), ["hi", "there"]);
    let get = |k: &str| s.attrs.iter().find(|(a, _)| &**a == k).unwrap().1.clone();
    assert_eq!(get("model"), Value::str("x"));
    assert_eq!(get("n"), Value::Int(3));
    assert_eq!(get("ok"), Value::Bool(true));
    assert_eq!(get("f"), Value::Float(1.5));
    // 2.0 was written with a fraction, so it stays a float.
    assert_eq!(get("whole"), Value::Float(2.0));

    let j = event_to_json(&ev);
    assert_eq!(j["run_id"], "0000000000000000000000000000000a");
    let again = event_to_json(&parse_event(&j).unwrap());
    assert_eq!(j, again);
}

#[test]
fn end_and_feedback_round_trip() {
    let ev = parse_event_str(
        r#"{"type":"end","run_id":"a","trace_id":"b","thread_id":null,"project":"p","ts":9,
            "status":"error","tokens":123,"cost_nanos":456,"outputs":["done"]}"#,
    )
    .unwrap();
    let Event::End(e) = &ev else { panic!() };
    assert_eq!((e.tokens, e.cost_nanos, e.thread_id), (123, 456, 0));
    assert_eq!(e.status.as_str(), "error");
    assert_eq!(e.outputs.len(), 1);
    let j = event_to_json(&ev);
    assert_eq!(j, event_to_json(&parse_event(&j).unwrap()));

    let ev = parse_event_str(r#"{"type":"feedback","trace_id":"b","project":"p","ts":5,"key":"k","score":1.0}"#)
        .unwrap();
    let Event::Feedback(f) = &ev else { panic!() };
    assert_eq!((&*f.key, f.score, f.trace_id), ("k", 1.0, 11));
    let j = event_to_json(&ev);
    assert_eq!(j, event_to_json(&parse_event(&j).unwrap()));
}

#[test]
fn event_defaults() {
    let Event::Start(s) = parse_event_str(r#"{"type":"start","run_id":1,"project":"p","ts":1}"#).unwrap() else {
        panic!()
    };
    assert_eq!((s.parent_id, s.thread_id, s.trace_id), (0, 0, 0));
    assert!(s.attrs.is_empty() && s.tags.is_empty() && s.inputs.is_empty());
    assert_eq!((&*s.name, s.kind.as_str()), ("", "other"));
    let Event::End(e) = parse_event_str(r#"{"type":"end","run_id":1,"project":"p","ts":1,"status":"success"}"#).unwrap()
    else {
        panic!()
    };
    assert_eq!((e.tokens, e.cost_nanos, e.outputs.len()), (0, 0, 0));
}

#[test]
fn event_errors() {
    for (src, want) in [
        ("not json", "invalid JSON"),
        ("[]", "must be an object"),
        (r#"{"project":"p","ts":1}"#, "missing field type"),
        (r#"{"type":"nope","project":"p","ts":1}"#, "unknown event type"),
        (r#"{"type":"start","project":"p"}"#, "missing field ts"),
        (r#"{"type":"start","project":"p","ts":-1}"#, "ts"),
        (r#"{"type":"start","ts":1}"#, "missing field project"),
        (r#"{"type":"start","project":"p","ts":1,"run_id":"zz"}"#, "run_id"),
        (r#"{"type":"start","project":"p","ts":1,"kind":"wat"}"#, "unknown kind"),
        (r#"{"type":"start","project":"p","ts":1,"attrs":[1]}"#, "attrs must be an object"),
        (r#"{"type":"start","project":"p","ts":1,"attrs":{"a":null}}"#, "attrs.a"),
        (r#"{"type":"start","project":"p","ts":1,"attrs":{"a":[1]}}"#, "attrs.a"),
        (r#"{"type":"start","project":"p","ts":1,"tags":"x"}"#, "tags"),
        (r#"{"type":"start","project":"p","ts":1,"inputs":[1]}"#, "inputs"),
        (r#"{"type":"end","project":"p","ts":1,"status":"open"}"#, "status"),
        (r#"{"type":"end","project":"p","ts":1}"#, "missing field status"),
        (r#"{"type":"end","project":"p","ts":1,"status":"error","tokens":4294967296}"#, "tokens"),
        (r#"{"type":"end","project":"p","ts":1,"status":"error","tokens":"x"}"#, "tokens"),
        (r#"{"type":"feedback","project":"p","ts":1,"key":"k"}"#, "score"),
        (r#"{"type":"feedback","project":"p","ts":1,"score":1}"#, "missing field key"),
    ] {
        let e = parse_event_str(src).unwrap_err();
        assert!(e.contains(want), "{src}: {e}");
    }
}

#[test]
fn filter_round_trip() {
    let src = json!({
        "project": "p",
        "eq": {"status": "error", "model": "x", "n": 3, "ok": false},
        "tags": ["vip", "beta"],
        "time": [10, 20],
        "ranges": [["latency_micros", 5, null], ["tokens", 1, 400], ["cost_nanos", 0]],
    });
    let f = parse_filter(&src).unwrap();
    assert_eq!(&*f.project, "p");
    assert_eq!(f.eq.len(), 6);
    assert_eq!(f.eq.iter().filter(|(k, _)| &**k == "tag").count(), 2);
    assert_eq!(f.time, Some((10, 20)));
    assert_eq!(
        f.ranges,
        vec![
            (NumField::LatencyMicros, 5, u64::MAX),
            (NumField::Tokens, 1, 400),
            (NumField::CostNanos, 0, u64::MAX)
        ]
    );
    let j = filter_to_json(&f);
    let g = parse_filter(&j).unwrap();
    assert_eq!(format!("{:?}", sorted(&f)), format!("{:?}", sorted(&g)));
    assert_eq!(filter_to_json(&g), j);

    let min = parse_filter(&json!({"project": "q"})).unwrap();
    assert!(min.eq.is_empty() && min.time.is_none() && min.ranges.is_empty());
}

fn sorted(f: &talash_types::Filter) -> Vec<String> {
    let mut v: Vec<String> = f.eq.iter().map(|(k, v)| format!("{k}={v:?}")).collect();
    v.sort();
    v
}

#[test]
fn filter_errors() {
    for (f, want) in [
        (json!([]), "must be an object"),
        (json!({}), "missing field project"),
        (json!({"project": 1}), "project must be a string"),
        (json!({"project": "p", "eq": []}), "eq must be an object"),
        (json!({"project": "p", "eq": {"a": null}}), "eq.a"),
        (json!({"project": "p", "tags": [1]}), "tags"),
        (json!({"project": "p", "time": [1]}), "time"),
        (json!({"project": "p", "time": ["a", 2]}), "time[0]"),
        (json!({"project": "p", "ranges": [["nope", 1, 2]]}), "unknown range field"),
        (json!({"project": "p", "ranges": [["tokens"]]}), "each range"),
        (json!({"project": "p", "ranges": [["tokens", -1, 2]]}), "range min"),
        (json!({"project": "p", "ranges": "x"}), "ranges must be an array"),
    ] {
        let e = parse_filter(&f).unwrap_err();
        assert!(e.contains(want), "{f}: {e}");
    }
}

#[test]
fn request_parsing() {
    let p = |v: J| parse_request(&v);
    assert!(matches!(p(json!({"op": "flush"})).unwrap(), Request::Flush));
    assert!(matches!(p(json!({"op": "seal_all"})).unwrap(), Request::SealAll));
    assert!(matches!(p(json!({"op": "stats"})).unwrap(), Request::Stats));
    match p(json!({"op": "top_runs", "filter": {"project": "p"}, "k": 5})).unwrap() {
        Request::TopRuns { k, .. } => assert_eq!(k, 5),
        r => panic!("{r:?}"),
    }
    match p(json!({"op": "top_runs", "filter": {"project": "p"}})).unwrap() {
        Request::TopRuns { k, .. } => assert_eq!(k, 20),
        r => panic!("{r:?}"),
    }
    assert!(matches!(p(json!({"op": "aggregate", "filter": {"project": "p"}})).unwrap(), Request::Aggregate { .. }));
    match p(json!({"op": "trace", "project": "p", "trace_id": "ab", "payload": true})).unwrap() {
        Request::Trace { trace_id, payload, .. } => assert_eq!((trace_id, payload), (0xab, true)),
        r => panic!("{r:?}"),
    }
    match p(json!({"op": "search", "project": "p", "term": "Foo"})).unwrap() {
        Request::Search { term, .. } => assert_eq!(term, "Foo"),
        r => panic!("{r:?}"),
    }
    match p(json!({"op": "feedback", "project": "p", "key": "k", "max_score": 0.5, "k": 3})).unwrap() {
        Request::Feedback { max_score, k, .. } => assert_eq!((max_score, k), (0.5, 3)),
        r => panic!("{r:?}"),
    }
    match p(json!({"op": "scan", "filter": {"project": "p"}, "limit": 7, "payloads": true})).unwrap() {
        Request::Scan { limit, payloads, .. } => assert_eq!((limit, payloads), (7, true)),
        r => panic!("{r:?}"),
    }
    match p(json!({"op": "scan", "filter": {"project": "p"}})).unwrap() {
        Request::Scan { limit, payloads, .. } => assert_eq!((limit, payloads), (DEFAULT_SCAN_LIMIT, false)),
        r => panic!("{r:?}"),
    }
    // Both ingest shapes.
    let ev = json!({"type": "end", "run_id": 1, "project": "p", "ts": 1, "status": "success"});
    match p(json!({"op": "ingest", "events": [ev, ev]})).unwrap() {
        Request::Ingest(v) => assert_eq!(v.len(), 2),
        r => panic!("{r:?}"),
    }
    let mut single = ev.clone();
    single["op"] = json!("ingest");
    match p(single).unwrap() {
        Request::Ingest(v) => assert_eq!(v.len(), 1),
        r => panic!("{r:?}"),
    }
}

#[test]
fn request_errors() {
    for (req, want) in [
        (json!([]), "must be an object"),
        (json!({}), "missing field op"),
        (json!({"op": 3}), "op must be a string"),
        (json!({"op": "drop_table"}), "unknown op"),
        (json!({"op": "top_runs"}), "missing field filter"),
        (json!({"op": "top_runs", "filter": {"project": "p"}, "k": "x"}), "k must"),
        (json!({"op": "top_runs", "filter": {"project": "p"}, "k": -1}), "k must"),
        (json!({"op": "trace", "project": "p"}), "missing field trace_id"),
        (json!({"op": "trace", "project": "p", "trace_id": "zz"}), "trace_id"),
        (json!({"op": "trace", "project": "p", "trace_id": 1, "payload": "yes"}), "payload must"),
        (json!({"op": "search", "project": "p"}), "missing field term"),
        (json!({"op": "feedback", "project": "p", "key": "k", "max_score": "hi"}), "max_score"),
        (json!({"op": "ingest", "events": {}}), "events must be an array"),
        (json!({"op": "ingest", "events": [{"type": "start"}]}), "events[0]"),
        (json!({"op": "ingest"}), "missing field type"),
    ] {
        let e = parse_request(&req).unwrap_err();
        assert!(e.contains(want), "{req}: {e}");
    }
}

#[test]
fn handle_never_panics_on_garbage() {
    let mut l = lake();
    let deep = "[".repeat(10_000);
    for bad in ["", "{", "null", "42", "\"x\"", "[1,2]", r#"{"op":null}"#, "\u{0}", deep.as_str()] {
        err(&mut l, bad);
    }
}

fn start(run: u64, trace: u64, parent: u64, ts: u64, name: &str, attrs: J, inputs: J) -> J {
    json!({"type": "start", "run_id": run, "trace_id": trace, "parent_id": parent, "thread_id": 77,
        "project": "p", "ts": ts, "kind": "llm", "name": name, "attrs": attrs, "tags": ["vip"], "inputs": inputs})
}

fn end(run: u64, trace: u64, ts: u64, status: &str, tokens: u64) -> J {
    json!({"type": "end", "run_id": run, "trace_id": trace, "project": "p", "ts": ts,
        "status": status, "tokens": tokens, "cost_nanos": tokens * 10, "outputs": ["answer one"]})
}

#[test]
fn handle_end_to_end() {
    let mut l = lake();
    let r = ok(
        &mut l,
        json!({"op": "ingest", "events": [
            start(1, 100, 0, 1000, "root", json!({"model": "m1", "n": 3}), json!(["hello world"])),
            start(2, 100, 1, 1100, "child", json!({"model": "m2"}), json!(["secret needle"])),
            end(2, 100, 1500, "error", 50),
            end(1, 100, 2000, "success", 70),
            start(3, 101, 0, 3000, "open one", json!({"model": "m1"}), json!([])),
            {"type": "feedback", "trace_id": 100, "project": "p", "ts": 5000, "key": "score", "score": 0.25},
        ]}),
    );
    assert_eq!(r["ingested"], 6);

    // Single-event ingest shape.
    let mut one = start(4, 102, 0, 4000, "solo", json!({}), json!([]));
    one["op"] = json!("ingest");
    assert_eq!(ok(&mut l, one)["ingested"], 1);

    let top = ok(&mut l, json!({"op": "top_runs", "filter": {"project": "p"}, "k": 3}));
    let ids: Vec<&str> = top.as_array().unwrap().iter().map(|r| r["run_id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["00000000000000000000000000000004", "00000000000000000000000000000003", "00000000000000000000000000000002"]);

    let f = json!({"project": "p", "eq": {"model": "m1"}, "tags": ["vip"], "ranges": [["tokens", 1, null]]});
    let agg = ok(&mut l, json!({"op": "aggregate", "filter": f}));
    assert_eq!(agg, json!({"count": 1, "tokens": 70, "cost_nanos": 700}));
    let agg = ok(&mut l, json!({"op": "aggregate", "filter": {"project": "p", "eq": {"status": "error"}}}));
    assert_eq!(agg["count"], 1);
    assert_eq!(ok(&mut l, json!({"op": "aggregate", "filter": {"project": "zzz"}}))["count"], 0);

    let tr = ok(&mut l, json!({"op": "trace", "project": "p", "trace_id": 100, "payload": true}));
    let runs = tr["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["status"], "success");
    assert_eq!(runs[1]["status"], "error");
    assert_eq!(runs[1]["parent_id"], "00000000000000000000000000000001");
    assert_eq!(runs[0]["end"], 2000);
    assert!(tr["payload_bytes"].as_u64().unwrap() > 0);

    // Search lowercases the term.
    let s = ok(&mut l, json!({"op": "search", "project": "p", "term": "NEEDLE"}));
    assert_eq!(s, json!(["0000000000000000000000000000004d"]));
    assert_eq!(ok(&mut l, json!({"op": "search", "project": "p", "term": "absent"})), json!([]));

    let fb = ok(&mut l, json!({"op": "feedback", "project": "p", "key": "score", "max_score": 0.5, "k": 5}));
    assert_eq!(fb, json!([{"trace_id": "00000000000000000000000000000064", "status": "success"}]));
    let fb = ok(&mut l, json!({"op": "feedback", "project": "p", "key": "score", "max_score": 0.1}));
    assert_eq!(fb, json!([]));

    let sc = ok(&mut l, json!({"op": "scan", "filter": {"project": "p", "eq": {"model": "m2"}}, "payloads": true}));
    let sc = sc.as_array().unwrap();
    assert_eq!(sc.len(), 1);
    let d = &sc[0];
    assert_eq!(d["name"], "child");
    assert_eq!(d["tags"], json!(["vip"]));
    assert_eq!(d["attrs"], json!({"model": "m2"}));
    assert_eq!(d["inputs"], json!(["secret needle"]));
    assert_eq!(d["outputs"], json!(["answer one"]));
    assert_eq!(d["thread_id"], "0000000000000000000000000000004d");
    assert_eq!(d["trace_id"], "00000000000000000000000000000064");
    assert_eq!(d["kind"], "llm");
    assert_eq!(d["status"], "error");
    assert_eq!((d["tokens"].as_u64(), d["start"].as_u64()), (Some(50), Some(1100)));

    // No payloads unless asked; limit applies.
    let sc = ok(&mut l, json!({"op": "scan", "filter": {"project": "p"}, "limit": 2}));
    assert_eq!(sc.as_array().unwrap().len(), 2);
    assert!(sc[0].get("inputs").is_none());
    assert_eq!(ok(&mut l, json!({"op": "scan", "filter": {"project": "p"}, "limit": 0})), json!([]));
    let all = ok(&mut l, json!({"op": "scan", "filter": {"project": "p"}}));
    assert_eq!(all.as_array().unwrap().len(), 4);

    // Sealed and unsealed answer the same.
    let before = ok(&mut l, json!({"op": "top_runs", "filter": {"project": "p"}, "k": 10}));
    assert_eq!(ok(&mut l, json!({"op": "flush"})).get("segments").is_some(), true);
    let sealed = ok(&mut l, json!({"op": "seal_all"}));
    assert_eq!(sealed["unsealed_rows"], 0);
    assert!(sealed["segments"].as_u64().unwrap() >= 1);
    assert_eq!(ok(&mut l, json!({"op": "top_runs", "filter": {"project": "p"}, "k": 10})), before);
    let sc2 = ok(&mut l, json!({"op": "scan", "filter": {"project": "p", "eq": {"model": "m2"}}}));
    assert_eq!(sc2[0]["attrs"], json!({"model": "m2"}));
    assert_eq!(sc2[0]["tags"], json!(["vip"]));

    let st = ok(&mut l, json!({"op": "stats"}));
    assert_eq!(st["projects"], json!(["p"]));
    assert_eq!(st["unsealed_rows"], 0);
    assert!(st["sizes"]["core_bytes"].as_u64().unwrap() > 0);

    // A response always carries counters.
    let r = call(&mut l, json!({"op": "aggregate", "filter": {"project": "p"}}));
    for k in ["segs", "rows", "bytes", "postings"] {
        assert!(r["stats"][k].is_u64(), "{r}");
    }
}

#[test]
fn bad_ingest_reports_error() {
    let mut l = lake();
    let e = err(&mut l, r#"{"op":"ingest","events":[{"type":"end","project":"p","ts":1,"status":"nope"}]}"#);
    assert!(e.contains("events[0]"), "{e}");
    assert!(err(&mut l, r#"{"op":"nope"}"#).contains("unknown op"));
    assert!(err(&mut l, r#"{"op":"top_runs","filter":{"project":"p","ranges":[["x",1,2]]}}"#).contains("range field"));
}

#[test]
fn wire_matches_oracle_on_generated_events() {
    let (events, _) = generate(&GenConfig { threads: 30, seed: 5, ..Default::default() });
    let mut l = lake();
    let mut oracle = Oracle::default();
    for chunk in events.chunks(200) {
        let evs: Vec<J> = chunk.iter().map(event_to_json).collect();
        ok(&mut l, json!({"op": "ingest", "events": evs}));
        for e in chunk {
            oracle.ingest(e).unwrap();
        }
    }
    let mut st = Stats::default();
    let f = talash_types::Filter::new("proj-a").eq("status", "success");
    let want = oracle.aggregate(&f, &mut st);
    let got = ok(&mut l, json!({"op": "aggregate", "filter": filter_to_json(&f)}));
    assert_eq!(got, json!({"count": want.count, "tokens": want.tokens, "cost_nanos": want.cost_nanos}));
    assert!(want.count > 0);
    let want: Vec<String> = oracle.top_runs(&f, 10, &mut st).iter().map(|r| id_to_hex(r.run_id)).collect();
    let got = ok(&mut l, json!({"op": "top_runs", "filter": filter_to_json(&f), "k": 10}));
    let got: Vec<String> = got.as_array().unwrap().iter().map(|r| r["run_id"].as_str().unwrap().into()).collect();
    assert_eq!(got, want);
}
