//! Real agent-SDK payloads (the intake fixtures) through the HTTP front door.

mod common;

use common::*;
use serde_json::{json, Value as J};
use talash_intake::id_from_str;
use talash_wire::id_to_hex;

fn fx(name: &str) -> Vec<u8> {
    std::fs::read(format!("{}/../talash-intake/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"))).unwrap()
}

fn scan(c: Client, project: &str) -> Vec<J> {
    c.query(json!({"op": "scan", "filter": {"project": project}, "limit": 100, "payloads": true})).as_array().unwrap().clone()
}

fn by_name<'a>(rows: &'a [J], name: &str) -> Vec<&'a J> {
    rows.iter().filter(|r| r["name"] == name).collect()
}

fn count(c: Client, project: &str, eq: J) -> u64 {
    c.query(json!({"op": "aggregate", "filter": {"project": project, "eq": eq}}))["count"].as_u64().unwrap()
}

#[test]
fn otlp_fixture_is_stored_and_queryable() {
    for shards in [1, 3] {
        let dir = temp_dir(&format!("otlp{shards}"));
        let (server, c) = start(small_config(&dir, shards));
        let r = c.post("/v1/traces", &fx("otlp_agent.json"));
        assert_eq!((r.status, r.json()), (200, json!({})), "{}", r.body);

        let rows = scan(c, "travel-svc");
        assert_eq!(rows.len(), 5);
        let llm = c.query(json!({"op": "aggregate", "filter": {"project": "travel-svc", "eq": {"kind": "llm", "model": "claude-sonnet"}}}));
        assert_eq!(llm, json!({"count": 3, "tokens": 375, "cost_nanos": 4_500_000}));
        assert_eq!(count(c, "travel-svc", json!({"status": "error"})), 1);
        assert_eq!(count(c, "travel-svc", json!({"kind": "tool"})), 1);
        let tool = by_name(&rows, "get_weather")[0];
        assert_eq!((tool["status"].clone(), tool["outputs"][0].clone()), (json!("success"), json!("{\"temp_c\":18,\"sky\":\"cloudy\"}")));
        let err = rows.iter().find(|r| r["status"] == "error").unwrap();
        assert_eq!(err["attrs"]["error.type"], "rate_limit_error");

        // The other project, and an end-less span left open.
        assert_eq!(count(c, "legacy-proj", json!({"model": "gpt-legacy"})), 1);
        assert_eq!(count(c, "legacy-proj", json!({"status": "open"})), 1);

        // Search returns the conversation thread.
        let conv = id_to_hex(id_from_str("conv-42"));
        let hits = c.query(json!({"op": "search", "project": "travel-svc", "term": "Paris"}));
        assert_eq!(hits, json!([conv]));
        assert_eq!(c.query(json!({"op": "search", "project": "travel-svc", "term": "legacy"})), json!([]));
        assert_eq!(c.query(json!({"op": "search", "project": "legacy-proj", "term": "legacy"})).as_array().unwrap().len(), 1);

        // Trace tree: root plus four children, payloads counted.
        let tree = c.query(json!({"op": "trace", "project": "travel-svc", "trace_id": "5b8efff798038103d269b633813fc60c", "payload": true}));
        let runs = tree["runs"].as_array().unwrap();
        assert_eq!(runs.len(), 5);
        let root = runs.iter().find(|r| r["parent_id"] == id_to_hex(0)).unwrap();
        assert_eq!(runs.iter().filter(|r| r["parent_id"] == root["run_id"]).count(), 4);
        assert!(tree["payload_bytes"].as_u64().unwrap() > 100);

        // Posting the same spans again is accepted (at-least-once) and does not break queries.
        let again = c.post("/v1/traces", &fx("otlp_agent.json"));
        assert_eq!(again.status, 200);
        server.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn otlp_reports_partial_success() {
    let dir = temp_dir("otlp-partial");
    let (server, c) = start(small_config(&dir, 1));
    let body = json!({"resourceSpans": [{"scopeSpans": [{"spans": [
        {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "00f067aa0ba902b2", "name": "ok",
         "startTimeUnixNano": "1700000000000000000", "endTimeUnixNano": "1700000001000000000"},
        {"traceId": "nope", "spanId": "zz", "name": "bad"}
    ]}]}]});
    let r = c.post("/v1/traces", body.to_string().as_bytes());
    assert_eq!(r.status, 200, "{}", r.body);
    let v = r.json();
    assert_eq!(v["partialSuccess"]["rejectedSpans"], "1", "{v}");
    assert!(v["partialSuccess"]["errorMessage"].as_str().unwrap().contains("span 1"), "{v}");
    assert_eq!(count(c, "default", json!({})), 1);
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn langsmith_create_then_update_by_batch_and_by_patch() {
    for shards in [1, 3] {
        let dir = temp_dir(&format!("ls{shards}"));
        let (server, c) = start(small_config(&dir, shards));
        let fixture: J = serde_json::from_slice(&fx("langsmith_batch.json")).unwrap();
        let (posts, patches) = (fixture["post"].as_array().unwrap().clone(), fixture["patch"].as_array().unwrap().clone());
        let run = |n: u8| format!("aaaaaaaa-0000-4000-8000-00000000000{n}");

        // Create: five items, one malformed; run 2 carries its own end.
        let r = c.post("/runs/batch", json!({"post": posts}).to_string().as_bytes());
        assert_eq!(r.status, 200, "{}", r.body);
        let v = r.json();
        assert_eq!(v["accepted"], 5, "{v}");
        assert_eq!(v["rejected"].as_array().unwrap().len(), 1);
        assert_eq!(v["rejected"][0]["index"], 4);
        assert!(v["rejected"][0]["reason"].as_str().unwrap().contains("start_time"));
        assert_eq!(count(c, "support", json!({"status": "open"})), 3);
        assert_eq!(count(c, "support", json!({"status": "success"})), 1);

        // Update run 3 by PATCH /runs/{id}; the body names no project.
        let mut body = patches[0].clone();
        body.as_object_mut().unwrap().remove("id");
        let r = c.with("PATCH", &format!("/runs/{}", run(3)), &[], body.to_string().as_bytes());
        assert_eq!((r.status, r.json()["accepted"].clone()), (200, json!(1)), "{}", r.body);
        assert_eq!(count(c, "support", json!({"status": "open"})), 2);

        // Update runs 4 and 1 (and one item with no end) through the batch endpoint.
        let r = c.post("/runs/batch", json!({"patch": [patches[1], patches[2], patches[3]]}).to_string().as_bytes());
        assert_eq!(r.status, 200, "{}", r.body);
        let v = r.json();
        assert_eq!((v["accepted"].clone(), v["rejected"][0]["index"].clone()), (json!(2), json!(2)), "{v}");

        let rows = scan(c, "support");
        assert_eq!(rows.len(), 4);
        assert_eq!(count(c, "support", json!({"status": "open"})), 0);
        let root = by_name(&rows, "support-agent")[0];
        assert_eq!(root["status"], "error", "{root}");
        let l2 = rows.iter().find(|r| r["run_id"] == id_to_hex(id_from_str(&run(4)))).unwrap();
        assert_eq!((l2["status"].clone(), l2["tokens"].clone()), (json!("success"), json!(89)));
        assert_eq!(l2["outputs"][0], "assistant: Your parcel arrives Tuesday.");
        let llm = c.query(json!({"op": "aggregate", "filter": {"project": "support", "eq": {"kind": "llm"}}}));
        assert_eq!(llm["tokens"], 62 + 89);
        assert_eq!(count(c, "support", json!({"model": "claude-x"})), 2);

        let tree = c.query(json!({"op": "trace", "project": "support", "trace_id": run(1), "payload": true}));
        assert_eq!(tree["runs"].as_array().unwrap().len(), 4);
        let thread = id_to_hex(0x11111111_2222_4333_8444_555555555555);
        assert_eq!(c.query(json!({"op": "search", "project": "support", "term": "parcel"})), json!([thread]));

        // No project-less End may have created a project of its own.
        let projects = c.query(json!({"op": "stats"}))["projects"].clone();
        assert_eq!(projects, json!(["support"]), "{projects}");

        // Header default project, and the built-in default.
        let create = |id: &str| json!({"id": id, "name": "h", "start_time": "2024-01-01T00:00:05Z"}).to_string();
        let r = c.with("POST", "/runs", &[("x-talash-project", "hdrproj")], create("hdr-1").as_bytes());
        assert_eq!(r.json()["accepted"], 1);
        assert_eq!(c.post("/runs", create("dflt-1").as_bytes()).json()["accepted"], 1);
        assert_eq!((scan(c, "hdrproj").len(), scan(c, "default").len()), (1, 1));
        server.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn projectless_updates_reach_their_run_when_the_route_is_forgotten() {
    // A run map of one entry forgets almost everything, so updates are broadcast.
    let dir = temp_dir("ls-broadcast");
    let mut cfg = small_config(&dir, 3);
    cfg.run_map_cap = 1;
    let (server, c) = start(cfg);
    let projects: Vec<String> = (0..9).map(|i| format!("proj-{i}")).collect();
    for (i, p) in projects.iter().enumerate() {
        let body = json!({"id": format!("run-{i}"), "name": "n", "run_type": "llm", "session_name": p, "start_time": "2024-01-01T00:00:05Z"});
        assert_eq!(c.post("/runs", body.to_string().as_bytes()).status, 200);
    }
    for i in 0..9 {
        let body = json!({"end_time": "2024-01-01T00:00:09Z", "outputs": {"output": "done"}});
        let r = c.with("PATCH", &format!("/runs/run-{i}"), &[], body.to_string().as_bytes());
        assert_eq!(r.status, 200, "{}", r.body);
    }
    for p in &projects {
        assert_eq!(count(c, p, json!({"status": "success"})), 1, "{p}");
        assert_eq!(count(c, p, json!({"status": "open"})), 0, "{p}");
    }
    assert_eq!(c.query(json!({"op": "stats"}))["projects"].as_array().unwrap().len(), 9);
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn feedback_and_native_fixtures() {
    let dir = temp_dir("fb");
    let (server, c) = start(small_config(&dir, 3));
    c.post("/v1/traces", &fx("otlp_agent.json"));
    let r = c.post("/feedback", &fx("feedback.json"));
    assert_eq!(r.status, 200, "{}", r.body);
    let v = r.json();
    assert_eq!(v["rejected"].as_array().unwrap().iter().map(|x| x["index"].as_u64().unwrap()).collect::<Vec<_>>(), [2, 3], "{v}");
    assert_eq!(v["accepted"], 2);
    let got = c.query(json!({"op": "feedback", "project": "travel-svc", "key": "helpfulness", "max_score": 1.0, "k": 10}));
    assert_eq!(got, json!([{"trace_id": "5b8efff798038103d269b633813fc60c", "status": "success"}]));
    // The /v1 alias takes the same body.
    assert_eq!(c.post("/v1/feedback", &fx("feedback.json")).json()["accepted"], 2);

    let r = c.post("/v1/events", &fx("native.jsonl"));
    let v = r.json();
    assert_eq!(r.status, 200, "{v}");
    assert_eq!(v["accepted"], 5, "{v}");
    assert_eq!(v["rejected"].as_array().unwrap().iter().map(|x| x["index"].as_u64().unwrap()).collect::<Vec<_>>(), [4, 7]);
    assert_eq!(count(c, "nat", json!({"kind": "llm", "status": "success"})), 1);
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
