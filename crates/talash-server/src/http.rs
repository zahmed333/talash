//! Request handling: routing, body limits, adapters, dispatch to shards.

use std::io::Read;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::mpsc::channel;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value as J};
use talash_intake::{Batch, Format, IntakeError, Options};
use talash_types::Stats;
use talash_wire::{parse_request, Request};

use crate::queue::{PushError, Queue};
use crate::shard::Cmd;
use crate::Shared;

pub(crate) struct Out {
    pub status: u16,
    pub body: String,
    pub retry_after: bool,
    pub allow: Option<&'static str>,
}

impl Out {
    fn json(status: u16, v: J) -> Out {
        Out { status, body: v.to_string(), retry_after: false, allow: None }
    }
    fn err(status: u16, msg: impl std::fmt::Display) -> Out {
        Out::json(status, json!({"ok": false, "error": msg.to_string()}))
    }
    fn busy() -> Out {
        Out { retry_after: true, ..Out::err(503, "shard queue is full, retry shortly") }
    }
}

/// Turn a panic in a handler into a 500 instead of a dead worker thread.
pub(crate) fn guarded(f: impl FnOnce() -> Out) -> Out {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| Out::err(500, "internal error"))
}

pub(crate) fn run(listener: &tiny_http::Server, shared: &Shared) {
    while !shared.stop.load(Ordering::SeqCst) {
        match listener.recv_timeout(Duration::from_millis(50)) {
            Ok(Some(req)) => serve(shared, req),
            Ok(None) => {}
            Err(e) => {
                if shared.stop.load(Ordering::SeqCst) {
                    break;
                }
                // Not eprintln!: that panics if stderr is a closed pipe.
                let _ = std::io::Write::write_fmt(&mut std::io::stderr(), format_args!("talash-server: accept failed: {e}
"));
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn serve(shared: &Shared, mut req: tiny_http::Request) {
    let out = guarded(|| handle(shared, &mut req));
    let mut resp = tiny_http::Response::from_string(out.body).with_status_code(out.status);
    let mut add = |k: &str, v: &str| {
        if let Ok(h) = tiny_http::Header::from_bytes(k.as_bytes(), v.as_bytes()) {
            resp.add_header(h);
        }
    };
    add("Content-Type", "application/json");
    if out.retry_after {
        add("Retry-After", "1");
    }
    if let Some(a) = out.allow {
        add("Allow", a);
    }
    // The client may have gone away; nothing to do about it.
    let _ = req.respond(resp);
}

enum Route {
    Healthz,
    Stats,
    Query,
    Ingest(Format),
    /// LangSmith update with the run id taken from the path.
    Patch(String),
    NotFound,
    Method(&'static str),
}

fn route(method: &str, url: &str) -> Route {
    let path = url.split(['?', '#']).next().unwrap_or("");
    // Self-hosted LangSmith serves its API under /api/v1.
    let path = path.strip_prefix("/api/v1").filter(|p| p.starts_with('/')).unwrap_or(path);
    let path = if path.len() > 1 { path.trim_end_matches('/') } else { path };
    let only = |allowed: &'static str, ok: bool, r: Route| if ok { r } else { Route::Method(allowed) };
    let post = method == "POST";
    match path {
        "/healthz" => only("GET", method == "GET" || method == "HEAD", Route::Healthz),
        "/v1/stats" => only("GET", method == "GET" || method == "HEAD", Route::Stats),
        "/v1/query" => only("POST", post, Route::Query),
        "/v1/traces" => only("POST", post, Route::Ingest(Format::Otlp)),
        "/runs" | "/runs/batch" => only("POST", post, Route::Ingest(Format::LangSmith)),
        "/feedback" | "/v1/feedback" => only("POST", post, Route::Ingest(Format::Feedback)),
        "/v1/events" => only("POST", post, Route::Ingest(Format::Native)),
        _ => match path.strip_prefix("/runs/") {
            Some(id) if !id.is_empty() && !id.contains('/') => {
                if method == "PATCH" {
                    Route::Patch(id.to_string())
                } else {
                    Route::Method("PATCH")
                }
            }
            _ => Route::NotFound,
        },
    }
}

fn header<'a>(req: &'a tiny_http::Request, name: &'static str) -> Option<&'a str> {
    req.headers().iter().find(|h| h.field.equiv(name)).map(|h| h.value.as_str())
}

fn now_micros() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64)
}

fn handle(shared: &Shared, req: &mut tiny_http::Request) -> Out {
    let method = req.method().as_str().to_ascii_uppercase();
    let r = route(&method, req.url());
    match r {
        Route::NotFound => return Out::err(404, "not found"),
        Route::Method(allow) => return Out { allow: Some(allow), ..Out::err(405, "method not allowed") },
        Route::Healthz => return Out::json(200, json!({"ok": true})),
        Route::Stats => return stats(shared),
        _ => {}
    }
    if let Some(enc) = header(req, "Content-Encoding") {
        if !enc.trim().is_empty() && !enc.trim().eq_ignore_ascii_case("identity") {
            return Out::err(415, "Content-Encoding is not supported; send the body uncompressed");
        }
    }
    let max = shared.max_body;
    if req.body_length().is_some_and(|n| n > max) {
        // Swallow a little of the body so the client can read this reply
        // instead of seeing a reset; a huge body is not worth reading.
        let _ = std::io::copy(&mut req.as_reader().take(1 << 20), &mut std::io::sink());
        return Out::err(413, format!("body exceeds the {max}-byte limit"));
    }
    let mut body = Vec::new();
    // Read one past the limit so a chunked body of unknown length is caught too.
    if let Err(e) = req.as_reader().take(max as u64 + 1).read_to_end(&mut body) {
        return Out::err(400, format!("could not read body: {e}"));
    }
    if body.len() > max {
        return Out::err(413, format!("body exceeds the {max}-byte limit"));
    }
    match r {
        Route::Query => query(shared, &body),
        Route::Ingest(format) => {
            let project = header(req, "x-talash-project").map(str::trim).filter(|p| !p.is_empty());
            ingest(shared, format, &body, project)
        }
        Route::Patch(id) => {
            let project = header(req, "x-talash-project").map(str::trim).filter(|p| !p.is_empty());
            // Fold the path id into the body as a one-item `patch` batch.
            let wrapped = match serde_json::from_slice::<J>(&body) {
                Ok(J::Object(mut o)) => {
                    o.insert("id".into(), J::String(id));
                    json!({"patch": [J::Object(o)]})
                }
                Ok(_) => return Out::err(400, "unusable body: expected a run update object"),
                Err(e) => return Out::err(400, format!("invalid JSON: {e}")),
            };
            ingest(shared, Format::LangSmith, wrapped.to_string().as_bytes(), project)
        }
        _ => unreachable!(),
    }
}

fn ingest(shared: &Shared, format: Format, body: &[u8], project: Option<&str>) -> Out {
    let mut opts = Options { now: now_micros(), ..Options::default() };
    if let Some(p) = project {
        opts.default_project = p.to_string();
    }
    let Batch { events, rejected } = match format.parse(body, &opts) {
        Ok(b) => b,
        Err(e @ (IntakeError::Json(_) | IntakeError::Shape(_))) => return Out::err(400, e),
    };
    let accepted = events.len();
    let parts = shared.router.split(events);
    let mut targets = Vec::new();
    let mut waits = Vec::new();
    for (i, evs) in parts.into_iter().enumerate() {
        if evs.is_empty() {
            continue;
        }
        let (tx, rx) = channel();
        targets.push((&*shared.queues[i], Cmd::Append { events: evs, reply: tx }));
        waits.push((i, rx));
    }
    // Indices ascend, which is the lock order push_all needs.
    match Queue::push_all(targets) {
        Ok(()) => {}
        Err(PushError::Full) => return Out::busy(),
        Err(PushError::Closed) => return Out::err(500, "a shard is not running"),
    }
    // Wait for every shard even if one failed, so the reply is complete.
    let mut failure = None;
    for (i, rx) in waits {
        match rx.recv() {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => failure = failure.or(Some(format!("shard {i}: {e}"))),
            Err(_) => failure = failure.or(Some(format!("shard {i} stopped"))),
        }
    }
    if let Some(e) = failure {
        return Out::err(500, format!("ingest failed: {e}"));
    }
    let rejected: Vec<J> = rejected.iter().map(|r| json!({"index": r.index, "reason": r.reason})).collect();
    if format == Format::Otlp {
        // OTLP/HTTP: an empty object means everything was accepted.
        return if rejected.is_empty() {
            Out::json(200, json!({}))
        } else {
            let msg = rejected
                .iter()
                .take(5)
                .map(|r| format!("span {}: {}", r["index"], r["reason"].as_str().unwrap_or("")))
                .collect::<Vec<_>>()
                .join("; ");
            // int64 travels as a string in protobuf JSON.
            Out::json(200, json!({"partialSuccess": {"rejectedSpans": rejected.len().to_string(), "errorMessage": msg}}))
        };
    }
    Out::json(200, json!({"accepted": accepted, "rejected": rejected}))
}

fn stats_json(s: &Stats) -> J {
    json!({"segs": s.segs, "rows": s.rows, "bytes": s.bytes, "postings": s.postings})
}

fn project_of(r: &Request) -> Option<&str> {
    match r {
        Request::TopRuns { filter, .. } | Request::Aggregate { filter } | Request::Scan { filter, .. } => Some(&filter.project),
        Request::Trace { project, .. } | Request::Search { project, .. } | Request::Feedback { project, .. } => Some(project),
        _ => None,
    }
}

fn query(shared: &Shared, body: &[u8]) -> Out {
    let v: J = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => return Out::err(400, format!("invalid JSON: {e}")),
    };
    let req = match parse_request(&v) {
        Ok(r) => r,
        Err(e) => return Out::err(400, e),
    };
    if !req.is_read() {
        return Out::err(400, "only read operations are allowed here; use the ingest endpoints to write");
    }
    let fan_out = project_of(&req).is_none();
    let (tx, rx) = channel();
    let mut targets = Vec::new();
    let mut waits = Vec::new();
    match project_of(&req) {
        Some(p) => {
            let i = shared.router.project_shard(p);
            targets.push((&*shared.queues[i], Cmd::Query { req, reply: tx }));
            waits.push(rx);
        }
        None => {
            // Only `stats` has no project: ask every shard and merge.
            drop((req, tx));
            for q in &shared.queues {
                let (tx, rx) = channel();
                targets.push((&**q, Cmd::Query { req: Request::Stats, reply: tx }));
                waits.push(rx);
            }
        }
    }
    match Queue::push_all(targets) {
        Ok(()) => {}
        Err(PushError::Full) => return Out::busy(),
        Err(PushError::Closed) => return Out::err(500, "a shard is not running"),
    }
    let mut results = Vec::new();
    for rx in waits {
        match rx.recv() {
            Ok(Ok(r)) => results.push(r),
            // Parse succeeded, so a failure here is the query itself (or the lake).
            Ok(Err(e)) => return Out::err(if e == "internal error" { 500 } else { 400 }, e),
            Err(_) => return Out::err(500, "a shard stopped"),
        }
    }
    let (result, st) = if fan_out { merge_stats(results) } else { results.pop().expect("one reply") };
    Out::json(200, json!({"ok": true, "result": result, "stats": stats_json(&st)}))
}

/// Sum per-shard `stats` results into one.
fn merge_stats(parts: Vec<(J, Stats)>) -> (J, Stats) {
    let mut st = Stats::default();
    let (mut segments, mut unsealed) = (0u64, 0u64);
    let mut sizes = [0u64; 3];
    let mut projects: Vec<String> = Vec::new();
    for (j, s) in &parts {
        st.segs += s.segs;
        st.rows += s.rows;
        st.bytes += s.bytes;
        st.postings += s.postings;
        segments += j["segments"].as_u64().unwrap_or(0);
        unsealed += j["unsealed_rows"].as_u64().unwrap_or(0);
        for (i, k) in ["core_bytes", "payload_bytes", "text_index_bytes"].iter().enumerate() {
            sizes[i] += j["sizes"][k].as_u64().unwrap_or(0);
        }
        projects.extend(j["projects"].as_array().into_iter().flatten().filter_map(|p| p.as_str().map(String::from)));
    }
    projects.sort();
    projects.dedup();
    let merged = json!({
        "segments": segments,
        "unsealed_rows": unsealed,
        "projects": projects,
        "sizes": {"core_bytes": sizes[0], "payload_bytes": sizes[1], "text_index_bytes": sizes[2]},
    });
    (merged, st)
}

fn stats(shared: &Shared) -> Out {
    let mut targets = Vec::new();
    let mut waits = Vec::new();
    for q in &shared.queues {
        let (tx, rx) = channel();
        targets.push((&**q, Cmd::Stats { reply: tx }));
        waits.push(rx);
    }
    match Queue::push_all(targets) {
        Ok(()) => {}
        Err(PushError::Full) => return Out::busy(),
        Err(PushError::Closed) => return Out::err(500, "a shard is not running"),
    }
    let mut shards = Vec::new();
    for rx in waits {
        match rx.recv() {
            Ok(Ok(j)) => shards.push(j),
            Ok(Err(e)) => return Out::err(500, e),
            Err(_) => return Out::err(500, "a shard stopped"),
        }
    }
    let sum = |k: &str| shards.iter().map(|s| s[k].as_u64().unwrap_or(0)).sum::<u64>();
    Out::json(
        200,
        json!({
            "ok": true,
            "totals": {
                "segments": sum("segments"),
                "unsealed_rows": sum("unsealed_rows"),
                "log_files": sum("log_files"),
            },
            "tracked_runs": shared.router.tracked_runs(),
            "shards": shards,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panicking_handler_becomes_a_500() {
        let out = guarded(|| panic!("boom"));
        assert_eq!(out.status, 500);
        assert!(out.body.contains("internal error") && !out.body.contains("boom"));
        assert_eq!(guarded(|| Out::json(200, json!({}))).status, 200);
    }

    #[test]
    fn routes() {
        assert!(matches!(route("POST", "/v1/traces?x=1"), Route::Ingest(Format::Otlp)));
        assert!(matches!(route("POST", "/api/v1/runs/batch/"), Route::Ingest(Format::LangSmith)));
        assert!(matches!(route("PATCH", "/runs/abc"), Route::Patch(id) if id == "abc"));
        assert!(matches!(route("GET", "/runs/abc"), Route::Method("PATCH")));
        assert!(matches!(route("GET", "/v1/events"), Route::Method("POST")));
        assert!(matches!(route("POST", "/runs/a/b"), Route::NotFound));
        assert!(matches!(route("GET", "/nope"), Route::NotFound));
    }
}
