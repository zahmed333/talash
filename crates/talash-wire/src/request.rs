//! Requests, responses and the shared executor.

use serde_json::{json, Map, Value as J};
use talash_core::{Lake, RunDetail};
use talash_types::{Event, Filter, Id, Stats, Status, TextStore, TraceEngine, Value};

use crate::event::{
    id_to_hex, obj, opt_id, opt_u64, parse_event, parse_filter, req_str, value_to_json,
};
use crate::WireResult as R;

/// Rows returned by `scan` when the request gives no `limit`.
pub const DEFAULT_SCAN_LIMIT: usize = 100;
const DEFAULT_K: u64 = 20;

#[derive(Debug)]
pub enum Request {
    Ingest(Vec<Event>),
    Flush,
    SealAll,
    TopRuns { filter: Filter, k: usize },
    Aggregate { filter: Filter },
    Trace { project: String, trace_id: Id, payload: bool },
    Search { project: String, term: String },
    Feedback { project: String, key: String, max_score: f64, k: usize },
    Scan { filter: Filter, limit: usize, payloads: bool },
    Stats,
}

fn filter_of(o: &Map<String, J>) -> R<Filter> {
    parse_filter(o.get("filter").ok_or("missing field filter")?)
}

fn opt_bool(o: &Map<String, J>, k: &str) -> R<bool> {
    match o.get(k) {
        None | Some(J::Null) => Ok(false),
        Some(J::Bool(b)) => Ok(*b),
        Some(_) => Err(format!("{k} must be a boolean")),
    }
}

fn opt_usize(o: &Map<String, J>, k: &str, default: u64) -> R<usize> {
    Ok(usize::try_from(opt_u64(o, k, default)?).unwrap_or(usize::MAX))
}

pub fn parse_request(v: &J) -> R<Request> {
    let o = obj(v, "request")?;
    let op = req_str(o, "op")?;
    Ok(match op {
        "ingest" => match o.get("events") {
            Some(J::Array(a)) => Request::Ingest(
                a.iter()
                    .enumerate()
                    .map(|(i, e)| parse_event(e).map_err(|m| format!("events[{i}]: {m}")))
                    .collect::<R<_>>()?,
            ),
            Some(_) => return Err("events must be an array".into()),
            None => Request::Ingest(vec![parse_event(v)?]),
        },
        "flush" => Request::Flush,
        "seal_all" => Request::SealAll,
        "top_runs" => Request::TopRuns { filter: filter_of(o)?, k: opt_usize(o, "k", DEFAULT_K)? },
        "aggregate" => Request::Aggregate { filter: filter_of(o)? },
        "trace" => Request::Trace {
            project: req_str(o, "project")?.to_string(),
            trace_id: {
                if !o.contains_key("trace_id") {
                    return Err("missing field trace_id".into());
                }
                opt_id(o, "trace_id")?
            },
            payload: opt_bool(o, "payload")?,
        },
        "search" => Request::Search {
            project: req_str(o, "project")?.to_string(),
            term: req_str(o, "term")?.to_string(),
        },
        "feedback" => Request::Feedback {
            project: req_str(o, "project")?.to_string(),
            key: req_str(o, "key")?.to_string(),
            // No ceiling unless the caller sets one.
            max_score: match o.get("max_score") {
                None | Some(J::Null) => f64::MAX,
                Some(s) => s.as_f64().ok_or("max_score must be a number")?,
            },
            k: opt_usize(o, "k", DEFAULT_K)?,
        },
        "scan" => Request::Scan {
            filter: filter_of(o)?,
            limit: opt_usize(o, "limit", DEFAULT_SCAN_LIMIT as u64)?,
            payloads: opt_bool(o, "payloads")?,
        },
        "stats" => Request::Stats,
        other => return Err(format!("unknown op {other:?}")),
    })
}

fn stats_json(s: &Stats) -> J {
    json!({"segs": s.segs, "rows": s.rows, "bytes": s.bytes, "postings": s.postings})
}

fn status_json(s: Status) -> &'static str {
    s.as_str()
}

fn run_row_json(r: &talash_types::RunRow) -> J {
    json!({
        "start": r.start,
        "run_id": id_to_hex(r.run_id),
        "parent_id": id_to_hex(r.parent_id),
        "end": r.end,
        "status": status_json(r.status),
        "kind": r.kind.as_str(),
        "tokens": r.tokens,
        "cost_nanos": r.cost_nanos,
    })
}

fn detail_json<T: TextStore>(
    lake: &Lake<T>,
    project: &str,
    d: &RunDetail<'_>,
    payloads: bool,
) -> R<J> {
    let mut name = String::new();
    let mut tags = Vec::new();
    let mut attrs = Map::new();
    for (k, bytes) in d.values {
        let Some(v) = Value::decode(bytes) else { continue };
        match *k {
            "name" => {
                if let Value::Str(s) = &v {
                    name = s.to_string();
                }
            }
            "tag" => tags.push(value_to_json(&v)),
            // Derived columns, reported as top-level fields.
            "status" | "kind" => {}
            _ => {
                attrs.insert(k.to_string(), value_to_json(&v));
            }
        }
    }
    let mut j = run_row_json(&d.row);
    let m = j.as_object_mut().expect("object");
    m.insert("trace_id".into(), id_to_hex(d.trace_id).into());
    m.insert("thread_id".into(), id_to_hex(d.thread_id).into());
    m.insert("name".into(), name.into());
    m.insert("tags".into(), J::Array(tags));
    m.insert("attrs".into(), J::Object(attrs));
    if payloads {
        for (key, list) in [("inputs", d.inputs), ("outputs", d.outputs)] {
            let mut msgs = Vec::new();
            lake.read_messages(project, list, &mut msgs).map_err(|e| e.to_string())?;
            m.insert(key.into(), J::Array(msgs.into_iter().map(J::String).collect()));
        }
    }
    Ok(j)
}

impl Request {
    /// True for operations that only read the lake.
    pub fn is_read(&self) -> bool {
        !matches!(self, Request::Ingest(_) | Request::Flush | Request::SealAll)
    }
}

/// Run one request. Returns the `result` value and the query's work counters.
pub fn execute<T: TextStore>(lake: &mut Lake<T>, req: Request) -> R<(J, Stats)> {
    let err = |e: talash_types::Error| e.to_string();
    let result = match req {
        Request::Ingest(events) => {
            for (i, ev) in events.iter().enumerate() {
                lake.ingest(ev).map_err(|e| format!("event {i}: {e}"))?;
            }
            json!({"ingested": events.len()})
        }
        Request::Flush => {
            lake.flush().map_err(err)?;
            json!({"segments": lake.segment_count(), "unsealed_rows": lake.unsealed_rows()})
        }
        Request::SealAll => {
            lake.seal_all().map_err(err)?;
            json!({"segments": lake.segment_count(), "unsealed_rows": lake.unsealed_rows()})
        }
        read => return execute_read(lake, read),
    };
    Ok((result, Stats::default()))
}

/// Run a read-only request against a shared lake. Ingest, flush and seal
/// requests are refused.
pub fn execute_read<T: TextStore>(lake: &Lake<T>, req: Request) -> R<(J, Stats)> {
    let mut st = Stats::default();
    let result = match req {
        Request::Ingest(_) | Request::Flush | Request::SealAll => {
            return Err("this request changes the lake and is not allowed here".into());
        }
        Request::TopRuns { filter, k } => J::Array(
            lake.top_runs(&filter, k, &mut st)
                .iter()
                .map(|r| json!({"start": r.start, "run_id": id_to_hex(r.run_id)}))
                .collect(),
        ),
        Request::Aggregate { filter } => {
            let a = lake.aggregate(&filter, &mut st);
            json!({"count": a.count, "tokens": a.tokens, "cost_nanos": a.cost_nanos})
        }
        Request::Trace { project, trace_id, payload } => {
            let v = lake.trace(&project, trace_id, payload, &mut st);
            json!({
                "runs": v.runs.iter().map(run_row_json).collect::<Vec<_>>(),
                "payload_bytes": v.payload_bytes,
            })
        }
        Request::Search { project, term } => {
            // The engine contract wants the term already lowercase.
            let ids = lake.search(&project, &term.to_lowercase(), &mut st);
            J::Array(ids.into_iter().map(|i| J::String(id_to_hex(i))).collect())
        }
        Request::Feedback { project, key, max_score, k } => J::Array(
            lake.feedback(&project, &key, max_score, k, &mut st)
                .into_iter()
                .map(|(t, s)| json!({"trace_id": id_to_hex(t), "status": status_json(s)}))
                .collect(),
        ),
        Request::Scan { filter, limit, payloads } => {
            let mut out = Vec::new();
            let mut failure = None;
            if limit > 0 {
                lake.scan(&filter, &mut |d| {
                    match detail_json(lake, &filter.project, d, payloads) {
                        Ok(j) => out.push(j),
                        Err(e) => {
                            failure = Some(e);
                            return false;
                        }
                    }
                    out.len() < limit
                });
            }
            if let Some(e) = failure {
                return Err(e);
            }
            J::Array(out)
        }
        Request::Stats => {
            let z = lake.sizes();
            json!({
                "segments": lake.segment_count(),
                "unsealed_rows": lake.unsealed_rows(),
                "projects": lake.projects().iter().map(|p| p.to_string()).collect::<Vec<_>>(),
                "sizes": {
                    "core_bytes": z.core_bytes,
                    "payload_bytes": z.payload_bytes,
                    "text_index_bytes": z.text_index_bytes,
                },
            })
        }
    };
    Ok((result, st))
}

/// Parse, execute and serialize one request. Never panics on bad input.
pub fn handle<T: TextStore>(lake: &mut Lake<T>, request_json: &str) -> String {
    let out = serde_json::from_str::<J>(request_json)
        .map_err(|e| format!("invalid JSON: {e}"))
        .and_then(|v| parse_request(&v))
        .and_then(|r| execute(lake, r));
    match out {
        Ok((result, st)) => json!({"ok": true, "result": result, "stats": stats_json(&st)}),
        Err(e) => json!({"ok": false, "error": e}),
    }
    .to_string()
}
