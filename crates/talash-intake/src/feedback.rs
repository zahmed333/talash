//! Scores: `{trace_id, project, key, score, ts?}` and LangSmith's feedback
//! create shape `{run_id|trace_id, key, score, created_at}`. A body is one
//! object, an array of them, or `{"feedback": [...]}`.
//!
//! LangSmith scores a run, talash scores a trace; a `run_id` with no
//! `trace_id` is used as the trace id, which is right for root runs only.

use std::sync::Arc;

use serde_json::{Map, Value as J};
use talash_types::{Event, Feedback};

use crate::common::*;
use crate::time::parse_rfc3339;
use crate::{finish, Batch, IntakeError, Options, Rejected};

pub fn feedback_json(body: &[u8], opts: &Options) -> Result<Batch, IntakeError> {
    let Some(root) = parse_json(body)? else { return Ok(Batch::default()) };
    let items: Vec<&J> = match &root {
        J::Array(a) => a.iter().collect(),
        J::Object(o) => match o.get("feedback") {
            Some(J::Array(a)) => a.iter().collect(),
            _ => vec![&root],
        },
        _ => return Err(shape("expected a feedback object or an array of them")),
    };
    let (mut events, mut rejected) = (Vec::new(), Vec::new());
    for (i, it) in items.into_iter().enumerate() {
        match one(it, opts) {
            Ok(f) => events.push(Event::Feedback(f)),
            Err(reason) => rejected.push(Rejected { index: i, reason }),
        }
    }
    Ok(finish(events, rejected))
}

fn ts_of(o: &Map<String, J>, opts: &Options) -> Result<u64, String> {
    for k in ["ts", "created_at", "modified_at"] {
        match o.get(k) {
            None | Some(J::Null) => {}
            Some(J::String(s)) => return parse_rfc3339(s).map_err(|e| format!("{k}: {e}")),
            Some(v) => return num_to_u64(v).ok_or_else(|| format!("{k} must be microseconds or an RFC 3339 string")),
        }
    }
    Ok(opts.now)
}

fn one(v: &J, opts: &Options) -> Result<Feedback, String> {
    let o = v.as_object().ok_or("feedback must be an object")?;
    let id_of = |k: &str| match o.get(k) {
        None | Some(J::Null) => Ok(0),
        // Same rule as the native format (short hex ids allowed), else hashed.
        Some(v @ J::String(s)) => Ok(talash_wire::parse_id(v).unwrap_or_else(|_| str_id(s))),
        Some(_) => Err(format!("{k} must be a string")),
    };
    let trace_id = match id_of("trace_id")? {
        0 => id_of("run_id")?,
        t => t,
    };
    if trace_id == 0 {
        return Err("feedback needs trace_id or run_id".into());
    }
    let key = o.get("key").and_then(J::as_str).filter(|k| !k.is_empty()).ok_or("feedback needs a key")?;
    let score = match o.get("score").filter(|s| !s.is_null()).or_else(|| o.get("value")) {
        Some(J::Number(n)) => n.as_f64(),
        Some(J::Bool(b)) => Some(*b as u8 as f64),
        _ => None,
    }
    .filter(|s| s.is_finite())
    .ok_or("feedback needs a numeric score")?;
    let project = ["project", "session_name"].iter().find_map(|k| o.get(*k).and_then(J::as_str)).filter(|s| !s.is_empty()).unwrap_or(&opts.default_project);
    Ok(Feedback { trace_id, project: Arc::from(project), ts: ts_of(o, opts)?, key: arc(key, opts), score })
}
