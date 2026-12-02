//! LangSmith-style run objects: creates, updates and `{"post":[],"patch":[]}`.
//!
//! An update object carries neither the project nor (usually) the trace id,
//! and `RunEnd` has fields for both. The `RunEnd` we emit for an update has the
//! project from `session_name` if the update names one, else an empty string,
//! and the trace id from `trace_id` if present, else 0; the thread is always 0.
//! The engine matches an End by run id alone, so these do not affect results.
//! (An End for a run created with an end time carries the real values.)

use std::sync::Arc;

use serde_json::{Map, Value as J};
use talash_types::{Event, Id, RunEnd, RunKind, RunStart, Status};

use crate::common::*;
use crate::render::push_messages;
use crate::time::parse_rfc3339;
use crate::{finish, Batch, IntakeError, Options, Rejected};

pub fn langsmith(body: &[u8], opts: &Options) -> Result<Batch, IntakeError> {
    let Some(root) = parse_json(body)? else { return Ok(Batch::default()) };
    // (is_patch, item)
    let mut items: Vec<(Option<bool>, &J)> = Vec::new();
    match &root {
        J::Object(o) if o.contains_key("post") || o.contains_key("patch") => {
            for (key, is_patch) in [("post", false), ("patch", true)] {
                match o.get(key) {
                    None | Some(J::Null) => {}
                    Some(J::Array(a)) => items.extend(a.iter().map(|x| (Some(is_patch), x))),
                    Some(_) => return Err(shape("post/patch must be arrays")),
                }
            }
        }
        J::Object(_) => items.push((None, &root)),
        J::Array(a) => items.extend(a.iter().map(|x| (None, x))),
        _ => return Err(shape("expected a run object, an array of runs, or a {post, patch} batch")),
    }
    let (mut events, mut rejected) = (Vec::new(), Vec::new());
    for (i, (patch, item)) in items.into_iter().enumerate() {
        let r = match item.as_object() {
            None => Err("run must be an object".to_string()),
            Some(o) => {
                // Unlabelled objects: a start_time means a create.
                let is_patch = patch.unwrap_or_else(|| !o.contains_key("start_time"));
                if is_patch {
                    update(o, opts).map(|e| vec![e])
                } else {
                    create(o, opts)
                }
            }
        };
        match r {
            Ok(evs) => events.extend(evs),
            Err(reason) => rejected.push(Rejected { index: i, reason }),
        }
    }
    Ok(finish(events, rejected))
}

fn run_kind(t: &str) -> RunKind {
    match t {
        "llm" => RunKind::Llm,
        "chain" => RunKind::Chain,
        "tool" => RunKind::Tool,
        "retriever" => RunKind::Retriever,
        "embedding" => RunKind::Embedding,
        // prompt / parser / unknown: kept in the `run_type` attribute
        _ => RunKind::Other,
    }
}

fn id_field(o: &Map<String, J>, key: &str) -> Result<Id, String> {
    match o.get(key) {
        None | Some(J::Null) => Ok(0),
        Some(J::String(s)) => Ok(str_id(s)),
        Some(_) => Err(format!("{key} must be a string")),
    }
}

fn obj<'a>(o: &'a Map<String, J>, k: &str) -> Option<&'a Map<String, J>> {
    o.get(k).and_then(J::as_object)
}

fn time_field(o: &Map<String, J>, k: &str) -> Result<Option<u64>, String> {
    match o.get(k) {
        None | Some(J::Null) => Ok(None),
        Some(J::String(s)) if s.trim().is_empty() => Ok(None),
        Some(J::String(s)) => parse_rfc3339(s).map(Some).map_err(|e| format!("{k}: {e}")),
        Some(_) => Err(format!("{k} must be a string")),
    }
}

fn metadata(o: &Map<String, J>) -> Option<&Map<String, J>> {
    obj(o, "extra").and_then(|e| obj(e, "metadata"))
}

fn thread_of(o: &Map<String, J>) -> Option<&str> {
    let m = metadata(o)?;
    ["thread_id", "session_id", "conversation_id"].iter().find_map(|k| m.get(*k).and_then(J::as_str)).filter(|s| !s.is_empty())
}

fn is_error(o: &Map<String, J>) -> Option<String> {
    match o.get("error") {
        None | Some(J::Null) => None,
        Some(J::String(s)) if s.is_empty() => None,
        Some(J::String(s)) => Some(s.clone()),
        Some(J::Bool(false)) => None,
        Some(v) => Some(to_json(v)),
    }
}

fn first_u64(m: &Map<String, J>, keys: &[&str]) -> Option<u64> {
    keys.iter().find_map(|k| m.get(*k).and_then(num_to_u64))
}

/// total_tokens, or prompt+completion / input+output.
fn usage_sum(v: &J) -> Option<u64> {
    let m = v.as_object()?;
    if let Some(t) = first_u64(m, &["total_tokens"]) {
        return Some(t);
    }
    let a = first_u64(m, &["prompt_tokens", "input_tokens"]);
    let b = first_u64(m, &["completion_tokens", "output_tokens"]);
    (a.is_some() || b.is_some()).then(|| a.unwrap_or(0).saturating_add(b.unwrap_or(0)))
}

fn tokens_of(o: &Map<String, J>) -> u32 {
    if let Some(t) = usage_sum(&J::Object(
        ["total_tokens", "prompt_tokens", "completion_tokens"].iter().filter_map(|k| o.get(*k).map(|v| (k.to_string(), v.clone()))).collect(),
    )) {
        if t > 0 {
            return clamp_u32(t);
        }
    }
    let mut cands: Vec<&J> = Vec::new();
    if let Some(out) = o.get("outputs") {
        for p in ["llm_output.token_usage", "token_usage", "usage_metadata", "usage", "llm_output.usage"] {
            let mut cur = Some(out);
            for seg in p.split('.') {
                cur = cur.and_then(|c| c.get(seg));
            }
            cands.extend(cur);
        }
        if let Some(J::Array(gens)) = out.get("generations") {
            for g in gens.iter().flat_map(|x| x.as_array().map(Vec::as_slice).unwrap_or(std::slice::from_ref(x))) {
                for path in [&["message", "kwargs", "usage_metadata"][..], &["message", "usage_metadata"], &["generation_info", "usage"]] {
                    let mut cur = Some(g);
                    for seg in path {
                        cur = cur.and_then(|c| c.get(*seg));
                    }
                    cands.extend(cur);
                }
            }
        }
    }
    cands.extend(metadata(o).and_then(|m| m.get("usage_metadata")));
    cands.iter().find_map(|c| usage_sum(c)).map_or(0, clamp_u32)
}

/// LangSmith reports cost in currency units; we store billionths.
fn cost_of(o: &Map<String, J>) -> u64 {
    match o.get("total_cost").and_then(|c| c.as_f64()) {
        Some(c) if c.is_finite() && c > 0.0 => (c * 1e9).round().min(u64::MAX as f64) as u64,
        _ => 0,
    }
}

/// Messages from the well-known keys; whatever else is present becomes one
/// JSON string, so no information is silently dropped.
fn render_io(v: Option<&J>, opts: &Options) -> Vec<Arc<str>> {
    let mut out: Vec<Arc<str>> = Vec::new();
    let Some(v) = v else { return out };
    match v {
        J::Null => {}
        J::String(s) => out.push(arc(s, opts)),
        J::Object(o) => {
            let mut rest = Map::new();
            for (k, val) in o {
                match k.as_str() {
                    "messages" => push_messages(val, "unknown", opts, &mut out),
                    "choices" | "generations" => push_messages(val, "assistant", opts, &mut out),
                    "prompts" => push_messages(val, "user", opts, &mut out),
                    "llm_output" | "run" => {} // usage is read separately
                    _ => {
                        rest.insert(k.clone(), val.clone());
                    }
                }
            }
            if !rest.is_empty() {
                out.push(arc(&to_json(&J::Object(rest)), opts));
            }
        }
        other => out.push(arc(&to_json(other), opts)),
    }
    out
}

fn dotted_root(o: &Map<String, J>) -> Option<Id> {
    let d = o.get("dotted_order")?.as_str()?;
    let seg = d.split('.').next()?;
    (seg.len() >= 36 && seg.is_ascii()).then(|| str_id(&seg[seg.len() - 36..]))
}

fn create(o: &Map<String, J>, opts: &Options) -> Result<Vec<Event>, String> {
    let run_id = id_field(o, "id")?;
    if run_id == 0 {
        return Err("missing run id".into());
    }
    let parent_id = id_field(o, "parent_run_id")?;
    let trace_id = match id_field(o, "trace_id")? {
        0 => match dotted_root(o) {
            Some(t) if t != 0 => t,
            _ if parent_id == 0 => run_id,
            _ => return Err("trace_id missing and not derivable".into()),
        },
        t => t,
    };
    let start = time_field(o, "start_time")?.ok_or("missing start_time")?;
    let end = time_field(o, "end_time")?.map(|e| e.max(start));
    let project: Arc<str> = Arc::from(
        ["session_name", "project_name"].iter().find_map(|k| o.get(*k).and_then(J::as_str)).filter(|s| !s.is_empty()).unwrap_or(&opts.default_project),
    );
    let run_type = o.get("run_type").and_then(J::as_str).unwrap_or("");
    let kind = run_kind(run_type);
    let thread = thread_of(o);
    let thread_id = thread.map_or(0, str_id);

    let meta = metadata(o);
    let inv = obj(o, "extra").and_then(|e| obj(e, "invocation_params"));
    let model = meta
        .and_then(|m| m.get("ls_model_name"))
        .or_else(|| inv.and_then(|m| ["model", "model_name", "model_id"].iter().find_map(|k| m.get(*k))))
        .and_then(J::as_str)
        .filter(|s| !s.is_empty());

    let mut set = AttrSet::new(opts);
    if let Some(m) = model {
        set.push_str("model", m);
    }
    if let Some(p) = meta.and_then(|m| m.get("ls_provider")).and_then(J::as_str) {
        set.push_str("provider", p);
    }
    if let Some(t) = thread {
        set.push_str("conversation", t);
    }
    if !run_type.is_empty() {
        set.push_str("run_type", run_type);
    }
    if let Some(m) = meta {
        for (k, v) in m {
            if matches!(k.as_str(), "ls_model_name" | "ls_provider" | "thread_id" | "session_id" | "conversation_id") {
                continue;
            }
            set.push_json(k, v);
        }
    }
    let tags: Vec<Arc<str>> = match o.get("tags") {
        Some(J::Array(a)) => a.iter().filter_map(J::as_str).map(|t| arc(t, opts)).collect(),
        _ => Vec::new(),
    };
    let start_ev = RunStart {
        run_id,
        trace_id,
        parent_id,
        thread_id,
        project: project.clone(),
        ts: start,
        kind,
        name: arc(o.get("name").and_then(J::as_str).unwrap_or(""), opts),
        attrs: set.v,
        tags,
        inputs: render_io(o.get("inputs"), opts),
    };
    let mut evs = vec![Event::Start(start_ev)];
    if let Some(ts) = end {
        evs.push(Event::End(end_event(o, run_id, trace_id, thread_id, project, ts, opts)));
    }
    Ok(evs)
}

fn end_event(o: &Map<String, J>, run_id: Id, trace_id: Id, thread_id: Id, project: Arc<str>, ts: u64, opts: &Options) -> RunEnd {
    let err = is_error(o);
    let mut outputs = render_io(o.get("outputs"), opts);
    if let Some(e) = &err {
        outputs.push(arc(&format!("error: {e}"), opts));
    }
    RunEnd {
        run_id,
        trace_id,
        thread_id,
        project,
        ts,
        status: if err.is_some() { Status::Error } else { Status::Success },
        tokens: tokens_of(o),
        cost_nanos: cost_of(o),
        outputs,
    }
}

fn update(o: &Map<String, J>, opts: &Options) -> Result<Event, String> {
    let run_id = id_field(o, "id")?;
    if run_id == 0 {
        return Err("missing run id".into());
    }
    let ts = time_field(o, "end_time")?.ok_or("update without end_time")?;
    let trace_id = id_field(o, "trace_id")?;
    let project = ["session_name", "project_name"].iter().find_map(|k| o.get(*k).and_then(J::as_str)).unwrap_or("");
    Ok(Event::End(end_event(o, run_id, trace_id, 0, Arc::from(project), ts, opts)))
}
