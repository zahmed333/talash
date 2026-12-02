//! OTLP/HTTP JSON (`ExportTraceServiceRequest`) with the GenAI conventions.

use std::sync::Arc;

use serde_json::{Map, Value as J};
use talash_types::{Event, Id, RunEnd, RunKind, RunStart, Status, Value};

use crate::common::*;
use crate::render::{push_messages, push_system, render_obj};
use crate::{finish, Batch, IntakeError, Options, Rejected};

const CONV_KEYS: [&str; 3] = ["gen_ai.conversation.id", "session.id", "thread.id"];
/// Message-carrying attributes become inputs/outputs; never attributes.
const MESSAGE_KEYS: [&str; 6] = [
    "gen_ai.input.messages",
    "gen_ai.output.messages",
    "gen_ai.system_instructions",
    "gen_ai.tool.call.arguments",
    "gen_ai.tool.call.result",
    "gen_ai.tool.definitions",
];

/// An OTLP attribute list: `[{key, value:{stringValue|...}}]`.
struct Attrs<'a>(Vec<(&'a str, &'a J)>);

impl<'a> Attrs<'a> {
    fn new(v: Option<&'a J>) -> Attrs<'a> {
        let mut out = Vec::new();
        if let Some(J::Array(a)) = v {
            for kv in a {
                if let (Some(k), Some(v)) = (kv.get("key").and_then(J::as_str), kv.get("value")) {
                    out.push((k, v));
                }
            }
        }
        Attrs(out)
    }
    fn get(&self, k: &str) -> Option<&'a J> {
        self.0.iter().find(|(key, _)| *key == k).map(|(_, v)| *v)
    }
    fn string(&self, k: &str) -> Option<&'a str> {
        self.get(k).and_then(|v| v.get("stringValue")).and_then(J::as_str)
    }
    fn int(&self, k: &str) -> Option<i64> {
        any_int(self.get(k)?)
    }
}

fn any_int(v: &J) -> Option<i64> {
    if let Some(i) = v.get("intValue") {
        return match i {
            J::String(s) => s.trim().parse().ok(),
            J::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
            _ => None,
        };
    }
    v.get("doubleValue").and_then(J::as_f64).filter(|f| f.is_finite()).map(|f| f as i64)
}

/// AnyValue -> plain JSON. Depth-limited; deeper values become null.
fn any_to_json(v: &J, depth: u32) -> J {
    if depth > 32 {
        return J::Null;
    }
    let Some(o) = v.as_object() else { return J::Null };
    if let Some(s) = o.get("stringValue").or_else(|| o.get("bytesValue")) {
        return s.clone();
    }
    if let Some(b) = o.get("boolValue") {
        return b.clone();
    }
    if o.contains_key("intValue") {
        return match any_int(v) {
            Some(i) => J::from(i),
            None => J::Null,
        };
    }
    if let Some(d) = o.get("doubleValue") {
        return d.clone();
    }
    if let Some(a) = o.get("arrayValue").and_then(|a| a.get("values")).and_then(J::as_array) {
        return J::Array(a.iter().map(|x| any_to_json(x, depth + 1)).collect());
    }
    if let Some(a) = o.get("kvlistValue").and_then(|a| a.get("values")).and_then(J::as_array) {
        let mut m = Map::new();
        for kv in a {
            if let (Some(k), Some(v)) = (kv.get("key").and_then(J::as_str), kv.get("value")) {
                m.insert(k.to_string(), any_to_json(v, depth + 1));
            }
        }
        return J::Object(m);
    }
    J::Null
}

/// A message-carrying attribute: usually a string holding JSON, sometimes a
/// native array/kvlist.
fn json_attr(v: &J) -> Option<J> {
    match v.get("stringValue").and_then(J::as_str) {
        Some(s) => Some(serde_json::from_str(s).unwrap_or_else(|_| J::String(s.to_string()))),
        None => match any_to_json(v, 0) {
            J::Null => None,
            j => Some(j),
        },
    }
}

fn scalar(v: &J, depth_json: &mut impl FnMut(&J) -> Option<String>) -> Option<Value> {
    let o = v.as_object()?;
    if let Some(s) = o.get("stringValue").and_then(J::as_str) {
        return Some(Value::str(s));
    }
    if let Some(b) = o.get("boolValue").and_then(J::as_bool) {
        return Some(Value::Bool(b));
    }
    if o.contains_key("intValue") {
        return any_int(v).map(Value::Int);
    }
    if let Some(d) = o.get("doubleValue").and_then(J::as_f64) {
        return Some(Value::Float(d));
    }
    if let Some(s) = o.get("bytesValue").and_then(J::as_str) {
        return Some(Value::str(s));
    }
    if o.contains_key("arrayValue") || o.contains_key("kvlistValue") {
        return depth_json(v).map(|s| Value::Str(Arc::from(s)));
    }
    None
}

fn hex_bytes<const N: usize>(s: &str) -> Result<[u8; N], String> {
    let b = s.as_bytes();
    if b.len() != 2 * N || !b.iter().all(u8::is_ascii_hexdigit) {
        return Err(format!("expected {} hex digits, got {:?}", 2 * N, s.chars().take(40).collect::<String>()));
    }
    let mut out = [0u8; N];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|e| e.to_string())?;
    }
    Ok(out)
}

fn nanos(o: &Map<String, J>, keys: &[&str], what: &str) -> Result<Option<u64>, String> {
    match get(o, keys) {
        None => Ok(None),
        Some(v) => num_to_u64(v).map(Some).ok_or_else(|| format!("{what} must be a non-negative integer")),
    }
}

struct Resource {
    project: Arc<str>,
    env: Option<String>,
    attrs: Vec<(Arc<str>, Value)>,
}

fn resource(r: &Map<String, J>, opts: &Options) -> Resource {
    let attrs = Attrs::new(r.get("resource").and_then(|x| x.get("attributes")));
    let project = attrs
        .string("talash.project")
        .filter(|s| !s.is_empty())
        .or_else(|| attrs.string("service.name").filter(|s| !s.is_empty()))
        .unwrap_or(&opts.default_project);
    let env = attrs
        .string("deployment.environment.name")
        .or_else(|| attrs.string("deployment.environment"))
        .map(str::to_string);
    let mut set = AttrSet::new(opts);
    for (k, v) in &attrs.0 {
        if let Some(v) = scalar(v, &mut |a| Some(to_json(&any_to_json(a, 0)))) {
            set.push(&format!("resource.{k}"), v);
        }
    }
    Resource { project: Arc::from(project), env, attrs: set.v }
}

pub fn otlp_json(body: &[u8], opts: &Options) -> Result<Batch, IntakeError> {
    let Some(root) = parse_json(body)? else { return Ok(Batch::default()) };
    let o = root.as_object().ok_or_else(|| shape("OTLP body must be a JSON object"))?;
    let rs = match get(o, &["resourceSpans", "resource_spans"]) {
        Some(J::Array(a)) => a,
        None if o.is_empty() => return Ok(Batch::default()),
        None => return Err(shape("missing resourceSpans")),
        Some(_) => return Err(shape("resourceSpans must be an array")),
    };
    let (mut events, mut rejected, mut idx) = (Vec::new(), Vec::new(), 0usize);
    for r in rs {
        let Some(ro) = r.as_object() else {
            rejected.push(Rejected { index: idx, reason: "resourceSpans entry must be an object".into() });
            idx += 1;
            continue;
        };
        let res = resource(ro, opts);
        let scopes = get(ro, &["scopeSpans", "scope_spans", "instrumentationLibrarySpans", "instrumentation_library_spans"]);
        for sc in scopes.and_then(J::as_array).map(Vec::as_slice).unwrap_or(&[]) {
            let scope_name = sc.get("scope").or_else(|| sc.get("instrumentationLibrary")).and_then(|s| s.get("name")).and_then(J::as_str);
            for sp in sc.get("spans").and_then(J::as_array).map(Vec::as_slice).unwrap_or(&[]) {
                match span(sp, &res, scope_name, opts) {
                    Ok((s, e)) => {
                        events.push(Event::Start(s));
                        events.extend(e.map(Event::End));
                    }
                    Err(reason) => rejected.push(Rejected { index: idx, reason }),
                }
                idx += 1;
            }
        }
    }
    Ok(finish(events, rejected))
}

fn kind_of(op: Option<&str>) -> RunKind {
    match op {
        Some("chat" | "text_completion" | "generate_content") => RunKind::Llm,
        Some("execute_tool") => RunKind::Tool,
        Some("embeddings") => RunKind::Embedding,
        Some("invoke_agent" | "create_agent") => RunKind::Chain,
        Some(o) if o.starts_with("retriev") || o.contains("search") => RunKind::Retriever,
        _ => RunKind::Other,
    }
}

fn tool_text(v: &J) -> Option<String> {
    match v.get("stringValue").and_then(J::as_str) {
        Some(s) => Some(s.to_string()),
        None => match any_to_json(v, 0) {
            J::Null => None,
            j => Some(to_json(&j)),
        },
    }
}

fn legacy_message(role: &str, ev: &Attrs, opts: &Options, out: &mut Vec<Arc<str>>) {
    let Some(c) = ev.get("content") else { return };
    let content = match c.get("stringValue").and_then(J::as_str) {
        Some(s) if s.starts_with('[') || s.starts_with('{') => serde_json::from_str(s).unwrap_or_else(|_| J::String(s.to_string())),
        Some(s) => J::String(s.to_string()),
        None => any_to_json(c, 0),
    };
    let role = ev.string("role").unwrap_or(role);
    let mut m = Map::new();
    m.insert("role".into(), J::String(role.to_string()));
    m.insert("content".into(), content);
    out.push(arc(&render_obj(&m, role, opts), opts));
}

fn span(sp: &J, res: &Resource, scope: Option<&str>, opts: &Options) -> Result<(RunStart, Option<RunEnd>), String> {
    let o = sp.as_object().ok_or("span must be an object")?;
    let tid_s = get_str(o, &["traceId", "trace_id"]).ok_or("missing traceId")?;
    let sid_s = get_str(o, &["spanId", "span_id"]).ok_or("missing spanId")?;
    let tid = hex_bytes::<16>(tid_s).map_err(|e| format!("traceId: {e}"))?;
    let sid = hex_bytes::<8>(sid_s).map_err(|e| format!("spanId: {e}"))?;
    if tid == [0; 16] || sid == [0; 8] {
        return Err("all-zero traceId/spanId is invalid".into());
    }
    let parent_id = match get_str(o, &["parentSpanId", "parent_span_id"]) {
        None | Some("") => 0,
        Some(p) => {
            let pb = hex_bytes::<8>(p).map_err(|e| format!("parentSpanId: {e}"))?;
            if pb == [0; 8] {
                0
            } else {
                otel_run_id(tid, pb)
            }
        }
    };
    let start = nanos(o, &["startTimeUnixNano", "start_time_unix_nano"], "startTimeUnixNano")?
        .filter(|&n| n != 0)
        .ok_or("missing startTimeUnixNano")?;
    let end = nanos(o, &["endTimeUnixNano", "end_time_unix_nano"], "endTimeUnixNano")?.filter(|&n| n != 0);
    let (start_us, end_us) = (start / 1000, end.map(|e| e.max(start) / 1000));

    let attrs = Attrs::new(o.get("attributes"));
    let has_genai = attrs.0.iter().any(|(k, _)| k.starts_with("gen_ai."));
    let op = attrs.string("gen_ai.operation.name");
    let kind = if has_genai { kind_of(op) } else { RunKind::Other };
    let span_name = get_str(o, &["name"]).unwrap_or("");
    let name = match (kind, attrs.string("gen_ai.tool.name")) {
        (RunKind::Tool, Some(t)) if !t.is_empty() => t,
        _ => span_name,
    };

    let conv = CONV_KEYS.iter().find_map(|k| attrs.string(k)).filter(|s| !s.is_empty());
    let thread_id: Id = conv.map_or(0, str_id);

    // Messages
    let (mut inputs, mut outputs) = (Vec::new(), Vec::new());
    if let Some(v) = attrs.get("gen_ai.system_instructions").and_then(json_attr) {
        push_system(&v, opts, &mut inputs);
    }
    let in_attr = attrs.get("gen_ai.input.messages").and_then(json_attr);
    let out_attr = attrs.get("gen_ai.output.messages").and_then(json_attr);
    if let Some(v) = &in_attr {
        push_messages(v, "unknown", opts, &mut inputs);
    }
    if let Some(v) = &out_attr {
        push_messages(v, "assistant", opts, &mut outputs);
    }
    if let Some(J::Array(evs)) = o.get("events") {
        for ev in evs {
            let ename = ev.get("name").and_then(J::as_str).unwrap_or("");
            let ea = Attrs::new(ev.get("attributes"));
            match ename {
                "gen_ai.system.message" if in_attr.is_none() => legacy_message("system", &ea, opts, &mut inputs),
                "gen_ai.user.message" if in_attr.is_none() => legacy_message("user", &ea, opts, &mut inputs),
                "gen_ai.assistant.message" if in_attr.is_none() => legacy_message("assistant", &ea, opts, &mut inputs),
                "gen_ai.tool.message" if in_attr.is_none() => legacy_message("tool", &ea, opts, &mut inputs),
                "gen_ai.choice" if out_attr.is_none() => {
                    match ea.get("message").and_then(json_attr) {
                        Some(J::Object(m)) => outputs.push(arc(&render_obj(&m, "assistant", opts), opts)),
                        Some(J::String(s)) => outputs.push(arc(&format!("assistant: {s}"), opts)),
                        _ => legacy_message("assistant", &ea, opts, &mut outputs),
                    }
                }
                _ => {
                    // e.g. gen_ai.client.inference.operation.details
                    if in_attr.is_none() {
                        if let Some(v) = ea.get("gen_ai.input.messages").and_then(json_attr) {
                            push_messages(&v, "unknown", opts, &mut inputs);
                        }
                    }
                    if out_attr.is_none() {
                        if let Some(v) = ea.get("gen_ai.output.messages").and_then(json_attr) {
                            push_messages(&v, "assistant", opts, &mut outputs);
                        }
                    }
                }
            }
        }
    }
    if kind == RunKind::Tool {
        if let Some(t) = attrs.get("gen_ai.tool.call.arguments").and_then(tool_text) {
            inputs.push(arc(&t, opts));
        }
        if let Some(t) = attrs.get("gen_ai.tool.call.result").and_then(tool_text) {
            outputs.push(arc(&t, opts));
        }
    }

    // Attributes
    let mut set = AttrSet::new(opts);
    let model = attrs.string("gen_ai.request.model").or_else(|| attrs.string("gen_ai.response.model"));
    if let Some(m) = model {
        set.push_str("model", m);
    }
    if let Some(p) = attrs.string("gen_ai.provider.name").or_else(|| attrs.string("gen_ai.system")) {
        set.push_str("provider", p);
    }
    let env = attrs
        .string("deployment.environment.name")
        .or_else(|| attrs.string("deployment.environment"))
        .or(res.env.as_deref());
    if let Some(e) = env {
        set.push_str("env", e);
    }
    if let Some(c) = conv {
        set.push_str("conversation", c);
    }
    set.push_str("otel.trace_id", tid_s);
    set.push_str("otel.span_id", sid_s);
    for (k, v) in &attrs.0 {
        let consumed = MESSAGE_KEYS.contains(k)
            || matches!(*k, "gen_ai.request.model" | "gen_ai.provider.name" | "gen_ai.system" | "deployment.environment.name" | "deployment.environment")
            || CONV_KEYS.contains(k)
            || (*k == "gen_ai.response.model" && v.get("stringValue").and_then(J::as_str) == model);
        if consumed {
            continue;
        }
        if let Some(val) = scalar(v, &mut |a| Some(to_json(&any_to_json(a, 0)))) {
            set.push(k, val);
        }
    }
    if let Some(sk) = o.get("kind") {
        let s = match sk {
            J::Number(n) => ["unspecified", "internal", "server", "client", "producer", "consumer"].get(n.as_u64().unwrap_or(99) as usize).map(|s| s.to_string()),
            J::String(s) => Some(s.trim_start_matches("SPAN_KIND_").to_ascii_lowercase()),
            _ => None,
        };
        if let Some(s) = s {
            set.push_str("otel.span_kind", &s);
        }
    }
    if let Some(sc) = scope.filter(|s| !s.is_empty()) {
        set.push_str("otel.scope", sc);
    }
    let st = o.get("status");
    let code = match st.and_then(|s| s.get("code")) {
        Some(J::Number(n)) => n.as_i64().unwrap_or(0),
        Some(J::String(s)) => (s == "STATUS_CODE_ERROR" || s == "ERROR") as i64 * 2,
        _ => 0,
    };
    if let Some(m) = st.and_then(|s| s.get("message")).and_then(J::as_str).filter(|m| !m.is_empty()) {
        set.push_str("otel.status_message", m);
    }
    let mut attrs_out = set.v;
    for (k, v) in &res.attrs {
        if attrs_out.len() < opts.max_attrs && !attrs_out.iter().any(|(ek, _)| ek == k) {
            attrs_out.push((k.clone(), v.clone()));
        }
    }

    let tokens = (attrs.int("gen_ai.usage.input_tokens").unwrap_or(0).max(0) as u64)
        .saturating_add(attrs.int("gen_ai.usage.output_tokens").unwrap_or(0).max(0) as u64);
    let cost_nanos = attrs.get("talash.cost_nanos").and_then(|v| any_int(v)).map_or(0, |c| c.max(0) as u64);

    let trace_id = otel_trace_id(tid);
    let run_id = otel_run_id(tid, sid);
    let start_ev = RunStart {
        run_id,
        trace_id,
        parent_id,
        thread_id,
        project: res.project.clone(),
        ts: start_us,
        kind,
        name: arc(name, opts),
        attrs: attrs_out,
        tags: Vec::new(),
        inputs,
    };
    let end_ev = end_us.map(|ts| RunEnd {
        run_id,
        trace_id,
        thread_id,
        project: res.project.clone(),
        ts,
        status: if code == 2 { Status::Error } else { Status::Success },
        tokens: clamp_u32(tokens),
        cost_nanos,
        outputs,
    });
    Ok((start_ev, end_ev))
}
