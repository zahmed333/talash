//! Message rendering shared by the OTel and LangSmith adapters.
//!
//! The engine deduplicates message strings, and an agent re-sends its whole
//! history on every model call, so a message must render to the same bytes
//! wherever it appears. Hence: no tool-call ids, no timestamps, no indexes,
//! and objects serialised compactly (serde_json orders keys deterministically
//! for a given input).

use std::sync::Arc;

use serde_json::{Map, Value as J};

use crate::common::{arc, to_json, truncate};
use crate::Options;

/// Render `v` (a message, a list of messages, or a list of lists) and append.
pub(crate) fn push_messages(v: &J, default_role: &str, opts: &Options, out: &mut Vec<Arc<str>>) {
    match v {
        J::Array(a) => {
            for x in a {
                push_messages(x, default_role, opts, out);
            }
        }
        J::Null => {}
        J::String(s) => out.push(arc(&format!("{}: {}", if default_role == "unknown" { "user" } else { default_role }, s), opts)),
        J::Object(o) => out.push(arc(&render_obj(o, default_role, opts), opts)),
        other => out.push(arc(&format!("{default_role}: {}", to_json(other)), opts)),
    }
}

/// `gen_ai.system_instructions`: a list of parts (one system message), or
/// something message-shaped.
pub(crate) fn push_system(v: &J, opts: &Options, out: &mut Vec<Arc<str>>) {
    match v {
        J::Array(a) if a.iter().any(|x| x.get("role").is_some() || x.get("parts").is_some()) => {
            push_messages(v, "system", opts, out)
        }
        J::Null => {}
        J::String(s) => out.push(arc(&format!("system: {s}"), opts)),
        _ => {
            let mut pieces = Vec::new();
            push_content(v, &mut pieces, opts);
            out.push(arc(&format!("system: {}", pieces.join("\n")), opts));
        }
    }
}

pub(crate) fn render_obj(o: &Map<String, J>, default_role: &str, opts: &Options) -> String {
    // LangChain serialisation: {"lc":1,"id":[..,"HumanMessage"],"kwargs":{..}}
    if let Some(J::Object(kw)) = o.get("kwargs") {
        if o.contains_key("lc") || o.contains_key("id") {
            let hint = o.get("id").and_then(J::as_array).and_then(|a| a.last()).and_then(J::as_str);
            return render_fields(kw, hint, default_role, opts);
        }
    }
    let is_message = ["role", "type", "content", "parts", "tool_calls"].iter().any(|k| o.contains_key(*k));
    if !is_message {
        if let Some(J::Object(m)) = o.get("message") {
            return render_obj(m, default_role, opts);
        }
        if let Some(J::String(t)) = o.get("text") {
            return format!("{}: {t}", if default_role == "unknown" { "assistant" } else { default_role });
        }
    }
    render_fields(o, None, default_role, opts)
}

fn normalize_role(r: &str) -> String {
    let l = r.to_ascii_lowercase();
    let l = l.strip_suffix("chunk").unwrap_or(&l);
    let l = l.strip_suffix("message").unwrap_or(l);
    match l {
        "human" => "user".into(),
        "ai" => "assistant".into(),
        l => l.to_string(),
    }
}

fn render_fields(o: &Map<String, J>, hint: Option<&str>, default_role: &str, opts: &Options) -> String {
    let role = o
        .get("role")
        .and_then(J::as_str)
        .or_else(|| o.get("type").and_then(J::as_str).filter(|t| *t != "message"))
        .or(hint.filter(|h| !h.eq_ignore_ascii_case("ChatMessage")))
        .map(normalize_role)
        .filter(|r| !r.is_empty())
        .unwrap_or_else(|| default_role.to_string());
    let mut pieces: Vec<String> = Vec::new();
    match o.get("parts").filter(|p| p.is_array()).or_else(|| o.get("content")) {
        Some(c) => push_content(c, &mut pieces, opts),
        None => {
            if let Some(J::String(t)) = o.get("text") {
                pieces.push(t.clone());
            }
        }
    }
    let calls = o
        .get("tool_calls")
        .or_else(|| o.get("additional_kwargs").and_then(|a| a.get("tool_calls")))
        .or_else(|| o.get("function_call"));
    match calls {
        Some(J::Array(a)) => {
            for c in a {
                push_unique(&mut pieces, tool_call(c));
            }
        }
        Some(c @ J::Object(_)) => push_unique(&mut pieces, tool_call(c)),
        _ => {}
    }
    let text = pieces.join("\n");
    format!("{role}: {}", truncate(&text, opts.max_text_bytes))
}

// LangChain lists a call both as a content block and in `tool_calls`.
fn push_unique(pieces: &mut Vec<String>, p: String) {
    if !pieces.contains(&p) {
        pieces.push(p);
    }
}

pub(crate) fn push_content(v: &J, pieces: &mut Vec<String>, opts: &Options) {
    match v {
        J::Null => {}
        J::String(s) => pieces.push(s.clone()),
        J::Array(a) => {
            for p in a {
                push_content(p, pieces, opts);
            }
        }
        J::Object(o) => pieces.push(part(o, opts)),
        other => pieces.push(to_json(other)),
    }
}

fn text_or_json(v: &J, opts: &Options) -> String {
    match v {
        J::String(s) => s.clone(),
        J::Array(_) => {
            let mut p = Vec::new();
            push_content(v, &mut p, opts);
            p.join("\n")
        }
        other => to_json(other),
    }
}

fn tool_call(c: &J) -> String {
    let name = c
        .get("name")
        .or_else(|| c.get("function").and_then(|f| f.get("name")))
        .and_then(J::as_str)
        .unwrap_or("");
    let args = ["arguments", "args", "input"]
        .iter()
        .find_map(|k| c.get(*k))
        .or_else(|| c.get("function").and_then(|f| f.get("arguments")));
    let args = match args {
        None | Some(J::Null) => String::new(),
        Some(J::String(s)) => s.clone(),
        Some(v) => to_json(v),
    };
    format!("[tool_call {name}({args})]")
}

fn part(o: &Map<String, J>, opts: &Options) -> String {
    let ty = o.get("type").and_then(J::as_str).unwrap_or("");
    let field = |keys: &[&str]| keys.iter().find_map(|k| o.get(*k)).filter(|v| !v.is_null());
    match ty {
        "text" | "input_text" | "output_text" | "" => match field(&["content", "text"]) {
            Some(v) => text_or_json(v, opts),
            None => to_json(&J::Object(o.clone())),
        },
        "tool_call" | "tool_use" | "function_call" | "server_tool_call" | "server_tool_use" => tool_call(&J::Object(o.clone())),
        "tool_call_response" | "tool_result" | "function_call_output" | "server_tool_call_response" => {
            match field(&["response", "result", "output", "content"]) {
                Some(v) => format!("[tool_call_response {}]", text_or_json(v, opts)),
                None => "[tool_call_response]".to_string(),
            }
        }
        "reasoning" | "thinking" => match field(&["content", "thinking", "text"]) {
            Some(v) => format!("[reasoning {}]", text_or_json(v, opts)),
            None => "[reasoning]".to_string(),
        },
        // Binary and media parts: the kind, not the bytes.
        other => {
            let detail = ["mime_type", "modality", "uri", "file_id"].iter().find_map(|k| o.get(*k).and_then(J::as_str));
            match detail {
                Some(d) => format!("[{other} {d}]"),
                None => format!("[{other}]"),
            }
        }
    }
}
