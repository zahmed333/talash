//! Events, filters and ids <-> JSON.

use std::sync::Arc;

use serde_json::{json, Map, Number, Value as J};
use talash_types::{
    Event, Feedback, Filter, Id, NumField, RunEnd, RunKind, RunStart, Status, Value,
};

use crate::WireResult as R;

pub fn id_to_hex(id: Id) -> String {
    format!("{id:032x}")
}

/// Hex string (1-32 digits, dashes ignored) or non-negative integer; null is 0.
pub fn parse_id(v: &J) -> R<Id> {
    match v {
        J::Null => Ok(0),
        J::String(s) => {
            let (mut n, mut digits) = (0u128, 0);
            for c in s.chars().filter(|&c| c != '-') {
                let d = c.to_digit(16).ok_or_else(|| format!("bad hex id {s:?}"))?;
                digits += 1;
                if digits > 32 {
                    return Err(format!("id {s:?} has more than 32 hex digits"));
                }
                n = n << 4 | d as u128;
            }
            if digits == 0 {
                return Err("empty id".into());
            }
            Ok(n)
        }
        J::Number(n) => n
            .as_u64()
            .map(u128::from)
            .ok_or_else(|| format!("id {n} must be a non-negative integer or a hex string")),
        _ => Err("id must be a hex string or a non-negative integer".into()),
    }
}

pub(crate) fn obj<'a>(v: &'a J, what: &str) -> R<&'a Map<String, J>> {
    v.as_object().ok_or_else(|| format!("{what} must be an object"))
}

pub(crate) fn opt_id(o: &Map<String, J>, k: &str) -> R<Id> {
    match o.get(k) {
        None => Ok(0),
        Some(v) => parse_id(v).map_err(|e| format!("{k}: {e}")),
    }
}

pub(crate) fn req_str<'a>(o: &'a Map<String, J>, k: &str) -> R<&'a str> {
    match o.get(k) {
        Some(J::String(s)) => Ok(s),
        Some(_) => Err(format!("{k} must be a string")),
        None => Err(format!("missing field {k}")),
    }
}

fn opt_str<'a>(o: &'a Map<String, J>, k: &str) -> R<Option<&'a str>> {
    match o.get(k) {
        None | Some(J::Null) => Ok(None),
        Some(J::String(s)) => Ok(Some(s)),
        Some(_) => Err(format!("{k} must be a string")),
    }
}

fn to_u64(v: &J, k: &str) -> R<u64> {
    v.as_u64().ok_or_else(|| format!("{k} must be a non-negative integer"))
}

pub(crate) fn req_u64(o: &Map<String, J>, k: &str) -> R<u64> {
    to_u64(o.get(k).ok_or_else(|| format!("missing field {k}"))?, k)
}

pub(crate) fn opt_u64(o: &Map<String, J>, k: &str, default: u64) -> R<u64> {
    match o.get(k) {
        None | Some(J::Null) => Ok(default),
        Some(v) => to_u64(v, k),
    }
}

fn str_list(o: &Map<String, J>, k: &str) -> R<Vec<Arc<str>>> {
    match o.get(k) {
        None | Some(J::Null) => Ok(Vec::new()),
        Some(J::Array(a)) => a
            .iter()
            .map(|x| x.as_str().map(Arc::from).ok_or_else(|| format!("{k} must be an array of strings")))
            .collect(),
        Some(_) => Err(format!("{k} must be an array of strings")),
    }
}

fn parse_value(v: &J, what: &str) -> R<Value> {
    Ok(match v {
        J::String(s) => Value::str(s),
        J::Bool(b) => Value::Bool(*b),
        // Integers stay exact; anything else (including u64 > i64::MAX) is a float.
        J::Number(n) => match n.as_i64() {
            Some(i) => Value::Int(i),
            None => Value::Float(n.as_f64().unwrap_or(f64::NAN)),
        },
        _ => return Err(format!("{what} must be a string, number or boolean")),
    })
}

/// NaN and infinities have no JSON form and become null.
pub fn value_to_json(v: &Value) -> J {
    match v {
        Value::Str(s) => J::String(s.to_string()),
        Value::Int(i) => J::from(*i),
        Value::Float(f) => Number::from_f64(*f).map_or(J::Null, J::Number),
        Value::Bool(b) => J::Bool(*b),
    }
}

pub fn parse_event_str(s: &str) -> R<Event> {
    let v: J = serde_json::from_str(s).map_err(|e| format!("invalid JSON: {e}"))?;
    parse_event(&v)
}

pub fn parse_event(v: &J) -> R<Event> {
    let o = obj(v, "event")?;
    let ty = req_str(o, "type")?;
    let project: Arc<str> = Arc::from(req_str(o, "project")?);
    let ts = req_u64(o, "ts")?;
    match ty {
        "start" => {
            let kind = match opt_str(o, "kind")? {
                None => RunKind::Other,
                Some(k) => RunKind::parse(k).ok_or_else(|| format!("unknown kind {k:?}"))?,
            };
            let mut attrs = Vec::new();
            match o.get("attrs") {
                None | Some(J::Null) => {}
                Some(J::Object(m)) => {
                    for (k, v) in m {
                        attrs.push((Arc::from(k.as_str()), parse_value(v, &format!("attrs.{k}"))?));
                    }
                }
                Some(_) => return Err("attrs must be an object".into()),
            }
            Ok(Event::Start(RunStart {
                run_id: opt_id(o, "run_id")?,
                trace_id: opt_id(o, "trace_id")?,
                parent_id: opt_id(o, "parent_id")?,
                thread_id: opt_id(o, "thread_id")?,
                project,
                ts,
                kind,
                name: Arc::from(opt_str(o, "name")?.unwrap_or("")),
                attrs,
                tags: str_list(o, "tags")?,
                inputs: str_list(o, "inputs")?,
            }))
        }
        "end" => {
            let status = match req_str(o, "status")? {
                "success" => Status::Success,
                "error" => Status::Error,
                s => return Err(format!("end status must be \"success\" or \"error\", got {s:?}")),
            };
            let tokens = opt_u64(o, "tokens", 0)?;
            let tokens = u32::try_from(tokens).map_err(|_| "tokens exceeds u32".to_string())?;
            Ok(Event::End(RunEnd {
                run_id: opt_id(o, "run_id")?,
                trace_id: opt_id(o, "trace_id")?,
                thread_id: opt_id(o, "thread_id")?,
                project,
                ts,
                status,
                tokens,
                cost_nanos: opt_u64(o, "cost_nanos", 0)?,
                outputs: str_list(o, "outputs")?,
            }))
        }
        "feedback" => {
            let score = o
                .get("score")
                .and_then(J::as_f64)
                .ok_or_else(|| "feedback needs a numeric score".to_string())?;
            Ok(Event::Feedback(Feedback {
                trace_id: opt_id(o, "trace_id")?,
                project,
                ts,
                key: Arc::from(req_str(o, "key")?),
                score,
            }))
        }
        t => Err(format!("unknown event type {t:?}")),
    }
}

fn strs(v: &[Arc<str>]) -> J {
    J::Array(v.iter().map(|s| J::String(s.to_string())).collect())
}

pub fn event_to_json(ev: &Event) -> J {
    match ev {
        Event::Start(s) => {
            let attrs: Map<String, J> =
                s.attrs.iter().map(|(k, v)| (k.to_string(), value_to_json(v))).collect();
            json!({
                "type": "start",
                "run_id": id_to_hex(s.run_id),
                "trace_id": id_to_hex(s.trace_id),
                "parent_id": id_to_hex(s.parent_id),
                "thread_id": id_to_hex(s.thread_id),
                "project": &*s.project,
                "ts": s.ts,
                "kind": s.kind.as_str(),
                "name": &*s.name,
                "attrs": attrs,
                "tags": strs(&s.tags),
                "inputs": strs(&s.inputs),
            })
        }
        Event::End(e) => json!({
            "type": "end",
            "run_id": id_to_hex(e.run_id),
            "trace_id": id_to_hex(e.trace_id),
            "thread_id": id_to_hex(e.thread_id),
            "project": &*e.project,
            "ts": e.ts,
            "status": e.status.as_str(),
            "tokens": e.tokens,
            "cost_nanos": e.cost_nanos,
            "outputs": strs(&e.outputs),
        }),
        Event::Feedback(f) => json!({
            "type": "feedback",
            "trace_id": id_to_hex(f.trace_id),
            "project": &*f.project,
            "ts": f.ts,
            "key": &*f.key,
            "score": Number::from_f64(f.score).map_or(J::Null, J::Number),
        }),
    }
}

fn field_by_name(s: &str) -> R<NumField> {
    Ok(match s {
        "latency_micros" => NumField::LatencyMicros,
        "tokens" => NumField::Tokens,
        "cost_nanos" => NumField::CostNanos,
        _ => return Err(format!("unknown range field {s:?}")),
    })
}

fn field_name(f: NumField) -> &'static str {
    match f {
        NumField::LatencyMicros => "latency_micros",
        NumField::Tokens => "tokens",
        NumField::CostNanos => "cost_nanos",
    }
}

pub fn parse_filter(v: &J) -> R<Filter> {
    let o = obj(v, "filter")?;
    let mut f = Filter::new(req_str(o, "project")?);
    match o.get("eq") {
        None | Some(J::Null) => {}
        Some(J::Object(m)) => {
            for (k, v) in m {
                f.eq.push((Arc::from(k.as_str()), parse_value(v, &format!("eq.{k}"))?));
            }
        }
        Some(_) => return Err("eq must be an object".into()),
    }
    for t in str_list(o, "tags")? {
        f.eq.push((Arc::from("tag"), Value::Str(t)));
    }
    match o.get("time") {
        None | Some(J::Null) => {}
        Some(J::Array(a)) if a.len() == 2 => {
            f.time = Some((to_u64(&a[0], "time[0]")?, to_u64(&a[1], "time[1]")?));
        }
        Some(_) => return Err("time must be [from, to]".into()),
    }
    match o.get("ranges") {
        None | Some(J::Null) => {}
        Some(J::Array(rs)) => {
            for r in rs {
                let a = match r {
                    J::Array(a) if (2..=3).contains(&a.len()) => a,
                    _ => return Err("each range must be [field, min, max]".into()),
                };
                let field = field_by_name(a[0].as_str().ok_or("range field must be a string")?)?;
                let min = if a[1].is_null() { 0 } else { to_u64(&a[1], "range min")? };
                let max = match a.get(2) {
                    None | Some(J::Null) => u64::MAX,
                    Some(m) => to_u64(m, "range max")?,
                };
                f.ranges.push((field, min, max));
            }
        }
        Some(_) => return Err("ranges must be an array".into()),
    }
    Ok(f)
}

/// Duplicate `eq` keys cannot be written as a JSON object; the last one wins.
pub fn filter_to_json(f: &Filter) -> J {
    let mut eq = Map::new();
    let mut tags = Vec::new();
    for (k, v) in &f.eq {
        match (&**k, v) {
            ("tag", Value::Str(t)) => tags.push(J::String(t.to_string())),
            _ => {
                eq.insert(k.to_string(), value_to_json(v));
            }
        }
    }
    let mut o = Map::new();
    o.insert("project".into(), J::String(f.project.to_string()));
    o.insert("eq".into(), J::Object(eq));
    o.insert("tags".into(), J::Array(tags));
    if let Some((a, b)) = f.time {
        o.insert("time".into(), json!([a, b]));
    }
    let ranges: Vec<J> = f
        .ranges
        .iter()
        .map(|&(fl, lo, hi)| json!([field_name(fl), lo, if hi == u64::MAX { J::Null } else { J::from(hi) }]))
        .collect();
    o.insert("ranges".into(), J::Array(ranges));
    J::Object(o)
}
