use std::borrow::Cow;
use std::sync::Arc;

use serde_json::Value as J;
use talash_types::util::hash128_seed;
use talash_types::{Id, Value};

use crate::{IntakeError, Options};

const SEED_RUN: u64 = 0x7472_6163_656c_616b;
const SEED_STR: u64 = 0x7468_7265_6164_5f69;

/// Keys the query layer treats specially; an attribute with one of these names
/// could never be filtered on, so it is renamed.
const RESERVED: [&str; 4] = ["status", "kind", "name", "tag"];

fn nonzero(x: u128) -> Id {
    if x == 0 {
        1
    } else {
        x
    }
}

/// Span ids repeat across traces, so a run id hashes the trace id with them.
pub fn otel_run_id(trace: [u8; 16], span: [u8; 8]) -> Id {
    let mut b = [0u8; 24];
    b[..16].copy_from_slice(&trace);
    b[16..].copy_from_slice(&span);
    nonzero(hash128_seed(&b, SEED_RUN))
}

pub fn otel_trace_id(trace: [u8; 16]) -> Id {
    u128::from_be_bytes(trace)
}

/// A UUID or 32-digit hex string is used as is; anything else is hashed.
/// 0 means "none" (an empty or nil string).
pub fn str_id(s: &str) -> Id {
    let t = s.trim();
    if t.is_empty() {
        return 0;
    }
    let dashed = t.len() == 36 && [8, 13, 18, 23].iter().all(|&i| t.as_bytes()[i] == b'-');
    if t.len() == 32 || dashed {
        let mut n = 0u128;
        let mut digits = 0;
        for c in t.chars().filter(|&c| c != '-') {
            match c.to_digit(16) {
                Some(d) => {
                    n = n << 4 | d as u128;
                    digits += 1;
                }
                None => return nonzero(hash128_seed(t.as_bytes(), SEED_STR)),
            }
        }
        if digits == 32 {
            return n;
        }
    }
    nonzero(hash128_seed(t.as_bytes(), SEED_STR))
}

pub(crate) fn shape(s: &str) -> IntakeError {
    IntakeError::Shape(s.to_string())
}

/// `None` for an empty (or whitespace-only) body.
pub(crate) fn parse_json(body: &[u8]) -> Result<Option<J>, IntakeError> {
    let body = body.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(body);
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(None);
    }
    serde_json::from_slice(body).map(Some).map_err(|e| IntakeError::Json(e.to_string()))
}

pub(crate) fn truncate(s: &str, max: usize) -> Cow<'_, str> {
    if s.len() <= max {
        return Cow::Borrowed(s);
    }
    let mut cut = max;
    while !s.is_char_boundary(cut) {
        cut -= 1;
    }
    Cow::Owned(format!("{}[truncated]", &s[..cut]))
}

pub(crate) fn arc(s: &str, opts: &Options) -> Arc<str> {
    Arc::from(&*truncate(s, opts.max_text_bytes))
}

pub(crate) fn to_json(v: &J) -> String {
    serde_json::to_string(v).unwrap_or_default()
}

/// First present key among alternatives (camelCase and the proto field name).
pub(crate) fn get<'a>(o: &'a serde_json::Map<String, J>, keys: &[&str]) -> Option<&'a J> {
    keys.iter().find_map(|k| o.get(*k)).filter(|v| !v.is_null())
}

pub(crate) fn get_str<'a>(o: &'a serde_json::Map<String, J>, keys: &[&str]) -> Option<&'a str> {
    get(o, keys).and_then(J::as_str)
}

/// Attribute list with a cap, reserved-key renaming and first-wins dedup.
pub(crate) struct AttrSet<'a> {
    pub v: Vec<(Arc<str>, Value)>,
    opts: &'a Options,
}

impl<'a> AttrSet<'a> {
    pub fn new(opts: &'a Options) -> Self {
        AttrSet { v: Vec::new(), opts }
    }

    pub fn push(&mut self, key: &str, val: Value) {
        if self.v.len() >= self.opts.max_attrs || key.is_empty() {
            return;
        }
        let key: Cow<str> = if RESERVED.contains(&key) { Cow::Owned(format!("attr.{key}")) } else { Cow::Borrowed(key) };
        if self.v.iter().any(|(k, _)| **k == *key) {
            return;
        }
        let val = match val {
            Value::Str(s) if s.len() > self.opts.max_text_bytes => Value::Str(arc(&s, self.opts)),
            v => v,
        };
        self.v.push((Arc::from(&*key), val));
    }

    pub fn push_str(&mut self, key: &str, s: &str) {
        self.push(key, Value::Str(arc(s, self.opts)));
    }

    /// Scalars map to `Value`; arrays and objects become one JSON string.
    pub fn push_json(&mut self, key: &str, v: &J) {
        match v {
            J::String(s) => self.push_str(key, s),
            J::Bool(b) => self.push(key, Value::Bool(*b)),
            J::Number(n) => match n.as_i64() {
                Some(i) => self.push(key, Value::Int(i)),
                None => {
                    if let Some(f) = n.as_f64() {
                        self.push(key, Value::Float(f))
                    }
                }
            },
            J::Array(_) | J::Object(_) => self.push_str(key, &to_json(v)),
            J::Null => {}
        }
    }
}

pub(crate) fn clamp_u32(n: u64) -> u32 {
    n.min(u32::MAX as u64) as u32
}

pub(crate) fn num_to_u64(v: &J) -> Option<u64> {
    match v {
        J::Number(n) => n.as_u64().or_else(|| n.as_f64().filter(|f| *f >= 0.0 && f.is_finite()).map(|f| f as u64)),
        J::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}
