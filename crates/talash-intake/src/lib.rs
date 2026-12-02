//! Intake: bytes in, talash events out. No I/O, no clock, no networking.
//!
//! Every adapter is tolerant: unknown fields are ignored, optional fields get
//! defaults, and one bad item is reported in [`Batch::rejected`] instead of
//! discarding the batch. An adapter returns `Err` only when the body as a whole
//! is unusable (not JSON, wrong top-level shape).
//!
//! Event order in a batch: every `Start` precedes its `End`s and a parent's
//! `Start` precedes its children's when both are in the batch. An `End` is
//! emitted right after its `Start`; Ends whose Start is not in the batch and
//! feedback come last, in input order. Otherwise the order is the input order.

mod common;
mod feedback;
mod langsmith;
mod native;
mod order;
mod otlp;
mod render;
mod time;

use talash_types::{Event, Micros};

pub use common::{otel_run_id, otel_trace_id, str_id as id_from_str};
pub use feedback::feedback_json;
pub use langsmith::langsmith;
pub use native::native_jsonl;
pub use otlp::otlp_json;
pub use time::parse_rfc3339;

#[derive(Clone, Debug)]
pub struct Options {
    /// Project used when the payload names none.
    pub default_project: String,
    /// Longest string kept, in bytes, for any message or attribute value. Longer
    /// text is cut at a char boundary and suffixed with `[truncated]`; the cut
    /// is deterministic so equal messages still render identically.
    pub max_text_bytes: usize,
    /// Most attributes kept per run (derived ones first).
    pub max_attrs: usize,
    /// Timestamp stamped on feedback that carries none. Intake reads no clock;
    /// the caller supplies one.
    pub now: Micros,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            default_project: "default".to_string(),
            max_text_bytes: 8 << 20,
            max_attrs: 256,
            now: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rejected {
    /// Position of the item in its input: span number (document order) for
    /// OTLP, line number for JSONL, array position for the rest (LangSmith
    /// batches count `post` items first, then `patch` items).
    pub index: usize,
    pub reason: String,
}

#[derive(Debug, Default)]
pub struct Batch {
    pub events: Vec<Event>,
    pub rejected: Vec<Rejected>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IntakeError {
    /// The body is not valid JSON.
    Json(String),
    /// Valid JSON, but not the shape this adapter takes.
    Shape(String),
}

impl std::fmt::Display for IntakeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IntakeError::Json(e) => write!(f, "invalid JSON: {e}"),
            IntakeError::Shape(e) => write!(f, "unusable body: {e}"),
        }
    }
}

impl std::error::Error for IntakeError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Otlp,
    LangSmith,
    Native,
    Feedback,
}

impl Format {
    pub fn parse(self, body: &[u8], opts: &Options) -> Result<Batch, IntakeError> {
        match self {
            Format::Otlp => otlp_json(body, opts),
            Format::LangSmith => langsmith(body, opts),
            Format::Native => native_jsonl(body, opts),
            Format::Feedback => feedback_json(body, opts),
        }
    }
}

/// Pick an adapter from an HTTP request. Path wins, then content type, then
/// the shape of the body's first 64 KiB.
pub fn detect(body: &[u8], content_type: Option<&str>, path: &str) -> Option<Format> {
    let path = path.split(['?', '#']).next().unwrap_or("").trim_end_matches('/').to_ascii_lowercase();
    if path.ends_with("/v1/traces") || path.ends_with("/traces") {
        return Some(Format::Otlp);
    }
    if path.ends_with("/feedback") {
        return Some(Format::Feedback);
    }
    if path.ends_with("/runs/batch") || path.ends_with("/runs") || path.contains("/runs/") {
        return Some(Format::LangSmith);
    }
    if path.ends_with("/events") || path.ends_with("/ingest") {
        return Some(Format::Native);
    }
    if let Some(ct) = content_type {
        let ct = ct.to_ascii_lowercase();
        if ct.contains("ndjson") || ct.contains("jsonl") || ct.contains("x-json-stream") {
            return Some(Format::Native);
        }
    }
    sniff(body)
}

fn sniff(body: &[u8]) -> Option<Format> {
    let head = &body[..body.len().min(64 << 10)];
    let first = head.iter().copied().find(|b| !b.is_ascii_whitespace())?;
    let has = |needle: &str| head.windows(needle.len()).any(|w| w == needle.as_bytes());
    if first != b'{' && first != b'[' {
        return None;
    }
    if has("\"resourceSpans\"") || has("\"resource_spans\"") {
        return Some(Format::Otlp);
    }
    if has("\"post\"") && !has("\"type\"") || has("\"run_type\"") || has("\"dotted_order\"") || has("\"start_time\"") {
        return Some(Format::LangSmith);
    }
    if has("\"type\"") && (has("\"start\"") || has("\"end\"") || has("\"feedback\"")) && has("\"project\"") {
        return Some(Format::Native);
    }
    if has("\"score\"") && has("\"key\"") {
        return Some(Format::Feedback);
    }
    if has("\"patch\"") || (has("\"end_time\"") && has("\"outputs\"")) {
        return Some(Format::LangSmith);
    }
    None
}

pub(crate) fn finish(events: Vec<Event>, rejected: Vec<Rejected>) -> Batch {
    Batch { events: order::order(events), rejected }
}
