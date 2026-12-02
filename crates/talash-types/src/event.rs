use std::sync::Arc;

/// Run, trace and thread identifiers. 0 means "none".
pub type Id = u128;
/// Microseconds since the Unix epoch.
pub type Micros = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Status {
    /// Started, no end event seen yet.
    Open = 0,
    Success = 1,
    Error = 2,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Open => "open",
            Status::Success => "success",
            Status::Error => "error",
        }
    }
    pub fn parse(s: &str) -> Option<Status> {
        Some(match s {
            "open" => Status::Open,
            "success" => Status::Success,
            "error" => Status::Error,
            _ => return None,
        })
    }
    pub fn from_u8(v: u8) -> Status {
        match v {
            1 => Status::Success,
            2 => Status::Error,
            _ => Status::Open,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum RunKind {
    Chain = 0,
    Llm = 1,
    Tool = 2,
    Retriever = 3,
    Embedding = 4,
    Other = 5,
}

impl RunKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RunKind::Chain => "chain",
            RunKind::Llm => "llm",
            RunKind::Tool => "tool",
            RunKind::Retriever => "retriever",
            RunKind::Embedding => "embedding",
            RunKind::Other => "other",
        }
    }
    pub fn parse(s: &str) -> Option<RunKind> {
        Some(match s {
            "chain" => RunKind::Chain,
            "llm" => RunKind::Llm,
            "tool" => RunKind::Tool,
            "retriever" => RunKind::Retriever,
            "embedding" => RunKind::Embedding,
            "other" => RunKind::Other,
            _ => return None,
        })
    }
    pub fn from_u8(v: u8) -> RunKind {
        match v {
            0 => RunKind::Chain,
            1 => RunKind::Llm,
            2 => RunKind::Tool,
            3 => RunKind::Retriever,
            4 => RunKind::Embedding,
            _ => RunKind::Other,
        }
    }
}

/// An attribute value. Equality is exact; floats compare by bit pattern.
#[derive(Clone, Debug)]
pub enum Value {
    Str(Arc<str>),
    Int(i64),
    Float(f64),
    Bool(bool),
}

impl Value {
    pub fn str(s: &str) -> Value {
        Value::Str(Arc::from(s))
    }

    /// Canonical key bytes: a type tag then the payload. Two values are equal
    /// exactly when their encodings are equal.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Value::Str(s) => {
                out.push(b's');
                out.extend_from_slice(s.as_bytes());
            }
            Value::Int(i) => {
                out.push(b'i');
                out.extend_from_slice(&i.to_le_bytes());
            }
            Value::Float(f) => {
                out.push(b'f');
                out.extend_from_slice(&f.to_bits().to_le_bytes());
            }
            Value::Bool(b) => {
                out.push(b'b');
                out.push(*b as u8);
            }
        }
    }
}

impl Value {
    /// Inverse of [`Value::encode`].
    pub fn decode(b: &[u8]) -> Option<Value> {
        let (&tag, rest) = b.split_first()?;
        Some(match tag {
            b's' => Value::Str(Arc::from(std::str::from_utf8(rest).ok()?)),
            b'i' => Value::Int(i64::from_le_bytes(rest.try_into().ok()?)),
            b'f' => Value::Float(f64::from_bits(u64::from_le_bytes(rest.try_into().ok()?))),
            b'b' if rest.len() == 1 => Value::Bool(rest[0] != 0),
            _ => return None,
        })
    }
}

impl PartialEq for Value {
    fn eq(&self, o: &Value) -> bool {
        match (self, o) {
            (Value::Str(a), Value::Str(b)) => a == b,
            (Value::Int(a), Value::Int(b)) => a == b,
            (Value::Float(a), Value::Float(b)) => a.to_bits() == b.to_bits(),
            (Value::Bool(a), Value::Bool(b)) => a == b,
            _ => false,
        }
    }
}

/// A run began. Carries everything known at start, including its input
/// messages (for a model call, usually the whole conversation so far).
#[derive(Clone, Debug)]
pub struct RunStart {
    pub run_id: Id,
    pub trace_id: Id,
    /// 0 for the root run of a trace.
    pub parent_id: Id,
    /// Conversation the trace belongs to; 0 if none.
    pub thread_id: Id,
    /// Partition key. Queries are always scoped to one project.
    pub project: Arc<str>,
    pub ts: Micros,
    pub kind: RunKind,
    pub name: Arc<str>,
    /// Arbitrary scalar metadata (model, environment, customer, ...).
    pub attrs: Vec<(Arc<str>, Value)>,
    pub tags: Vec<Arc<str>>,
    pub inputs: Vec<Arc<str>>,
}

/// A run finished. May arrive seconds or hours after its start.
#[derive(Clone, Debug)]
pub struct RunEnd {
    pub run_id: Id,
    pub trace_id: Id,
    pub thread_id: Id,
    pub project: Arc<str>,
    pub ts: Micros,
    /// Success or Error.
    pub status: Status,
    pub tokens: u32,
    /// Cost in billionths of a currency unit, so sums are exact.
    pub cost_nanos: u64,
    pub outputs: Vec<Arc<str>>,
}

/// A score attached to a trace, usually long after the trace finished.
#[derive(Clone, Debug)]
pub struct Feedback {
    pub trace_id: Id,
    pub project: Arc<str>,
    pub ts: Micros,
    pub key: Arc<str>,
    pub score: f64,
}

#[derive(Clone, Debug)]
pub enum Event {
    Start(RunStart),
    End(RunEnd),
    Feedback(Feedback),
}

impl Event {
    pub fn ts(&self) -> Micros {
        match self {
            Event::Start(e) => e.ts,
            Event::End(e) => e.ts,
            Event::Feedback(e) => e.ts,
        }
    }
}
