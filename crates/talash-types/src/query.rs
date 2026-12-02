use std::sync::Arc;

use crate::{Event, Id, Micros, Result, RunKind, Status, Value};

/// Core numeric columns that support range predicates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumField {
    /// `end - start`. An open run never matches a latency range.
    LatencyMicros,
    Tokens,
    CostNanos,
}

/// A conjunction of predicates over the runs of one project.
///
/// `eq` keys: the reserved keys `status` ("open" | "success" | "error"),
/// `kind` (see [`RunKind::as_str`]), `name`, and `tag` (the run carries that
/// tag); any other key matches a run attribute with exactly that value.
#[derive(Clone, Debug, Default)]
pub struct Filter {
    pub project: Arc<str>,
    pub eq: Vec<(Arc<str>, Value)>,
    /// `from <= start < to`.
    pub time: Option<(Micros, Micros)>,
    /// `min <= field <= max`.
    pub ranges: Vec<(NumField, u64, u64)>,
}

impl Filter {
    pub fn new(project: &str) -> Filter {
        Filter { project: Arc::from(project), ..Default::default() }
    }
    pub fn eq(mut self, key: &str, value: &str) -> Filter {
        self.eq.push((Arc::from(key), Value::str(value)));
        self
    }
    pub fn eq_value(mut self, key: &str, value: Value) -> Filter {
        self.eq.push((Arc::from(key), value));
        self
    }
    pub fn time(mut self, from: Micros, to: Micros) -> Filter {
        self.time = Some((from, to));
        self
    }
    pub fn range(mut self, field: NumField, min: u64, max: u64) -> Filter {
        self.ranges.push((field, min, max));
        self
    }
}

/// One hit of a top-k query. Results are ordered newest first: by `start`
/// descending, then `run_id` descending.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RunRef {
    pub start: Micros,
    pub run_id: Id,
}

/// The current merged state of one run. An open run has `end == 0`,
/// `tokens == 0` and `cost_nanos == 0`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RunRow {
    pub start: Micros,
    pub run_id: Id,
    pub parent_id: Id,
    pub end: Micros,
    pub status: Status,
    pub kind: RunKind,
    pub tokens: u32,
    pub cost_nanos: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TraceView {
    /// Sorted by (`start`, `run_id`) ascending.
    pub runs: Vec<RunRow>,
    /// When payloads were requested: total UTF-8 bytes of every input and
    /// output message of every run, counting a message once per reference.
    /// Otherwise 0.
    pub payload_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Agg {
    pub count: u64,
    pub tokens: u64,
    pub cost_nanos: u64,
}

/// Work counters for one query. They do not depend on hardware or runtime.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Segments whose row data was read.
    pub segs: u64,
    /// Rows read or scanned.
    pub rows: u64,
    /// Column, index and payload bytes fetched.
    pub bytes: u64,
    /// Inverted-index entries read.
    pub postings: u64,
}

impl Stats {
    pub fn add(&mut self, o: &Stats) {
        self.segs += o.segs;
        self.rows += o.rows;
        self.bytes += o.bytes;
        self.postings += o.postings;
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sizes {
    /// Run columns and their indexes.
    pub core_bytes: u64,
    /// Message bodies.
    pub payload_bytes: u64,
    /// Full-text index.
    pub text_index_bytes: u64,
}

/// What any trace store must do to be benchmarked, tested against the oracle,
/// or embedded in a host. Single writer (`&mut self`), any number of readers.
///
/// Semantics every implementation must share:
/// * A `Start` for a run id already seen is ignored. An `End` for an unknown
///   run, or for a run that already ended, is ignored. (An engine may only be
///   able to recognise a repeated `Start` while the original run is still
///   unsealed; hosts that replay a log should not rely on later detection.)
/// * Queries reflect every event ingested so far, sealed or not.
pub trait TraceEngine {
    fn name(&self) -> &str;

    fn ingest(&mut self, ev: &Event) -> Result<()>;

    /// Persist whatever can be persisted. Must not change query results.
    fn flush(&mut self) -> Result<()>;

    /// The newest `k` runs matching the filter.
    fn top_runs(&self, f: &Filter, k: usize, st: &mut Stats) -> Vec<RunRef>;

    /// Count and sums over every run matching the filter.
    fn aggregate(&self, f: &Filter, st: &mut Stats) -> Agg;

    /// Every run of a trace. With `payload`, also loads all of its messages.
    fn trace(&self, project: &str, trace_id: Id, payload: bool, st: &mut Stats) -> TraceView;

    /// Thread ids (ascending, distinct, non-zero) of threads in the project
    /// where any input or output message contains `term` as a whole token
    /// (see [`crate::util::for_each_token`]). `term` is already lowercase.
    fn search(&self, project: &str, term: &str, st: &mut Stats) -> Vec<Id>;

    /// Traces with a feedback event for `key` scoring at most `max_score`.
    /// Each trace appears once, at its latest matching feedback timestamp;
    /// ordered by that timestamp descending, then trace id descending; first
    /// `k`. The status is that of the trace's root run (`parent_id == 0`,
    /// earliest by (`start`, `run_id`) if several), or `Open` if none is known.
    fn feedback(&self, project: &str, key: &str, max_score: f64, k: usize, st: &mut Stats)
        -> Vec<(Id, Status)>;

    fn sizes(&self) -> Sizes;
}
