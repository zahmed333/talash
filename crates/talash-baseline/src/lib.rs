//! Comparison point: a plain event log, merged at query time.
//!
//! Every `Start` and every `End` is its own row, appended in arrival order.
//! Every `segment_events` rows the buffer becomes an immutable columnar
//! segment. Queries walk segments newest to oldest and join end rows to start
//! rows by run id on the fly. This is deliberately not the lake: there are no
//! merged rows, no per-value posting lists for attributes, no deduplicated
//! messages and no cross-segment summary index.
//!
//! To keep it from being a strawman it gets what a partitioned log would have:
//! per-segment per-project row lists and start-time zone maps, a sorted trace
//! index per segment, late payload materialisation, and a per-segment inverted
//! index for search.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::mem::size_of;
use std::sync::Arc;

use hashbrown::{HashMap, HashSet};
use talash_types::util::for_each_token;
use talash_types::{
    Agg, Event, Filter, Id, NumField, Result, RunEnd, RunKind, RunRef, RunRow, RunStart, Sizes,
    Stats, Status, TraceEngine, TraceView, Value,
};

const START: u8 = 0;
const END: u8 = 1;
const DEFAULT_SEGMENT_EVENTS: usize = 65_536;

#[derive(Default)]
struct Dict {
    map: HashMap<Box<str>, u32>,
    bytes: u64,
}

impl Dict {
    fn intern(&mut self, s: &str) -> u32 {
        if let Some(&i) = self.map.get(s) {
            return i;
        }
        let i = self.map.len() as u32;
        self.map.insert(s.into(), i);
        self.bytes += s.len() as u64 + 4;
        i
    }
    fn get(&self, s: &str) -> Option<u32> {
        self.map.get(s).copied()
    }
}

/// Ingest-side decision state: which runs exist and whether they ended.
struct RunState {
    trace: Id,
    thread: Id,
    project: u32,
    ended: bool,
}

struct ProjRows {
    starts: Vec<u32>,
    ends: Vec<u32>,
    min_start: u64,
    max_start: u64,
    /// Max start over this segment and every older one (sound early-stop bound
    /// even if start times are not monotone in arrival order).
    cum_max: u64,
}

impl Default for ProjRows {
    fn default() -> Self {
        ProjRows { starts: vec![], ends: vec![], min_start: u64::MAX, max_start: 0, cum_max: 0 }
    }
}

#[derive(Default)]
struct Seg {
    kind: Vec<u8>,
    run_id: Vec<Id>,
    trace_id: Vec<Id>,
    thread_id: Vec<Id>,
    parent_id: Vec<Id>,
    ts: Vec<u64>,
    project: Vec<u32>,
    rkind: Vec<u8>,
    name: Vec<u32>,
    status: Vec<u8>,
    tokens: Vec<u32>,
    cost: Vec<u64>,
    pay_off: Vec<u64>,
    pay_len: Vec<u32>,
    /// Per-row (key id, value id) pairs; `attr_off` has n+1 entries.
    attr_off: Vec<u32>,
    attr_k: Vec<u32>,
    attr_v: Vec<u32>,
    tag_off: Vec<u32>,
    tag_ids: Vec<u32>,
    proj: HashMap<u32, ProjRows>,
    // Sealed only.
    min_trace: Id,
    max_trace: Id,
    tix_trace: Vec<Id>,
    tix_row: Vec<u32>,
    // Text index: term -> term id; postings of term t are
    // `postings[post_off[t]..post_off[t + 1]]` once sealed.
    terms: HashMap<Box<str>, u32>,
    term_bytes: u64,
    post_off: Vec<u32>,
    postings: Vec<u32>,
}

struct RowIn {
    kind: u8,
    run_id: Id,
    trace: Id,
    thread: Id,
    parent: Id,
    ts: u64,
    project: u32,
    rkind: u8,
    name: u32,
    status: u8,
    tokens: u32,
    cost: u64,
    pay_off: u64,
    pay_len: u32,
}

impl Seg {
    fn new() -> Seg {
        Seg { attr_off: vec![0], tag_off: vec![0], ..Default::default() }
    }

    fn len(&self) -> usize {
        self.kind.len()
    }

    /// Attributes and tags of the row must already be appended.
    fn push_row(&mut self, r: &RowIn) -> u32 {
        let row = self.kind.len() as u32;
        self.kind.push(r.kind);
        self.run_id.push(r.run_id);
        self.trace_id.push(r.trace);
        self.thread_id.push(r.thread);
        self.parent_id.push(r.parent);
        self.ts.push(r.ts);
        self.project.push(r.project);
        self.rkind.push(r.rkind);
        self.name.push(r.name);
        self.status.push(r.status);
        self.tokens.push(r.tokens);
        self.cost.push(r.cost);
        self.pay_off.push(r.pay_off);
        self.pay_len.push(r.pay_len);
        self.attr_off.push(self.attr_k.len() as u32);
        self.tag_off.push(self.tag_ids.len() as u32);
        let pr = self.proj.entry(r.project).or_default();
        if r.kind == START {
            pr.starts.push(row);
            pr.min_start = pr.min_start.min(r.ts);
            pr.max_start = pr.max_start.max(r.ts);
        } else {
            pr.ends.push(row);
        }
        row
    }

    fn core_bytes(&self) -> u64 {
        fn vb<T>(v: &[T]) -> u64 {
            (v.len() * size_of::<T>()) as u64
        }
        let mut b = vb(&self.kind) + vb(&self.run_id) + vb(&self.trace_id) + vb(&self.thread_id)
            + vb(&self.parent_id) + vb(&self.ts) + vb(&self.project) + vb(&self.rkind)
            + vb(&self.name) + vb(&self.status) + vb(&self.tokens) + vb(&self.cost)
            + vb(&self.pay_off) + vb(&self.pay_len) + vb(&self.attr_off) + vb(&self.attr_k)
            + vb(&self.attr_v) + vb(&self.tag_off) + vb(&self.tag_ids)
            + vb(&self.tix_trace) + vb(&self.tix_row);
        for pr in self.proj.values() {
            b += vb(&pr.starts) + vb(&pr.ends) + 3 * 8;
        }
        b + 2 * 16
    }
}

/// The unsealed tail: a segment under construction plus its mutable text index.
struct Active {
    seg: Seg,
    post: Vec<Vec<u32>>,
    /// Last row stamp (row + 1) that added a posting for each term.
    seen: Vec<u32>,
}

impl Active {
    fn new() -> Active {
        Active { seg: Seg::new(), post: vec![], seen: vec![] }
    }
}

struct Fb {
    trace: Id,
    ts: u64,
    key: u32,
    score: f64,
}

pub struct Baseline {
    cap: usize,
    runs: HashMap<Id, RunState>,
    projects: Dict,
    names: Dict,
    attr_keys: Dict,
    tags: Dict,
    fb_keys: Dict,
    vals: HashMap<Box<[u8]>, u32>,
    val_bytes: u64,
    segs: Vec<Seg>,
    active: Active,
    /// Running max start per project over sealed segments.
    cum: HashMap<u32, u64>,
    payload: Vec<u8>,
    feedback: HashMap<Arc<str>, Vec<Fb>>,
    n_feedback: u64,
    raw: Vec<u8>,
    comp: Vec<u8>,
    tok_buf: String,
    vbuf: Vec<u8>,
}

impl Default for Baseline {
    fn default() -> Self {
        Baseline::new()
    }
}

impl Baseline {
    pub fn new() -> Self {
        Baseline::with_segment_events(DEFAULT_SEGMENT_EVENTS)
    }

    pub fn with_segment_events(n: usize) -> Self {
        Baseline {
            cap: n.max(1),
            runs: HashMap::new(),
            projects: Dict::default(),
            names: Dict::default(),
            attr_keys: Dict::default(),
            tags: Dict::default(),
            fb_keys: Dict::default(),
            vals: HashMap::new(),
            val_bytes: 0,
            segs: vec![],
            active: Active::new(),
            cum: HashMap::new(),
            payload: vec![],
            feedback: HashMap::new(),
            n_feedback: 0,
            raw: vec![],
            comp: vec![],
            tok_buf: String::new(),
            vbuf: vec![],
        }
    }

    pub fn segment_count(&self) -> usize {
        self.segs.len()
    }

    pub fn unsealed_rows(&self) -> usize {
        self.active.seg.len()
    }

    // ----------------------------------------------------------------- ingest

    /// Serialise (length-prefixed) and lz4-compress one event's messages.
    /// Blob layout: raw length u32, then the lz4 block.
    fn write_payload(&mut self, msgs: &[Arc<str>]) -> (u64, u32) {
        let raw = &mut self.raw;
        raw.clear();
        raw.extend_from_slice(&(msgs.len() as u32).to_le_bytes());
        for m in msgs {
            raw.extend_from_slice(&(m.len() as u32).to_le_bytes());
            raw.extend_from_slice(m.as_bytes());
        }
        let max = lz4_flex::block::get_maximum_output_size(raw.len());
        if self.comp.len() < max {
            self.comp.resize(max, 0);
        }
        let n = lz4_flex::block::compress_into(raw, &mut self.comp[..]).expect("lz4 compress");
        let off = self.payload.len() as u64;
        self.payload.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        self.payload.extend_from_slice(&self.comp[..n]);
        (off, 4 + n as u32)
    }

    fn index_text(&mut self, msgs: &[Arc<str>], row: u32) {
        let a = &mut self.active;
        let stamp = row + 1;
        for m in msgs {
            for_each_token(m, &mut self.tok_buf, |t| {
                let tid = match a.seg.terms.get(t) {
                    Some(&i) => i as usize,
                    None => {
                        let i = a.post.len();
                        a.seg.terms.insert(t.into(), i as u32);
                        a.seg.term_bytes += t.len() as u64;
                        a.post.push(Vec::new());
                        a.seen.push(0);
                        i
                    }
                };
                if a.seen[tid] != stamp {
                    a.seen[tid] = stamp;
                    a.post[tid].push(row);
                }
            });
        }
    }

    fn ingest_start(&mut self, s: &RunStart) {
        if self.runs.contains_key(&s.run_id) {
            return;
        }
        let project = self.projects.intern(&s.project);
        self.runs.insert(
            s.run_id,
            RunState { trace: s.trace_id, thread: s.thread_id, project, ended: false },
        );
        let (pay_off, pay_len) = self.write_payload(&s.inputs);
        let name = self.names.intern(&s.name);
        for (k, v) in &s.attrs {
            let kid = self.attr_keys.intern(k);
            self.vbuf.clear();
            v.encode(&mut self.vbuf);
            let vid = match self.vals.get(&self.vbuf[..]) {
                Some(&i) => i,
                None => {
                    let i = self.vals.len() as u32;
                    self.vals.insert(self.vbuf.clone().into_boxed_slice(), i);
                    self.val_bytes += self.vbuf.len() as u64 + 4;
                    i
                }
            };
            self.active.seg.attr_k.push(kid);
            self.active.seg.attr_v.push(vid);
        }
        for t in &s.tags {
            let id = self.tags.intern(t);
            self.active.seg.tag_ids.push(id);
        }
        let row = self.active.seg.push_row(&RowIn {
            kind: START,
            run_id: s.run_id,
            trace: s.trace_id,
            thread: s.thread_id,
            parent: s.parent_id,
            ts: s.ts,
            project,
            rkind: s.kind as u8,
            name,
            status: 0,
            tokens: 0,
            cost: 0,
            pay_off,
            pay_len,
        });
        self.index_text(&s.inputs, row);
        self.seal_if_full();
    }

    fn ingest_end(&mut self, e: &RunEnd) {
        // Matched by run id only; the row inherits the start's identity.
        let Some(st) = self.runs.get_mut(&e.run_id) else { return };
        if st.ended {
            return;
        }
        st.ended = true;
        let (trace, thread, project) = (st.trace, st.thread, st.project);
        let (pay_off, pay_len) = self.write_payload(&e.outputs);
        let row = self.active.seg.push_row(&RowIn {
            kind: END,
            run_id: e.run_id,
            trace,
            thread,
            parent: 0,
            ts: e.ts,
            project,
            rkind: 0,
            name: 0,
            status: e.status as u8,
            tokens: e.tokens,
            cost: e.cost_nanos,
            pay_off,
            pay_len,
        });
        self.index_text(&e.outputs, row);
        self.seal_if_full();
    }

    fn seal_if_full(&mut self) {
        if self.active.seg.len() >= self.cap {
            self.seal();
        }
    }

    fn seal(&mut self) {
        if self.active.seg.len() == 0 {
            return;
        }
        let Active { mut seg, post, .. } = std::mem::replace(&mut self.active, Active::new());
        let n = seg.len();

        let mut tix: Vec<(Id, u32)> = (0..n as u32).map(|i| (seg.trace_id[i as usize], i)).collect();
        tix.sort_unstable();
        seg.min_trace = tix[0].0;
        seg.max_trace = tix[n - 1].0;
        seg.tix_trace = tix.iter().map(|t| t.0).collect();
        seg.tix_row = tix.iter().map(|t| t.1).collect();

        seg.post_off = Vec::with_capacity(post.len() + 1);
        seg.post_off.push(0);
        for p in &post {
            seg.postings.extend_from_slice(p);
            seg.post_off.push(seg.postings.len() as u32);
        }

        for (&p, pr) in seg.proj.iter_mut() {
            let c = self.cum.entry(p).or_insert(0);
            if !pr.starts.is_empty() {
                *c = (*c).max(pr.max_start);
            }
            pr.cum_max = *c;
        }
        self.segs.push(seg);
    }

    // ------------------------------------------------------------- query plan

    fn plan(&self, f: &Filter) -> Option<Plan> {
        let project = self.projects.get(&f.project)?;
        let mut p = Plan {
            project,
            status: None,
            kind: None,
            name: None,
            tags: vec![],
            attrs: vec![],
            time: f.time,
            ranges: f.ranges.clone(),
            needs_end: false,
        };
        let mut vbuf = Vec::new();
        for (k, v) in &f.eq {
            match &**k {
                "status" => {
                    let Value::Str(s) = v else { return None };
                    let s = Status::parse(s)?;
                    if p.status.is_some_and(|x| x != s) {
                        return None;
                    }
                    p.status = Some(s);
                }
                "kind" => {
                    let Value::Str(s) = v else { return None };
                    let s = RunKind::parse(s)?;
                    if p.kind.is_some_and(|x| x != s) {
                        return None;
                    }
                    p.kind = Some(s);
                }
                "name" => {
                    let Value::Str(s) = v else { return None };
                    let id = self.names.get(s)?;
                    if p.name.is_some_and(|x| x != id) {
                        return None;
                    }
                    p.name = Some(id);
                }
                "tag" => {
                    let Value::Str(s) = v else { return None };
                    p.tags.push(self.tags.get(s)?);
                }
                _ => {
                    let kid = self.attr_keys.get(k)?;
                    vbuf.clear();
                    v.encode(&mut vbuf);
                    let vid = *self.vals.get(&vbuf[..])?;
                    p.attrs.push((kid, vid));
                }
            }
        }
        p.needs_end = p.status.is_some() || !p.ranges.is_empty();
        Some(p)
    }

    /// Newest-first merge of start and end rows of one project. End rows are
    /// met before their starts (an end can be many segments newer), so they
    /// wait in `pend` until the start row turns up.
    fn walk<S: Sink>(&self, plan: &Plan, st: &mut Stats, sink: &mut S) {
        let mut pend: HashMap<Id, EndInfo> = HashMap::new();
        let mut visit = |seg: &Seg, pr: &ProjRows, cum: u64| -> bool {
            if let Some((from, _)) = plan.time {
                if cum < from {
                    return false; // every older start is before the range
                }
            }
            if sink.stop(cum) {
                return false;
            }
            let scan_starts = !pr.starts.is_empty()
                && plan.time.map_or(true, |(f, t)| pr.max_start >= f && pr.min_start < t);
            let scan_ends = !pr.ends.is_empty() && (S::AGG || plan.needs_end);
            if !scan_starts && !scan_ends {
                return true;
            }
            st.segs += 1;
            if scan_ends {
                st.rows += pr.ends.len() as u64;
                st.bytes += pr.ends.len() as u64 * plan.end_row_bytes(S::AGG);
                for &r in &pr.ends {
                    let r = r as usize;
                    pend.insert(
                        seg.run_id[r],
                        EndInfo {
                            status: seg.status[r],
                            tokens: seg.tokens[r],
                            cost: seg.cost[r],
                            ts: seg.ts[r],
                        },
                    );
                }
            }
            if scan_starts {
                st.rows += pr.starts.len() as u64;
                let mut bytes = pr.starts.len() as u64 * plan.start_row_bytes();
                for &r in pr.starts.iter().rev() {
                    let r = r as usize;
                    let ts = seg.ts[r];
                    if let Some((f, t)) = plan.time {
                        if ts < f || ts >= t {
                            continue;
                        }
                    }
                    let id = seg.run_id[r];
                    bytes += 16;
                    if !sink.want(ts, id) || !plan.start_match(seg, r, &mut bytes) {
                        continue;
                    }
                    let end = if S::AGG || plan.needs_end { pend.remove(&id) } else { None };
                    if plan.end_match(ts, end) {
                        sink.emit(ts, id, end);
                    }
                }
                st.bytes += bytes;
            }
            true
        };
        let p = plan.project;
        if let Some(pr) = self.active.seg.proj.get(&p) {
            let older = self.cum.get(&p).copied().unwrap_or(0);
            let cum = if pr.starts.is_empty() { older } else { older.max(pr.max_start) };
            if !visit(&self.active.seg, pr, cum) {
                return;
            }
        }
        for seg in self.segs.iter().rev() {
            if let Some(pr) = seg.proj.get(&p) {
                if !visit(seg, pr, pr.cum_max) {
                    return;
                }
            }
        }
    }

    /// All runs of a trace in one project, sorted by (start, run_id), plus the
    /// summed message bytes when `payload` is set.
    fn collect_trace(&self, pid: u32, trace_id: Id, payload: bool, st: &mut Stats) -> (Vec<RunRow>, u64) {
        #[derive(Default)]
        struct Acc {
            start: Option<(u64, Id, u8)>,
            end: Option<EndInfo>,
        }
        let mut acc: HashMap<Id, Acc> = HashMap::new();
        let mut msg_bytes = 0u64;
        let mut scratch: Vec<u8> = Vec::new();
        let mut handle = |seg: &Seg, r: usize, st: &mut Stats| {
            st.rows += 1;
            st.bytes += TRACE_ROW_BYTES;
            if seg.project[r] != pid {
                return;
            }
            let a = acc.entry(seg.run_id[r]).or_default();
            if seg.kind[r] == START {
                a.start = Some((seg.ts[r], seg.parent_id[r], seg.rkind[r]));
            } else {
                a.end = Some(EndInfo {
                    status: seg.status[r],
                    tokens: seg.tokens[r],
                    cost: seg.cost[r],
                    ts: seg.ts[r],
                });
            }
            if payload {
                let (off, len) = (seg.pay_off[r] as usize, seg.pay_len[r] as usize);
                st.bytes += len as u64;
                msg_bytes += self.payload_msg_bytes(&self.payload[off..off + len], &mut scratch);
            }
        };
        for seg in &self.segs {
            if trace_id < seg.min_trace || trace_id > seg.max_trace {
                continue;
            }
            let lo = seg.tix_trace.partition_point(|&t| t < trace_id);
            if lo == seg.tix_trace.len() || seg.tix_trace[lo] != trace_id {
                continue;
            }
            st.segs += 1;
            let mut i = lo;
            while i < seg.tix_trace.len() && seg.tix_trace[i] == trace_id {
                st.bytes += 20;
                handle(seg, seg.tix_row[i] as usize, st);
                i += 1;
            }
        }
        // The unsealed buffer has no index; scan its trace column.
        let a = &self.active.seg;
        if a.len() > 0 {
            st.segs += 1;
            st.rows += a.len() as u64;
            st.bytes += a.len() as u64 * 16;
            for r in 0..a.len() {
                if a.trace_id[r] == trace_id {
                    handle(a, r, st);
                    st.rows -= 1; // already counted by the scan
                }
            }
        }
        let mut rows: Vec<RunRow> = acc
            .into_iter()
            .filter_map(|(run_id, a)| {
                let (start, parent_id, kind) = a.start?;
                let e = a.end;
                Some(RunRow {
                    start,
                    run_id,
                    parent_id,
                    end: e.map_or(0, |e| e.ts),
                    status: e.map_or(Status::Open, |e| Status::from_u8(e.status)),
                    kind: RunKind::from_u8(kind),
                    tokens: e.map_or(0, |e| e.tokens),
                    cost_nanos: e.map_or(0, |e| e.cost),
                })
            })
            .collect();
        rows.sort_unstable_by_key(|r| (r.start, r.run_id));
        (rows, msg_bytes)
    }

    /// Decompress one payload blob and sum its message lengths.
    fn payload_msg_bytes(&self, blob: &[u8], scratch: &mut Vec<u8>) -> u64 {
        let raw_len = u32::from_le_bytes(blob[..4].try_into().unwrap()) as usize;
        if scratch.len() < raw_len {
            scratch.resize(raw_len, 0);
        }
        let n = lz4_flex::block::decompress_into(&blob[4..], &mut scratch[..raw_len])
            .expect("lz4 decompress");
        debug_assert_eq!(n, raw_len);
        let buf = &scratch[..raw_len];
        let count = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
        let (mut pos, mut total) = (4usize, 0u64);
        for _ in 0..count {
            let l = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4 + l;
            total += l as u64;
        }
        total
    }
}

const TRACE_ROW_BYTES: u64 = 4 + 16 + 16 + 8 + 1 + 4 + 1 + 4 + 8 + 8 + 4;

#[derive(Clone, Copy)]
struct EndInfo {
    status: u8,
    tokens: u32,
    cost: u64,
    ts: u64,
}

struct Plan {
    project: u32,
    status: Option<Status>,
    kind: Option<RunKind>,
    name: Option<u32>,
    tags: Vec<u32>,
    attrs: Vec<(u32, u32)>,
    time: Option<(u64, u64)>,
    ranges: Vec<(NumField, u64, u64)>,
    /// Some predicate depends on end-row data.
    needs_end: bool,
}

impl Plan {
    /// Bytes read per start row before attributes: row-list entry and start.
    fn start_row_bytes(&self) -> u64 {
        4 + 8 + if self.kind.is_some() { 1 } else { 0 } + if self.name.is_some() { 4 } else { 0 }
            + if self.tags.is_empty() { 0 } else { 8 }
            + if self.attrs.is_empty() { 0 } else { 8 }
    }

    fn end_row_bytes(&self, agg: bool) -> u64 {
        let mut b = 4 + 16 + 1;
        let uses = |f: NumField| self.ranges.iter().any(|r| r.0 == f);
        if agg || uses(NumField::Tokens) {
            b += 4;
        }
        if agg || uses(NumField::CostNanos) {
            b += 8;
        }
        if uses(NumField::LatencyMicros) {
            b += 8;
        }
        b
    }

    /// Start-row predicates. `bytes` accumulates attribute and tag bytes read.
    #[inline]
    fn start_match(&self, seg: &Seg, r: usize, bytes: &mut u64) -> bool {
        if let Some(k) = self.kind {
            if seg.rkind[r] != k as u8 {
                return false;
            }
        }
        if let Some(n) = self.name {
            if seg.name[r] != n {
                return false;
            }
        }
        if !self.tags.is_empty() {
            let row = &seg.tag_ids[seg.tag_off[r] as usize..seg.tag_off[r + 1] as usize];
            *bytes += row.len() as u64 * 4;
            if !self.tags.iter().all(|t| row.contains(t)) {
                return false;
            }
        }
        if !self.attrs.is_empty() {
            let (a, b) = (seg.attr_off[r] as usize, seg.attr_off[r + 1] as usize);
            let (ks, vs) = (&seg.attr_k[a..b], &seg.attr_v[a..b]);
            *bytes += (b - a) as u64 * 8;
            for &(k, v) in &self.attrs {
                if !ks.iter().zip(vs).any(|(&ak, &av)| ak == k && av == v) {
                    return false;
                }
            }
        }
        true
    }

    #[inline]
    fn end_match(&self, start: u64, end: Option<EndInfo>) -> bool {
        if let Some(want) = self.status {
            if end.map_or(0, |e| e.status) != want as u8 {
                return false;
            }
        }
        for &(f, lo, hi) in &self.ranges {
            let x = match f {
                // An open run never matches a latency range.
                NumField::LatencyMicros => match end {
                    Some(e) => e.ts.saturating_sub(start),
                    None => return false,
                },
                NumField::Tokens => end.map_or(0, |e| e.tokens as u64),
                NumField::CostNanos => end.map_or(0, |e| e.cost),
            };
            if x < lo || x > hi {
                return false;
            }
        }
        true
    }
}

trait Sink {
    /// Whether end rows must supply tokens and cost.
    const AGG: bool;
    /// Stop before a segment whose start bound (this and older) is `cum_max`.
    fn stop(&self, cum_max: u64) -> bool;
    /// Cheap pre-check before evaluating a candidate start row.
    fn want(&self, start: u64, id: Id) -> bool;
    fn emit(&mut self, start: u64, id: Id, end: Option<EndInfo>);
}

struct TopK {
    k: usize,
    heap: BinaryHeap<Reverse<RunRef>>,
}

impl Sink for TopK {
    const AGG: bool = false;
    #[inline]
    fn stop(&self, cum_max: u64) -> bool {
        self.heap.len() == self.k && cum_max < self.heap.peek().unwrap().0.start
    }
    #[inline]
    fn want(&self, start: u64, id: Id) -> bool {
        self.heap.len() < self.k || RunRef { start, run_id: id } > self.heap.peek().unwrap().0
    }
    #[inline]
    fn emit(&mut self, start: u64, id: Id, _end: Option<EndInfo>) {
        self.heap.push(Reverse(RunRef { start, run_id: id }));
        if self.heap.len() > self.k {
            self.heap.pop();
        }
    }
}

#[derive(Default)]
struct AggSink(Agg);

impl Sink for AggSink {
    const AGG: bool = true;
    fn stop(&self, _: u64) -> bool {
        false
    }
    fn want(&self, _: u64, _: Id) -> bool {
        true
    }
    #[inline]
    fn emit(&mut self, _start: u64, _id: Id, end: Option<EndInfo>) {
        self.0.count += 1;
        if let Some(e) = end {
            self.0.tokens += e.tokens as u64;
            self.0.cost_nanos += e.cost;
        }
    }
}

impl TraceEngine for Baseline {
    fn name(&self) -> &str {
        "event-log"
    }

    fn ingest(&mut self, ev: &Event) -> Result<()> {
        match ev {
            Event::Start(s) => self.ingest_start(s),
            Event::End(e) => self.ingest_end(e),
            Event::Feedback(f) => {
                let key = self.fb_keys.intern(&f.key);
                self.feedback
                    .entry(f.project.clone())
                    .or_default()
                    .push(Fb { trace: f.trace_id, ts: f.ts, key, score: f.score });
                self.n_feedback += 1;
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.seal();
        Ok(())
    }

    fn top_runs(&self, f: &Filter, k: usize, st: &mut Stats) -> Vec<RunRef> {
        let Some(plan) = self.plan(f) else { return vec![] };
        if k == 0 {
            return vec![];
        }
        let mut sink = TopK { k, heap: BinaryHeap::with_capacity(k.min(1 << 16) + 1) };
        self.walk(&plan, st, &mut sink);
        let mut out: Vec<RunRef> = sink.heap.into_iter().map(|r| r.0).collect();
        out.sort_unstable_by(|a, b| b.cmp(a));
        out
    }

    fn aggregate(&self, f: &Filter, st: &mut Stats) -> Agg {
        let Some(plan) = self.plan(f) else { return Agg::default() };
        let mut sink = AggSink::default();
        self.walk(&plan, st, &mut sink);
        sink.0
    }

    fn trace(&self, project: &str, trace_id: Id, payload: bool, st: &mut Stats) -> TraceView {
        let Some(pid) = self.projects.get(project) else { return TraceView::default() };
        let (runs, payload_bytes) = self.collect_trace(pid, trace_id, payload, st);
        TraceView { runs, payload_bytes }
    }

    fn search(&self, project: &str, term: &str, st: &mut Stats) -> Vec<Id> {
        let Some(pid) = self.projects.get(project) else { return vec![] };
        let mut threads: HashSet<Id> = HashSet::new();
        let mut scan = |seg: &Seg, rows: &[u32], st: &mut Stats| {
            st.segs += 1;
            st.postings += rows.len() as u64;
            st.rows += rows.len() as u64;
            st.bytes += rows.len() as u64 * 8; // posting + project column
            for &r in rows {
                let r = r as usize;
                if seg.project[r] == pid {
                    st.bytes += 16;
                    let t = seg.thread_id[r];
                    if t != 0 {
                        threads.insert(t);
                    }
                }
            }
        };
        for seg in &self.segs {
            if let Some(&t) = seg.terms.get(term) {
                let t = t as usize;
                scan(seg, &seg.postings[seg.post_off[t] as usize..seg.post_off[t + 1] as usize], st);
            }
        }
        if let Some(&t) = self.active.seg.terms.get(term) {
            scan(&self.active.seg, &self.active.post[t as usize], st);
        }
        let mut out: Vec<Id> = threads.into_iter().collect();
        out.sort_unstable();
        out
    }

    fn feedback(&self, project: &str, key: &str, max_score: f64, k: usize, st: &mut Stats)
        -> Vec<(Id, Status)> {
        let (Some(events), Some(key)) = (self.feedback.get(project), self.fb_keys.get(key)) else {
            return vec![];
        };
        st.rows += events.len() as u64;
        st.bytes += events.len() as u64 * 36;
        let mut latest: HashMap<Id, u64> = HashMap::new();
        for e in events {
            if e.key == key && e.score <= max_score {
                let t = latest.entry(e.trace).or_insert(e.ts);
                *t = (*t).max(e.ts);
            }
        }
        let mut hits: Vec<(u64, Id)> = latest.into_iter().map(|(t, ts)| (ts, t)).collect();
        hits.sort_unstable_by(|a, b| b.cmp(a));
        hits.truncate(k);
        let pid = self.projects.get(project);
        hits.into_iter()
            .map(|(_, trace)| {
                let status = match pid {
                    Some(pid) => {
                        let (runs, _) = self.collect_trace(pid, trace, false, st);
                        runs.iter().find(|r| r.parent_id == 0).map_or(Status::Open, |r| r.status)
                    }
                    None => Status::Open,
                };
                (trace, status)
            })
            .collect()
    }

    fn sizes(&self) -> Sizes {
        let mut core = self.projects.bytes + self.names.bytes + self.attr_keys.bytes
            + self.tags.bytes + self.val_bytes
            + self.n_feedback * 36;
        let mut text = 0u64;
        for seg in self.segs.iter().chain(std::iter::once(&self.active.seg)) {
            core += seg.core_bytes();
            text += seg.postings.len() as u64 * 4 + seg.term_bytes;
        }
        text += self.active.post.iter().map(|p| p.len() as u64 * 4).sum::<u64>();
        Sizes { core_bytes: core, payload_bytes: self.payload.len() as u64, text_index_bytes: text }
    }
}
