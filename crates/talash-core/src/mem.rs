//! The open-run table: every run that is not yet in a sealed segment.
//!
//! Rows are appended when a run starts and updated in place when it ends.
//! Values known at start are interned and indexed in per-value row lists, so
//! filtering fresh data is a list walk, not a scan. Status, end time, tokens
//! and cost are mutable and are checked on candidate rows.

use hashbrown::HashMap;
use talash_types::util::mix64;
use talash_types::ListRef;

use crate::seg::value_key;

pub(crate) const OPEN: u8 = 0;

pub(crate) struct ValInfo {
    pub project: u32,
    pub field: u32,
    pub hash: u64,
    pub bytes: Box<[u8]>,
}

#[derive(Default)]
pub(crate) struct TraceState {
    pub rows: Vec<u32>,
    pub n_open: u32,
    pub root_closed: bool,
    /// Timed out or evicted: seal it as it stands.
    pub forced: bool,
    pub last_ts: u64,
}

impl TraceState {
    pub fn sealable(&self) -> bool {
        self.forced || (self.n_open == 0 && self.root_closed)
    }
}

pub(crate) struct NewRow {
    /// Sequence number of the run's start event.
    pub seq: u64,
    pub run_id: u128,
    pub parent: u128,
    pub trace_id: u128,
    pub thread: u128,
    pub project: u32,
    pub start: u64,
    pub end: u64,
    pub cost: u64,
    pub tokens: u32,
    pub status: u8,
    pub kind: u8,
    pub in_list: ListRef,
    pub out_list: ListRef,
    pub last_ts: u64,
}

#[derive(Default)]
pub(crate) struct Mem {
    pub seq: Vec<u64>,
    pub run_id: Vec<u128>,
    pub parent: Vec<u128>,
    pub trace_id: Vec<u128>,
    pub thread: Vec<u128>,
    pub start: Vec<u64>,
    pub end: Vec<u64>,
    pub cost: Vec<u64>,
    pub tokens: Vec<u32>,
    pub status: Vec<u8>,
    pub kind: Vec<u8>,
    pub project: Vec<u32>,
    pub in_list: Vec<ListRef>,
    pub out_list: Vec<ListRef>,
    val_off: Vec<u32>,
    val_flat: Vec<u32>,
    pub vals: Vec<ValInfo>,
    val_map: HashMap<u64, u32>,
    postings: Vec<Vec<u32>>,
    proj_rows: Vec<Vec<u32>>,
    /// Per project, rows by current status. Unordered: the open list shrinks by swap-remove.
    status_rows: Vec<[Vec<u32>; 3]>,
    /// Position of each open row in its open list.
    open_pos: Vec<u32>,
    pub runs: HashMap<u128, u32>,
    pub traces: HashMap<u128, TraceState>,
    pub sealable_rows: usize,
    /// True while rows have arrived in non-decreasing start order, which lets
    /// a newest-first scan stop early.
    pub monotone: bool,
    max_start: u64,
}

pub(crate) enum EndOutcome {
    Applied,
    Unknown,
    AlreadyEnded,
}

impl Mem {
    pub fn new() -> Mem {
        Mem { monotone: true, val_off: vec![0], ..Default::default() }
    }

    pub fn len(&self) -> usize {
        self.run_id.len()
    }

    /// Code of an interned (project, field, value), if it has been seen.
    pub fn find(&self, project: u32, field: u32, hash: u64, bytes: &[u8]) -> Option<u32> {
        let mut k = value_key(project, field, hash);
        loop {
            let c = *self.val_map.get(&k)?;
            let v = &self.vals[c as usize];
            if v.project == project && v.field == field && *v.bytes == *bytes {
                return Some(c);
            }
            k = mix64(k.wrapping_add(1)); // 64-bit key collision: probe on
        }
    }

    pub fn intern(&mut self, project: u32, field: u32, hash: u64, bytes: &[u8]) -> u32 {
        let mut k = value_key(project, field, hash);
        loop {
            match self.val_map.get(&k) {
                Some(&c) => {
                    let v = &self.vals[c as usize];
                    if v.project == project && v.field == field && *v.bytes == *bytes {
                        return c;
                    }
                    k = mix64(k.wrapping_add(1));
                }
                None => {
                    let c = self.vals.len() as u32;
                    self.vals.push(ValInfo { project, field, hash, bytes: bytes.into() });
                    self.postings.push(Vec::new());
                    self.val_map.insert(k, c);
                    return c;
                }
            }
        }
    }

    #[inline]
    pub fn row_vals(&self, row: u32) -> &[u32] {
        &self.val_flat[self.val_off[row as usize] as usize..self.val_off[row as usize + 1] as usize]
    }

    #[inline]
    pub fn row_has(&self, row: u32, code: u32) -> bool {
        self.row_vals(row).contains(&code)
    }

    /// Rows carrying a value, ascending.
    pub fn posting(&self, code: u32) -> &[u32] {
        &self.postings[code as usize]
    }

    /// Rows of a project currently in a status, in no particular order.
    pub fn status_rows(&self, project: u32, status: u8) -> &[u32] {
        self.status_rows.get(project as usize).map_or(&[], |v| v[status as usize].as_slice())
    }

    /// Rows of a project, ascending.
    pub fn project_rows(&self, project: u32) -> &[u32] {
        self.proj_rows.get(project as usize).map_or(&[], |v| v.as_slice())
    }

    /// Append a run. `codes` are interned values of this row's project.
    /// The caller has checked the run id is new.
    pub fn push(&mut self, r: NewRow, codes: &[u32]) -> u32 {
        let row = self.run_id.len() as u32;
        self.seq.push(r.seq);
        self.run_id.push(r.run_id);
        self.parent.push(r.parent);
        self.trace_id.push(r.trace_id);
        self.thread.push(r.thread);
        self.start.push(r.start);
        self.end.push(r.end);
        self.cost.push(r.cost);
        self.tokens.push(r.tokens);
        self.status.push(r.status);
        self.kind.push(r.kind);
        self.project.push(r.project);
        self.in_list.push(r.in_list);
        self.out_list.push(r.out_list);
        for &c in codes {
            let p = &mut self.postings[c as usize];
            if p.last() != Some(&row) {
                p.push(row);
                self.val_flat.push(c);
            }
        }
        self.val_off.push(self.val_flat.len() as u32);
        if self.proj_rows.len() <= r.project as usize {
            self.proj_rows.resize_with(r.project as usize + 1, Vec::new);
        }
        self.proj_rows[r.project as usize].push(row);
        if self.status_rows.len() <= r.project as usize {
            self.status_rows.resize_with(r.project as usize + 1, Default::default);
        }
        let by_status = &mut self.status_rows[r.project as usize][r.status as usize];
        self.open_pos.push(if r.status == OPEN { by_status.len() as u32 } else { u32::MAX });
        by_status.push(row);
        self.runs.insert(r.run_id, row);
        if r.start < self.max_start {
            self.monotone = false;
        }
        self.max_start = self.max_start.max(r.start);

        let t = self.traces.entry(r.trace_id).or_default();
        let before = if t.sealable() { t.rows.len() } else { 0 };
        t.rows.push(row);
        t.last_ts = t.last_ts.max(r.last_ts);
        if r.status == OPEN {
            t.n_open += 1;
        } else if r.parent == 0 {
            t.root_closed = true;
        }
        let after = if t.sealable() { t.rows.len() } else { 0 };
        self.sealable_rows = self.sealable_rows + after - before;
        row
    }

    pub fn end(&mut self, run_id: u128, ts: u64, status: u8, tokens: u32, cost: u64, out_list: ListRef) -> EndOutcome {
        let Some(&row) = self.runs.get(&run_id) else { return EndOutcome::Unknown };
        let i = row as usize;
        if self.status[i] != OPEN {
            return EndOutcome::AlreadyEnded;
        }
        self.end[i] = ts;
        self.status[i] = status;
        self.tokens[i] = tokens;
        self.cost[i] = cost;
        self.out_list[i] = out_list;
        let lists = &mut self.status_rows[self.project[i] as usize];
        let pos = self.open_pos[i] as usize;
        lists[OPEN as usize].swap_remove(pos);
        if let Some(&moved) = lists[OPEN as usize].get(pos) {
            self.open_pos[moved as usize] = pos as u32;
        }
        self.open_pos[i] = u32::MAX;
        lists[status as usize].push(row);
        let t = self.traces.get_mut(&self.trace_id[i]).expect("row without trace state");
        let before = if t.sealable() { t.rows.len() } else { 0 };
        t.n_open -= 1;
        t.last_ts = t.last_ts.max(ts);
        if self.parent[i] == 0 {
            t.root_closed = true;
        }
        let after = if t.sealable() { t.rows.len() } else { 0 };
        self.sealable_rows = self.sealable_rows + after - before;
        EndOutcome::Applied
    }

    /// Mark traces with no event for `timeout` as ready to seal as they stand.
    pub fn expire(&mut self, now: u64, timeout: u64) {
        for t in self.traces.values_mut() {
            if !t.sealable() && t.last_ts.saturating_add(timeout) < now {
                t.forced = true;
                self.sealable_rows += t.rows.len();
            }
        }
    }

    pub fn force_all(&mut self) {
        for t in self.traces.values_mut() {
            if !t.sealable() {
                t.forced = true;
                self.sealable_rows += t.rows.len();
            }
        }
    }

    /// Split off the traces that are not sealable: returns a fresh table
    /// holding only their rows, and a bitset over this table's rows marking
    /// the ones that moved. Costs in proportion to the rows that move, so a
    /// full table can be frozen without a pause.
    pub fn split(&self) -> (Mem, Vec<u64>) {
        let mut keep: Vec<u32> = Vec::new();
        for t in self.traces.values() {
            if !t.sealable() {
                keep.extend_from_slice(&t.rows);
            }
        }
        keep.sort_unstable(); // arrival order, so `monotone` carries over
        let mut moved = vec![0u64; self.len().div_ceil(64)];
        let mut m = Mem::new();
        let mut remap: HashMap<u32, u32> = HashMap::new();
        let mut codes = Vec::new();
        for row in keep {
            let i = row as usize;
            moved[i >> 6] |= 1 << (i & 63);
            let t = &self.traces[&self.trace_id[i]];
            codes.clear();
            for &c in self.row_vals(row) {
                let new = *remap.entry(c).or_insert_with(|| {
                    let v = &self.vals[c as usize];
                    m.intern(v.project, v.field, v.hash, &v.bytes)
                });
                codes.push(new);
            }
            m.push(
                NewRow {
                    seq: self.seq[i],
                    run_id: self.run_id[i],
                    parent: self.parent[i],
                    trace_id: self.trace_id[i],
                    thread: self.thread[i],
                    project: self.project[i],
                    start: self.start[i],
                    end: self.end[i],
                    cost: self.cost[i],
                    tokens: self.tokens[i],
                    status: self.status[i],
                    kind: self.kind[i],
                    in_list: self.in_list[i],
                    out_list: self.out_list[i],
                    last_ts: t.last_ts,
                },
                &codes,
            );
        }
        (m, moved)
    }
}
