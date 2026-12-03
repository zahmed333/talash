//! One shard of the trace store: ingest, freezing and sealing, compaction,
//! late-end patches, recovery and the query executor.

use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use hashbrown::{HashMap, HashSet};
use talash_types::bits::{Acc, Container, MAX_ROWS};
use talash_types::util::hash64;
use talash_types::{
    Agg, BlobStore, Error, Event, Filter, Id, ListRef, MsgId, NumField, Result, RunEnd, RunKind, RunRef, RunRow,
    RunStart, Sizes, Stats, Status, TextJob, TextStore, TraceEngine, TraceView, Value,
};

use crate::jobs::{Built, CompactInput, Ctx, Done, DoneKind, Job, JobKind, Patch};
use crate::mem::{EndOutcome, Mem, NewRow, OPEN};
use crate::seg::{trace_key, value_key, ProjEntry, Segment};

const F_STATUS: u32 = 0;
const F_KIND: u32 = 1;
const F_NAME: u32 = 2;
const F_TAG: u32 = 3;
const RESERVED: [&str; 4] = ["status", "kind", "name", "tag"];
const STATUS_BYTES: [&[u8]; 3] = [b"sopen", b"ssuccess", b"serror"];
const MANIFEST: &str = "MANIFEST";
/// Message-store jobs held for the host at once. A host that pumps takes
/// them straight away, so this only bites when it has stopped.
const MAX_PARKED_TEXT_JOBS: usize = 2;
const MANIFEST_MAGIC: u64 = 0x3430_4e41_4d4c_5454; // "TTLMAN04"

#[derive(Clone, Debug)]
pub struct Config {
    /// Freeze a batch for sealing once this many finished rows are waiting (max 65,536).
    pub segment_rows: usize,
    /// A trace with no event for this long is sealed as it stands.
    pub timeout_micros: u64,
    /// Check for timed-out traces every this many events.
    pub expire_every: u64,
    /// Above this many unsealed rows, everything is sealed regardless.
    pub max_mem_rows: usize,
    pub bloom_bits_per_key: usize,
    /// Run sealing, compaction and message-store work inside `ingest` as it
    /// becomes ready. Simple, but those calls then pause for milliseconds to
    /// seconds. Turn it off and drive `take_job` / `finish_job` from the host
    /// (see the `talash-host` crate) to keep ingest calls short.
    pub inline_jobs: bool,
    /// With `inline_jobs` off: once more than this many frozen batches are
    /// waiting, `ingest` seals one itself so memory stays bounded.
    pub max_frozen: usize,
    /// Merge segments in the background of sealing.
    pub compaction: bool,
    /// Segments of one level are merged into the next once there are this
    /// many batches' worth; each level's batch is this many times larger.
    pub compact_fanin: usize,
    /// No single compaction reads more rows than this, which also sets the
    /// top level: batches larger than this are never merged with each other.
    pub compact_max_rows: usize,
    /// Ignore a `Start` whose run is already in a sealed segment, as well as
    /// one that is still unsealed. Costs a filtered lookup per `Start` across
    /// the project's segments; turn it off only if the source of events never
    /// re-delivers.
    pub check_sealed_duplicates: bool,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            segment_rows: 32_768,
            timeout_micros: 30 * 60 * 1_000_000,
            expire_every: 4096,
            max_mem_rows: 1 << 20,
            bloom_bits_per_key: 12,
            inline_jobs: true,
            max_frozen: 4,
            compaction: true,
            compact_fanin: 8,
            compact_max_rows: 4 << 20,
            check_sealed_duplicates: true,
        }
    }
}

#[derive(Default)]
struct Dict {
    names: Vec<Arc<str>>,
    map: HashMap<Arc<str>, u32>,
}

impl Dict {
    fn get(&self, name: &str) -> Option<u32> {
        self.map.get(name).copied()
    }
    fn intern(&mut self, name: &Arc<str>) -> u32 {
        if let Some(&i) = self.map.get(&**name) {
            return i;
        }
        let i = self.names.len() as u32;
        self.names.push(name.clone());
        self.map.insert(name.clone(), i);
        i
    }
}

#[derive(Clone, Copy)]
struct Sig {
    ts: u64,
    trace: u128,
    score: f64,
}

/// One equality predicate, resolved against the dictionaries.
#[derive(Clone, Copy)]
struct Eq {
    field: u32,
    hash: u64,
    key: u64,
    /// Range of the value encoding in `Scratch::bytes`.
    at: (u32, u32),
}

#[derive(Default)]
struct Scratch {
    acc: Acc,
    bytes: Vec<u8>,
    eq: Vec<Eq>,
    /// (rows carrying the value, value ordinal, index into `eq`) per predicate.
    ords: Vec<(u32, u32, u32)>,
    top: Vec<Reverse<(u64, u128)>>,
    ids: Vec<MsgId>,
    body: Vec<u8>,
}

/// The k largest (start, run id) pairs seen. Candidates are just collected
/// until there are k of them; only then is a heap built, so a query with
/// fewer than k hits never pays for one.
struct TopK {
    k: usize,
    list: Vec<Reverse<(u64, u128)>>,
    heap: BinaryHeap<Reverse<(u64, u128)>>,
    full: bool,
}

impl TopK {
    fn new(k: usize, mut buf: Vec<Reverse<(u64, u128)>>) -> TopK {
        buf.clear();
        TopK { k, list: buf, heap: BinaryHeap::new(), full: false }
    }

    /// Smallest start that can still enter, once k candidates are held.
    #[inline]
    fn floor(&self) -> Option<u64> {
        if self.full {
            self.heap.peek().map(|r| r.0 .0)
        } else {
            None
        }
    }

    #[inline]
    fn offer(&mut self, c: (u64, u128)) {
        if !self.full {
            self.list.push(Reverse(c));
            if self.list.len() == self.k {
                self.heap = BinaryHeap::from(std::mem::take(&mut self.list));
                self.full = true;
            }
        } else if c > self.heap.peek().unwrap().0 {
            *self.heap.peek_mut().unwrap() = Reverse(c);
        }
    }

    /// Results newest first, plus the buffer for reuse.
    fn finish(self) -> (Vec<RunRef>, Vec<Reverse<(u64, u128)>>) {
        let mut buf = if self.full { self.heap.into_vec() } else { self.list };
        let mut out: Vec<RunRef> = buf.iter().map(|&Reverse((start, run_id))| RunRef { start, run_id }).collect();
        // Candidates arrive nearly in order; a run-detecting sort exploits that.
        out.sort_by(|a, b| b.cmp(a));
        buf.clear();
        (out, buf)
    }
}

thread_local! {
    static SCRATCH: RefCell<Scratch> = RefCell::new(Scratch::default());
}

/// A resolved filter. `None` from `resolve` means nothing can match.
struct Plan<'a> {
    p: u32,
    eq: &'a [Eq],
    bytes: &'a [u8],
    status: Option<u8>,
    time: Option<(u64, u64)>,
    ranges: &'a [(NumField, u64, u64)],
}

impl Plan<'_> {
    fn val(&self, e: &Eq) -> &[u8] {
        &self.bytes[e.at.0 as usize..e.at.1 as usize]
    }

    /// Time and numeric-range predicates over one run's current values.
    #[inline]
    fn row_ok(&self, start: u64, end: u64, status: u8, tokens: u32, cost: u64) -> bool {
        if let Some((from, to)) = self.time {
            if start < from || start >= to {
                return false;
            }
        }
        for &(f, min, max) in self.ranges {
            let v = match f {
                NumField::LatencyMicros => {
                    if status == OPEN {
                        return false;
                    }
                    end.saturating_sub(start)
                }
                NumField::Tokens => tokens as u64,
                NumField::CostNanos => cost,
            };
            if v < min || v > max {
                return false;
            }
        }
        true
    }

    fn needs_rows(&self) -> bool {
        self.time.is_some() || !self.ranges.is_empty()
    }
}

/// Everything stored about one run, as handed to [`Lake::scan`] visitors.
pub struct RunDetail<'a> {
    pub row: RunRow,
    pub trace_id: Id,
    pub thread_id: Id,
    /// The run's name, tags and attributes as (key, encoded value); the keys
    /// `name` and `tag` are the built-in fields. Decode with [`Value::decode`].
    pub values: &'a [(&'a str, &'a [u8])],
    /// Message lists; read them with [`Lake::read_messages`].
    pub inputs: ListRef,
    pub outputs: ListRef,
}

/// A sealed segment and the state the lake keeps beside it.
struct SegSlot {
    seg: Arc<Segment>,
    /// Blob name.
    name: String,
    /// Late ends, sorted by row.
    patches: Vec<(u16, Patch)>,
    level: u8,
    /// Input of the compaction in flight.
    busy: bool,
    /// Smallest and largest trace id.
    tid_range: (u128, u128),
}

/// A former open-run table whose sealable traces are being written to
/// segments. It is immutable (a job may be reading it on another thread) and
/// stays queryable until those segments are installed.
struct Frozen {
    id: u64,
    mem: Arc<Mem>,
    /// Rows that were carried into the next open table and no longer live here.
    moved: Vec<u64>,
    /// Ends that arrived after the freeze, by row.
    late: HashMap<u32, Patch>,
    /// Runs frozen while still open: run id -> row.
    open_runs: HashMap<u128, u32>,
    in_flight: bool,
}

/// One open-run table as queries see it: the live one, or a frozen batch
/// with its moved rows hidden and its late ends applied.
struct MemView<'a> {
    m: &'a Mem,
    moved: &'a [u64],
    late: Option<&'a HashMap<u32, Patch>>,
}

impl<'a> MemView<'a> {
    #[inline]
    fn is_moved(&self, row: u32) -> bool {
        !self.moved.is_empty() && (self.moved[(row >> 6) as usize] >> (row & 63)) & 1 == 1
    }

    #[inline]
    fn late(&self, row: u32) -> Option<&'a Patch> {
        match self.late {
            Some(l) if !l.is_empty() => l.get(&row),
            _ => None,
        }
    }
}

/// One shard: a single writer and any number of readers over a set of projects.
pub struct Lake<T: TextStore> {
    cfg: Config,
    store: Arc<dyn BlobStore>,
    projects: Dict,
    fields: Dict,
    texts: Vec<T>,
    mem: Mem,
    /// Batches being sealed, oldest first.
    frozen: Vec<Frozen>,
    next_frozen: u64,
    /// Indexed by segment id; `None` once compacted away.
    segs: Vec<Option<SegSlot>>,
    seg_ids: Arc<AtomicU32>,
    /// Random per instance; part of every blob name this instance writes.
    nonce: u64,
    /// Per project: (max start, segment, that segment's entry for the project),
    /// ascending. Holding the entry here means a segment can be skipped
    /// without touching any of its pages.
    proj_segs: Vec<Vec<(u64, u32, ProjEntry)>>,
    /// Runs sealed while open: run id -> (segment, row, loaded from the
    /// manifest rather than sealed by this instance).
    sealed_open: HashMap<u128, (u32, u16, bool)>,
    /// Sequence number of the newest event ingested.
    last_seq: u64,
    /// `last_seq` as of the last commit: events up to here are reflected in
    /// the committed state wherever their runs were sealed by then.
    committed_seq: u64,
    /// As of the last commit, the oldest event a host must replay after a crash.
    replay_from: u64,
    /// The newest event applied by this instance. After a reopen it trails
    /// `committed_seq` until the host's replay catches up.
    applied_seq: u64,
    /// Per project: the largest trace id in any sealed segment (an upper
    /// bound; never lowered), to rule out sealed duplicates cheaply.
    max_sealed_tid: Vec<u128>,
    /// Per project: feedback key -> signals ascending by (ts, trace).
    signals: Vec<HashMap<Arc<str>, Vec<Sig>>>,
    /// Message-store jobs waiting to be taken. Behind a mutex only so the
    /// lake stays `Sync`; it is touched by the writer alone.
    text_jobs: Mutex<VecDeque<(u32, TextJob)>>,
    /// Inputs of the compaction in flight.
    compacting: Option<Vec<u32>>,
    /// Ends that reached a compaction input after its job was created.
    compact_late: Vec<(u32, u16, Patch)>,
    /// Something changed since compaction was last found to have nothing to do.
    compact_check: bool,
    /// Blobs no longer referenced, to delete after the next commit.
    garbage: Vec<String>,
    /// How many ends landed on a frozen batch / on a compaction input mid-job.
    late_counts: (u64, u64),
    status_hash: [u64; 3],
    now: u64,
    n_events: u64,
    dirty: bool,
    codes: Vec<u32>,
    enc: Vec<u8>,
}

impl<T: TextStore> Lake<T> {
    /// Open the shard stored in `store`, or start an empty one.
    pub fn open(store: Arc<dyn BlobStore>, cfg: Config) -> Result<Lake<T>> {
        if cfg.segment_rows == 0 || cfg.segment_rows > MAX_ROWS {
            return Err(Error::Invalid("segment_rows must be in 1..=65536".into()));
        }
        if cfg.expire_every == 0 || cfg.compact_fanin < 2 {
            return Err(Error::Invalid("expire_every must be at least 1 and compact_fanin at least 2".into()));
        }
        let mut fields = Dict::default();
        for r in RESERVED {
            fields.intern(&Arc::from(r));
        }
        let mut lake = Lake {
            cfg,
            store,
            projects: Dict::default(),
            fields,
            texts: Vec::new(),
            mem: Mem::new(),
            frozen: Vec::new(),
            next_frozen: 0,
            segs: Vec::new(),
            seg_ids: Arc::new(AtomicU32::new(0)),
            nonce: instance_nonce(),
            proj_segs: Vec::new(),
            sealed_open: HashMap::new(),
            last_seq: 0,
            committed_seq: 0,
            replay_from: 1,
            applied_seq: 0,
            max_sealed_tid: Vec::new(),
            signals: Vec::new(),
            text_jobs: Mutex::new(VecDeque::new()),
            compacting: None,
            compact_late: Vec::new(),
            compact_check: false,
            garbage: Vec::new(),
            late_counts: (0, 0),
            status_hash: [hash64(STATUS_BYTES[0]), hash64(STATUS_BYTES[1]), hash64(STATUS_BYTES[2])],
            now: 0,
            n_events: 0,
            dirty: false,
            codes: Vec::new(),
            enc: Vec::new(),
        };
        match lake.store.get(MANIFEST) {
            Ok(blob) => lake.load_manifest(blob.bytes())?,
            Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
        // Segments written by jobs that never reached a commit are not ours.
        {
            let live: HashSet<&str> = lake.segs.iter().flatten().map(|s| s.name.as_str()).collect();
            for name in lake.store.list("seg/")? {
                if !live.contains(name.as_str()) {
                    let _ = lake.store.delete(&name);
                }
            }
        }
        lake.compact_check = true;
        Ok(lake)
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    /// Sealed segments currently live.
    pub fn segment_count(&self) -> usize {
        self.segs.iter().flatten().count()
    }

    /// Runs not yet in a sealed segment (open, or frozen and being sealed).
    pub fn unsealed_rows(&self) -> usize {
        let frozen: usize = self
            .frozen
            .iter()
            .map(|f| f.mem.len() - f.moved.iter().map(|w| w.count_ones() as usize).sum::<usize>())
            .sum();
        self.mem.len() + frozen
    }

    /// Late ends currently held beside the data they amend.
    pub fn patch_count(&self) -> usize {
        self.segs.iter().flatten().map(|s| s.patches.len()).sum::<usize>()
            + self.frozen.iter().map(|f| f.late.len()).sum::<usize>()
    }

    /// Batches frozen and not yet installed as segments.
    pub fn frozen_batches(&self) -> usize {
        self.frozen.len()
    }

    /// (level, segments, rows) for each compaction level in use, lowest first.
    pub fn levels(&self) -> Vec<(u8, usize, usize)> {
        let mut out: Vec<(u8, usize, usize)> = Vec::new();
        for s in self.segs.iter().flatten() {
            match out.iter_mut().find(|l| l.0 == s.level) {
                Some(l) => {
                    l.1 += 1;
                    l.2 += s.seg.n;
                }
                None => out.push((s.level, 1, s.seg.n)),
            }
        }
        out.sort_unstable();
        out
    }

    /// For tests: ends that arrived for a run in a frozen batch, and for a
    /// run in a segment that was being compacted.
    #[doc(hidden)]
    pub fn late_counts(&self) -> (u64, u64) {
        self.late_counts
    }

    #[inline]
    fn slot(&self, id: u32) -> &SegSlot {
        self.segs[id as usize].as_ref().expect("segment is live")
    }

    /// The open table, then frozen batches newest first.
    fn views(&self) -> impl Iterator<Item = MemView<'_>> {
        std::iter::once(MemView { m: &self.mem, moved: &[], late: None }).chain(
            self.frozen.iter().rev().map(|f| MemView { m: &*f.mem, moved: &f.moved, late: Some(&f.late) }),
        )
    }

    fn ctx(&self) -> Ctx {
        Ctx {
            store: self.store.clone(),
            ids: self.seg_ids.clone(),
            nonce: self.nonce,
            bloom_bits: self.cfg.bloom_bits_per_key,
            status_field: F_STATUS,
            status_vals: [
                (self.status_hash[0], STATUS_BYTES[0]),
                (self.status_hash[1], STATUS_BYTES[1]),
                (self.status_hash[2], STATUS_BYTES[2]),
            ],
        }
    }

    // ------------------------------------------------------------ ingest

    fn project_id(&mut self, name: &Arc<str>) -> Result<u32> {
        if let Some(p) = self.projects.get(name) {
            return Ok(p);
        }
        let p = self.projects.names.len() as u32;
        self.texts.push(T::open(self.store.clone(), &format!("text/p{p:06}/"))?);
        self.signals.push(HashMap::new());
        self.proj_segs.push(Vec::new());
        self.max_sealed_tid.push(0);
        self.dirty = true;
        Ok(self.projects.intern(name))
    }

    fn code(&mut self, project: u32, field: u32, v: &Value) {
        self.enc.clear();
        v.encode(&mut self.enc);
        let c = self.mem.intern(project, field, hash64(&self.enc), &self.enc);
        self.codes.push(c);
    }

    fn code_str(&mut self, project: u32, field: u32, s: &str) {
        self.enc.clear();
        self.enc.push(b's');
        self.enc.extend_from_slice(s.as_bytes());
        let c = self.mem.intern(project, field, hash64(&self.enc), &self.enc);
        self.codes.push(c);
    }

    fn start(&mut self, seq: u64, ev: &RunStart, replay: bool) -> Result<()> {
        if self.mem.runs.contains_key(&ev.run_id) || self.frozen.iter().any(|f| f.mem.runs.contains_key(&ev.run_id)) {
            return Ok(());
        }
        if (replay || self.cfg.check_sealed_duplicates) && self.sealed_has_run(&ev.project, ev.trace_id, ev.run_id) {
            return Ok(()); // already sealed: a re-delivery, or a replay of a committed run
        }
        let p = self.project_id(&ev.project)?;
        self.codes.clear();
        self.code_str(p, F_KIND, ev.kind.as_str());
        self.code_str(p, F_NAME, &ev.name);
        for t in &ev.tags {
            self.code_str(p, F_TAG, t);
        }
        for (k, v) in &ev.attrs {
            // A reserved key always means the built-in field, so an attribute
            // of the same name is not filterable.
            if RESERVED.contains(&&**k) {
                continue;
            }
            let f = match self.fields.get(k) {
                Some(f) => f,
                None => {
                    self.dirty = true;
                    self.fields.intern(k)
                }
            };
            self.code(p, f, v);
        }
        let in_list = self.put_list(p, &ev.inputs, ev.thread_id);
        let codes = std::mem::take(&mut self.codes);
        self.mem.push(
            NewRow {
                seq,
                run_id: ev.run_id,
                parent: ev.parent_id,
                trace_id: ev.trace_id,
                thread: ev.thread_id,
                project: p,
                start: ev.ts,
                end: 0,
                cost: 0,
                tokens: 0,
                status: OPEN,
                kind: ev.kind as u8,
                in_list,
                out_list: ListRef::EMPTY,
                last_ts: ev.ts,
            },
            &codes,
        );
        self.codes = codes;
        Ok(())
    }

    /// Store a message list, and queue any background work that made ready.
    fn put_list(&mut self, p: u32, msgs: &[Arc<str>], thread: Id) -> ListRef {
        let text = &mut self.texts[p as usize];
        let list = text.put_list(msgs, thread);
        // Take a job only if the host is collecting them: each one pins the
        // data it will build from, and a store whose jobs are not taken
        // does the work itself.
        let queue = self.text_jobs.get_mut().unwrap_or_else(|e| e.into_inner());
        if queue.len() < MAX_PARKED_TEXT_JOBS {
            if let Some(job) = text.take_job() {
                queue.push_back((p, job));
            }
        }
        list
    }

    /// Is this run in a sealed segment?
    fn sealed_has_run(&self, project: &str, trace_id: u128, run_id: u128) -> bool {
        let Some(p) = self.projects.get(project) else { return false };
        if trace_id > self.max_sealed_tid[p as usize] {
            return false; // newer than anything sealed (the usual case with time-ordered ids)
        }
        let mut found = false;
        self.locate(p, trace_id, |ord, row, n| {
            found |= self.slot(ord).seg.run_id()[row..row + n].contains(&run_id);
        });
        found
    }

    fn end(&mut self, ev: &RunEnd, replay: bool) -> Result<()> {
        if ev.status == Status::Open {
            return Ok(());
        }
        let patch = |out_list| Patch {
            end: ev.ts,
            cost: ev.cost_nanos,
            tokens: ev.tokens,
            status: ev.status as u8,
            out_list,
        };
        if let Some(&row) = self.mem.runs.get(&ev.run_id) {
            if self.mem.status[row as usize] != OPEN {
                return Ok(());
            }
            let (p, thread) = (self.mem.project[row as usize], self.mem.thread[row as usize]);
            let out = self.put_list(p, &ev.outputs, thread);
            let outcome = self.mem.end(ev.run_id, ev.ts, ev.status as u8, ev.tokens, ev.cost_nanos, out);
            debug_assert!(matches!(outcome, EndOutcome::Applied));
        } else if let Some(fi) = self.frozen.iter().rposition(|f| f.open_runs.contains_key(&ev.run_id)) {
            // The run is in a batch being sealed. The batch is immutable, so
            // the end waits beside it and becomes a patch when it is installed.
            let row = self.frozen[fi].open_runs[&ev.run_id];
            if self.frozen[fi].late.contains_key(&row) {
                return Ok(());
            }
            let m = &self.frozen[fi].mem;
            let (p, thread) = (m.project[row as usize], m.thread[row as usize]);
            let out = self.put_list(p, &ev.outputs, thread);
            self.frozen[fi].late.insert(row, patch(out));
            self.late_counts.0 += 1;
        } else if let Some(&(seg, row, old)) = self.sealed_open.get(&ev.run_id) {
            if replay && old {
                // This end was already seen before the crash, when it found no
                // open run to close (it arrived before its start); a run still
                // listed as sealed open by the manifest was never ended by it.
                return Ok(());
            }
            self.sealed_open.remove(&ev.run_id);
            // The run was sealed open (timeout). Keep its end as a patch.
            let s = &self.slot(seg).seg;
            let thread = s.thread()[row as usize];
            let p = s.projects().iter().find(|e| (e.a..e.b).contains(&(row as u32))).map(|e| e.project);
            let Some(p) = p else { return Ok(()) };
            let out = self.put_list(p, &ev.outputs, thread);
            let pt = patch(out);
            let slot = self.segs[seg as usize].as_mut().expect("segment is live");
            let at = slot.patches.partition_point(|&(r, _)| r < row);
            slot.patches.insert(at, (row, pt));
            if slot.busy {
                // The compaction reading this segment has not seen this end.
                self.compact_late.push((seg, row, pt));
                self.late_counts.1 += 1;
            }
            self.dirty = true;
        }
        Ok(())
    }

    /// Set the sealable traces aside as a frozen batch, which stays queryable,
    /// and carry everything else into a fresh open table. The cost is in
    /// proportion to what is carried over, not to what is frozen.
    fn freeze(&mut self) {
        if self.mem.sealable_rows == 0 {
            return;
        }
        let (rest, moved) = self.mem.split();
        let old = std::mem::replace(&mut self.mem, rest);
        let mut open_runs = HashMap::new();
        for t in old.traces.values().filter(|t| t.forced) {
            for &r in &t.rows {
                if old.status[r as usize] == OPEN {
                    open_runs.insert(old.run_id[r as usize], r);
                }
            }
        }
        let id = self.next_frozen;
        self.next_frozen += 1;
        self.frozen.push(Frozen { id, mem: Arc::new(old), moved, late: HashMap::new(), open_runs, in_flight: false });
    }

    /// Take one piece of background work, if any is ready: a message-store
    /// job, a frozen batch to seal, or a compaction. Run it on any thread and
    /// pass the result to [`Lake::finish_job`]. Constant time when idle.
    pub fn take_job(&mut self) -> Option<Job> {
        self.take_job_of(true)
    }

    fn take_job_of(&mut self, compaction: bool) -> Option<Job> {
        if let Some((project, job)) = self.text_jobs.get_mut().unwrap_or_else(|e| e.into_inner()).pop_front() {
            return Some(Job { kind: JobKind::Text { project, job }, lake: self.nonce });
        }
        if let Some(i) = self.frozen.iter().position(|f| !f.in_flight) {
            let (ctx, lake) = (self.ctx(), self.nonce);
            let f = &mut self.frozen[i];
            f.in_flight = true;
            return Some(Job { kind: JobKind::Seal { ctx, frozen: f.id, mem: f.mem.clone() }, lake });
        }
        if compaction && self.compact_check && self.cfg.compaction && self.compacting.is_none() {
            if let Some(job) = self.plan_compaction(false) {
                return Some(job);
            }
            self.compact_check = false;
        }
        None
    }

    /// Install the result of a job. On failure the work is made available
    /// again and the error returned; nothing is lost and queries are unaffected.
    pub fn finish_job(&mut self, done: Done) -> Result<()> {
        if done.lake != self.nonce {
            // Batch and segment ids mean nothing outside the lake that issued them.
            return Err(Error::Invalid("job result belongs to a different lake".into()));
        }
        match done.kind {
            DoneKind::Text { project, done } => match self.texts.get_mut(project as usize) {
                Some(t) => t.finish_job(done),
                None => Ok(()),
            },
            DoneKind::Seal { frozen, result } => match result {
                Ok(built) => {
                    self.install_seal(frozen, built);
                    Ok(())
                }
                Err(e) => {
                    if let Some(f) = self.frozen.iter_mut().find(|f| f.id == frozen) {
                        f.in_flight = false;
                    }
                    Err(e)
                }
            },
            DoneKind::Compact { inputs, level, result } => {
                if self.compacting.as_deref() != Some(&inputs[..]) {
                    // Not the compaction in flight: discard whatever it wrote.
                    if let Ok(built) = result {
                        self.garbage.extend(built.into_iter().map(|b| b.name));
                    }
                    return Ok(());
                }
                match result {
                    Ok(built) => {
                        self.install_compact(&inputs, level, built);
                        Ok(())
                    }
                    Err(e) => {
                        for &id in &inputs {
                            if let Some(s) = self.segs[id as usize].as_mut() {
                                s.busy = false;
                            }
                        }
                        // Late ends are already on the inputs' own patch lists.
                        self.compact_late.clear();
                        self.compacting = None;
                        self.compact_check = true;
                        Err(e)
                    }
                }
            }
        }
    }

    /// Run every job that is ready, on this thread. Returns how many ran.
    pub fn run_jobs(&mut self) -> Result<usize> {
        let mut n = 0;
        while let Some(job) = self.take_job() {
            let done = job.run();
            self.finish_job(done)?;
            n += 1;
        }
        Ok(n)
    }

    fn install_seal(&mut self, frozen: u64, built: Vec<Built>) {
        let Some(i) = self.frozen.iter().position(|f| f.id == frozen) else {
            self.garbage.extend(built.into_iter().map(|b| b.name));
            return;
        };
        let fz = self.frozen.remove(i);
        for b in built {
            let mut patches = Vec::new();
            for &(run, row) in &b.open_rows {
                match fz.open_runs.get(&run).and_then(|r| fz.late.get(r)) {
                    Some(&p) => patches.push((row, p)), // ended while being sealed
                    None => {
                        self.sealed_open.insert(run, (b.id, row, false));
                    }
                }
            }
            patches.sort_unstable_by_key(|x| x.0);
            self.register(b.id, b.name, b.seg, 0, patches);
        }
        self.dirty = true;
        self.compact_check = true;
    }

    /// Choose segments to merge. Level 0 is merged once it holds `fanin`
    /// segments (or that many full segments' worth of rows); each higher
    /// level once it holds `fanin` batches of the level below.
    fn plan_compaction(&mut self, everything: bool) -> Option<Job> {
        let fanin = self.cfg.compact_fanin.max(2);
        let mut levels: Vec<(usize, Vec<u32>)> = Vec::new(); // (rows, ids) per level
        let mut top = 0u8;
        for (id, s) in self.segs.iter().enumerate() {
            let Some(s) = s else { continue };
            if s.busy {
                continue;
            }
            top = top.max(s.level);
            let l = if everything { 0 } else { s.level as usize };
            if levels.len() <= l {
                levels.resize_with(l + 1, Default::default);
            }
            levels[l].0 += s.seg.n;
            levels[l].1.push(id as u32);
        }
        let mut pick: Option<(u8, Vec<u32>)> = None;
        if everything {
            if let Some((_, ids)) = levels.first().filter(|l| !l.1.is_empty()) {
                pick = Some((top.saturating_add(1), ids.clone()));
            }
        } else {
            for (l, (rows, ids)) in levels.iter().enumerate() {
                let target = self.cfg.segment_rows.saturating_mul(fanin.saturating_pow(l as u32 + 1));
                let due = if l == 0 { ids.len() >= fanin || *rows >= target } else { *rows >= target };
                if !due || ids.len() < 2 || (l > 0 && target > self.cfg.compact_max_rows) {
                    continue;
                }
                // Oldest first, within the row budget.
                let (mut take, mut sum) = (Vec::new(), 0usize);
                for &id in ids {
                    let n = self.slot(id).seg.n;
                    if take.len() >= 2 && sum + n > self.cfg.compact_max_rows {
                        break;
                    }
                    sum += n;
                    take.push(id);
                }
                pick = Some(((l + 1).min(255) as u8, take));
                break;
            }
        }
        let (level, ids) = pick?;
        let ctx = self.ctx();
        let inputs = ids
            .iter()
            .map(|&id| {
                let s = self.segs[id as usize].as_mut().expect("segment is live");
                s.busy = true;
                CompactInput { id, seg: s.seg.clone(), patches: s.patches.clone() }
            })
            .collect();
        self.compact_late.clear();
        self.compacting = Some(ids);
        Some(Job { kind: JobKind::Compact { ctx, inputs, level }, lake: self.nonce })
    }

    fn install_compact(&mut self, inputs: &[u32], level: u8, built: Vec<Built>) {
        // Ends that reached an input while the job ran follow the run to its new place.
        let mut late: HashMap<u128, Patch> = HashMap::new();
        for (seg, row, p) in std::mem::take(&mut self.compact_late) {
            late.insert(self.slot(seg).seg.run_id()[row as usize], p);
        }
        for &id in inputs {
            // Deleted only after a manifest that no longer names it is written.
            if let Some(s) = self.segs[id as usize].take() {
                self.garbage.push(s.name);
            }
        }
        for list in &mut self.proj_segs {
            list.retain(|e| !inputs.contains(&e.1));
        }
        for b in built {
            let mut patches = Vec::new();
            for &(run, row) in &b.open_rows {
                match late.get(&run) {
                    Some(&p) => patches.push((row, p)),
                    None => {
                        // The run keeps its history: sealed before or after this instance opened.
                        let old = self.sealed_open.get(&run).is_some_and(|e| e.2);
                        self.sealed_open.insert(run, (b.id, row, old));
                    }
                }
            }
            patches.sort_unstable_by_key(|x| x.0);
            self.register(b.id, b.name, b.seg, level, patches);
        }
        self.compacting = None;
        self.dirty = true;
        self.compact_check = true;
    }

    fn register(&mut self, id: u32, name: String, seg: Arc<Segment>, level: u8, patches: Vec<(u16, Patch)>) {
        let hi = seg.tid_range().1;
        for pe in seg.projects() {
            let list = &mut self.proj_segs[pe.project as usize];
            let at = list.partition_point(|e| (e.0, e.1) < (pe.max_start, id));
            list.insert(at, (pe.max_start, id, *pe));
            let m = &mut self.max_sealed_tid[pe.project as usize];
            *m = (*m).max(hi);
        }
        if self.segs.len() <= id as usize {
            self.segs.resize_with(id as usize + 1, || None);
        }
        let tid_range = seg.tid_range();
        self.segs[id as usize] = Some(SegSlot { seg, name, patches, level, busy: false, tid_range });
    }

    /// Commit: make every installed segment durable. Flushes the message
    /// stores first (segments refer to their lists), then writes the
    /// manifest, then deletes blobs nothing refers to any more. Frozen
    /// batches and open runs are not part of a commit.
    pub fn checkpoint(&mut self) -> Result<()> {
        for t in &mut self.texts {
            t.flush()?;
        }
        if self.dirty || self.last_seq != self.committed_seq {
            // Every run not in an installed segment is lost by a crash, so a
            // host must replay from the oldest such run's start.
            let unsealed = self.frozen.iter().map(|f| &*f.mem).chain([&self.mem]).flat_map(|m| m.seq.iter().copied());
            let mut replay_from = unsealed.min().unwrap_or(self.last_seq + 1);
            if self.applied_seq < self.committed_seq {
                // Still replaying after a reopen: events past `applied_seq`
                // have not been seen by this instance, so they are still owed.
                replay_from = replay_from.min(self.applied_seq + 1);
            }
            self.write_manifest(self.last_seq, replay_from)?;
            (self.committed_seq, self.replay_from) = (self.last_seq, replay_from);
        }
        let store = &self.store;
        self.garbage.retain(|name| store.delete(name).is_err());
        Ok(())
    }

    /// Seal everything, including traces still open, and commit. After this
    /// the whole state is in the blob store; use it for a clean shutdown.
    /// Jobs taken but not yet finished are not covered: finish them first.
    pub fn seal_all(&mut self) -> Result<()> {
        self.mem.force_all();
        self.flush()
    }

    /// Merge every segment into one sorted run, on this thread.
    pub fn compact_all(&mut self) -> Result<()> {
        if self.compacting.is_some() {
            return Err(Error::Invalid("a compaction is already in flight".into()));
        }
        if let Some(job) = self.plan_compaction(true) {
            let done = job.run();
            self.finish_job(done)?;
        }
        Ok(())
    }

    // ---------------------------------------------------------- manifest

    fn write_manifest(&mut self, committed_seq: u64, replay_from: u64) -> Result<()> {
        let mut w = Vec::new();
        let put_str = |w: &mut Vec<u8>, s: &str| {
            w.extend_from_slice(&(s.len() as u32).to_le_bytes());
            w.extend_from_slice(s.as_bytes());
        };
        w.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        w.extend_from_slice(&self.now.to_le_bytes());
        w.extend_from_slice(&committed_seq.to_le_bytes());
        w.extend_from_slice(&replay_from.to_le_bytes());
        w.extend_from_slice(&self.seg_ids.load(Ordering::Relaxed).to_le_bytes());
        for d in [&self.projects, &self.fields] {
            w.extend_from_slice(&(d.names.len() as u32).to_le_bytes());
            for n in &d.names {
                put_str(&mut w, n);
            }
        }
        w.extend_from_slice(&(self.segment_count() as u32).to_le_bytes());
        for (id, s) in self.segs.iter().enumerate() {
            let Some(s) = s else { continue };
            w.extend_from_slice(&(id as u32).to_le_bytes());
            put_str(&mut w, &s.name);
            w.push(s.level);
            w.extend_from_slice(&(s.patches.len() as u32).to_le_bytes());
            for &(row, p) in &s.patches {
                w.extend_from_slice(&row.to_le_bytes());
                w.push(p.status);
                w.extend_from_slice(&p.tokens.to_le_bytes());
                w.extend_from_slice(&p.end.to_le_bytes());
                w.extend_from_slice(&p.cost.to_le_bytes());
                w.extend_from_slice(&p.out_list.node.to_le_bytes());
                w.extend_from_slice(&p.out_list.len.to_le_bytes());
            }
        }
        w.extend_from_slice(&(self.sealed_open.len() as u32).to_le_bytes());
        for (&run, &(seg, row, _)) in &self.sealed_open {
            w.extend_from_slice(&run.to_le_bytes());
            w.extend_from_slice(&seg.to_le_bytes());
            w.extend_from_slice(&row.to_le_bytes());
        }
        for keys in &self.signals {
            w.extend_from_slice(&(keys.len() as u32).to_le_bytes());
            for (key, sigs) in keys {
                put_str(&mut w, key);
                w.extend_from_slice(&(sigs.len() as u32).to_le_bytes());
                for s in sigs {
                    w.extend_from_slice(&s.ts.to_le_bytes());
                    w.extend_from_slice(&s.trace.to_le_bytes());
                    w.extend_from_slice(&s.score.to_bits().to_le_bytes());
                }
            }
        }
        self.store.put(MANIFEST, &w)?;
        self.dirty = false;
        Ok(())
    }

    fn load_manifest(&mut self, b: &[u8]) -> Result<()> {
        let bad = |what: &str| Error::Corrupt(format!("manifest: {what}"));
        let mut r = Reader { b, at: 0 };
        if r.u64()? != MANIFEST_MAGIC {
            return Err(bad("magic"));
        }
        self.now = r.u64()?;
        self.committed_seq = r.u64()?;
        self.replay_from = r.u64()?;
        self.last_seq = self.committed_seq;
        if self.replay_from > self.committed_seq + 1 || self.replay_from == 0 {
            return Err(bad("replay watermark"));
        }
        self.applied_seq = self.replay_from - 1;
        let next_id = r.u32()?;
        self.seg_ids.store(next_id, Ordering::Relaxed);
        for _ in 0..r.u32()? {
            let name: Arc<str> = Arc::from(r.str()?);
            self.project_id(&name)?;
        }
        let n_fields = r.u32()?;
        for i in 0..n_fields {
            let name: Arc<str> = Arc::from(r.str()?);
            if self.fields.intern(&name) != i {
                return Err(bad("field order"));
            }
        }
        for _ in 0..r.u32()? {
            let id = r.u32()?;
            let name = r.str()?.to_string();
            let level = r.u8()?;
            if id >= next_id || self.segs.get(id as usize).is_some_and(|s| s.is_some()) || !name.starts_with("seg/") {
                return Err(bad("segment id"));
            }
            let segment = Segment::open(self.store.get(&name)?)?;
            if segment.projects().iter().any(|p| p.project as usize >= self.proj_segs.len()) {
                return Err(bad("segment names an unknown project"));
            }
            if segment.max_field() as usize >= self.fields.names.len() {
                return Err(bad("segment names an unknown field"));
            }
            let mut patches = Vec::new();
            for _ in 0..r.u32()? {
                let row = r.u16()?;
                let status = r.u8()?;
                let tokens = r.u32()?;
                let (end, cost) = (r.u64()?, r.u64()?);
                let out_list = ListRef { node: r.u32()?, len: r.u32()? };
                let sorted = patches.last().is_none_or(|&(last, _)| last < row);
                if row as usize >= segment.n || !(1..=2).contains(&status) || !sorted {
                    return Err(bad("patch"));
                }
                patches.push((row, Patch { end, cost, tokens, status, out_list }));
            }
            self.register(id, name, Arc::new(segment), level, patches);
        }
        for _ in 0..r.u32()? {
            let run = r.u128()?;
            let (seg, row) = (r.u32()?, r.u16()?);
            match self.segs.get(seg as usize) {
                Some(Some(s)) if (row as usize) < s.seg.n => {}
                _ => return Err(bad("sealed-open entry")),
            }
            self.sealed_open.insert(run, (seg, row, true));
        }
        for p in 0..self.signals.len() {
            for _ in 0..r.u32()? {
                let key: Arc<str> = Arc::from(r.str()?);
                let n = r.u32()?;
                let mut sigs = Vec::with_capacity((n as usize).min(1 << 20));
                for _ in 0..n {
                    sigs.push(Sig { ts: r.u64()?, trace: r.u128()?, score: f64::from_bits(r.u64()?) });
                }
                self.signals[p].insert(key, sigs);
            }
        }
        self.dirty = false;
        Ok(())
    }

    // ------------------------------------------------------------- query

    /// Resolve a filter into `s.eq` / `s.bytes`. Returns (project, status), or
    /// `None` when no run can match.
    fn resolve(&self, f: &Filter, s: &mut Scratch) -> Option<(u32, Option<u8>)> {
        let p = self.projects.get(&f.project)?;
        s.eq.clear();
        s.bytes.clear();
        let mut status = None;
        for (k, v) in &f.eq {
            let field = match &**k {
                "status" => {
                    let Value::Str(name) = v else { return None };
                    let st = Status::parse(name)? as u8;
                    if status.is_some_and(|x| x != st) {
                        return None;
                    }
                    if status.is_some() {
                        continue;
                    }
                    status = Some(st);
                    F_STATUS
                }
                "kind" => F_KIND,
                "name" => F_NAME,
                "tag" => F_TAG,
                other => self.fields.get(other)?,
            };
            let a = s.bytes.len();
            v.encode(&mut s.bytes);
            let hash = hash64(&s.bytes[a..]);
            s.eq.push(Eq { field, hash, key: value_key(p, field, hash), at: (a as u32, s.bytes.len() as u32) });
        }
        Some((p, status))
    }

    /// Time and range predicates for one sealed row, using its patch if any.
    #[inline]
    fn seg_row_ok(&self, plan: &Plan<'_>, seg: &Segment, ord: u32, r: usize) -> bool {
        if !plan.needs_rows() {
            return true;
        }
        match self.patch(ord, r as u16) {
            Some(p) => plan.row_ok(seg.start()[r], p.end, p.status, p.tokens, p.cost),
            None => plan.row_ok(seg.start()[r], seg.end()[r], seg.status()[r], seg.tokens()[r], seg.cost()[r]),
        }
    }

    /// Leave in `acc` the rows of one segment that satisfy the plan's equality
    /// predicates (with patched statuses applied). Time and range predicates
    /// are only used to narrow the row range; callers finish with `seg_row_ok`.
    /// Returns false if no row can match.
    fn seg_select(
        &self,
        ord: u32,
        pe: &ProjEntry,
        plan: &Plan<'_>,
        acc: &mut Acc,
        ords: &mut Vec<(u32, u32, u32)>,
        st: &mut Stats,
    ) -> bool {
        let slot = self.slot(ord);
        let (seg, patches) = (&*slot.seg, &slot.patches);
        // A patch can give a row a status the segment's own index has never seen.
        let lenient = |e: &Eq| e.field == F_STATUS && !patches.is_empty();
        for e in plan.eq {
            if !lenient(e) && !seg.bloom_has(e.key) {
                return false;
            }
        }
        ords.clear();
        let mut none = false;
        for (i, e) in plan.eq.iter().enumerate() {
            match seg.lookup(e.key, plan.val(e)) {
                Some(o) => ords.push((seg.val_count()[o as usize], o, i as u32)),
                None if lenient(e) => none = true,
                None => return false,
            }
        }
        // Rows before `a` all start before the window; rows from `b` on all start after it.
        let (mut a, mut b) = (pe.a as usize, pe.b as usize);
        if let Some((from, to)) = plan.time {
            let lo = seg.pmax()[a..b].partition_point(|&x| x < from);
            let hi = seg.smin()[a..b].partition_point(|&x| x < to);
            (a, b) = (a + lo, a + hi);
            if a >= b {
                return false;
            }
        }
        st.segs += 1;
        ords.sort_unstable();
        acc.reset(a, b);
        if none {
            acc.reset(0, 0);
        }
        // Smallest first; then bitsets (one probe per surviving row) before
        // the remaining arrays (a merge).
        for pass in 0..3 {
            for (i, &(count, o, _)) in ords.iter().enumerate() {
                let c = seg.container(o);
                let turn = match (i, c) {
                    (0, _) => 0,
                    (_, Container::Bits(_)) => 1,
                    (_, Container::Array(_)) => 2,
                };
                if turn == pass {
                    st.postings += count as u64;
                    st.bytes += 8 + 2 * count.min(4096) as u64;
                    acc.and(c);
                }
            }
        }
        if let (false, Some(want)) = (patches.is_empty(), plan.status) {
            // The index still lists a patched row as open: re-decide it from its real status.
            for &(row, p) in patches {
                if !(a..b).contains(&(row as usize)) {
                    continue;
                }
                let vals = seg.row_vals(row as usize);
                let ok = want == p.status
                    && plan.eq.iter().enumerate().all(|(i, e)| {
                        e.field == F_STATUS
                            || ords.iter().any(|&(_, o, j)| j as usize == i && vals.binary_search(&o).is_ok())
                    });
                if ok {
                    acc.insert(row);
                } else {
                    acc.remove(row);
                }
            }
        }
        !acc.is_empty()
    }

    #[inline]
    fn patch(&self, ord: u32, row: u16) -> Option<&Patch> {
        let list = &self.slot(ord).patches;
        if list.is_empty() {
            return None;
        }
        list.binary_search_by_key(&row, |&(r, _)| r).ok().map(|i| &list[i].1)
    }

    fn top_runs_impl(&self, f: &Filter, k: usize, st: &mut Stats, s: &mut Scratch) -> Vec<RunRef> {
        if k == 0 {
            return Vec::new();
        }
        let Some((p, status)) = self.resolve(f, s) else { return Vec::new() };
        let Scratch { acc, bytes, eq, ords, top: buf, .. } = s;
        let plan = Plan { p, eq: &eq[..], bytes: &bytes[..], status, time: f.time, ranges: &f.ranges };
        let mut top = TopK::new(k, std::mem::take(buf));

        for v in self.views() {
            let m = v.m;
            scan_mem(&v, &plan, |row, ordered, _| {
                let i = row as usize;
                st.rows += 1;
                if ordered && m.monotone && top.floor().is_some_and(|floor| m.start[i] < floor) {
                    return false; // every older row starts no later than this one
                }
                top.offer((m.start[i], m.run_id[i]));
                true
            });
        }

        for &(max_start, ord, ref pe) in self.proj_segs[p as usize].iter().rev() {
            if top.floor().is_some_and(|floor| max_start < floor) {
                break; // segments are visited in descending max start
            }
            let seg = &*self.slot(ord).seg;
            if let Some((from, to)) = plan.time {
                if pe.max_start < from || pe.min_start >= to {
                    continue;
                }
            }
            if !self.seg_select(ord, pe, &plan, acc, ords, st) {
                continue;
            }
            let (start, pmax, run_id) = (seg.start(), seg.pmax(), seg.run_id());
            acc.for_each_desc(|r| {
                let r = r as usize;
                st.rows += 1;
                if let Some(floor) = top.floor() {
                    if pmax[r] < floor {
                        return false; // no earlier row of this project can qualify
                    }
                    if start[r] < floor {
                        return true;
                    }
                }
                if self.seg_row_ok(&plan, seg, ord, r) {
                    top.offer((start[r], run_id[r]));
                }
                true
            });
        }
        st.bytes += st.rows * 24;
        let (out, spare) = top.finish();
        *buf = spare;
        out
    }

    fn aggregate_impl(&self, f: &Filter, st: &mut Stats, s: &mut Scratch) -> Agg {
        let mut agg = Agg::default();
        let Some((p, status)) = self.resolve(f, s) else { return agg };
        let Scratch { acc, bytes, eq, ords, .. } = s;
        let plan = Plan { p, eq: &eq[..], bytes: &bytes[..], status, time: f.time, ranges: &f.ranges };
        for v in self.views() {
            let m = v.m;
            scan_mem(&v, &plan, |row, _, late| {
                agg.count += 1;
                agg.tokens += late.map_or(m.tokens[row as usize], |p| p.tokens) as u64;
                agg.cost_nanos += late.map_or(m.cost[row as usize], |p| p.cost);
                st.rows += 1;
                true
            });
        }

        let rollup = !plan.needs_rows() && plan.eq.len() <= 1;
        for &(_, ord, ref pe) in &self.proj_segs[p as usize] {
            let slot = self.slot(ord);
            let (seg, patches) = (&*slot.seg, &slot.patches);
            if rollup {
                // Stored totals: no row is touched unless the segment has patches.
                let in_project = |row: u16| (pe.a..pe.b).contains(&(row as u32));
                match plan.eq.first() {
                    None => {
                        st.segs += 1;
                        agg.count += (pe.b - pe.a) as u64;
                        agg.tokens += pe.tokens;
                        agg.cost_nanos += pe.cost;
                        for &(row, pt) in patches.iter().filter(|x| in_project(x.0)) {
                            // The sealed row was open, so it contributed nothing.
                            let _ = row;
                            agg.tokens += pt.tokens as u64;
                            agg.cost_nanos += pt.cost;
                        }
                    }
                    Some(e) => {
                        let is_status = e.field == F_STATUS;
                        let found = if !seg.bloom_has(e.key) && !(is_status && !patches.is_empty()) {
                            None
                        } else {
                            seg.lookup(e.key, plan.val(e))
                        };
                        if let Some(o) = found {
                            st.segs += 1;
                            agg.count += seg.val_count()[o as usize] as u64;
                            agg.tokens += seg.val_tokens()[o as usize];
                            agg.cost_nanos += seg.val_cost()[o as usize];
                        }
                        for &(row, pt) in patches.iter().filter(|x| in_project(x.0)) {
                            if is_status {
                                // The row is indexed as open; its real status is the patch's.
                                if status == Some(OPEN) {
                                    agg.count -= 1;
                                }
                                if status == Some(pt.status) {
                                    agg.count += 1;
                                    agg.tokens += pt.tokens as u64;
                                    agg.cost_nanos += pt.cost;
                                }
                            } else if found.is_some_and(|o| seg.row_vals(row as usize).binary_search(&o).is_ok()) {
                                agg.tokens += pt.tokens as u64;
                                agg.cost_nanos += pt.cost;
                            }
                        }
                    }
                }
                continue;
            }
            if let Some((from, to)) = plan.time {
                if pe.max_start < from || pe.min_start >= to {
                    continue;
                }
            }
            if !self.seg_select(ord, pe, &plan, acc, ords, st) {
                continue;
            }
            let (tokens, cost) = (seg.tokens(), seg.cost());
            if patches.is_empty() && !plan.needs_rows() {
                // Nothing to check per row: count the set and sum two columns.
                agg.count += acc.len() as u64;
                st.rows += acc.len() as u64;
                let (mut t, mut c) = (0u64, 0u64);
                acc.for_each(|r| {
                    t += tokens[r as usize] as u64;
                    c += cost[r as usize];
                });
                agg.tokens += t;
                agg.cost_nanos += c;
                continue;
            }
            acc.for_each(|r| {
                st.rows += 1;
                if !self.seg_row_ok(&plan, seg, ord, r as usize) {
                    return;
                }
                agg.count += 1;
                match self.patch(ord, r) {
                    Some(pt) => {
                        agg.tokens += pt.tokens as u64;
                        agg.cost_nanos += pt.cost;
                    }
                    None => {
                        agg.tokens += tokens[r as usize] as u64;
                        agg.cost_nanos += cost[r as usize];
                    }
                }
            });
        }
        st.bytes += st.rows * 12;
        agg
    }

    /// Call `f(segment ordinal, first row, row count)` for each run of rows of
    /// the trace within the project, across segments.
    fn locate(&self, p: u32, trace_id: u128, mut f: impl FnMut(u32, usize, usize)) {
        let key = trace_key(trace_id);
        for &(_, ord, ref pe) in &self.proj_segs[p as usize] {
            let slot = self.slot(ord);
            let seg = &*slot.seg;
            let (lo, hi) = slot.tid_range;
            if trace_id < lo || trace_id > hi || !seg.bloom_has(key) {
                continue;
            }
            if let Some((row, n)) = seg.find_trace_in(trace_id, pe.a as usize, pe.b as usize) {
                f(ord, row, n);
            }
        }
    }

    fn trace_impl(&self, project: &str, trace_id: Id, payload: bool, st: &mut Stats, s: &mut Scratch) -> TraceView {
        let mut view = TraceView::default();
        let Some(p) = self.projects.get(project) else { return view };
        let text = &self.texts[p as usize];
        let Scratch { ids, body, .. } = s;
        ids.clear();
        for v in self.views() {
            let m = v.m;
            let Some(t) = m.traces.get(&trace_id) else { continue };
            for &r in &t.rows {
                let i = r as usize;
                if m.project[i] != p || v.is_moved(r) {
                    continue;
                }
                let late = v.late(r);
                view.runs.push(mem_row(m, i, late));
                if payload {
                    text.read_list(m.in_list[i], ids);
                    text.read_list(late.map_or(m.out_list[i], |x| x.out_list), ids);
                }
            }
        }
        self.locate(p, trace_id, |ord, row, n| {
            let seg = &*self.slot(ord).seg;
            st.segs += 1;
            st.rows += n as u64;
            st.bytes += n as u64 * 62;
            for i in row..row + n {
                let pt = self.patch(ord, i as u16);
                view.runs.push(RunRow {
                    start: seg.start()[i],
                    run_id: seg.run_id()[i],
                    parent_id: seg.parent()[i],
                    end: pt.map_or(seg.end()[i], |x| x.end),
                    status: Status::from_u8(pt.map_or(seg.status()[i], |x| x.status)),
                    kind: RunKind::from_u8(seg.kind()[i]),
                    tokens: pt.map_or(seg.tokens()[i], |x| x.tokens),
                    cost_nanos: pt.map_or(seg.cost()[i], |x| x.cost),
                });
                if payload {
                    text.read_list(seg.in_list(i), ids);
                    text.read_list(pt.map_or(seg.out_list(i), |x| x.out_list), ids);
                }
            }
        });
        view.runs.sort_unstable();
        if payload {
            view.payload_bytes = ids.iter().map(|&m| text.msg_len(m) as u64).sum();
            ids.sort_unstable();
            ids.dedup();
            for &id in ids.iter() {
                body.clear();
                // A body that fails to load still counted above; surface nothing here.
                let _ = text.get(id, body, st);
            }
        }
        view
    }

    /// Visit every run matching the filter with all of its stored fields,
    /// until `visit` returns false. Newest data first, but not strictly
    /// ordered. This is the export path for columnar engines and adapters.
    pub fn scan(&self, f: &Filter, visit: &mut dyn FnMut(&RunDetail<'_>) -> bool) {
        // A private scratch, so `visit` may itself query the lake.
        let mut s = Scratch::default();
        let Some((p, status)) = self.resolve(f, &mut s) else { return };
        let Scratch { acc, bytes, eq, ords, .. } = &mut s;
        let plan = Plan { p, eq: &eq[..], bytes: &bytes[..], status, time: f.time, ranges: &f.ranges };
        let mut st = Stats::default();
        let mut values: Vec<(&str, &[u8])> = Vec::new();
        let mut go = true;
        for v in self.views() {
            if !go {
                return;
            }
            let m = v.m;
            scan_mem(&v, &plan, |row, _, late| {
                let i = row as usize;
                values.clear();
                for &c in m.row_vals(row) {
                    let val = &m.vals[c as usize];
                    if val.field != F_KIND {
                        values.push((&*self.fields.names[val.field as usize], &*val.bytes));
                    }
                }
                go = visit(&RunDetail {
                    row: mem_row(m, i, late),
                    trace_id: m.trace_id[i],
                    thread_id: m.thread[i],
                    values: &values,
                    inputs: m.in_list[i],
                    outputs: late.map_or(m.out_list[i], |x| x.out_list),
                });
                go
            });
        }
        for &(_, ord, ref pe) in self.proj_segs[p as usize].iter().rev() {
            if !go {
                return;
            }
            let seg = &*self.slot(ord).seg;
            if let Some((from, to)) = plan.time {
                if pe.max_start < from || pe.min_start >= to {
                    continue;
                }
            }
            if !self.seg_select(ord, pe, &plan, acc, ords, &mut st) {
                continue;
            }
            acc.for_each_desc(|r| {
                let i = r as usize;
                if !self.seg_row_ok(&plan, seg, ord, i) {
                    return true;
                }
                values.clear();
                for &o in seg.row_vals(i) {
                    let field = seg.val_field(o);
                    if field != F_KIND && field != F_STATUS {
                        values.push((&*self.fields.names[field as usize], seg.val_bytes(o as usize)));
                    }
                }
                let pt = self.patch(ord, r);
                let t = seg.trace_ord()[i] as usize;
                go = visit(&RunDetail {
                    row: RunRow {
                        start: seg.start()[i],
                        run_id: seg.run_id()[i],
                        parent_id: seg.parent()[i],
                        end: pt.map_or(seg.end()[i], |x| x.end),
                        status: Status::from_u8(pt.map_or(seg.status()[i], |x| x.status)),
                        kind: RunKind::from_u8(seg.kind()[i]),
                        tokens: pt.map_or(seg.tokens()[i], |x| x.tokens),
                        cost_nanos: pt.map_or(seg.cost()[i], |x| x.cost),
                    },
                    trace_id: seg.tr_id()[t],
                    thread_id: seg.thread()[i],
                    values: &values,
                    inputs: seg.in_list(i),
                    outputs: pt.map_or(seg.out_list(i), |x| x.out_list),
                });
                go
            });
        }
    }

    /// Append the message bodies of a list (from [`RunDetail`]) to `out`.
    pub fn read_messages(&self, project: &str, list: ListRef, out: &mut Vec<String>) -> Result<()> {
        let Some(p) = self.projects.get(project) else { return Ok(()) };
        let text = &self.texts[p as usize];
        let (mut ids, mut body, mut st) = (Vec::new(), Vec::new(), Stats::default());
        text.read_list(list, &mut ids);
        for id in ids {
            body.clear();
            text.get(id, &mut body, &mut st)?;
            let s = String::from_utf8(std::mem::take(&mut body));
            out.push(s.map_err(|_| Error::Corrupt("message is not UTF-8".into()))?);
        }
        Ok(())
    }

    /// Projects known to this shard.
    pub fn projects(&self) -> &[Arc<str>] {
        &self.projects.names
    }

    /// The sequence number of the newest event ingested.
    pub fn last_seq(&self) -> u64 {
        self.last_seq
    }

    /// As of the last commit: the sequence number a host must replay its log
    /// from after a crash. Everything older is durable and may be discarded.
    pub fn replay_from(&self) -> u64 {
        self.replay_from
    }

    /// Ingest an event under the host's own sequence number (its position in
    /// a durable log). Numbers must increase, except when replaying after a
    /// reopen: events from [`Lake::replay_from`] up to the last committed
    /// number are then applied exactly as far as their effects were lost.
    pub fn ingest_at(&mut self, seq: u64, ev: &Event) -> Result<()> {
        let replay = seq <= self.committed_seq;
        if !replay && seq <= self.last_seq {
            return Err(Error::Invalid(format!("event sequence {seq} is not after {}", self.last_seq)));
        }
        self.last_seq = self.last_seq.max(seq);
        self.applied_seq = self.applied_seq.max(seq);
        self.now = self.now.max(ev.ts());
        match ev {
            Event::Start(e) => self.start(seq, e, replay)?,
            Event::End(e) => self.end(e, replay)?,
            // Feedback is committed with the manifest, so a replayed one is already there.
            Event::Feedback(_) if replay => {}
            Event::Feedback(e) => {
                let p = self.project_id(&e.project)?;

                let sigs = self.signals[p as usize].entry(e.key.clone()).or_default();
                let at = sigs.partition_point(|s| (s.ts, s.trace) <= (e.ts, e.trace_id));
                sigs.insert(at, Sig { ts: e.ts, trace: e.trace_id, score: e.score });
                self.dirty = true;
            }
        }
        self.n_events += 1;
        if self.n_events % self.cfg.expire_every == 0 {
            self.mem.expire(self.now, self.cfg.timeout_micros);
        }
        if self.mem.len() > self.cfg.max_mem_rows {
            self.mem.force_all();
        }
        if self.mem.sealable_rows >= self.cfg.segment_rows {
            self.freeze();
        }
        if self.cfg.inline_jobs {
            self.run_jobs()?;
        } else if self.frozen.len() > self.cfg.max_frozen {
            // The host is not keeping up: seal one batch here rather than
            // let frozen batches pile up without bound.
            if let Some(i) = self.frozen.iter().position(|f| !f.in_flight) {
                let (ctx, lake) = (self.ctx(), self.nonce);
                let f = &mut self.frozen[i];
                f.in_flight = true;
                let job = Job { kind: JobKind::Seal { ctx, frozen: f.id, mem: f.mem.clone() }, lake };
                let done = job.run();
                self.finish_job(done)?;
            }
        }
        Ok(())
    }

    fn root_status(&self, p: u32, trace_id: u128) -> Status {
        let mut best: Option<(u64, u128, u8)> = None;
        let mut offer = |c: (u64, u128, u8)| {
            if best.is_none_or(|b| (c.0, c.1) < (b.0, b.1)) {
                best = Some(c);
            }
        };
        for v in self.views() {
            let m = v.m;
            let Some(t) = m.traces.get(&trace_id) else { continue };
            for &r in &t.rows {
                let i = r as usize;
                if m.project[i] == p && m.parent[i] == 0 && !v.is_moved(r) {
                    offer((m.start[i], m.run_id[i], v.late(r).map_or(m.status[i], |x| x.status)));
                }
            }
        }
        self.locate(p, trace_id, |ord, row, n| {
            let seg = &*self.slot(ord).seg;
            for i in row..row + n {
                if seg.parent()[i] == 0 {
                    let status = self.patch(ord, i as u16).map_or(seg.status()[i], |x| x.status);
                    offer((seg.start()[i], seg.run_id()[i], status));
                }
            }
        });
        best.map_or(Status::Open, |b| Status::from_u8(b.2))
    }
}

/// A value that differs between lake instances, without a clock or a
/// dependency: the standard library seeds each `RandomState` from the OS.
fn instance_nonce() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    std::collections::hash_map::RandomState::new().build_hasher().finish()
}

/// Call `f(row, ordered, late end)` with each matching row of an open table
/// until it returns false. When `ordered`, rows arrive newest row first.
fn scan_mem(v: &MemView<'_>, plan: &Plan<'_>, mut f: impl FnMut(u32, bool, Option<&Patch>) -> bool) {
    let m = v.m;
    // Each table interns values on its own, so codes are resolved per table.
    let mut inline = [u32::MAX; 12];
    let mut spill = Vec::new();
    let codes: &mut [u32] = if plan.eq.len() <= inline.len() {
        &mut inline[..plan.eq.len()]
    } else {
        spill.resize(plan.eq.len(), u32::MAX);
        &mut spill
    };
    let mut cand: Option<&[u32]> = None;
    let mut used = usize::MAX;
    for (i, e) in plan.eq.iter().enumerate() {
        if e.field == F_STATUS {
            continue;
        }
        let Some(c) = m.find(plan.p, e.field, e.hash, plan.val(e)) else { return };
        codes[i] = c;
        let rows = m.posting(c);
        if cand.is_none_or(|b| rows.len() < b.len()) {
            cand = Some(rows);
            used = i;
        }
    }
    let has_late = v.late.is_some_and(|l| !l.is_empty());
    let mut ordered = true;
    let mut cand = cand.unwrap_or_else(|| m.project_rows(plan.p));
    // The status lists reflect the table as frozen, so they are only usable
    // when no end has arrived since.
    if let (Some(s), false) = (plan.status, has_late) {
        let by_status = m.status_rows(plan.p, s);
        if by_status.len() < cand.len() {
            (cand, used, ordered) = (by_status, usize::MAX, false);
        }
    }
    'rows: for &row in cand.iter().rev() {
        if v.is_moved(row) {
            continue;
        }
        let i = row as usize;
        let late = if has_late { v.late(row) } else { None };
        let (end, status, tokens, cost) = match late {
            Some(p) => (p.end, p.status, p.tokens, p.cost),
            None => (m.end[i], m.status[i], m.tokens[i], m.cost[i]),
        };
        if plan.status.is_some_and(|s| s != status) {
            continue;
        }
        for (j, e) in plan.eq.iter().enumerate() {
            if j != used && e.field != F_STATUS && !m.row_has(row, codes[j]) {
                continue 'rows;
            }
        }
        if !plan.row_ok(m.start[i], end, status, tokens, cost) {
            continue;
        }
        if !f(row, ordered, late) {
            return;
        }
    }
}

/// The current state of one row of an open table.
fn mem_row(m: &Mem, i: usize, late: Option<&Patch>) -> RunRow {
    RunRow {
        start: m.start[i],
        run_id: m.run_id[i],
        parent_id: m.parent[i],
        end: late.map_or(m.end[i], |p| p.end),
        status: Status::from_u8(late.map_or(m.status[i], |p| p.status)),
        kind: RunKind::from_u8(m.kind[i]),
        tokens: late.map_or(m.tokens[i], |p| p.tokens),
        cost_nanos: late.map_or(m.cost[i], |p| p.cost),
    }
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let s = self.b.get(self.at..self.at + n).ok_or_else(|| Error::Corrupt("manifest truncated".into()))?;
        self.at += n;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn u128(&mut self) -> Result<u128> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }
    fn str(&mut self) -> Result<&'a str> {
        let n = self.u32()? as usize;
        std::str::from_utf8(self.take(n)?).map_err(|_| Error::Corrupt("manifest string".into()))
    }
}

impl<T: TextStore> TraceEngine for Lake<T> {
    fn name(&self) -> &str {
        "lake"
    }

    fn ingest(&mut self, ev: &Event) -> Result<()> {
        self.ingest_at(self.last_seq + 1, ev)
    }

    /// Seal what is sealable on this thread, then commit. Compaction is left
    /// to `take_job` / `run_jobs`.
    fn flush(&mut self) -> Result<()> {
        self.freeze();
        while let Some(job) = self.take_job_of(false) {
            let done = job.run();
            self.finish_job(done)?;
        }
        self.checkpoint()
    }

    fn top_runs(&self, f: &Filter, k: usize, st: &mut Stats) -> Vec<RunRef> {
        SCRATCH.with(|s| self.top_runs_impl(f, k, st, &mut s.borrow_mut()))
    }

    fn aggregate(&self, f: &Filter, st: &mut Stats) -> Agg {
        SCRATCH.with(|s| self.aggregate_impl(f, st, &mut s.borrow_mut()))
    }

    fn trace(&self, project: &str, trace_id: Id, payload: bool, st: &mut Stats) -> TraceView {
        SCRATCH.with(|s| self.trace_impl(project, trace_id, payload, st, &mut s.borrow_mut()))
    }

    fn search(&self, project: &str, term: &str, st: &mut Stats) -> Vec<Id> {
        let mut out = Vec::new();
        if let Some(p) = self.projects.get(project) {
            self.texts[p as usize].search(term, &mut out, st);
        }
        out
    }

    fn feedback(&self, project: &str, key: &str, max_score: f64, k: usize, st: &mut Stats) -> Vec<(Id, Status)> {
        let mut out = Vec::new();
        let Some(p) = self.projects.get(project) else { return out };
        let Some(sigs) = self.signals[p as usize].get(key) else { return out };
        let mut seen: HashSet<u128> = HashSet::new();
        for s in sigs.iter().rev() {
            if out.len() == k {
                break;
            }
            st.rows += 1;
            if s.score <= max_score && seen.insert(s.trace) {
                out.push((s.trace, self.root_status(p, s.trace)));
            }
        }
        out
    }

    fn sizes(&self) -> Sizes {
        let mut z = Sizes { core_bytes: self.segs.iter().flatten().map(|s| s.seg.size).sum(), ..Default::default() };
        z.core_bytes += self.store.size(MANIFEST).unwrap_or(0);
        for t in &self.texts {
            let (payload, index) = t.sizes();
            z.payload_bytes += payload;
            z.text_index_bytes += index;
        }
        z
    }
}
