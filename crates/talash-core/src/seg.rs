//! Immutable segment: at most 65,536 runs, sorted by (project, trace start,
//! trace id, run start, run id), with every index needed to answer a query
//! without decoding anything.
//!
//! File = 16-byte-aligned sections, then a section table, then a 24-byte
//! trailer (table offset, section count, magic). Little-endian only.

use std::sync::Arc;

use bytemuck::{Pod, Zeroable};
use hashbrown::HashMap;
use talash_types::bits::{self, Container, MAX_ROWS};
use talash_types::util::{id_hash, mix64};
use talash_types::{Blob, Error, ListRef, Result};

const MAGIC: u64 = 0x3130_4745_534c_5454; // "TTLSEG01"

mod tag {
    pub const RUN_ID: u64 = 1;
    pub const PARENT: u64 = 2;
    pub const START: u64 = 3;
    pub const END: u64 = 4;
    pub const COST: u64 = 5;
    pub const PMAX: u64 = 6;
    pub const SMIN: u64 = 15;
    pub const THREAD: u64 = 16;
    pub const TOKENS: u64 = 7;
    pub const TRACE_ORD: u64 = 8;
    pub const STATUS: u64 = 9;
    pub const KIND: u64 = 10;
    pub const IN_LIST: u64 = 11;
    pub const OUT_LIST: u64 = 12;
    pub const ROW_VAL_OFF: u64 = 13;
    pub const ROW_VALS: u64 = 14;
    pub const PROJECTS: u64 = 20;
    pub const TR_ID: u64 = 30;
    pub const TR_ROW: u64 = 32;
    pub const TR_CNT: u64 = 33;
    pub const FIELDS: u64 = 40;
    pub const VAL_OFF: u64 = 42;
    pub const VAL_BYTES: u64 = 43;
    pub const VAL_POST: u64 = 44;
    pub const VAL_COUNT: u64 = 45;
    pub const VAL_TOKENS: u64 = 46;
    pub const VAL_COST: u64 = 47;
    pub const POSTINGS: u64 = 48;
    pub const BLOOM: u64 = 50;
    pub const TAB_KEY: u64 = 51;
    pub const TAB_ORD: u64 = 52;
}

/// Rows of one project inside a segment, plus its totals.
#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub(crate) struct ProjEntry {
    pub project: u32,
    pub a: u32,
    pub b: u32,
    _pad: u32,
    pub min_start: u64,
    pub max_start: u64,
    pub tokens: u64,
    pub cost: u64,
}
// Safety: repr(C), all-integer fields, no padding (4*4 + 4*8 = 48 bytes).
unsafe impl Zeroable for ProjEntry {}
unsafe impl Pod for ProjEntry {}

/// The values of one (project, field): `n` consecutive value ordinals from `first`.
#[derive(Clone, Copy, Debug)]
#[repr(C)]
struct FieldEntry {
    project: u32,
    field: u32,
    first: u32,
    n: u32,
}
// Safety: repr(C), four u32, no padding.
unsafe impl Zeroable for FieldEntry {}
unsafe impl Pod for FieldEntry {}

#[inline]
pub(crate) fn value_key(project: u32, field: u32, hash: u64) -> u64 {
    mix64(hash ^ mix64(((project as u64) << 32) | field as u64))
}

#[inline]
pub(crate) fn trace_key(trace_id: u128) -> u64 {
    id_hash(trace_id) ^ 0x7472_6163_655f_6964
}

// ------------------------------------------------------------------ bloom

const SALT: [u32; 8] = [
    0x47b6_137b, 0x4497_4d91, 0x8824_ad5b, 0xa2b7_289d, 0x7054_95c7, 0x2df1_424b, 0x9efc_4947, 0x5c6b_fb31,
];

/// Split-block Bloom filter: each key sets one bit in each of the eight
/// 32-bit words of a single 256-bit block, so a probe touches one cache line.
fn bloom_build(keys: &[u64], bits_per_key: usize) -> Vec<u32> {
    let blocks = (keys.len() * bits_per_key).div_ceil(256).max(1);
    let mut words = vec![0u32; blocks * 8];
    for &h in keys {
        let block = (((h >> 32) * blocks as u64) >> 32) as usize * 8;
        let key = h as u32;
        for i in 0..8 {
            words[block + i] |= 1 << (key.wrapping_mul(SALT[i]) >> 27);
        }
    }
    words
}

#[inline]
fn bloom_has(words: &[u32], h: u64) -> bool {
    let blocks = (words.len() / 8) as u64;
    let block = (((h >> 32) * blocks) >> 32) as usize * 8;
    let key = h as u32;
    let w = &words[block..block + 8];
    let mut ok = true;
    for i in 0..8 {
        ok &= w[i] & (1 << (key.wrapping_mul(SALT[i]) >> 27)) != 0;
    }
    ok
}

// ----------------------------------------------------------------- writer

/// One run handed to the segment builder. `vals` are caller-defined codes for
/// the run's discrete values; `resolve` maps a code to (field, hash, bytes).
pub(crate) struct SealRow<'a> {
    pub run_id: u128,
    pub parent: u128,
    pub trace_id: u128,
    pub thread: u128,
    pub start: u64,
    pub end: u64,
    pub cost: u64,
    pub tokens: u32,
    pub status: u8,
    pub kind: u8,
    pub project: u32,
    pub in_list: ListRef,
    pub out_list: ListRef,
    pub vals: &'a [u32],
}

struct Writer {
    buf: Vec<u8>,
    table: Vec<[u64; 3]>,
}

impl Writer {
    fn section<T: Pod>(&mut self, tag: u64, data: &[T]) {
        while self.buf.len() % 16 != 0 {
            self.buf.push(0);
        }
        let bytes: &[u8] = bytemuck::cast_slice(data);
        self.table.push([tag, self.buf.len() as u64, bytes.len() as u64]);
        self.buf.extend_from_slice(bytes);
    }
}

struct ValEntry<'a> {
    project: u32,
    field: u32,
    hash: u64,
    bytes: &'a [u8],
    rows: Vec<u16>,
}

/// Field id and value encoding of each status, indexed by status code.
pub(crate) type StatusVals<'a> = (u32, [(u64, &'a [u8]); 3]);

/// Serialize `rows` (already in segment order, at most 65,536) into a segment.
pub(crate) fn build<'a>(
    rows: &[SealRow<'_>],
    resolve: &dyn Fn(u32) -> (u32, u64, &'a [u8]),
    status_vals: StatusVals<'a>,
    bloom_bits_per_key: usize,
) -> Vec<u8> {
    let n = rows.len();
    assert!(n > 0 && n <= MAX_ROWS);

    // Discrete values: one entry per (project, field, value) with its rows.
    let mut vals: Vec<ValEntry<'a>> = Vec::new();
    let mut by_code: HashMap<u32, u32> = HashMap::new();
    let mut by_status: HashMap<(u32, u8), u32> = HashMap::new();
    let mut rv_off: Vec<u32> = Vec::with_capacity(n + 1);
    let mut rv: Vec<u32> = Vec::new();
    rv_off.push(0);
    for (i, r) in rows.iter().enumerate() {
        let i = i as u16;
        for &code in r.vals {
            let idx = *by_code.entry(code).or_insert_with(|| {
                let (field, hash, bytes) = resolve(code);
                vals.push(ValEntry { project: r.project, field, hash, bytes, rows: Vec::new() });
                vals.len() as u32 - 1
            });
            let e = &mut vals[idx as usize];
            if e.rows.last() != Some(&i) {
                e.rows.push(i);
                rv.push(idx);
            }
        }
        let idx = *by_status.entry((r.project, r.status)).or_insert_with(|| {
            let (hash, bytes) = status_vals.1[r.status as usize];
            vals.push(ValEntry { project: r.project, field: status_vals.0, hash, bytes, rows: Vec::new() });
            vals.len() as u32 - 1
        });
        vals[idx as usize].rows.push(i);
        rv.push(idx);
        rv_off.push(rv.len() as u32);
    }
    let mut order: Vec<u32> = (0..vals.len() as u32).collect();
    order.sort_unstable_by(|&x, &y| {
        let (a, b) = (&vals[x as usize], &vals[y as usize]);
        (a.project, a.field, a.hash, a.bytes).cmp(&(b.project, b.field, b.hash, b.bytes))
    });
    let mut ord_of = vec![0u32; vals.len()];
    for (ord, &idx) in order.iter().enumerate() {
        ord_of[idx as usize] = ord as u32;
    }
    for w in 0..n {
        let s = &mut rv[rv_off[w] as usize..rv_off[w + 1] as usize];
        for x in s.iter_mut() {
            *x = ord_of[*x as usize];
        }
        s.sort_unstable();
    }

    let tokens: Vec<u32> = rows.iter().map(|r| r.tokens).collect();
    let cost: Vec<u64> = rows.iter().map(|r| r.cost).collect();
    let mut fields: Vec<FieldEntry> = Vec::new();
    let (mut val_off, mut val_bytes) = (vec![0u32], Vec::<u8>::new());
    let (mut val_post, mut val_count, mut val_tokens, mut val_cost) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut postings: Vec<u8> = Vec::new();
    let mut keys: Vec<u64> = Vec::with_capacity(vals.len() + 64);
    for (ord, &idx) in order.iter().enumerate() {
        let e = &vals[idx as usize];
        match fields.last_mut() {
            Some(f) if f.project == e.project && f.field == e.field => f.n += 1,
            _ => fields.push(FieldEntry { project: e.project, field: e.field, first: ord as u32, n: 1 }),
        }
        val_bytes.extend_from_slice(e.bytes);
        val_off.push(val_bytes.len() as u32);
        val_post.push((postings.len() / 8) as u32);
        // Array only below 1/64 density: see `bits::encode_with`.
        bits::encode_with(&e.rows, n, (n / 64).max(16), &mut postings);
        val_count.push(e.rows.len() as u32);
        val_tokens.push(e.rows.iter().map(|&r| tokens[r as usize] as u64).sum::<u64>());
        val_cost.push(e.rows.iter().map(|&r| cost[r as usize]).sum::<u64>());
        keys.push(value_key(e.project, e.field, e.hash));
    }

    // Open-addressing table from value key to ordinal: one probe per
    // predicate per segment instead of two binary searches.
    let cap = (keys.len() * 3 / 2 + 1).next_power_of_two().max(16);
    let mut tab_key = vec![0u64; cap];
    let mut tab_ord = vec![u32::MAX; cap];
    for (ord, &k) in keys.iter().enumerate() {
        let mut i = k as usize & (cap - 1);
        while tab_ord[i] != u32::MAX {
            i = (i + 1) & (cap - 1);
        }
        tab_key[i] = k;
        tab_ord[i] = ord as u32;
    }

    // Trace directory, project table, running max of start within a project.
    let mut tr: Vec<(u128, u32, u32)> = Vec::new(); // id, first row, count
    let mut tr_of_row: Vec<u32> = Vec::with_capacity(n);
    let mut projects: Vec<ProjEntry> = Vec::new();
    let mut pmax: Vec<u64> = Vec::with_capacity(n);
    for (i, r) in rows.iter().enumerate() {
        match projects.last_mut() {
            Some(p) if p.project == r.project => {
                p.b = i as u32 + 1;
                p.min_start = p.min_start.min(r.start);
                p.max_start = p.max_start.max(r.start);
                p.tokens += r.tokens as u64;
                p.cost += r.cost;
                pmax.push(p.max_start);
            }
            _ => {
                projects.push(ProjEntry {
                    project: r.project,
                    a: i as u32,
                    b: i as u32 + 1,
                    _pad: 0,
                    min_start: r.start,
                    max_start: r.start,
                    tokens: r.tokens as u64,
                    cost: r.cost,
                });
                pmax.push(r.start);
            }
        }
        match tr.last_mut() {
            Some(t) if t.0 == r.trace_id && i > 0 && rows[i - 1].project == r.project => t.2 += 1,
            _ => tr.push((r.trace_id, i as u32, 1)),
        }
        tr_of_row.push(tr.len() as u32 - 1);
    }
    // Suffix minimum of start within each project: with `pmax` it brackets a time window.
    let mut smin: Vec<u64> = rows.iter().map(|r| r.start).collect();
    for p in &projects {
        for i in (p.a as usize..p.b as usize - 1).rev() {
            smin[i] = smin[i].min(smin[i + 1]);
        }
    }
    let mut tr_order: Vec<u32> = (0..tr.len() as u32).collect();
    tr_order.sort_unstable_by_key(|&i| (tr[i as usize].0, tr[i as usize].1));
    let mut tr_new = vec![0u32; tr.len()];
    for (new, &old) in tr_order.iter().enumerate() {
        tr_new[old as usize] = new as u32;
        keys.push(trace_key(tr[old as usize].0));
    }

    let lists = |f: fn(&SealRow<'_>) -> ListRef| -> Vec<u32> {
        rows.iter().flat_map(|r| [f(r).node, f(r).len]).collect()
    };
    let mut w = Writer { buf: Vec::with_capacity(n * 96), table: Vec::new() };
    w.section(tag::RUN_ID, &rows.iter().map(|r| r.run_id).collect::<Vec<u128>>());
    w.section(tag::PARENT, &rows.iter().map(|r| r.parent).collect::<Vec<u128>>());
    w.section(tag::START, &rows.iter().map(|r| r.start).collect::<Vec<u64>>());
    w.section(tag::END, &rows.iter().map(|r| r.end).collect::<Vec<u64>>());
    w.section(tag::COST, &cost);
    w.section(tag::PMAX, &pmax);
    w.section(tag::SMIN, &smin);
    w.section(tag::TOKENS, &tokens);
    w.section(tag::TRACE_ORD, &tr_of_row.iter().map(|&t| tr_new[t as usize]).collect::<Vec<u32>>());
    w.section(tag::STATUS, &rows.iter().map(|r| r.status).collect::<Vec<u8>>());
    w.section(tag::KIND, &rows.iter().map(|r| r.kind).collect::<Vec<u8>>());
    w.section(tag::IN_LIST, &lists(|r| r.in_list));
    w.section(tag::OUT_LIST, &lists(|r| r.out_list));
    w.section(tag::ROW_VAL_OFF, &rv_off);
    w.section(tag::ROW_VALS, &rv);
    w.section(tag::PROJECTS, &projects);
    w.section(tag::THREAD, &rows.iter().map(|r| r.thread).collect::<Vec<u128>>());
    w.section(tag::TR_ID, &tr_order.iter().map(|&i| tr[i as usize].0).collect::<Vec<u128>>());
    w.section(tag::TR_ROW, &tr_order.iter().map(|&i| tr[i as usize].1).collect::<Vec<u32>>());
    w.section(tag::TR_CNT, &tr_order.iter().map(|&i| tr[i as usize].2).collect::<Vec<u32>>());
    w.section(tag::FIELDS, &fields);
    w.section(tag::VAL_OFF, &val_off);
    w.section(tag::VAL_BYTES, &val_bytes);
    w.section(tag::VAL_POST, &val_post);
    w.section(tag::VAL_COUNT, &val_count);
    w.section(tag::VAL_TOKENS, &val_tokens);
    w.section(tag::VAL_COST, &val_cost);
    w.section(tag::POSTINGS, &postings);
    w.section(tag::BLOOM, &bloom_build(&keys, bloom_bits_per_key));
    w.section(tag::TAB_KEY, &tab_key);
    w.section(tag::TAB_ORD, &tab_ord);

    while w.buf.len() % 16 != 0 {
        w.buf.push(0);
    }
    let table_off = w.buf.len() as u64;
    let count = w.table.len() as u64;
    let table = std::mem::take(&mut w.table);
    w.buf.extend_from_slice(bytemuck::cast_slice(&table));
    w.buf.extend_from_slice(bytemuck::cast_slice(&[table_off, count, MAGIC]));
    w.buf
}

// ----------------------------------------------------------------- reader

/// True if the non-empty ranges, in order, cover `0..total` exactly.
fn tiles(ranges: impl Iterator<Item = (usize, usize)>, total: usize) -> bool {
    let mut at = 0;
    for (a, b) in ranges {
        if a != at || b <= a {
            return false;
        }
        at = b;
    }
    at == total
}

/// A typed view into the segment's blob. Valid for as long as the owning
/// [`Segment`] (which holds the blob) is alive; only handed out behind `&Segment`.
struct Raw<T> {
    ptr: *const T,
    len: usize,
}

impl<T> Raw<T> {
    #[inline]
    fn get(&self) -> &[T] {
        // Safety: ptr/len came from a checked cast of the blob held by the Segment.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

pub(crate) struct Segment {
    _blob: Arc<dyn Blob>,
    pub size: u64,
    pub n: usize,
    run_id: Raw<u128>,
    parent: Raw<u128>,
    start: Raw<u64>,
    end: Raw<u64>,
    cost: Raw<u64>,
    pmax: Raw<u64>,
    smin: Raw<u64>,
    tokens: Raw<u32>,
    trace_ord: Raw<u32>,
    status: Raw<u8>,
    kind: Raw<u8>,
    in_list: Raw<u32>,
    out_list: Raw<u32>,
    row_val_off: Raw<u32>,
    row_vals: Raw<u32>,
    projects: Raw<ProjEntry>,
    tr_id: Raw<u128>,
    thread: Raw<u128>,
    tr_row: Raw<u32>,
    tr_cnt: Raw<u32>,
    fields: Raw<FieldEntry>,
    val_off: Raw<u32>,
    val_bytes: Raw<u8>,
    val_post: Raw<u32>,
    val_count: Raw<u32>,
    val_tokens: Raw<u64>,
    val_cost: Raw<u64>,
    postings: Raw<u8>,
    bloom: Raw<u32>,
    tab_key: Raw<u64>,
    tab_ord: Raw<u32>,
}

// Safety: the raw views point into an immutable blob that is Send + Sync and
// owned by the segment.
unsafe impl Send for Segment {}
unsafe impl Sync for Segment {}

macro_rules! cols {
    ($($name:ident: $t:ty),* $(,)?) => {
        $(#[inline] pub fn $name(&self) -> &[$t] { self.$name.get() })*
    };
}

impl Segment {
    pub fn open(blob: Arc<dyn Blob>) -> Result<Segment> {
        let bad = |what: &str| Error::Corrupt(format!("segment: {what}"));
        let bytes = blob.bytes();
        if bytes.len() < 24 || bytes.len() % 8 != 0 {
            return Err(bad("too short"));
        }
        let trailer: &[u64] = bytemuck::try_cast_slice(&bytes[bytes.len() - 24..]).map_err(|_| bad("trailer"))?;
        let (table_off, count) = (trailer[0] as usize, trailer[1] as usize);
        if trailer[2] != MAGIC {
            return Err(bad("magic"));
        }
        let table_end = count.checked_mul(24).and_then(|n| n.checked_add(table_off)).ok_or_else(|| bad("table range"))?;
        let table = bytes.get(table_off..table_end).ok_or_else(|| bad("table range"))?;
        let table: &[[u64; 3]] = bytemuck::try_cast_slice(table).map_err(|_| bad("table"))?;
        fn sec<T: Pod>(bytes: &[u8], table: &[[u64; 3]], tag: u64) -> Result<Raw<T>> {
            let bad = || Error::Corrupt(format!("segment: section {tag}"));
            let e = table.iter().find(|e| e[0] == tag).ok_or_else(bad)?;
            let end = e[1].checked_add(e[2]).ok_or_else(bad)?;
            let b = bytes.get(e[1] as usize..end as usize).ok_or_else(bad)?;
            let s: &[T] = bytemuck::try_cast_slice(b).map_err(|_| bad())?;
            Ok(Raw { ptr: s.as_ptr(), len: s.len() })
        }
        macro_rules! s {
            ($tag:ident) => {
                sec(bytes, table, tag::$tag)?
            };
        }
        let seg = Segment {
            size: bytes.len() as u64,
            n: 0,
            run_id: s!(RUN_ID),
            parent: s!(PARENT),
            start: s!(START),
            end: s!(END),
            cost: s!(COST),
            pmax: s!(PMAX),
            smin: s!(SMIN),
            tokens: s!(TOKENS),
            trace_ord: s!(TRACE_ORD),
            status: s!(STATUS),
            kind: s!(KIND),
            in_list: s!(IN_LIST),
            out_list: s!(OUT_LIST),
            row_val_off: s!(ROW_VAL_OFF),
            row_vals: s!(ROW_VALS),
            projects: s!(PROJECTS),
            tr_id: s!(TR_ID),
            thread: s!(THREAD),
            tr_row: s!(TR_ROW),
            tr_cnt: s!(TR_CNT),
            fields: s!(FIELDS),
            val_off: s!(VAL_OFF),
            val_bytes: s!(VAL_BYTES),
            val_post: s!(VAL_POST),
            val_count: s!(VAL_COUNT),
            val_tokens: s!(VAL_TOKENS),
            val_cost: s!(VAL_COST),
            postings: s!(POSTINGS),
            bloom: s!(BLOOM),
            tab_key: s!(TAB_KEY),
            tab_ord: s!(TAB_ORD),
            _blob: blob.clone(),
        };
        let n = seg.run_id.len;
        let v = seg.val_count.len;
        let t = seg.tr_id.len;
        let ok = n > 0
            && n <= MAX_ROWS
            && [seg.parent.len, seg.start.len, seg.end.len, seg.cost.len, seg.pmax.len, seg.smin.len, seg.tokens.len,
                seg.trace_ord.len, seg.status.len, seg.kind.len]
                .iter()
                .all(|&l| l == n)
            && seg.in_list.len == 2 * n
            && seg.out_list.len == 2 * n
            && seg.row_val_off.len == n + 1
            && seg.row_val_off.get()[n] as usize == seg.row_vals.len
            && seg.row_val_off.get().windows(2).all(|w| w[0] <= w[1])
            && seg.row_vals.get().iter().all(|&o| (o as usize) < v)
            && seg.thread.len == n
            && [seg.tr_row.len, seg.tr_cnt.len].iter().all(|&l| l == t)
            && t > 0
            && seg.tr_row.get().iter().zip(seg.tr_cnt.get()).all(|(&r, &c)| r as usize + c as usize <= n)
            && seg.trace_ord.get().iter().all(|&o| (o as usize) < t)
            && seg.val_off.len == v + 1
            && seg.val_off.get()[v] as usize == seg.val_bytes.len
            && seg.val_off.get().windows(2).all(|w| w[0] <= w[1])
            && [seg.val_post.len, seg.val_tokens.len, seg.val_cost.len].iter().all(|&l| l == v)
            && seg.tab_key.len == seg.tab_ord.len
            && seg.tab_ord.len.is_power_of_two()
            && seg.tab_ord.get().iter().all(|&o| o == u32::MAX || (o as usize) < v)
            && seg.tab_ord.get().contains(&u32::MAX)
            && seg.val_post.get().iter().all(|&o| (o as usize) * 8 < seg.postings.len.max(1))
            && tiles(seg.fields.get().iter().map(|f| (f.first as usize, f.first as usize + f.n as usize)), v)
            && seg.fields.get().windows(2).all(|w| (w[0].project, w[0].field) < (w[1].project, w[1].field))
            && tiles(seg.projects.get().iter().map(|p| (p.a as usize, p.b as usize)), n)
            && seg.projects.get().windows(2).all(|w| w[0].project < w[1].project)
            && seg.tr_id.get().windows(2).all(|w| w[0] <= w[1])
            && seg.bloom.len >= 8
            && seg.bloom.len % 8 == 0;
        if !ok {
            return Err(bad("inconsistent section sizes"));
        }
        for ord in 0..v {
            bits::decode(&seg.postings.get()[seg.val_post.get()[ord] as usize * 8..])
                .map_err(|_| bad("posting container"))?;
        }
        Ok(Segment { n, ..seg })
    }

    cols! {
        run_id: u128, parent: u128, start: u64, end: u64, cost: u64, pmax: u64, smin: u64, tokens: u32,
        trace_ord: u32, status: u8, kind: u8, projects: ProjEntry, tr_id: u128, thread: u128,
        val_count: u32, val_tokens: u64, val_cost: u64,
    }

    #[inline]
    pub fn in_list(&self, row: usize) -> ListRef {
        let l = self.in_list.get();
        ListRef { node: l[2 * row], len: l[2 * row + 1] }
    }

    #[inline]
    pub fn out_list(&self, row: usize) -> ListRef {
        let l = self.out_list.get();
        ListRef { node: l[2 * row], len: l[2 * row + 1] }
    }

    pub fn project(&self, project: u32) -> Option<&ProjEntry> {
        let p = self.projects.get();
        p.binary_search_by_key(&project, |e| e.project).ok().map(|i| &p[i])
    }

    #[inline]
    pub fn bloom_has(&self, key: u64) -> bool {
        bloom_has(self.bloom.get(), key)
    }

    /// Ordinal of a value in this segment, if present. `key` is
    /// `value_key(project, field, hash(bytes))`.
    ///
    /// Exact: equal bytes mean equal hashes, and for one hash the key is a
    /// bijection of (project, field), so a key and bytes match is the value.
    #[inline]
    pub fn lookup(&self, key: u64, bytes: &[u8]) -> Option<u32> {
        let (keys, ords) = (self.tab_key.get(), self.tab_ord.get());
        let mask = ords.len() - 1;
        let mut i = key as usize & mask;
        loop {
            let o = ords[i];
            if o == u32::MAX {
                return None; // open() checked the table has an empty slot
            }
            if keys[i] == key && self.val_bytes(o as usize) == bytes {
                return Some(o);
            }
            i = (i + 1) & mask;
        }
    }

    #[inline]
    pub fn val_bytes(&self, ord: usize) -> &[u8] {
        let off = self.val_off.get();
        &self.val_bytes.get()[off[ord] as usize..off[ord + 1] as usize]
    }

    /// Largest field id any value of this segment belongs to.
    pub fn max_field(&self) -> u32 {
        self.fields.get().iter().map(|f| f.field).max().unwrap_or(0)
    }

    /// Field id of a value ordinal.
    #[inline]
    pub fn val_field(&self, ord: u32) -> u32 {
        let f = self.fields.get();
        f[f.partition_point(|e| e.first <= ord) - 1].field
    }

    /// Rows carrying value `ord`. Containers were validated at open.
    #[inline]
    pub fn container(&self, ord: u32) -> Container<'_> {
        let at = self.val_post.get()[ord as usize] as usize * 8;
        match bits::decode(&self.postings.get()[at..]) {
            Ok((c, _)) => c,
            Err(_) => Container::Array(&[]),
        }
    }

    /// Sorted value ordinals of one row.
    #[inline]
    pub fn row_vals(&self, row: usize) -> &[u32] {
        let off = self.row_val_off.get();
        &self.row_vals.get()[off[row] as usize..off[row + 1] as usize]
    }

    /// (first row, row count) of a trace among rows `a..b` (one project's
    /// rows; a trace id can appear once per project).
    pub fn find_trace_in(&self, trace_id: u128, a: usize, b: usize) -> Option<(usize, usize)> {
        let ids = self.tr_id.get();
        let mut i = ids.partition_point(|&t| t < trace_id);
        while i < ids.len() && ids[i] == trace_id {
            let row = self.tr_row.get()[i] as usize;
            if (a..b).contains(&row) {
                return Some((row, self.tr_cnt.get()[i] as usize));
            }
            i += 1;
        }
        None
    }

    pub fn tid_range(&self) -> (u128, u128) {
        let ids = self.tr_id.get();
        (ids[0], ids[ids.len() - 1])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use talash_types::store::AlignedBuf;

    #[test]
    fn bloom_has_no_false_negatives_and_few_false_positives() {
        let keys: Vec<u64> = (0..5000u64).map(|i| mix64(i + 1)).collect();
        let b = bloom_build(&keys, 12);
        assert!(keys.iter().all(|&k| bloom_has(&b, k)));
        let fp = (0..100_000u64).filter(|&i| bloom_has(&b, mix64(i + 1_000_000))).count();
        assert!(fp < 1500, "false positive rate too high: {fp}/100000");
    }

    #[test]
    fn build_and_read_back() {
        // Two projects, three traces, values coded 0..=3.
        let dict: Vec<(u32, u64, &[u8])> =
            vec![(4, 11, b"sA"), (4, 22, b"sB"), (5, 33, b"sX"), (4, 11, b"sA")];
        let st: StatusVals = (0, [(100, b"sopen"), (101, b"ssuccess"), (102, b"serror")]);
        let mk = |run: u128, trace: u128, project: u32, start: u64, status: u8, vals: &'static [u32]| SealRow {
            run_id: run,
            parent: if run == trace { 0 } else { trace },
            trace_id: trace,
            thread: 900 + trace,
            start,
            end: start + 10,
            cost: 5,
            tokens: 7,
            status,
            kind: 1,
            project,
            in_list: ListRef { node: run as u32, len: 2 },
            out_list: ListRef::EMPTY,
            vals,
        };
        let rows = vec![
            mk(10, 10, 0, 100, 1, &[0, 2]),
            mk(11, 10, 0, 105, 2, &[1, 2]),
            mk(30, 30, 0, 300, 1, &[0]),
            mk(20, 20, 1, 200, 0, &[3]),
        ];
        let bytes = build(&rows, &|c| dict[c as usize], st, 12);
        let seg = Segment::open(Arc::new(AlignedBuf::from_bytes(&bytes))).unwrap();
        assert_eq!(seg.n, 4);
        assert_eq!(seg.run_id(), &[10, 11, 30, 20]);
        assert_eq!(seg.pmax(), &[100, 105, 300, 200]);
        assert_eq!(seg.smin(), &[100, 105, 300, 200]);
        let p0 = seg.project(0).unwrap();
        assert_eq!((p0.a, p0.b, p0.min_start, p0.max_start, p0.tokens, p0.cost), (0, 3, 100, 300, 21, 15));
        assert!(seg.project(7).is_none());
        assert_eq!(seg.find_trace_in(10, 0, 3), Some((0, 2)));
        assert_eq!(seg.find_trace_in(20, 3, 4), Some((3, 1)));
        assert_eq!(seg.find_trace_in(20, 0, 3), None);
        assert_eq!(seg.find_trace_in(99, 0, 4), None);
        assert_eq!(seg.thread(), &[910, 910, 930, 920]);
        assert_eq!(seg.tid_range(), (10, 30));
        assert_eq!(seg.in_list(1), ListRef { node: 11, len: 2 });

        let rows_of = |project, field, hash, bytes: &[u8]| -> Option<Vec<u16>> {
            let ord = seg.lookup(value_key(project, field, hash), bytes)?;
            assert!(seg.bloom_has(value_key(project, field, hash)));
            let mut v = Vec::new();
            seg.container(ord).for_each(|r| v.push(r));
            assert_eq!(seg.val_count()[ord as usize] as usize, v.len());
            assert_eq!(seg.val_tokens()[ord as usize], 7 * v.len() as u64);
            for &r in &v {
                assert!(seg.row_vals(r as usize).contains(&ord));
            }
            Some(v)
        };
        assert_eq!(rows_of(0, 4, 11, b"sA"), Some(vec![0, 2]));
        assert_eq!(rows_of(0, 4, 22, b"sB"), Some(vec![1]));
        assert_eq!(rows_of(0, 5, 33, b"sX"), Some(vec![0, 1]));
        assert_eq!(rows_of(1, 4, 11, b"sA"), Some(vec![3])); // same value, other project
        assert_eq!(rows_of(0, 0, 101, b"ssuccess"), Some(vec![0, 2]));
        assert_eq!(rows_of(0, 0, 102, b"serror"), Some(vec![1]));
        assert_eq!(rows_of(1, 0, 100, b"sopen"), Some(vec![3]));
        assert_eq!(rows_of(0, 4, 11, b"sZ"), None); // hash collision, different bytes
        assert_eq!(rows_of(1, 5, 33, b"sX"), None);
        assert!(seg.bloom_has(trace_key(30)));

        // Corruption is reported, not a panic.
        let mut broken = bytes.clone();
        let l = broken.len();
        broken[l - 1] ^= 0xff;
        assert!(Segment::open(Arc::new(AlignedBuf::from_bytes(&broken))).is_err());
        assert!(Segment::open(Arc::new(AlignedBuf::from_bytes(&bytes[..bytes.len() - 8]))).is_err());
    }
}
