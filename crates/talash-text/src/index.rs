//! Search index chunks. A chunk covers a fixed range of message ids, so each
//! posting is one `bits` container of chunk-local u16 ids.
//!
//! Chunk blob layout (little-endian, sections 8-byte aligned):
//! `magic u32 | n_rows u32 | fst_len u64 | singles_len u64 | fst | singles | containers`.
//!
//! * The fst maps each term found in two or more messages to the offset of
//!   its container in the container section.
//! * A term found in one message lives in `singles` instead: sorted
//!   `(varint len, bytes, u16 row)` entries in blocks of `SINGLE_BLOCK`, with
//!   an index of each block's 8-byte big-endian prefix and offset. Tool output
//!   is full of one-off tokens (ids, hashes, addresses); an fst costs about
//!   0.7 us per such key to build, and a container 16 bytes to store, which
//!   made them the dominant cost of sealing a chunk.

use std::cmp::Ordering;
use std::sync::Arc;

use hashbrown::HashTable;
use talash_types::bits::{self, Container};
use talash_types::{util, Blob, Result};

use crate::codec::corrupt;
use crate::paged::{shard_of, SHARDS};

const MAGIC: u32 = 0x3258_4c54; // "TLX2"
const HEADER: usize = 24;
const NONE: u32 = u32::MAX;
const SINGLE_BLOCK: usize = 16;

/// A range of a shared blob, so an `fst::Map` can borrow from a mapped file.
#[derive(Clone)]
pub(crate) struct Bytes {
    blob: Arc<dyn Blob>,
    start: usize,
    end: usize,
}

impl AsRef<[u8]> for Bytes {
    fn as_ref(&self) -> &[u8] {
        &self.blob.bytes()[self.start..self.end]
    }
}

/// The rows of one term in one chunk.
pub(crate) enum Posting<'a> {
    One(u16),
    /// The container and the bytes it occupies.
    Many(Container<'a>, usize),
}

impl Posting<'_> {
    pub fn len(&self) -> usize {
        match self {
            Posting::One(_) => 1,
            Posting::Many(c, _) => c.len(),
        }
    }
    pub fn bytes(&self) -> usize {
        match self {
            Posting::One(_) => 0,
            Posting::Many(_, b) => *b,
        }
    }
    pub fn for_each(&self, mut f: impl FnMut(u16)) {
        match self {
            Posting::One(r) => f(*r),
            Posting::Many(c, _) => c.for_each(f),
        }
    }
}

#[inline]
fn prefix(t: &[u8]) -> u64 {
    let mut p = [0u8; 8];
    let k = t.len().min(8);
    p[..k].copy_from_slice(&t[..k]);
    u64::from_be_bytes(p)
}

fn put_varint(out: &mut Vec<u8>, mut v: usize) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn get_varint(d: &[u8], at: &mut usize) -> Option<usize> {
    let mut v = 0usize;
    for shift in (0..35).step_by(7) {
        let b = *d.get(*at)?;
        *at += 1;
        v |= ((b & 0x7f) as usize) << shift;
        if b < 0x80 {
            return Some(v);
        }
    }
    None
}

/// One front-coded singles entry at `at`: (bytes shared with the previous
/// term, the rest, row, next offset).
fn read_single(d: &[u8], mut at: usize) -> Option<(usize, &[u8], u16, usize)> {
    let shared = get_varint(d, &mut at)?;
    let len = get_varint(d, &mut at)?;
    let t = d.get(at..at.checked_add(len)?)?;
    let r = d.get(at + len..at + len + 2)?;
    Some((shared, t, u16::from_le_bytes([r[0], r[1]]), at + len + 2))
}

/// Apply one front-coded entry to `term`.
fn decode_single(d: &[u8], at: usize, term: &mut Vec<u8>) -> Option<(u16, usize)> {
    let (shared, rest, r, next) = read_single(d, at)?;
    if shared > term.len() {
        return None;
    }
    term.truncate(shared);
    term.extend_from_slice(rest);
    Some((r, next))
}

/// `n_blocks u32 | n_terms u32 | n_blocks x (prefix u64, data offset u64) | data`.
/// Entries are front-coded within a block; a block's first entry is whole.
struct Singles<'a> {
    index: &'a [u8],
    data: &'a [u8],
    n_terms: usize,
}

impl<'a> Singles<'a> {
    fn new(b: &'a [u8]) -> Option<Singles<'a>> {
        if b.is_empty() {
            return Some(Singles { index: &[], data: &[], n_terms: 0 });
        }
        let n_blocks = u32::from_le_bytes(b.get(0..4)?.try_into().ok()?) as usize;
        let n_terms = u32::from_le_bytes(b.get(4..8)?.try_into().ok()?) as usize;
        let end = n_blocks.checked_mul(16)?.checked_add(8)?;
        Some(Singles { index: b.get(8..end)?, data: b.get(end..)?, n_terms })
    }

    fn block(&self, i: usize) -> (u64, usize) {
        let e = &self.index[i * 16..i * 16 + 16];
        (u64::from_le_bytes(e[..8].try_into().unwrap()), u64::from_le_bytes(e[8..].try_into().unwrap()) as usize)
    }

    /// Whether block `i` starts at or before `term`. Prefix order agrees with
    /// byte order, so only equal prefixes need the stored term.
    fn first_le(&self, i: usize, p: u64, term: &[u8]) -> Option<bool> {
        let (bp, off) = self.block(i);
        Some(match bp.cmp(&p) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => {
                let (shared, t, _, _) = read_single(self.data, off)?;
                if shared != 0 {
                    return None;
                }
                t <= term
            }
        })
    }

    fn get(&self, term: &[u8]) -> Option<u16> {
        let p = prefix(term);
        let (mut lo, mut hi) = (0, self.index.len() / 16);
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.first_le(mid, p, term)? {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let b = lo.checked_sub(1)?;
        let mut at = self.block(b).1;
        let mut t = Vec::with_capacity(term.len() + 16);
        for _ in 0..SINGLE_BLOCK.min(self.n_terms.saturating_sub(b * SINGLE_BLOCK)) {
            let (r, next) = decode_single(self.data, at, &mut t)?;
            match t.as_slice().cmp(term) {
                Ordering::Equal => return Some(r),
                Ordering::Greater => return None,
                Ordering::Less => at = next,
            }
        }
        None
    }
}

/// An immutable chunk.
pub(crate) struct Chunk {
    blob: Arc<dyn Blob>,
    map: fst::Map<Bytes>,
    singles: Bytes,
    posts: Bytes,
    pub size: u64,
}

impl Chunk {
    /// `verify` checks the fst checksum; fst lookups are not hardened against
    /// corrupt bytes, so do it for anything read back from storage.
    pub fn parse(blob: Arc<dyn Blob>, n_rows: u32, verify: bool) -> Result<Chunk> {
        let b = blob.bytes();
        let size = b.len() as u64;
        if b.len() < HEADER || u32::from_le_bytes(b[0..4].try_into().unwrap()) != MAGIC {
            return Err(corrupt("index chunk header"));
        }
        if u32::from_le_bytes(b[4..8].try_into().unwrap()) != n_rows {
            return Err(corrupt("index chunk row count"));
        }
        let fst_len = u64::from_le_bytes(b[8..16].try_into().unwrap());
        let singles_len = u64::from_le_bytes(b[16..24].try_into().unwrap());
        let bad = || corrupt("index chunk section lengths");
        let fst_end = (HEADER as u64).checked_add(fst_len).filter(|&e| e <= b.len() as u64).ok_or_else(bad)? as usize;
        let s_start = (fst_end + 7) & !7;
        let s_end = (s_start as u64).checked_add(singles_len).filter(|&e| e <= b.len() as u64).ok_or_else(bad)? as usize;
        let posts_start = ((s_end + 7) & !7).min(b.len());
        let len = b.len();
        let fst_bytes = Bytes { blob: blob.clone(), start: HEADER, end: fst_end };
        let map = fst::Map::new(fst_bytes).map_err(|_| corrupt("index chunk fst"))?;
        if verify {
            map.as_fst().verify().map_err(|_| corrupt("index chunk checksum"))?;
        }
        Singles::new(&b[s_start..s_end]).ok_or_else(|| corrupt("index chunk singles"))?;
        Ok(Chunk {
            blob: blob.clone(),
            map,
            singles: Bytes { blob: blob.clone(), start: s_start, end: s_end },
            posts: Bytes { blob, start: posts_start, end: len },
            size,
        })
    }

    pub fn blob_bytes(&self) -> &[u8] {
        self.blob.bytes()
    }

    fn container(&self, off: u64) -> Result<Posting<'_>> {
        let at = self.posts.as_ref().get(off as usize..).ok_or_else(|| corrupt("index posting offset"))?;
        let (c, n) = bits::decode(at)?;
        Ok(Posting::Many(c, n))
    }

    fn singles(&self) -> Singles<'_> {
        // Validated in `parse`.
        Singles::new(self.singles.as_ref()).unwrap_or(Singles { index: &[], data: &[], n_terms: 0 })
    }

    pub fn get(&self, term: &str) -> Option<Posting<'_>> {
        if let Some(off) = self.map.get(term) {
            return self.container(off).ok();
        }
        self.singles().get(term.as_bytes()).map(Posting::One)
    }
}

/// One term of an open chunk. A term seen in one message keeps its only
/// row in `last` and allocates nothing.
#[derive(Clone, Copy)]
struct Term {
    hash: u64,
    /// Offset in its shard's arena.
    start: u32,
    len: u32,
    /// Index into its shard's `lists` once the term has two rows, else NONE.
    list: u32,
    last: u16,
}

/// A slice of the term map. Each shard grows on its own, so no insert ever
/// rehashes or copies more than 1/SHARDS of the chunk.
#[derive(Default)]
struct Shard {
    table: HashTable<Term>,
    arena: Vec<u8>,
    lists: Vec<Vec<u16>>,
}

impl Shard {
    fn term(&self, e: &Term) -> &[u8] {
        &self.arena[e.start as usize..(e.start + e.len) as usize]
    }

    fn rows<'a>(&'a self, e: &'a Term) -> &'a [u16] {
        if e.list == NONE {
            std::slice::from_ref(&e.last)
        } else {
            &self.lists[e.list as usize]
        }
    }

    /// Append `o`, whose rows all come after this shard's rows. Returns the
    /// (arena bytes, terms, list rows) added.
    fn absorb(&mut self, o: Shard) -> (usize, usize, usize) {
        let (mut a, mut t, mut r) = (0, 0, 0);
        for oe in o.table.iter() {
            let ot = o.term(oe);
            let orows = o.rows(oe);
            let Shard { table, arena, lists } = &mut *self;
            let eq = |e: &Term| e.hash == oe.hash && arena[e.start as usize..(e.start + e.len) as usize] == *ot;
            if let Some(e) = table.find_mut(oe.hash, eq) {
                if e.list == NONE {
                    e.list = lists.len() as u32;
                    let mut v = Vec::with_capacity(orows.len() + 1);
                    v.push(e.last);
                    v.extend_from_slice(orows);
                    lists.push(v);
                    r += orows.len() + 1;
                } else {
                    lists[e.list as usize].extend_from_slice(orows);
                    r += orows.len();
                }
                e.last = oe.last;
                continue;
            }
            let start = arena.len() as u32;
            arena.extend_from_slice(ot);
            let list = if orows.len() == 1 {
                NONE
            } else {
                lists.push(orows.to_vec());
                r += orows.len();
                lists.len() as u32 - 1
            };
            table.insert_unique(oe.hash, Term { hash: oe.hash, start, len: oe.len, list, last: oe.last }, |e| e.hash);
            a += ot.len();
            t += 1;
        }
        (a, t, r)
    }
}

/// Merge one shard across parts, in order.
fn merge_col(col: Vec<Shard>) -> (Shard, usize, usize, usize) {
    let mut it = col.into_iter();
    let mut base = it.next().unwrap_or_default();
    let (mut a, mut t) = (base.arena.len(), base.table.len());
    let mut r: usize = base.lists.iter().map(|l| l.len()).sum();
    for o in it {
        let (da, dt, dr) = base.absorb(o);
        a += da;
        t += dt;
        r += dr;
    }
    (base, a, t, r)
}

/// The chunk being filled, or a full one waiting to be built (frozen).
pub(crate) struct OpenChunk {
    shards: Box<[Shard]>,
    /// Messages in this chunk so far.
    pub n: u32,
    arena_bytes: usize,
    terms: usize,
    list_rows: usize,
}

impl Default for OpenChunk {
    fn default() -> Self {
        OpenChunk { shards: (0..SHARDS).map(|_| Shard::default()).collect(), n: 0, arena_bytes: 0, terms: 0, list_rows: 0 }
    }
}

impl OpenChunk {
    /// Record `local` under `term`. Rows arrive in ascending order, so checking
    /// `last` is enough to index each distinct token of a message once.
    #[inline]
    pub fn add(&mut self, term: &[u8], local: u16) {
        let h = util::hash64(term);
        let Shard { table, arena, lists } = &mut self.shards[shard_of(h)];
        let eq = |e: &Term| e.hash == h && arena[e.start as usize..(e.start + e.len) as usize] == *term;
        if let Some(e) = table.find_mut(h, eq) {
            if e.last != local {
                if e.list == NONE {
                    e.list = lists.len() as u32;
                    lists.push(vec![e.last, local]);
                    self.list_rows += 2;
                } else {
                    lists[e.list as usize].push(local);
                    self.list_rows += 1;
                }
                e.last = local;
            }
            return;
        }
        let start = arena.len() as u32;
        arena.extend_from_slice(term);
        let t = Term { hash: h, start, len: term.len() as u32, list: NONE, last: local };
        table.insert_unique(h, t, |e| e.hash);
        self.arena_bytes += term.len();
        self.terms += 1;
    }

    #[cfg(test)]
    pub fn get(&self, term: &str) -> Option<&[u16]> {
        self.get_hashed(term.as_bytes(), util::hash64(term.as_bytes()))
    }

    /// Look up `t`, whose `util::hash64` is `h`.
    #[inline]
    pub fn get_hashed(&self, t: &[u8], h: u64) -> Option<&[u16]> {
        let sh = &self.shards[shard_of(h)];
        let e = sh.table.find(h, |e| e.hash == h && sh.term(e) == t)?;
        Some(sh.rows(e))
    }

    /// Append `other`, whose rows all come after this chunk's rows.
    #[cfg(test)]
    pub fn absorb(&mut self, other: OpenChunk) {
        for (sh, o) in self.shards.iter_mut().zip(other.shards.into_vec()) {
            let (a, t, r) = sh.absorb(o);
            self.arena_bytes += a;
            self.terms += t;
            self.list_rows += r;
        }
        self.n += other.n;
    }

    /// Join chunks whose rows follow one another, in order. Shards are
    /// independent, so they are merged on up to `threads` threads.
    pub fn join(parts: Vec<OpenChunk>, threads: usize) -> OpenChunk {
        let n = parts.iter().map(|p| p.n).sum();
        let mut cols: Vec<Vec<Shard>> = (0..SHARDS).map(|_| Vec::with_capacity(parts.len())).collect();
        for p in parts {
            for (s, sh) in p.shards.into_vec().into_iter().enumerate() {
                cols[s].push(sh);
            }
        }
        let per = SHARDS.div_ceil(threads.max(1));
        let mut groups: Vec<Vec<Vec<Shard>>> = Vec::new();
        let mut it = cols.into_iter();
        loop {
            let g: Vec<Vec<Shard>> = it.by_ref().take(per).collect();
            if g.is_empty() {
                break;
            }
            groups.push(g);
        }
        let merged: Vec<(Shard, usize, usize, usize)> = std::thread::scope(|sc| {
            let hs: Vec<_> = groups.into_iter().map(|g| sc.spawn(move || g.into_iter().map(merge_col).collect::<Vec<_>>())).collect();
            // Merging only moves memory around; a panic here is a bug, not bad data.
            hs.into_iter().flat_map(|h| h.join().expect("index join thread")).collect()
        });
        let mut out = OpenChunk { shards: Box::new([]), n, arena_bytes: 0, terms: 0, list_rows: 0 };
        let mut shards = Vec::with_capacity(SHARDS);
        for (sh, a, t, r) in merged {
            shards.push(sh);
            out.arena_bytes += a;
            out.terms += t;
            out.list_rows += r;
        }
        out.shards = shards.into_boxed_slice();
        out
    }

    pub fn approx_bytes(&self) -> u64 {
        (self.arena_bytes + self.terms * 8 + self.list_rows * 2) as u64
    }

    /// Serialize as a chunk blob whose containers cover `n_rows` rows.
    pub fn encode(&self, n_rows: u32) -> Vec<u8> {
        // Sort on the 8-byte prefix first so most comparisons are integer
        // compares rather than term reads.
        let mut order: Vec<(u64, &[u8], &[u16])> = Vec::with_capacity(self.terms);
        for sh in self.shards.iter() {
            for e in sh.table.iter() {
                let t = sh.term(e);
                order.push((prefix(t), t, sh.rows(e)));
            }
        }
        order.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));

        let mut posts = Vec::new();
        let mut fb = fst::MapBuilder::memory();
        let mut s_index = Vec::new();
        let mut s_data = Vec::new();
        let mut n_single = 0usize;
        let mut prev: &[u8] = &[];
        for &(p, t, rows) in &order {
            if rows.len() == 1 {
                let shared = if n_single.is_multiple_of(SINGLE_BLOCK) {
                    s_index.extend_from_slice(&p.to_le_bytes());
                    s_index.extend_from_slice(&(s_data.len() as u64).to_le_bytes());
                    0
                } else {
                    prev.iter().zip(t).take_while(|(a, b)| a == b).count()
                };
                put_varint(&mut s_data, shared);
                put_varint(&mut s_data, t.len() - shared);
                s_data.extend_from_slice(&t[shared..]);
                s_data.extend_from_slice(&rows[0].to_le_bytes());
                n_single += 1;
                prev = t;
            } else {
                let off = posts.len() as u64;
                bits::encode(rows, n_rows as usize, &mut posts);
                // Keys are sorted and distinct, so insert cannot fail.
                fb.insert(t, off).expect("sorted distinct terms");
            }
        }
        let fst = fb.into_inner().expect("in-memory fst");
        let mut singles = Vec::new();
        if n_single > 0 {
            singles.extend_from_slice(&((s_index.len() / 16) as u32).to_le_bytes());
            singles.extend_from_slice(&(n_single as u32).to_le_bytes());
            singles.extend_from_slice(&s_index);
            singles.extend_from_slice(&s_data);
        }

        let mut out = Vec::with_capacity(HEADER + fst.len() + singles.len() + posts.len() + 16);
        out.extend_from_slice(&MAGIC.to_le_bytes());
        out.extend_from_slice(&n_rows.to_le_bytes());
        out.extend_from_slice(&(fst.len() as u64).to_le_bytes());
        out.extend_from_slice(&(singles.len() as u64).to_le_bytes());
        for sec in [&fst, &singles] {
            out.extend_from_slice(sec);
            while out.len() % 8 != 0 {
                out.push(0);
            }
        }
        out.extend_from_slice(&posts);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(rows: &[(&str, u16)]) -> OpenChunk {
        let mut oc = OpenChunk::default();
        for &(t, r) in rows {
            oc.add(t.as_bytes(), r);
        }
        oc
    }

    #[test]
    fn absorb_matches_sequential_build() {
        let all = [("a", 0), ("b", 0), ("a", 1), ("c", 2), ("a", 3), ("b", 3), ("d", 3), ("c", 4), ("e", 5)];
        let whole = build(&all);
        let mut left = build(&all[..3]);
        left.n = 2;
        let mut right = build(&all[3..]);
        right.n = 4;
        let joined = OpenChunk::join(vec![build(&all[..3]), build(&all[3..5]), build(&all[5..])], 2);
        assert_eq!(joined.approx_bytes(), whole.approx_bytes());
        assert_eq!(joined.encode(6), whole.encode(6));
        left.absorb(right);
        assert_eq!(left.n, 6);
        assert_eq!(left.approx_bytes(), whole.approx_bytes());
        assert_eq!(left.encode(6), whole.encode(6));
        for t in ["a", "b", "c", "d", "e", "f"] {
            assert_eq!(left.get(t), whole.get(t), "{t}");
        }
    }
}
