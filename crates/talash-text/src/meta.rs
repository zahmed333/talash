//! Metadata blobs. Each covers a range `(lo, hi]` of flush sequence numbers:
//! a flush writes `m{hi}` with `lo = hi - 1`; compaction merges a run of
//! consecutive blobs into `r{lo}{hi}`. A blob holds everything appended in its
//! range plus the state that is replaced rather than appended (open blocks,
//! sealed index chunks) as of `hi`. Merging is concatenation, so a merged
//! blob is byte-for-byte what the deltas would have produced together.
//!
//! Layout (little-endian): header, then sections of `from u32 | k u32 | k
//! records` for messages, threads, list nodes and shared-thread pairs; body
//! blocks; sealed index chunks; tail blobs; open blocks.

use talash_types::Result;

use crate::codec::{corrupt, R, W};

const MAGIC: u32 = 0x324d_4c54; // "TLM2"
const VERSION: u32 = 2;

/// A sealed body block: where it lives in body blob `b{body}`.
#[derive(Clone, Copy)]
pub(crate) struct BlockRec {
    pub id: u32,
    pub body: u32,
    pub off: u64,
    pub clen: u32,
    pub ulen: u32,
}

/// Raw bytes of an open block, at `off` in tail blob `t{seq}`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Frag {
    pub seq: u32,
    pub off: u64,
    pub len: u32,
}

/// An open block: its bytes are its fragments, in order.
#[derive(Clone)]
pub(crate) struct OpenRec {
    pub block: u32,
    pub thread: u32,
    pub frags: Vec<Frag>,
}

#[derive(Default)]
pub(crate) struct Meta {
    pub seed: u64,
    pub chunk_size: u32,
    pub lo: u32,
    pub hi: u32,

    pub msg_from: u32,
    pub hashes: Vec<u128>,
    pub lens: Vec<u32>,
    pub locs: Vec<u64>,
    /// First thread of each message, without the shared flag.
    pub firsts: Vec<u32>,
    pub thread_from: u32,
    pub threads: Vec<u128>,
    pub node_from: u32,
    pub nodes: Vec<(u32, u32)>,
    pub shared_from: u32,
    pub shared: Vec<(u32, u32)>,

    /// Block count before and after this range, and the blocks sealed in it.
    pub block_from: u32,
    pub n_blocks: u32,
    pub sealed: Vec<BlockRec>,

    /// Index chunks with a durable blob as of `hi`: `0..chunk_prefix` plus
    /// `chunk_extra` (built out of order by jobs).
    pub chunk_prefix: u32,
    pub chunk_extra: Vec<u32>,
    /// (seq, length) of the tail blobs `open` points into.
    pub tails: Vec<(u32, u64)>,
    pub open: Vec<OpenRec>,
}

fn len32(n: usize) -> u32 {
    // Every count here is bounded by u32 ids checked at insert time.
    n as u32
}

impl Meta {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = W(Vec::with_capacity(64 + self.hashes.len() * 32 + self.nodes.len() * 8 + self.sealed.len() * 24));
        w.u32(MAGIC);
        w.u32(VERSION);
        w.u64(self.seed);
        w.u32(self.chunk_size);
        w.u32(self.lo);
        w.u32(self.hi);

        w.u32(self.msg_from);
        w.u32(len32(self.hashes.len()));
        self.hashes.iter().for_each(|&h| w.u128(h));
        self.lens.iter().for_each(|&l| w.u32(l));
        self.locs.iter().for_each(|&l| w.u64(l));
        self.firsts.iter().for_each(|&t| w.u32(t));
        w.u32(self.thread_from);
        w.u32(len32(self.threads.len()));
        self.threads.iter().for_each(|&t| w.u128(t));
        w.u32(self.node_from);
        w.u32(len32(self.nodes.len()));
        for &(p, m) in &self.nodes {
            w.u32(p);
            w.u32(m);
        }
        w.u32(self.shared_from);
        w.u32(len32(self.shared.len()));
        for &(m, t) in &self.shared {
            w.u32(m);
            w.u32(t);
        }

        w.u32(self.block_from);
        w.u32(self.n_blocks);
        w.u32(len32(self.sealed.len()));
        for b in &self.sealed {
            w.u32(b.id);
            w.u32(b.body);
            w.u64(b.off);
            w.u32(b.clen);
            w.u32(b.ulen);
        }

        w.u32(self.chunk_prefix);
        w.u32(len32(self.chunk_extra.len()));
        self.chunk_extra.iter().for_each(|&c| w.u32(c));
        w.u32(len32(self.tails.len()));
        for &(s, l) in &self.tails {
            w.u32(s);
            w.u64(l);
        }
        w.u32(len32(self.open.len()));
        for o in &self.open {
            w.u32(o.block);
            w.u32(o.thread);
            w.u32(len32(o.frags.len()));
            for f in &o.frags {
                w.u32(f.seq);
                w.u64(f.off);
                w.u32(f.len);
            }
        }
        w.0
    }

    /// Parse and check the structure; references are checked when applied.
    pub fn decode(b: &[u8]) -> Result<Meta> {
        let mut r = R::new(b);
        if r.u32()? != MAGIC || r.u32()? != VERSION {
            return Err(corrupt("metadata header"));
        }
        let mut m = Meta { seed: r.u64()?, chunk_size: r.u32()?, lo: r.u32()?, hi: r.u32()?, ..Meta::default() };
        if m.lo >= m.hi || m.chunk_size == 0 || m.chunk_size > 1 << 16 {
            return Err(corrupt("metadata sequence"));
        }
        m.msg_from = r.u32()?;
        let k = r.count(32)?;
        m.hashes = (0..k).map(|_| r.u128()).collect::<Result<_>>()?;
        m.lens = (0..k).map(|_| r.u32()).collect::<Result<_>>()?;
        m.locs = (0..k).map(|_| r.u64()).collect::<Result<_>>()?;
        m.firsts = (0..k).map(|_| r.u32()).collect::<Result<_>>()?;
        m.thread_from = r.u32()?;
        let k = r.count(16)?;
        m.threads = (0..k).map(|_| r.u128()).collect::<Result<_>>()?;
        m.node_from = r.u32()?;
        let k = r.count(8)?;
        m.nodes = (0..k).map(|_| Ok((r.u32()?, r.u32()?))).collect::<Result<_>>()?;
        m.shared_from = r.u32()?;
        let k = r.count(8)?;
        m.shared = (0..k).map(|_| Ok((r.u32()?, r.u32()?))).collect::<Result<_>>()?;

        m.block_from = r.u32()?;
        m.n_blocks = r.u32()?;
        if m.n_blocks < m.block_from {
            return Err(corrupt("block count"));
        }
        let k = r.count(24)?;
        m.sealed = (0..k)
            .map(|_| Ok(BlockRec { id: r.u32()?, body: r.u32()?, off: r.u64()?, clen: r.u32()?, ulen: r.u32()? }))
            .collect::<Result<_>>()?;

        m.chunk_prefix = r.u32()?;
        let k = r.count(4)?;
        m.chunk_extra = (0..k).map(|_| r.u32()).collect::<Result<_>>()?;
        let k = r.count(12)?;
        m.tails = (0..k).map(|_| Ok((r.u32()?, r.u64()?))).collect::<Result<_>>()?;
        if m.tails.iter().any(|t| t.0 == 0 || t.0 > m.hi) {
            return Err(corrupt("tail blob"));
        }
        let k = r.count(12)?;
        m.open = Vec::with_capacity(k);
        for _ in 0..k {
            let (block, thread) = (r.u32()?, r.u32()?);
            let nf = r.count(16)?;
            let frags = (0..nf).map(|_| Ok(Frag { seq: r.u32()?, off: r.u64()?, len: r.u32()? })).collect::<Result<_>>()?;
            m.open.push(OpenRec { block, thread, frags });
        }
        if !r.done() {
            return Err(corrupt("metadata trailing bytes"));
        }
        Ok(m)
    }

    /// `self` followed by `b`, which must start where `self` ends.
    pub fn merge(mut self, b: Meta) -> Result<Meta> {
        let cont = b.lo == self.hi
            && b.seed == self.seed
            && b.chunk_size == self.chunk_size
            && b.msg_from as usize == self.msg_from as usize + self.hashes.len()
            && b.thread_from as usize == self.thread_from as usize + self.threads.len()
            && b.node_from as usize == self.node_from as usize + self.nodes.len()
            && b.shared_from as usize == self.shared_from as usize + self.shared.len()
            && b.block_from == self.n_blocks;
        if !cont {
            return Err(corrupt("metadata merge continuity"));
        }
        self.hi = b.hi;
        self.hashes.extend(b.hashes);
        self.lens.extend(b.lens);
        self.locs.extend(b.locs);
        self.firsts.extend(b.firsts);
        self.threads.extend(b.threads);
        self.nodes.extend(b.nodes);
        self.shared.extend(b.shared);
        self.n_blocks = b.n_blocks;
        self.sealed.extend(b.sealed);
        self.chunk_prefix = b.chunk_prefix;
        self.chunk_extra = b.chunk_extra;
        self.tails = b.tails;
        self.open = b.open;
        Ok(self)
    }
}
