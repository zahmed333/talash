//! Message storage and full-text search for one project.
//!
//! * Bodies are content-addressed (`hash128_seed` with a per-store seed) and
//!   stored once, in LZ4 blocks of about `Config::block_size` bytes. Each
//!   recently active thread appends to its own open block, so a trace load
//!   decompresses a few blocks instead of one per message.
//! * A message list is a path in a prefix tree, so a call whose input extends
//!   an earlier input costs one node per new message.
//! * The search index is chunked by message id; a posting is one `bits`
//!   container of chunk-local ids, found through one `fst` lookup per chunk
//!   (terms in a single message use a cheaper sorted table; see `index`).
//!
//! Slow work is kept off `put_list` and `flush`:
//! * A full index chunk is frozen (its term map moved aside, still searched)
//!   and built by a job from `take_job`. At most `max_frozen_chunks` wait;
//!   past that the oldest is built inline, and until the host first calls
//!   `take_job` every chunk is, so memory stays bounded either way.
//! * `flush` writes only what changed: new metadata, newly sealed body
//!   blocks, and the bytes appended to open blocks since the last flush. The
//!   term map of the unbuilt chunks is not persisted; `open` rebuilds it from
//!   the stored bodies.
//! * Metadata deltas are merged (a job, or inline once there are too many),
//!   so their count stays bounded.
//!
//! Blobs under `prefix/`:
//! `m{hi}` metadata for flush `hi`, `r{lo}{hi}` metadata merged from flushes
//! `lo+1..=hi` (see `meta`), `b{seq}` body blocks sealed before flush `seq`,
//! `t{seq}` raw bytes appended to open blocks before flush `seq`, `c{n}`
//! index chunk n.
//!
//! Limits: below 2^32 - 1 messages, nodes and blocks, 2^31 - 1 threads, and a
//! single message below 4 GiB; exceeding them panics in `put_list`. A message
//! of at least `block_size` bytes gets a block of its own.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtOrd};
use std::sync::{Arc, Mutex, OnceLock};

use hashbrown::HashMap;
use talash_types::store::AlignedBuf;
use talash_types::{
    util, Blob, BlobStore, Error, Id, ListRef, MsgId, Result, Stats, TextDone, TextJob, TextStore,
};

mod codec;
mod index;
mod meta;
mod paged;

use codec::corrupt;
use index::{Chunk, OpenChunk};
use meta::{BlockRec, Frag, Meta, OpenRec};
use paged::{ChunkCol, Paged, Sharded};

/// Tuning knobs. `chunk_size` is fixed when a store is created; reopening
/// keeps the stored value whatever the config says.
#[derive(Clone, Debug)]
pub struct Config {
    /// Uncompressed bytes at which an open body block is sealed.
    pub block_size: usize,
    /// Messages per index chunk, 1..=65,536.
    pub chunk_size: u32,
    /// Decompressed blocks cached for `get`.
    pub cache_blocks: usize,
    /// Most open body blocks (one per recently active thread); past it the
    /// least recently used is sealed. 1 means one block shared by all threads.
    pub open_blocks: usize,
    /// Budget for uncompressed bytes in open blocks; past it the largest is
    /// sealed. Sealing the largest rather than the oldest keeps blocks big
    /// when many threads interleave. This is per store, i.e. per project.
    pub open_bytes: usize,
    /// Full index chunks kept in memory (searchable) waiting for a job to
    /// build them. Past it `put_list` builds the oldest inline; 0 always
    /// builds inline, as does a store whose host has not yet called
    /// `take_job`. `open` re-tokenizes the messages of every unbuilt chunk.
    pub max_frozen_chunks: usize,
    /// Metadata blobs before a merge is offered as a job. At twice this,
    /// `flush` merges inline.
    pub max_meta_blobs: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            block_size: 64 << 10,
            chunk_size: 1 << 16,
            cache_blocks: 8,
            open_blocks: 256,
            open_bytes: 1 << 20,
            max_frozen_chunks: 2,
            max_meta_blobs: 16,
        }
    }
}

const ROOT: u32 = u32::MAX;
const NONE: u32 = u32::MAX;
/// Set in `thread_of` when a message belongs to several threads; the rest
/// of the value is then its index in `multi`.
const SHARED: u32 = 1 << 31;
/// `Block::src` values other than a `body_blobs` index.
const PENDING: u32 = u32::MAX;
const OPEN: u32 = u32::MAX - 1;
const MISSING: u32 = u32::MAX - 2;
/// Most tail blobs open blocks may point into; past it the blocks holding
/// bytes in the oldest are rewritten whole (from memory) so it can go.
const TAIL_MAX: usize = 8;
const MAX_FRAGS: usize = 1024;
/// Capacity of a page of compressed blocks awaiting a flush.
const PENDING_PAGE: usize = 1 << 20;

static NEXT_UID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy)]
struct Node {
    parent: u32,
    msg: MsgId,
}

/// A child-map entry. Keyed by (parent, body hash) rather than (parent, msg)
/// so a known message costs one probe here and none in `by_hash`.
#[derive(Clone, Copy)]
struct Child {
    h: u128,
    parent: u32,
    node: u32,
    msg: MsgId,
}

#[inline]
fn child_hash(parent: u32, h: u128) -> u64 {
    (h as u64) ^ (parent as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

#[inline]
fn msg_hash(h: u128) -> u64 {
    (h >> 64) as u64
}

/// `b[off..off + len]`, without overflow on corrupt offsets.
fn range(b: &[u8], off: u64, len: u32) -> Option<&[u8]> {
    let a = usize::try_from(off).ok()?;
    b.get(a..a.checked_add(len as usize)?)
}

/// LZ4 expands at most ~255x, so a larger stored size is corrupt; checking
/// first avoids huge allocations from a damaged length.
fn plausible(clen: u32, ulen: u32) -> bool {
    ulen as u64 <= clen as u64 * 255 + 16
}

/// A put that also succeeds if an identical blob is already there: an
/// abandoned job and the store may race to write the same chunk.
fn put_or_same(store: &dyn BlobStore, name: &str, data: &[u8]) -> Result<()> {
    match store.put(name, data) {
        Ok(()) => Ok(()),
        Err(e) => match store.get(name) {
            Ok(b) if b.bytes() == data => Ok(()),
            _ => Err(e),
        },
    }
}

#[derive(Clone, Copy)]
struct Block {
    /// A `body_blobs` index, `PENDING`, `OPEN` or `MISSING`.
    src: u32,
    clen: u32,
    ulen: u32,
    /// Offset in the blob; for a pending block `page << 32 | offset`; for an
    /// open block, its slot.
    off: u64,
}

struct OpenBlock {
    block: u32,
    thread: u32,
    stamp: u64,
    buf: Vec<u8>,
    /// Where `buf[..saved]` is persisted, as of the last flush.
    frags: Vec<Frag>,
    saved: usize,
}

struct BodyBlob {
    name: String,
    blob: OnceLock<Arc<dyn Blob>>,
}

#[derive(Default)]
struct Cache {
    /// Most recently used first.
    slots: Vec<(u32, Vec<u8>)>,
}

/// Lengths of the append-only state at the last flush.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Counts {
    msgs: usize,
    threads: usize,
    nodes: usize,
    shared: usize,
    blocks: usize,
}

/// One index chunk.
enum Slot {
    /// Built; `written` once its blob is durable.
    Sealed { chunk: Chunk, written: bool },
    /// Full but not built. `job` is the token of the outstanding build job;
    /// the job holds a clone, so a count of 1 means it was dropped.
    Frozen { oc: Arc<OpenChunk>, job: Option<Arc<()>> },
}

/// One metadata blob in the chain that `open` replays.
#[derive(Clone, Copy)]
struct Link {
    lo: u32,
    hi: u32,
    size: u64,
}

struct Compacting {
    tok: Arc<()>,
    lo: u32,
    hi: u32,
}

/// What a job returns, boxed as `TextDone`.
struct Done {
    uid: u64,
    kind: DoneKind,
}

enum DoneKind {
    Seal { k: usize, tok: Arc<()>, res: Result<Chunk> },
    Compact { tok: Arc<()>, lo: u32, hi: u32, res: Result<u64> },
    Cleanup,
}

pub struct Store {
    store: Arc<dyn BlobStore>,
    dir: String,
    seed: u64,
    cfg: Config,
    uid: u64,
    /// Cleared on drop, so a late job does not write for a store that is gone.
    alive: Arc<AtomicBool>,

    hashes: Paged<u128>,
    lens: Paged<u32>,
    /// `block << 32 | offset in block`.
    loc: Paged<u64>,
    /// Thread index of each message, or `SHARED | i` if it is in several
    /// threads, listed at `multi[i]`.
    thread_of: ChunkCol,
    by_hash: Sharded<u32>,

    /// Thread index -> id; index 0 is "no thread".
    threads: Paged<Id>,
    thread_idx: Sharded<(Id, u32)>,
    /// Thread index -> slot in `open`, or NONE.
    thread_open: Paged<u32>,
    /// (first thread, other threads) of each message in several threads. A
    /// direct index rather than a map: search visits it once per posting.
    multi: Paged<(u32, Vec<u32>)>,
    shared_set: Sharded<u64>,
    /// Every (msg, thread index) added to `shared`, in order, for persistence.
    shared_log: Paged<(MsgId, u32)>,

    nodes: Paged<Node>,
    children: Sharded<Child>,

    blocks: Vec<Block>,
    /// Blocks sealed since the last flush.
    sealed_log: Vec<u32>,
    body_blobs: Vec<BodyBlob>,
    /// Body blob seq -> `body_blobs` index.
    body_idx: HashMap<u32, u32>,
    /// Compressed blocks sealed since the last flush, in pages that never grow.
    pending: Vec<Vec<u8>>,
    open: Vec<OpenBlock>,
    spare: Vec<Vec<u8>>,
    stamp: u64,
    sealed_bytes: u64,
    cache: Mutex<Cache>,

    slots: Vec<Slot>,
    /// Indexes of frozen slots, oldest first.
    frozen: VecDeque<usize>,
    open_chunk: OpenChunk,
    tok_buf: String,
    /// A slot was sealed since the last flush.
    chunks_changed: bool,
    /// The host has called `take_job`; until then chunks are built at once,
    /// since holding them for jobs nobody takes only costs memory.
    jobs_seen: bool,

    seq: u32,
    flushed: Counts,
    /// (seq, length) of the tail blobs open blocks point into.
    tails: Vec<(u32, u64)>,
    /// Uncompressed bytes in open blocks.
    open_total: usize,

    chain: Vec<Link>,
    compacting: Option<Compacting>,
    /// Superseded metadata blobs, deleted by the next cleanup job.
    garbage: Vec<String>,
    /// Frozen term maps replaced by built chunks, freed by a cleanup job so
    /// the many small frees do not land on the caller's thread.
    trash: Vec<Arc<OpenChunk>>,
}

impl Drop for Store {
    fn drop(&mut self) {
        self.alive.store(false, AtOrd::Release);
    }
}

impl Store {
    pub fn open_with(store: Arc<dyn BlobStore>, prefix: &str, cfg: Config) -> Result<Store> {
        if cfg.block_size == 0 || cfg.block_size >= u32::MAX as usize || cfg.chunk_size == 0 || cfg.chunk_size > 1 << 16 {
            return Err(Error::Invalid("talash-text: block_size must be in 1..4 GiB and chunk_size in 1..=65536".into()));
        }
        let dir = if prefix.is_empty() || prefix.ends_with('/') { prefix.to_string() } else { format!("{prefix}/") };
        let seed = util::mix64(util::hash64(prefix.as_bytes()) ^ 0x7472_6163_656c_616b);
        let cs = cfg.chunk_size as usize;
        let mut s = Store {
            store,
            dir,
            seed,
            cfg,
            uid: NEXT_UID.fetch_add(1, AtOrd::Relaxed),
            alive: Arc::new(AtomicBool::new(true)),
            hashes: Paged::default(),
            lens: Paged::default(),
            loc: Paged::default(),
            thread_of: ChunkCol::new(cs),
            by_hash: Sharded::default(),
            threads: Paged::default(),
            thread_idx: Sharded::default(),
            thread_open: Paged::default(),
            multi: Paged::default(),
            shared_set: Sharded::default(),
            shared_log: Paged::default(),
            nodes: Paged::default(),
            children: Sharded::default(),
            blocks: Vec::new(),
            sealed_log: Vec::new(),
            body_blobs: Vec::new(),
            body_idx: HashMap::new(),
            pending: Vec::new(),
            open: Vec::new(),
            spare: Vec::new(),
            stamp: 0,
            sealed_bytes: 0,
            cache: Mutex::new(Cache::default()),
            slots: Vec::new(),
            frozen: VecDeque::new(),
            open_chunk: OpenChunk::default(),
            tok_buf: String::new(),
            chunks_changed: false,
            jobs_seen: false,
            seq: 0,
            flushed: Counts::default(),
            tails: Vec::new(),
            open_total: 0,
            chain: Vec::new(),
            compacting: None,
            garbage: Vec::new(),
            trash: Vec::new(),
        };
        s.threads.push(0);
        s.thread_open.push(NONE);
        s.flushed = s.counts();
        s.recover()?;
        Ok(s)
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    /// Number of distinct messages stored.
    pub fn msg_count(&self) -> usize {
        self.hashes.len()
    }

    /// Number of prefix-tree nodes.
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    fn counts(&self) -> Counts {
        Counts {
            msgs: self.hashes.len(),
            threads: self.threads.len(),
            nodes: self.nodes.len(),
            shared: self.shared_log.len(),
            blocks: self.blocks.len(),
        }
    }

    fn push_thread(&mut self, thread: Id) -> u32 {
        let i = self.threads.len() as u32;
        self.threads.push(thread);
        self.thread_idx.insert_unique(util::id_hash(thread), (thread, i), |e| util::id_hash(e.0));
        self.thread_open.push(NONE);
        i
    }

    fn find_thread(&self, thread: Id) -> Option<u32> {
        self.thread_idx.find(util::id_hash(thread), |e| e.0 == thread).map(|e| e.1)
    }

    fn intern_thread(&mut self, thread: Id) -> u32 {
        if thread == 0 {
            return 0;
        }
        if let Some(i) = self.find_thread(thread) {
            return i;
        }
        assert!(self.threads.len() < SHARED as usize, "talash-text: too many threads");
        self.push_thread(thread)
    }

    fn add_shared(&mut self, msg: MsgId, t: u32) {
        let key = ((msg as u64) << 32) | t as u64;
        let hk = util::mix64(key);
        if self.shared_set.find(hk, |&k| k == key).is_some() {
            return;
        }
        self.shared_set.insert_unique(hk, key, |&k| util::mix64(k));
        self.shared_log.push((msg, t));
        let f = self.thread_of[msg as usize];
        if f & SHARED != 0 {
            self.multi[(f & !SHARED) as usize].1.push(t);
        } else {
            let i = self.multi.len();
            assert!(i < SHARED as usize, "talash-text: too many shared messages");
            self.multi.push((f, vec![t]));
            self.thread_of[msg as usize] = SHARED | i as u32;
        }
    }

    /// The first thread a message was stored under.
    fn first_thread(&self, msg: MsgId) -> u32 {
        let f = self.thread_of[msg as usize];
        if f & SHARED == 0 { f } else { self.multi[(f & !SHARED) as usize].0 }
    }

    /// Id of the body with hash `h`, storing and indexing it if new.
    fn intern_msg(&mut self, body: &str, h: u128, t: u32) -> MsgId {
        let hashes = &self.hashes;
        if let Some(&id) = self.by_hash.find(msg_hash(h), |&i| hashes[i as usize] == h) {
            return id;
        }
        let b = body.as_bytes();
        let id = self.hashes.len();
        assert!(id < u32::MAX as usize, "talash-text: too many messages");
        assert!(b.len() < u32::MAX as usize, "talash-text: message too large");
        let id = id as u32;
        let loc = self.append_body(b, t);
        self.hashes.push(h);
        self.lens.push(b.len() as u32);
        self.loc.push(loc);
        self.thread_of.push(t);
        let hashes = &self.hashes;
        self.by_hash.insert_unique(msg_hash(h), id, |&i| msg_hash(hashes[i as usize]));

        let local = self.open_chunk.n as u16;
        let mut buf = std::mem::take(&mut self.tok_buf);
        let oc = &mut self.open_chunk;
        util::for_each_token(body, &mut buf, |tok| oc.add(tok.as_bytes(), local));
        self.tok_buf = buf;
        oc.n += 1;
        if oc.n == self.cfg.chunk_size {
            self.freeze();
        }
        id
    }

    /// Move the full open chunk aside, to be built by a job (or inline once
    /// too many wait).
    fn freeze(&mut self) {
        let oc = std::mem::take(&mut self.open_chunk);
        self.slots.push(Slot::Frozen { oc: Arc::new(oc), job: None });
        self.frozen.push_back(self.slots.len() - 1);
        self.enforce_frozen_limit(if self.jobs_seen { self.cfg.max_frozen_chunks } else { 0 });
    }

    fn enforce_frozen_limit(&mut self, limit: usize) {
        while self.frozen.len() > limit {
            let k = self.frozen[0];
            self.seal_inline(k);
        }
    }

    /// Build frozen chunk `k` here; its blob is written by the next flush.
    fn seal_inline(&mut self, k: usize) {
        let Some(Slot::Frozen { oc, .. }) = self.slots.get(k) else { return };
        let bytes = oc.encode(self.cfg.chunk_size);
        // Freshly encoded, so parsing cannot fail.
        let chunk = Chunk::parse(Arc::new(AlignedBuf::from_bytes(&bytes)), self.cfg.chunk_size, false).expect("own chunk");
        self.slots[k] = Slot::Sealed { chunk, written: false };
        self.frozen.retain(|&i| i != k);
        self.chunks_changed = true;
    }

    fn new_block(&mut self, blk: Block) -> u32 {
        let id = self.blocks.len();
        assert!(id < MISSING as usize, "talash-text: too many blocks");
        self.blocks.push(blk);
        id as u32
    }

    /// Store a body in thread `t`'s open block; returns its location.
    fn append_body(&mut self, b: &[u8], t: u32) -> u64 {
        if b.len() >= self.cfg.block_size {
            let (off, clen) = self.compress_pending(b);
            let id = self.new_block(Block { src: PENDING, clen, ulen: b.len() as u32, off });
            self.sealed_log.push(id);
            return (id as u64) << 32;
        }
        // With a single open block every thread shares it.
        let t = if self.cfg.open_blocks <= 1 { 0 } else { t };
        let mut slot = self.thread_open[t as usize];
        if slot != NONE && self.open[slot as usize].buf.len() + b.len() > self.cfg.block_size {
            self.seal_slot(slot as usize);
            slot = NONE;
        }
        if slot == NONE {
            slot = self.open_block(t);
        }
        self.stamp += 1;
        let ob = &mut self.open[slot as usize];
        let off = ob.buf.len();
        ob.buf.extend_from_slice(b);
        ob.stamp = self.stamp;
        let (block, full) = (ob.block, ob.buf.len() >= self.cfg.block_size);
        self.blocks[block as usize].ulen = ob.buf.len() as u32;
        self.open_total += b.len();
        if full {
            self.seal_slot(slot as usize);
        }
        while self.open_total > self.cfg.open_bytes && !self.open.is_empty() {
            let big = (0..self.open.len()).max_by_key(|&i| self.open[i].buf.len()).unwrap();
            self.seal_slot(big);
        }
        ((block as u64) << 32) | off as u64
    }

    fn open_block(&mut self, t: u32) -> u32 {
        if self.open.len() >= self.cfg.open_blocks.max(1) {
            let lru = (0..self.open.len()).min_by_key(|&i| self.open[i].stamp).unwrap();
            self.seal_slot(lru);
        }
        let slot = self.open.len() as u32;
        let block = self.new_block(Block { src: OPEN, clen: 0, ulen: 0, off: slot as u64 });
        let buf = self.spare.pop().unwrap_or_default();
        self.open.push(OpenBlock { block, thread: t, stamp: self.stamp, buf, frags: Vec::new(), saved: 0 });
        self.thread_open[t as usize] = slot;
        slot
    }

    fn compress_pending(&mut self, b: &[u8]) -> (u64, u32) {
        let max = lz4_flex::block::get_maximum_output_size(b.len());
        if self.pending.last().is_none_or(|p| p.capacity() - p.len() < max) {
            self.pending.push(Vec::with_capacity(max.max(PENDING_PAGE)));
        }
        let page = self.pending.len() - 1;
        let p = &mut self.pending[page];
        let at = p.len();
        p.resize(at + max, 0);
        let n = lz4_flex::block::compress_into(b, &mut p[at..]).expect("sized output");
        p.truncate(at + n);
        self.sealed_bytes += n as u64;
        (((page as u64) << 32) | at as u64, n as u32)
    }

    fn seal_slot(&mut self, slot: usize) {
        let mut ob = self.open.swap_remove(slot);
        self.open_total -= ob.buf.len();
        let (off, clen) = self.compress_pending(&ob.buf);
        self.blocks[ob.block as usize] = Block { src: PENDING, clen, ulen: ob.buf.len() as u32, off };
        self.sealed_log.push(ob.block);
        self.thread_open[ob.thread as usize] = NONE;
        if let Some(moved) = self.open.get(slot) {
            self.thread_open[moved.thread as usize] = slot as u32;
            self.blocks[moved.block as usize].off = slot as u64;
        }
        if self.spare.len() < 4 {
            ob.buf.clear();
            self.spare.push(ob.buf);
        }
    }

    fn body_blob(&self, i: usize) -> Result<&Arc<dyn Blob>> {
        let slot = self.body_blobs.get(i).ok_or_else(|| corrupt("body blob index"))?;
        if let Some(b) = slot.blob.get() {
            return Ok(b);
        }
        let b = self.store.get(&slot.name)?;
        let _ = slot.blob.set(b);
        Ok(slot.blob.get().unwrap())
    }

    fn block_src(&self, blk: &Block) -> Result<&[u8]> {
        if blk.src == PENDING {
            let page = self.pending.get((blk.off >> 32) as usize).ok_or_else(|| corrupt("pending page"))?;
            return range(page, blk.off & 0xffff_ffff, blk.clen).ok_or_else(|| corrupt("pending block range"));
        }
        let bytes = self.body_blob(blk.src as usize)?.bytes();
        range(bytes, blk.off, blk.clen).ok_or_else(|| corrupt("body block range"))
    }

    fn decompress_into(&self, blk: &Block, buf: &mut Vec<u8>) -> Result<()> {
        let src = self.block_src(blk)?;
        if !plausible(blk.clen, blk.ulen) {
            return Err(corrupt("body block size"));
        }
        buf.clear();
        buf.resize(blk.ulen as usize, 0);
        match lz4_flex::block::decompress_into(src, buf) {
            Ok(n) if n == buf.len() => Ok(()),
            _ => Err(corrupt("body block")),
        }
    }

    fn blob_name(&self, kind: char, n: u32) -> String {
        format!("{}{kind}{n:010}", self.dir)
    }

    fn meta_name(&self, l: Link) -> String {
        meta_name(&self.dir, l.lo, l.hi)
    }

    /// Index messages `from..to` as an open chunk whose rows start at `base`.
    /// Decompresses each block once, holding it only until its last message
    /// in the range; blocks interleave only while open, so this holds about
    /// `open_blocks` blocks at most.
    fn index_range(&self, from: usize, to: usize, base: usize) -> Result<OpenChunk> {
        let mut last: HashMap<u32, usize> = HashMap::new();
        for i in from..to {
            if self.lens[i] > 0 {
                last.insert((self.loc[i] >> 32) as u32, i);
            }
        }
        let mut bufs: HashMap<u32, Vec<u8>> = HashMap::new();
        let mut spare: Vec<Vec<u8>> = Vec::new();
        let mut oc = OpenChunk::default();
        let mut tok = String::new();
        for i in from..to {
            let local = (base + i - from) as u16;
            let len = self.lens[i] as usize;
            if len > 0 {
                let bi = (self.loc[i] >> 32) as u32;
                let a = self.loc[i] as u32 as usize;
                let blk = *self.blocks.get(bi as usize).ok_or_else(|| corrupt("message block"))?;
                let bytes: &[u8] = if blk.src == OPEN {
                    &self.open.get(blk.off as usize).ok_or_else(|| corrupt("open block"))?.buf
                } else {
                    if !bufs.contains_key(&bi) {
                        let mut v = spare.pop().unwrap_or_default();
                        self.decompress_into(&blk, &mut v)?;
                        bufs.insert(bi, v);
                    }
                    &bufs[&bi]
                };
                let body = bytes.get(a..a + len).ok_or_else(|| corrupt("message range"))?;
                let s = std::str::from_utf8(body).map_err(|_| corrupt("message text"))?;
                util::for_each_token(s, &mut tok, |t| oc.add(t.as_bytes(), local));
                if last.get(&bi) == Some(&i) {
                    if let Some(v) = bufs.remove(&bi) {
                        spare.push(v);
                    }
                }
            }
            oc.n += 1;
        }
        Ok(oc)
    }

    /// `index_range` split across threads; the parts are joined in order.
    fn index_range_par(&self, from: usize, to: usize) -> Result<OpenChunk> {
        let n = to - from;
        let par = std::thread::available_parallelism().map_or(1, |p| p.get()).min(8);
        // Below a few thousand messages threads cost more than they save.
        let parts = par.min(n / 2048).max(1);
        if parts == 1 {
            return self.index_range(from, to, 0);
        }
        let bounds: Vec<usize> = (0..=parts).map(|p| from + n * p / parts).collect();
        let bounds = &bounds;
        let built: Vec<Result<OpenChunk>> = std::thread::scope(|sc| {
            let hs: Vec<_> =
                (0..parts).map(|p| sc.spawn(move || self.index_range(bounds[p], bounds[p + 1], bounds[p] - from))).collect();
            hs.into_iter().map(|h| h.join().unwrap_or_else(|_| Err(corrupt("index rebuild")))).collect()
        });
        let parts = built.into_iter().collect::<Result<Vec<_>>>()?;
        Ok(OpenChunk::join(parts, par))
    }

    // ---- persistence ----

    fn recover(&mut self) -> Result<()> {
        let names = self.store.list(&self.dir)?;
        let mut cands: Vec<(u32, u32, &str)> = Vec::new();
        for name in &names {
            let rest = &name[self.dir.len().min(name.len())..];
            let digits = |s: &str| s.bytes().all(|c| c.is_ascii_digit());
            if let Some(d) = rest.strip_prefix('m').filter(|d| d.len() == 10 && digits(d)) {
                let hi: u32 = d.parse().map_err(|_| corrupt("metadata name"))?;
                if hi > 0 {
                    cands.push((hi - 1, hi, name));
                }
            } else if let Some(d) = rest.strip_prefix('r').filter(|d| d.len() == 20 && digits(d)) {
                let (lo, hi): (u32, u32) = (
                    d[..10].parse().map_err(|_| corrupt("metadata name"))?,
                    d[10..].parse().map_err(|_| corrupt("metadata name"))?,
                );
                if lo < hi {
                    cands.push((lo, hi, name));
                }
            }
        }
        if cands.is_empty() {
            return Ok(());
        }
        let path = chain_path(&cands).ok_or_else(|| corrupt("metadata chain has a gap"))?;
        let mut last = None;
        for &i in &path {
            let (lo, hi, name) = cands[i];
            let blob = self.store.get(name)?;
            let m = Meta::decode(blob.bytes())?;
            if (m.lo, m.hi) != (lo, hi) {
                return Err(corrupt("metadata range"));
            }
            self.chain.push(Link { lo, hi, size: blob.bytes().len() as u64 });
            last = Some(self.apply(m, blob.bytes().len())?);
        }
        let Some(m) = last else { return Ok(()) };
        self.finish_recover(m)?;
        // Blobs off the chain are superseded by a merge that finished.
        for (i, c) in cands.iter().enumerate() {
            if !path.contains(&i) {
                let _ = self.store.delete(c.2);
            }
        }
        Ok(())
    }

    /// Apply one metadata blob, validating every reference. Returns the
    /// blob with its appended sections emptied.
    fn apply(&mut self, mut m: Meta, blob_len: usize) -> Result<Meta> {
        if m.lo != self.seq {
            return Err(corrupt("metadata sequence"));
        }
        if self.seq == 0 {
            self.seed = m.seed;
            self.cfg.chunk_size = m.chunk_size;
            self.thread_of.set_chunk_size(m.chunk_size as usize);
        } else if m.seed != self.seed || m.chunk_size != self.cfg.chunk_size {
            return Err(corrupt("metadata seed"));
        }
        self.seq = m.hi;
        let expect = |got: u32, want: usize| if got as usize == want { Ok(()) } else { Err(corrupt("metadata delta base")) };

        expect(m.msg_from, self.hashes.len())?;
        if self.hashes.len() + m.hashes.len() >= u32::MAX as usize {
            return Err(corrupt("message count"));
        }
        for i in 0..m.hashes.len() {
            self.hashes.push(m.hashes[i]);
            self.lens.push(m.lens[i]);
            self.loc.push(m.locs[i]);
        }
        expect(m.thread_from, self.threads.len())?;
        for &id in &m.threads {
            if id == 0 || self.find_thread(id).is_some() || self.threads.len() >= SHARED as usize {
                return Err(corrupt("thread id"));
            }
            self.push_thread(id);
        }
        for &t in &m.firsts {
            if t as usize >= self.threads.len() {
                return Err(corrupt("message thread"));
            }
            self.thread_of.push(t);
        }

        let n_msgs = self.hashes.len() as u64;
        expect(m.node_from, self.nodes.len())?;
        for &(parent, msg) in &m.nodes {
            if (parent != ROOT && parent as usize >= self.nodes.len()) || msg as u64 >= n_msgs || self.nodes.len() >= ROOT as usize {
                return Err(corrupt("tree node"));
            }
            self.nodes.push(Node { parent, msg });
        }
        expect(m.shared_from, self.shared_log.len())?;
        for &(msg, t) in &m.shared {
            if msg as u64 >= n_msgs || t == 0 || t as usize >= self.threads.len() {
                return Err(corrupt("shared thread"));
            }
            self.add_shared(msg, t);
        }

        expect(m.block_from, self.blocks.len())?;
        let n_blocks = m.n_blocks as usize;
        if n_blocks >= MISSING as usize || n_blocks > blob_len + self.blocks.len() {
            return Err(corrupt("block count"));
        }
        self.blocks.resize(n_blocks, Block { src: MISSING, clen: 0, ulen: 0, off: 0 });
        for b in &m.sealed {
            let id = b.id as usize;
            if id >= n_blocks || self.blocks[id].src != MISSING || !plausible(b.clen, b.ulen) || b.body == 0 || b.body > m.hi {
                return Err(corrupt("body block"));
            }
            let idx = match self.body_idx.get(&b.body) {
                Some(&i) => i,
                None => {
                    let i = self.body_blobs.len() as u32;
                    self.body_blobs.push(BodyBlob { name: self.blob_name('b', b.body), blob: OnceLock::new() });
                    self.body_idx.insert(b.body, i);
                    i
                }
            };
            self.blocks[id] = Block { src: idx, clen: b.clen, ulen: b.ulen, off: b.off };
        }
        m.hashes = Vec::new();
        m.lens = Vec::new();
        m.locs = Vec::new();
        m.firsts = Vec::new();
        m.threads = Vec::new();
        m.nodes = Vec::new();
        m.shared = Vec::new();
        m.sealed = Vec::new();
        Ok(m)
    }

    /// Restore open blocks, chunks and lookup tables after the last blob.
    fn finish_recover(&mut self, m: Meta) -> Result<()> {
        let mut tail_blobs: HashMap<u32, Arc<dyn Blob>> = HashMap::new();
        for &(seq, _) in &m.tails {
            tail_blobs.insert(seq, self.store.get(&self.blob_name('t', seq))?);
        }
        for o in &m.open {
            if o.frags.len() > MAX_FRAGS {
                return Err(corrupt("open block fragments"));
            }
            let mut buf = Vec::new();
            for f in &o.frags {
                let blob = tail_blobs.get(&f.seq).ok_or_else(|| corrupt("open block tail"))?;
                let src = range(blob.bytes(), f.off, f.len).ok_or_else(|| corrupt("tail block range"))?;
                buf.extend_from_slice(src);
            }
            let ok = buf.len() < u32::MAX as usize
                && (o.block as usize) < self.blocks.len()
                && self.blocks[o.block as usize].src == MISSING
                && (o.thread as usize) < self.threads.len()
                && self.thread_open[o.thread as usize] == NONE;
            if !ok {
                return Err(corrupt("open block record"));
            }
            let slot = self.open.len() as u32;
            self.blocks[o.block as usize] = Block { src: OPEN, clen: 0, ulen: buf.len() as u32, off: slot as u64 };
            self.thread_open[o.thread as usize] = slot;
            self.open_total += buf.len();
            let saved = buf.len();
            self.open.push(OpenBlock { block: o.block, thread: o.thread, stamp: 0, buf, frags: o.frags.clone(), saved });
        }
        drop(tail_blobs);
        let n = self.hashes.len();
        for i in 0..n {
            let (b, off) = ((self.loc[i] >> 32) as usize, self.loc[i] as u32 as u64);
            let ok = self.blocks.get(b).is_some_and(|blk| blk.src != MISSING && off + self.lens[i] as u64 <= blk.ulen as u64);
            if !ok {
                return Err(corrupt("message location"));
            }
        }
        self.sealed_bytes = self.blocks.iter().filter(|b| b.src < MISSING).map(|b| b.clen as u64).sum();
        self.tails = m.tails;

        let hashes = &self.hashes;
        self.by_hash.reserve(n, |&i| msg_hash(hashes[i as usize]));
        for i in 0..n as u32 {
            self.by_hash.insert_unique(msg_hash(hashes[i as usize]), i, |&j| msg_hash(hashes[j as usize]));
        }
        self.children.reserve(self.nodes.len(), |c| child_hash(c.parent, c.h));
        for i in 0..self.nodes.len() {
            let nd = self.nodes[i];
            let h = hashes[nd.msg as usize];
            let c = Child { h, parent: nd.parent, node: i as u32, msg: nd.msg };
            self.children.insert_unique(child_hash(nd.parent, h), c, |c| child_hash(c.parent, c.h));
        }

        // Index chunks: load the built ones, re-tokenize the rest.
        let cs = self.cfg.chunk_size as usize;
        let full = n / cs;
        let mut sealed = vec![false; full];
        if m.chunk_prefix as usize > full {
            return Err(corrupt("index chunk count"));
        }
        sealed[..m.chunk_prefix as usize].iter_mut().for_each(|s| *s = true);
        let mut prev = m.chunk_prefix as i64 - 1;
        for &c in &m.chunk_extra {
            if c as i64 <= prev || c as usize >= full {
                return Err(corrupt("index chunk list"));
            }
            sealed[c as usize] = true;
            prev = c as i64;
        }
        for (k, &done) in sealed.iter().enumerate() {
            let slot = if done {
                let blob = self.store.get(&self.blob_name('c', k as u32))?;
                Slot::Sealed { chunk: Chunk::parse(blob, self.cfg.chunk_size, true)?, written: true }
            } else {
                let oc = self.index_range_par(k * cs, (k + 1) * cs)?;
                self.frozen.push_back(k);
                Slot::Frozen { oc: Arc::new(oc), job: None }
            };
            self.slots.push(slot);
        }
        self.open_chunk = self.index_range_par(full * cs, n)?;
        self.seq = m.hi;
        self.flushed = self.counts();
        self.enforce_frozen_limit(self.cfg.max_frozen_chunks);
        Ok(())
    }

    /// The metadata delta for flush `seq`.
    fn delta(&self, seq: u32, page_base: &[u64], open: Vec<OpenRec>, tails: Vec<(u32, u64)>) -> Meta {
        let f = self.flushed;
        let mut prefix = 0;
        while matches!(self.slots.get(prefix), Some(Slot::Sealed { .. })) {
            prefix += 1;
        }
        let extra = (prefix..self.slots.len()).filter(|&k| matches!(self.slots[k], Slot::Sealed { .. })).map(|k| k as u32).collect();
        let sealed = self
            .sealed_log
            .iter()
            .map(|&id| {
                let b = &self.blocks[id as usize];
                let off = page_base[(b.off >> 32) as usize] + (b.off & 0xffff_ffff);
                BlockRec { id, body: seq, off, clen: b.clen, ulen: b.ulen }
            })
            .collect();
        Meta {
            seed: self.seed,
            chunk_size: self.cfg.chunk_size,
            lo: self.seq,
            hi: seq,
            msg_from: f.msgs as u32,
            hashes: self.hashes.iter_from(f.msgs).collect(),
            lens: self.lens.iter_from(f.msgs).collect(),
            locs: self.loc.iter_from(f.msgs).collect(),
            firsts: self.thread_of.iter_from(f.msgs).map(|t| if t & SHARED == 0 { t } else { self.multi[(t & !SHARED) as usize].0 }).collect(),
            thread_from: f.threads as u32,
            threads: self.threads.iter_from(f.threads).collect(),
            node_from: f.nodes as u32,
            nodes: self.nodes.iter_from(f.nodes).map(|n| (n.parent, n.msg)).collect(),
            shared_from: f.shared as u32,
            shared: self.shared_log.iter_from(f.shared).collect(),
            block_from: f.blocks as u32,
            n_blocks: self.blocks.len() as u32,
            sealed,
            chunk_prefix: prefix as u32,
            chunk_extra: extra,
            tails,
            open,
        }
    }

    /// Open-block records for flush `seq` and the bytes of tail blob `t{seq}`:
    /// each block adds only what was appended since the last flush.
    fn tail_images(&self, seq: u32) -> (Vec<OpenRec>, Vec<u8>) {
        let dirty = self.open.iter().any(|ob| ob.buf.len() > ob.saved);
        let mut live: Vec<u32> = self.open.iter().flat_map(|ob| ob.frags.iter().map(|f| f.seq)).collect();
        live.sort_unstable();
        live.dedup();
        let victim = if dirty && live.len() >= TAIL_MAX { live.first().copied() } else { None };
        let mut z = Vec::new();
        let mut recs = Vec::with_capacity(self.open.len());
        for ob in &self.open {
            let mut frags = ob.frags.clone();
            let mut from = ob.saved;
            if victim.is_some_and(|v| frags.iter().any(|f| f.seq == v)) {
                frags.clear();
                from = 0;
            }
            if ob.buf.len() > from {
                frags.push(Frag { seq, off: z.len() as u64, len: (ob.buf.len() - from) as u32 });
                z.extend_from_slice(&ob.buf[from..]);
            }
            recs.push(OpenRec { block: ob.block, thread: ob.thread, frags });
        }
        (recs, z)
    }

    /// Merge chain links `i..` inline.
    fn compact_inline(&mut self, i: usize) -> Result<()> {
        let links: Vec<Link> = self.chain[i..].to_vec();
        let inputs: Vec<(String, u32, u32)> = links.iter().map(|&l| (self.meta_name(l), l.lo, l.hi)).collect();
        let (lo, hi) = (links[0].lo, links[links.len() - 1].hi);
        let out = meta_name(&self.dir, lo, hi);
        let size = merge_blobs(&*self.store, &inputs, &out)?;
        self.chain.truncate(i);
        self.chain.push(Link { lo, hi, size });
        for (name, _, _) in inputs {
            let _ = self.store.delete(&name);
        }
        Ok(())
    }

    /// Clear jobs whose closure and result were both dropped, so the work is
    /// offered again.
    fn reap(&mut self) {
        if self.compacting.as_ref().is_some_and(|c| Arc::strong_count(&c.tok) == 1) {
            self.compacting = None;
        }
        for &k in &self.frozen {
            if let Some(Slot::Frozen { job, .. }) = self.slots.get_mut(k) {
                if job.as_ref().is_some_and(|t| Arc::strong_count(t) == 1) {
                    *job = None;
                }
            }
        }
    }

    fn max_meta(&self) -> usize {
        self.cfg.max_meta_blobs.max(2)
    }

    fn seal_job(&mut self, k: usize) -> Option<TextJob> {
        let Some(Slot::Frozen { oc, job }) = self.slots.get_mut(k) else { return None };
        let tok = Arc::new(());
        *job = Some(tok.clone());
        let oc = oc.clone();
        let store = self.store.clone();
        let name = self.blob_name('c', k as u32);
        let (cs, uid, alive) = (self.cfg.chunk_size, self.uid, self.alive.clone());
        Some(Box::new(move || {
            let bytes = oc.encode(cs);
            drop(oc);
            let res = if alive.load(AtOrd::Acquire) {
                put_or_same(&*store, &name, &bytes).and_then(|()| {
                    // Prefer the stored copy (a memory map on disk stores).
                    let blob = store.get(&name).unwrap_or_else(|_| Arc::new(AlignedBuf::from_bytes(&bytes)));
                    Chunk::parse(blob, cs, true)
                })
            } else {
                Err(Error::Invalid("talash-text: store closed".into()))
            };
            Box::new(Done { uid, kind: DoneKind::Seal { k, tok, res } }) as TextDone
        }))
    }

    fn compact_job(&mut self) -> Option<TextJob> {
        let i = plan(&self.chain)?;
        let links: Vec<Link> = self.chain[i..].to_vec();
        let inputs: Vec<(String, u32, u32)> = links.iter().map(|&l| (self.meta_name(l), l.lo, l.hi)).collect();
        let (lo, hi) = (links[0].lo, links[links.len() - 1].hi);
        let out = meta_name(&self.dir, lo, hi);
        let tok = Arc::new(());
        self.compacting = Some(Compacting { tok: tok.clone(), lo, hi });
        let store = self.store.clone();
        let uid = self.uid;
        Some(Box::new(move || {
            let res = merge_blobs(&*store, &inputs, &out);
            Box::new(Done { uid, kind: DoneKind::Compact { tok, lo, hi, res } }) as TextDone
        }))
    }

    fn cleanup_job(&mut self) -> TextJob {
        let names = std::mem::take(&mut self.garbage);
        let trash = std::mem::take(&mut self.trash);
        let store = self.store.clone();
        let uid = self.uid;
        Box::new(move || {
            for n in &names {
                let _ = store.delete(n);
            }
            drop(trash);
            Box::new(Done { uid, kind: DoneKind::Cleanup }) as TextDone
        })
    }
}

fn meta_name(dir: &str, lo: u32, hi: u32) -> String {
    if hi == lo + 1 {
        format!("{dir}m{hi:010}")
    } else {
        format!("{dir}r{lo:010}{hi:010}")
    }
}

/// Fewest blobs covering `(0, max hi]` with consecutive ranges; any such
/// path gives the same state, since every blob is a merge of the same deltas.
fn chain_path(cands: &[(u32, u32, &str)]) -> Option<Vec<usize>> {
    let end = cands.iter().map(|c| c.1).max()?;
    let mut from: HashMap<u32, Vec<usize>> = HashMap::new();
    for (i, c) in cands.iter().enumerate() {
        from.entry(c.0).or_default().push(i);
    }
    // Breadth-first over sequence numbers; `prev` records the blob used to
    // reach each one.
    let mut prev: HashMap<u32, usize> = HashMap::new();
    let mut q = VecDeque::from([0u32]);
    let mut seen: hashbrown::HashSet<u32> = [0u32].into_iter().collect();
    while let Some(s) = q.pop_front() {
        if s == end {
            break;
        }
        for &i in from.get(&s).map_or(&[][..], |v| v) {
            let h = cands[i].1;
            if seen.insert(h) {
                prev.insert(h, i);
                q.push_back(h);
            }
        }
    }
    let mut path = Vec::new();
    let mut s = end;
    while s != 0 {
        let i = *prev.get(&s)?;
        path.push(i);
        s = cands[i].0;
    }
    path.reverse();
    Some(path)
}

/// Which links to merge: from the earliest whose size is at most that of
/// all later links, so merged sizes grow geometrically and each byte is
/// rewritten O(log n) times. Merges at least two links.
fn plan(chain: &[Link]) -> Option<usize> {
    let n = chain.len();
    if n < 2 {
        return None;
    }
    let mut after = 0u64;
    let mut pick = None;
    for i in (0..n - 1).rev() {
        after += chain[i + 1].size;
        if chain[i].size <= after {
            pick = Some(i);
        }
    }
    Some(pick.unwrap_or(n - (n / 2).max(2)))
}

/// Merge metadata blobs `inputs` (consecutive) into blob `out`; returns its size.
fn merge_blobs(store: &dyn BlobStore, inputs: &[(String, u32, u32)], out: &str) -> Result<u64> {
    let mut acc: Option<Meta> = None;
    for (name, lo, hi) in inputs {
        let m = {
            let blob = store.get(name)?;
            Meta::decode(blob.bytes())?
        };
        if (m.lo, m.hi) != (*lo, *hi) {
            return Err(corrupt("metadata range"));
        }
        acc = Some(match acc {
            None => m,
            Some(a) => a.merge(m)?,
        });
    }
    let bytes = acc.ok_or_else(|| corrupt("empty metadata merge"))?.encode();
    store.put(out, &bytes)?;
    Ok(bytes.len() as u64)
}

/// Distinct thread indexes. Starts as a list so a rare term never allocates
/// a bitmap over every thread; switches to the bitmap once the list is big.
struct ThreadSet {
    list: Vec<u32>,
    bits: Vec<u64>,
    n_threads: usize,
}

impl ThreadSet {
    fn new(n_threads: usize) -> ThreadSet {
        ThreadSet { list: Vec::new(), bits: Vec::new(), n_threads }
    }

    #[inline(always)]
    fn add(&mut self, t: u32) {
        match self.bits.get_mut(t as usize >> 6) {
            Some(w) => *w |= 1 << (t & 63),
            None => self.add_slow(t),
        }
    }

    /// The list phase; out of line so the bitmap path stays tight.
    #[cold]
    #[inline(never)]
    fn add_slow(&mut self, t: u32) {
        // Neighbouring ids usually share a thread.
        if self.list.last() != Some(&t) {
            self.list.push(t);
            if self.list.len() > 64 && self.list.len() > self.n_threads / 16 {
                self.bits = vec![0u64; self.n_threads.div_ceil(64)];
                for &t in &self.list {
                    self.bits[t as usize >> 6] |= 1 << (t & 63);
                }
                self.list = Vec::new();
            }
        }
    }

    /// Visit each distinct non-zero index (0 is "no thread").
    fn finish(mut self, mut f: impl FnMut(u32)) {
        if self.bits.is_empty() {
            self.list.sort_unstable();
            self.list.dedup();
            self.list.iter().filter(|&&t| t != 0).for_each(|&t| f(t));
            return;
        }
        self.bits[0] &= !1;
        for (w, &word) in self.bits.iter().enumerate() {
            let mut x = word;
            while x != 0 {
                f((w * 64) as u32 + x.trailing_zeros());
                x &= x - 1;
            }
        }
    }
}

impl TextStore for Store {
    fn open(store: Arc<dyn BlobStore>, prefix: &str) -> Result<Self> {
        Store::open_with(store, prefix, Config::default())
    }

    fn put_list(&mut self, msgs: &[Arc<str>], thread: Id) -> ListRef {
        if msgs.is_empty() {
            return ListRef::EMPTY;
        }
        assert!(msgs.len() < u32::MAX as usize, "talash-text: list too long");
        let t = self.intern_thread(thread);
        let mut parent = ROOT;
        for m in msgs {
            let h = util::hash128_seed(m.as_bytes(), self.seed);
            let hk = child_hash(parent, h);
            let (node, msg) = match self.children.find(hk, |c| c.h == h && c.parent == parent) {
                Some(c) => (c.node, c.msg),
                None => {
                    let msg = self.intern_msg(m, h, t);
                    let node = self.nodes.len() as u32;
                    assert!(node != ROOT, "talash-text: too many list nodes");
                    self.nodes.push(Node { parent, msg });
                    let c = Child { h, parent, node, msg };
                    self.children.insert_unique(hk, c, |c| child_hash(c.parent, c.h));
                    (node, msg)
                }
            };
            if t != 0 && self.first_thread(msg) != t {
                self.add_shared(msg, t);
            }
            parent = node;
        }
        ListRef { node: parent, len: msgs.len() as u32 }
    }

    fn read_list(&self, list: ListRef, out: &mut Vec<MsgId>) {
        let start = out.len();
        out.resize(start + list.len as usize, 0);
        let mut node = list.node;
        for k in (start..out.len()).rev() {
            let Some(n) = self.nodes.get(node as usize) else {
                out.truncate(start);
                return;
            };
            out[k] = n.msg;
            node = n.parent;
        }
        if node != ROOT {
            // Not a ListRef this store produced.
            out.truncate(start);
        }
    }

    fn msg_len(&self, id: MsgId) -> u32 {
        self.lens.get(id as usize).copied().unwrap_or(0)
    }

    fn get(&self, id: MsgId, out: &mut Vec<u8>, st: &mut Stats) -> Result<()> {
        let i = id as usize;
        let Some(&len) = self.lens.get(i) else {
            return Err(Error::NotFound(format!("message {id}")));
        };
        if len == 0 {
            return Ok(());
        }
        let (bi, a) = ((self.loc[i] >> 32) as u32, self.loc[i] as u32 as usize);
        let b = a + len as usize;
        let blk = *self.blocks.get(bi as usize).ok_or_else(|| corrupt("message block"))?;
        if blk.src == OPEN {
            let ob = self.open.get(blk.off as usize).ok_or_else(|| corrupt("open block"))?;
            out.extend_from_slice(ob.buf.get(a..b).ok_or_else(|| corrupt("open block range"))?);
            return Ok(());
        }
        let cap = self.cfg.cache_blocks.max(1);
        let lock = || self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let spare = {
            let mut cache = lock();
            let slots = &mut cache.slots;
            if let Some(p) = slots.iter().position(|s| s.0 == bi) {
                slots[..=p].rotate_right(1);
                out.extend_from_slice(slots[0].1.get(a..b).ok_or_else(|| corrupt("body block size"))?);
                return Ok(());
            }
            if slots.len() >= cap { slots.pop().map(|s| s.1) } else { None }
        };
        // Decompress without the lock, so concurrent readers only wait for
        // a lookup or a copy.
        let mut buf = spare.unwrap_or_default();
        self.decompress_into(&blk, &mut buf)?;
        st.bytes += blk.clen as u64;
        out.extend_from_slice(buf.get(a..b).ok_or_else(|| corrupt("body block size"))?);
        let mut cache = lock();
        if !cache.slots.iter().any(|s| s.0 == bi) {
            cache.slots.truncate(cap - 1);
            cache.slots.insert(0, (bi, buf));
        }
        Ok(())
    }

    fn search(&self, term: &str, out: &mut Vec<Id>, st: &mut Stats) {
        let mut ts = ThreadSet::new(self.threads.len());
        let h = util::hash64(term.as_bytes());
        for c in 0..=self.slots.len() {
            // First threads of this chunk's messages, by chunk-local row: one
            // slice and one bounds check per posting.
            let tof = self.thread_of.chunk(c);
            let mut visit = |r: u16| {
                if let Some(&f) = tof.get(r as usize) {
                    if f & SHARED == 0 {
                        ts.add(f);
                    } else if let Some((first, more)) = self.multi.get((f & !SHARED) as usize) {
                        ts.add(*first);
                        more.iter().for_each(|&t| ts.add(t));
                    }
                }
            };
            let rows = match self.slots.get(c) {
                Some(Slot::Sealed { chunk, .. }) => {
                    if let Some(p) = chunk.get(term) {
                        st.postings += p.len() as u64;
                        st.bytes += (p.bytes() + term.len()) as u64;
                        p.for_each(visit);
                    }
                    continue;
                }
                Some(Slot::Frozen { oc, .. }) => oc.get_hashed(term.as_bytes(), h),
                None => self.open_chunk.get_hashed(term.as_bytes(), h),
            };
            if let Some(rows) = rows {
                st.postings += rows.len() as u64;
                st.bytes += (rows.len() * 2 + term.len()) as u64;
                rows.iter().for_each(|&r| visit(r));
            }
        }
        let start = out.len();
        ts.finish(|t| out.push(self.threads[t as usize]));
        out[start..].sort_unstable();
    }

    fn flush(&mut self) -> Result<()> {
        let now = self.counts();
        if now == self.flushed && !self.chunks_changed {
            return Ok(());
        }
        let seq = self.seq.checked_add(1).ok_or_else(|| Error::Invalid("talash-text: flush count".into()))?;
        let new_body = !self.sealed_log.is_empty();
        let mut page_base = Vec::with_capacity(self.pending.len());
        if new_body {
            let mut all = Vec::with_capacity(self.pending.iter().map(|p| p.len()).sum());
            for p in &self.pending {
                page_base.push(all.len() as u64);
                all.extend_from_slice(p);
            }
            self.store.put(&self.blob_name('b', seq), &all)?;
        }
        for (k, slot) in self.slots.iter().enumerate() {
            if let Slot::Sealed { chunk, written: false } = slot {
                put_or_same(&*self.store, &self.blob_name('c', k as u32), chunk.blob_bytes())?;
            }
        }
        let (open, z) = self.tail_images(seq);
        if !z.is_empty() {
            self.store.put(&self.blob_name('t', seq), &z)?;
        }
        let mut tails: Vec<(u32, u64)> = Vec::new();
        for f in open.iter().flat_map(|o| &o.frags) {
            if !tails.iter().any(|t| t.0 == f.seq) {
                let len = if f.seq == seq { z.len() as u64 } else { self.tails.iter().find(|t| t.0 == f.seq).map_or(0, |t| t.1) };
                tails.push((f.seq, len));
            }
        }
        tails.sort_unstable();
        let meta = self.delta(seq, &page_base, open.clone(), tails.clone()).encode();
        self.store.put(&self.blob_name('m', seq), &meta)?;

        // Durable; switch in-memory state over to it.
        if new_body {
            let idx = self.body_blobs.len() as u32;
            let slot = BodyBlob { name: self.blob_name('b', seq), blob: OnceLock::new() };
            if let Ok(b) = self.store.get(&slot.name) {
                let _ = slot.blob.set(b);
            }
            self.body_blobs.push(slot);
            self.body_idx.insert(seq, idx);
            for &id in &self.sealed_log {
                let b = &mut self.blocks[id as usize];
                b.off = page_base[(b.off >> 32) as usize] + (b.off & 0xffff_ffff);
                b.src = idx;
            }
            self.sealed_log.clear();
            self.pending.clear();
        }
        for k in 0..self.slots.len() {
            if !matches!(self.slots[k], Slot::Sealed { written: false, .. }) {
                continue;
            }
            // Prefer the stored copy (a memory map on disk stores) to free memory.
            let stored = self.store.get(&self.blob_name('c', k as u32)).and_then(|b| Chunk::parse(b, self.cfg.chunk_size, true));
            if let Slot::Sealed { chunk, written } = &mut self.slots[k] {
                *written = true;
                if let Ok(ch) = stored {
                    *chunk = ch;
                }
            }
        }
        for (ob, rec) in self.open.iter_mut().zip(open) {
            ob.frags = rec.frags;
            ob.saved = ob.buf.len();
        }
        for &(s, _) in &self.tails {
            if !tails.iter().any(|t| t.0 == s) {
                let _ = self.store.delete(&self.blob_name('t', s));
            }
        }
        self.tails = tails;
        self.seq = seq;
        self.flushed = now;
        self.chunks_changed = false;
        self.chain.push(Link { lo: seq - 1, hi: seq, size: meta.len() as u64 });

        // A host that never takes jobs still gets bounded metadata. Never touch
        // links an outstanding merge job is reading.
        if self.chain.len() > 2 * self.max_meta() {
            self.reap();
            let start = match &self.compacting {
                Some(c) => self.chain.iter().position(|l| l.hi == c.hi).map_or(self.chain.len(), |p| p + 1),
                None => 0,
            };
            if let Some(i) = plan(&self.chain[start..]) {
                // Best effort: the flush itself is already durable.
                let _ = self.compact_inline(start + i);
            }
        }
        Ok(())
    }

    fn sizes(&self) -> (u64, u64) {
        let clean = self.hashes.len() == self.flushed.msgs;
        let tail: u64 = if clean { self.tails.iter().map(|t| t.1).sum() } else { self.open_total as u64 };
        let mut idx = self.open_chunk.approx_bytes();
        for s in &self.slots {
            idx += match s {
                Slot::Sealed { chunk, .. } => chunk.size,
                Slot::Frozen { oc, .. } => oc.approx_bytes(),
            };
        }
        (self.sealed_bytes + tail, idx)
    }

    fn take_job(&mut self) -> Option<TextJob> {
        self.jobs_seen = true;
        if !self.trash.is_empty() || !self.garbage.is_empty() {
            return Some(self.cleanup_job());
        }
        if self.frozen.is_empty() && self.chain.len() <= self.max_meta() {
            return None;
        }
        self.reap();
        for idx in 0..self.frozen.len() {
            let k = self.frozen[idx];
            if matches!(self.slots.get(k), Some(Slot::Frozen { job: None, .. })) {
                return self.seal_job(k);
            }
        }
        if self.chain.len() > self.max_meta() && self.compacting.is_none() {
            return self.compact_job();
        }
        None
    }

    fn finish_job(&mut self, done: TextDone) -> Result<()> {
        let bad = || Error::Invalid("talash-text: not a job result of this store".into());
        let done = done.downcast::<Done>().map_err(|_| bad())?;
        if done.uid != self.uid {
            return Err(bad());
        }
        match done.kind {
            DoneKind::Cleanup => Ok(()),
            DoneKind::Seal { k, tok, res } => {
                let Some(Slot::Frozen { job, .. }) = self.slots.get_mut(k) else {
                    // Built inline meanwhile.
                    return Ok(());
                };
                if !job.as_ref().is_some_and(|t| Arc::ptr_eq(t, &tok)) {
                    return Ok(());
                }
                match res {
                    Err(e) => {
                        *job = None;
                        Err(e)
                    }
                    Ok(chunk) => {
                        let old = std::mem::replace(&mut self.slots[k], Slot::Sealed { chunk, written: true });
                        self.frozen.retain(|&i| i != k);
                        self.chunks_changed = true;
                        if let Slot::Frozen { oc, .. } = old {
                            self.trash.push(oc);
                            // Bounded even if cleanup jobs are never taken.
                            if self.trash.len() > 2 {
                                self.trash.remove(0);
                            }
                        }
                        Ok(())
                    }
                }
            }
            DoneKind::Compact { tok, lo, hi, res } => {
                if !self.compacting.as_ref().is_some_and(|c| Arc::ptr_eq(&c.tok, &tok) && (c.lo, c.hi) == (lo, hi)) {
                    return Ok(());
                }
                self.compacting = None;
                let size = res?;
                let a = self.chain.iter().position(|l| l.lo == lo);
                let b = self.chain.iter().position(|l| l.hi == hi);
                if let (Some(a), Some(b)) = (a, b) {
                    if a <= b {
                        let gone: Vec<Link> = self.chain.splice(a..=b, [Link { lo, hi, size }]).collect();
                        let names: Vec<String> = gone.into_iter().map(|l| self.meta_name(l)).collect();
                        self.garbage.extend(names);
                    }
                }
                Ok(())
            }
        }
    }
}
