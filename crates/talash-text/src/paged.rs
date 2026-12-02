//! Containers that never move or rehash more than a small slice of their
//! contents at once, so no single insert pays for the whole structure.
//! A `Vec` doubling or a hash table rehash at a few hundred thousand entries
//! costs milliseconds; these keep the worst insert at microseconds.

use std::ops::{Index, IndexMut};

use hashbrown::HashTable;

const SHIFT: u32 = 14;
const PAGE: usize = 1 << SHIFT;
const MASK: usize = PAGE - 1;

/// An append-only vector stored in fixed-size pages.
pub(crate) struct Paged<T> {
    pages: Vec<Vec<T>>,
    len: usize,
}

impl<T> Default for Paged<T> {
    fn default() -> Self {
        Paged { pages: Vec::new(), len: 0 }
    }
}

impl<T> Paged<T> {
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn push(&mut self, v: T) {
        if self.len & MASK == 0 {
            self.pages.push(Vec::with_capacity(PAGE));
        }
        // The last page has room: pages are only ever filled to PAGE.
        self.pages.last_mut().unwrap().push(v);
        self.len += 1;
    }

    #[inline]
    pub fn get(&self, i: usize) -> Option<&T> {
        if i < self.len {
            Some(&self.pages[i >> SHIFT][i & MASK])
        } else {
            None
        }
    }

    /// Elements from `from` to the end, in order.
    pub fn iter_from(&self, from: usize) -> impl Iterator<Item = T> + '_
    where
        T: Copy,
    {
        let from = from.min(self.len);
        let first = from >> SHIFT;
        let skip = from & MASK;
        self.pages.iter().skip(first).enumerate().flat_map(move |(k, p)| p[if k == 0 { skip } else { 0 }..].iter().copied())
    }
}

impl<T> Index<usize> for Paged<T> {
    type Output = T;
    #[inline]
    fn index(&self, i: usize) -> &T {
        assert!(i < self.len, "paged index out of bounds");
        &self.pages[i >> SHIFT][i & MASK]
    }
}

impl<T> IndexMut<usize> for Paged<T> {
    #[inline]
    fn index_mut(&mut self, i: usize) -> &mut T {
        assert!(i < self.len, "paged index out of bounds");
        &mut self.pages[i >> SHIFT][i & MASK]
    }
}

/// An append-only `u32` column paged by index chunk: page `c` holds the
/// entries of chunk `c`, so a search maps a chunk's postings through one
/// slice. A page grows by doubling only up to the chunk size (<= 256 KiB).
pub(crate) struct ChunkCol {
    pages: Vec<Vec<u32>>,
    cs: usize,
    len: usize,
}

impl ChunkCol {
    pub fn new(cs: usize) -> ChunkCol {
        ChunkCol { pages: Vec::new(), cs: cs.max(1), len: 0 }
    }

    /// Change the page size; only while empty.
    pub fn set_chunk_size(&mut self, cs: usize) {
        debug_assert_eq!(self.len, 0);
        self.cs = cs.max(1);
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn push(&mut self, v: u32) {
        if self.len.is_multiple_of(self.cs) {
            self.pages.push(Vec::new());
        }
        self.pages.last_mut().unwrap().push(v);
        self.len += 1;
    }

    /// The entries of chunk `c` (shorter or empty for the open chunk).
    #[inline]
    pub fn chunk(&self, c: usize) -> &[u32] {
        self.pages.get(c).map_or(&[], |p| p)
    }

    pub fn iter_from(&self, from: usize) -> impl Iterator<Item = u32> + '_ {
        let from = from.min(self.len);
        let (first, skip) = (from / self.cs, from % self.cs);
        self.pages.iter().skip(first).enumerate().flat_map(move |(k, p)| p[if k == 0 { skip } else { 0 }..].iter().copied())
    }
}

impl Index<usize> for ChunkCol {
    type Output = u32;
    #[inline]
    fn index(&self, i: usize) -> &u32 {
        &self.pages[i / self.cs][i % self.cs]
    }
}

impl IndexMut<usize> for ChunkCol {
    #[inline]
    fn index_mut(&mut self, i: usize) -> &mut u32 {
        &mut self.pages[i / self.cs][i % self.cs]
    }
}

pub(crate) const SHARDS: usize = 256;

/// Shard from bits that hashbrown does not use for bucket choice (low bits)
/// or its control byte (top 7 bits), so each shard keeps full hash quality.
#[inline]
pub(crate) fn shard_of(h: u64) -> usize {
    (h >> 40) as usize & (SHARDS - 1)
}

/// A hash table split into independently growing shards.
pub(crate) struct Sharded<T> {
    s: Box<[HashTable<T>]>,
}

impl<T> Default for Sharded<T> {
    fn default() -> Self {
        Sharded { s: (0..SHARDS).map(|_| HashTable::new()).collect() }
    }
}

impl<T> Sharded<T> {
    #[inline]
    pub fn find(&self, h: u64, eq: impl FnMut(&T) -> bool) -> Option<&T> {
        self.s[shard_of(h)].find(h, eq)
    }

    #[inline]
    pub fn insert_unique(&mut self, h: u64, v: T, hasher: impl Fn(&T) -> u64) {
        self.s[shard_of(h)].insert_unique(h, v, hasher);
    }

    /// Room for about `n` more entries in total.
    pub fn reserve(&mut self, n: usize, hasher: impl Fn(&T) -> u64) {
        let per = n / SHARDS + n / (SHARDS * 4) + 1;
        for t in self.s.iter_mut() {
            t.reserve(per, &hasher);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paged_push_get_iter() {
        let mut p = Paged::default();
        for i in 0..(3 * PAGE + 7) as u64 {
            p.push(i);
        }
        assert_eq!(p.len(), 3 * PAGE + 7);
        assert_eq!(p[PAGE + 3], PAGE as u64 + 3);
        assert!(p.get(3 * PAGE + 7).is_none());
        for from in [0, 1, PAGE - 1, PAGE, 2 * PAGE + 5, 3 * PAGE + 7, 9 * PAGE] {
            let v: Vec<u64> = p.iter_from(from).collect();
            let want: Vec<u64> = (from.min(3 * PAGE + 7) as u64..(3 * PAGE + 7) as u64).collect();
            assert_eq!(v, want, "from {from}");
        }
        p[5] = 99;
        assert_eq!(p[5], 99);
    }

    #[test]
    fn chunk_col_pages_match_chunks() {
        let mut c = ChunkCol::new(300);
        for i in 0..1000u32 {
            c.push(i);
        }
        assert_eq!(c.len(), 1000);
        assert_eq!(c.chunk(0).len(), 300);
        assert_eq!(c.chunk(3), &(900..1000).collect::<Vec<u32>>()[..]);
        assert!(c.chunk(4).is_empty());
        assert_eq!(c[650], 650);
        c[650] |= 1 << 31;
        assert_eq!(c.chunk(2)[50], 650 | 1 << 31);
        for from in [0, 1, 299, 300, 999, 1000, 5000] {
            assert_eq!(c.iter_from(from).collect::<Vec<u32>>(), (from.min(1000) as u32..1000).collect::<Vec<u32>>().iter().map(|&i| if i == 650 { i | 1 << 31 } else { i }).collect::<Vec<u32>>());
        }
    }
}
