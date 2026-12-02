//! Posting containers: sets of row numbers within one block of at most 65,536
//! rows. A set is stored either as a sorted `u16` array or as a bitset,
//! whichever is smaller, and is read straight out of the mapped file with no
//! decoding. [`Acc`] intersects containers without allocating once warm.
//!
//! Byte order is little-endian; the serialized form is not portable to
//! big-endian hosts.

use crate::{Error, Result};

pub const MAX_ROWS: usize = 1 << 16;

#[derive(Clone, Copy, Debug)]
pub enum Container<'a> {
    /// Sorted, distinct row numbers.
    Array(&'a [u16]),
    /// One bit per row; rows past the end of the slice are absent.
    Bits(&'a [u64]),
}

impl Container<'_> {
    pub fn len(&self) -> usize {
        match self {
            Container::Array(a) => a.len(),
            Container::Bits(b) => b.iter().map(|w| w.count_ones() as usize).sum(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn contains(&self, row: u16) -> bool {
        match self {
            Container::Array(a) => a.binary_search(&row).is_ok(),
            Container::Bits(b) => {
                let i = (row >> 6) as usize;
                i < b.len() && (b[i] >> (row & 63)) & 1 == 1
            }
        }
    }

    pub fn for_each(&self, mut f: impl FnMut(u16)) {
        match self {
            Container::Array(a) => a.iter().for_each(|&r| f(r)),
            Container::Bits(b) => {
                for (i, &word) in b.iter().enumerate() {
                    let mut w = word;
                    while w != 0 {
                        f((i * 64) as u16 + w.trailing_zeros() as u16);
                        w &= w - 1;
                    }
                }
            }
        }
    }
}

/// Append the container for `rows` (sorted, distinct, each `< n_rows`) to
/// `out`, whose length must be a multiple of 8. The result is padded to 8.
///
/// Layout: a u64 header (`count` in the low 32 bits, bitset word count in the
/// next 16; zero words means array), then the payload.
pub fn encode(rows: &[u16], n_rows: usize, out: &mut Vec<u8>) {
    // Smallest encoding: an array while it takes fewer bytes than the bitset.
    encode_with(rows, n_rows, n_rows.div_ceil(64) * 4, out)
}

/// Like [`encode`], but uses an array only for fewer than `array_below` rows.
///
/// Intersecting two arrays is a serial merge, while probing a bitset is one
/// load per row, so an index that is intersected often should set this well
/// below the size break-even and spend the bytes.
pub fn encode_with(rows: &[u16], n_rows: usize, array_below: usize, out: &mut Vec<u8>) {
    debug_assert!(out.len() % 8 == 0 && n_rows <= MAX_ROWS);
    debug_assert!(rows.windows(2).all(|w| w[0] < w[1]));
    let words = n_rows.div_ceil(64);
    if rows.len() < array_below || rows.is_empty() {
        out.extend_from_slice(&(rows.len() as u64).to_le_bytes());
        out.extend_from_slice(bytemuck::cast_slice(rows));
        while out.len() % 8 != 0 {
            out.push(0);
        }
    } else {
        out.extend_from_slice(&((rows.len() as u64) | ((words as u64) << 32)).to_le_bytes());
        let at = out.len();
        out.resize(at + words * 8, 0);
        for &r in rows {
            out[at + (r >> 3) as usize] |= 1 << (r & 7);
        }
    }
}

/// Read one container from the front of `b` (8-byte aligned). Returns it and
/// the number of bytes it occupies.
pub fn decode(b: &[u8]) -> Result<(Container<'_>, usize)> {
    let bad = || Error::Corrupt("posting container".into());
    if b.len() < 8 {
        return Err(bad());
    }
    let h = u64::from_le_bytes(b[..8].try_into().unwrap());
    let count = (h & 0xffff_ffff) as usize;
    let words = ((h >> 32) & 0xffff) as usize;
    if words == 0 {
        let end = 8 + count * 2;
        let arr = b.get(8..end).ok_or_else(bad)?;
        let arr = bytemuck::try_cast_slice::<u8, u16>(arr).map_err(|_| bad())?;
        Ok((Container::Array(arr), (end + 7) & !7))
    } else {
        let end = 8 + words * 8;
        let bits = b.get(8..end).ok_or_else(bad)?;
        let bits = bytemuck::try_cast_slice::<u8, u64>(bits).map_err(|_| bad())?;
        Ok((Container::Bits(bits), end))
    }
}

#[derive(Clone, Copy, Debug)]
enum State {
    /// Every row in `a..b`.
    Range(u32, u32),
    /// `Acc::rows`.
    Rows,
    /// `Acc::bits`, whose word `i` covers rows `(w0 + i) * 64 ..`.
    Bits,
}

/// A reusable accumulator for intersecting containers over a row range.
///
/// Start with [`Acc::reset`], narrow with [`Acc::and`] (smallest container
/// first is fastest), then read the result.
#[derive(Clone, Debug)]
pub struct Acc {
    state: State,
    rows: Vec<u16>,
    tmp: Vec<u16>,
    bits: Vec<u64>,
    w0: usize,
}

impl Default for Acc {
    fn default() -> Self {
        Acc::new()
    }
}

impl Acc {
    pub fn new() -> Acc {
        Acc { state: State::Range(0, 0), rows: Vec::new(), tmp: Vec::new(), bits: Vec::new(), w0: 0 }
    }

    /// Start over with every row in `a..b` (`b <= 65,536`).
    pub fn reset(&mut self, a: usize, b: usize) {
        debug_assert!(a <= b && b <= MAX_ROWS);
        self.state = State::Range(a as u32, b as u32);
    }

    pub fn and(&mut self, c: Container<'_>) {
        match (self.state, c) {
            (State::Range(a, b), Container::Array(arr)) => {
                let lo = arr.partition_point(|&r| (r as u32) < a);
                let hi = arr.partition_point(|&r| (r as u32) < b);
                self.rows.clear();
                self.rows.extend_from_slice(&arr[lo..hi]);
                self.state = State::Rows;
            }
            (State::Range(a, b), Container::Bits(w)) => {
                let (a, b) = (a as usize, b as usize);
                let w0 = a / 64;
                let w1 = b.div_ceil(64).min(w.len());
                self.bits.clear();
                if a < b && w0 < w1 {
                    self.bits.extend_from_slice(&w[w0..w1]);
                    self.bits[0] &= !0u64 << (a & 63);
                    if b / 64 == w1 - 1 {
                        self.bits[w1 - 1 - w0] &= (1u64 << (b & 63)) - 1;
                    }
                }
                self.w0 = w0;
                self.state = State::Bits;
            }
            (State::Rows, Container::Array(arr)) => {
                intersect(&self.rows, arr, &mut self.tmp);
                std::mem::swap(&mut self.rows, &mut self.tmp);
            }
            (State::Rows, Container::Bits(w)) => {
                self.rows.retain(|&r| {
                    let i = (r >> 6) as usize;
                    i < w.len() && (w[i] >> (r & 63)) & 1 == 1
                });
            }
            (State::Bits, Container::Array(arr)) => {
                let (w0, bits) = (self.w0, &self.bits);
                let lo = arr.partition_point(|&r| ((r >> 6) as usize) < w0);
                self.rows.clear();
                for &r in &arr[lo..] {
                    let i = (r >> 6) as usize - w0;
                    if i >= bits.len() {
                        break;
                    }
                    if (bits[i] >> (r & 63)) & 1 == 1 {
                        self.rows.push(r);
                    }
                }
                self.state = State::Rows;
            }
            (State::Bits, Container::Bits(w)) => {
                let lo = self.w0.min(w.len());
                let hi = (self.w0 + self.bits.len()).min(w.len());
                let other = &w[lo..hi];
                let n = other.len();
                for (x, y) in self.bits[..n].iter_mut().zip(other) {
                    *x &= *y;
                }
                self.bits[n..].fill(0);
            }
        }
    }

    /// Keep only rows for which `keep` returns true.
    pub fn retain(&mut self, mut keep: impl FnMut(u16) -> bool) {
        match self.state {
            State::Range(a, b) => {
                self.rows.clear();
                self.rows.extend((a..b).map(|r| r as u16).filter(|&r| keep(r)));
                self.state = State::Rows;
            }
            State::Rows => self.rows.retain(|&r| keep(r)),
            State::Bits => {
                let w0 = self.w0;
                for (i, word) in self.bits.iter_mut().enumerate() {
                    let mut w = *word;
                    while w != 0 {
                        let bit = w.trailing_zeros();
                        if !keep(((w0 + i) * 64) as u16 + bit as u16) {
                            *word &= !(1u64 << bit);
                        }
                        w &= w - 1;
                    }
                }
            }
        }
    }

    fn range_to_bits(&mut self) {
        if let State::Range(a, b) = self.state {
            let (a, b) = (a as usize, b as usize);
            self.w0 = a / 64;
            self.bits.clear();
            if a < b {
                self.bits.resize(b.div_ceil(64) - self.w0, !0u64);
                self.bits[0] &= !0u64 << (a & 63);
                if b & 63 != 0 {
                    *self.bits.last_mut().unwrap() &= (1u64 << (b & 63)) - 1;
                }
            }
            self.state = State::Bits;
        }
    }

    /// Add one row. The row must lie inside the range given to `reset`.
    pub fn insert(&mut self, row: u16) {
        self.range_to_bits();
        match self.state {
            State::Rows => {
                if let Err(i) = self.rows.binary_search(&row) {
                    self.rows.insert(i, row);
                }
            }
            _ => {
                let i = (row >> 6) as usize;
                if i < self.w0 {
                    return;
                }
                if i - self.w0 >= self.bits.len() {
                    self.bits.resize(i - self.w0 + 1, 0);
                }
                self.bits[i - self.w0] |= 1u64 << (row & 63);
            }
        }
    }

    pub fn remove(&mut self, row: u16) {
        self.range_to_bits();
        match self.state {
            State::Rows => {
                if let Ok(i) = self.rows.binary_search(&row) {
                    self.rows.remove(i);
                }
            }
            _ => {
                let i = (row >> 6) as usize;
                if i >= self.w0 && i - self.w0 < self.bits.len() {
                    self.bits[i - self.w0] &= !(1u64 << (row & 63));
                }
            }
        }
    }

    pub fn len(&self) -> usize {
        match self.state {
            State::Range(a, b) => (b - a) as usize,
            State::Rows => self.rows.len(),
            State::Bits => self.bits.iter().map(|w| w.count_ones() as usize).sum(),
        }
    }

    pub fn is_empty(&self) -> bool {
        match self.state {
            State::Range(a, b) => a >= b,
            State::Rows => self.rows.is_empty(),
            State::Bits => self.bits.iter().all(|&w| w == 0),
        }
    }

    /// Visit rows in ascending order.
    pub fn for_each(&self, mut f: impl FnMut(u16)) {
        match self.state {
            State::Range(a, b) => (a..b).for_each(|r| f(r as u16)),
            State::Rows => self.rows.iter().for_each(|&r| f(r)),
            State::Bits => {
                for (i, &word) in self.bits.iter().enumerate() {
                    let mut w = word;
                    while w != 0 {
                        f(((self.w0 + i) * 64) as u16 + w.trailing_zeros() as u16);
                        w &= w - 1;
                    }
                }
            }
        }
    }

    /// Visit rows in descending order until `f` returns false.
    pub fn for_each_desc(&self, mut f: impl FnMut(u16) -> bool) {
        match self.state {
            State::Range(a, b) => {
                for r in (a..b).rev() {
                    if !f(r as u16) {
                        return;
                    }
                }
            }
            State::Rows => {
                for &r in self.rows.iter().rev() {
                    if !f(r) {
                        return;
                    }
                }
            }
            State::Bits => {
                for (i, &word) in self.bits.iter().enumerate().rev() {
                    let mut w = word;
                    while w != 0 {
                        let bit = 63 - w.leading_zeros();
                        if !f(((self.w0 + i) * 64) as u16 + bit as u16) {
                            return;
                        }
                        w &= !(1u64 << bit);
                    }
                }
            }
        }
    }
}

/// `out = a ∩ b` for sorted distinct slices. Gallops when sizes are lopsided.
pub fn intersect(a: &[u16], b: &[u16], out: &mut Vec<u16>) {
    out.clear();
    let (small, large) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    if small.len() * 16 < large.len() {
        let mut rest = large;
        for &x in small {
            let i = rest.partition_point(|&y| y < x);
            rest = &rest[i..];
            match rest.first() {
                Some(&y) if y == x => out.push(x),
                None => break,
                _ => {}
            }
        }
        return;
    }
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        let (x, y) = (a[i], b[j]);
        if x == y {
            out.push(x);
        }
        i += (x <= y) as usize;
        j += (y <= x) as usize;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::Rng;
    use std::collections::BTreeSet;

    fn random_set(rng: &mut Rng, n_rows: usize) -> Vec<u16> {
        let density = [0.0005, 0.01, 0.1, 0.5, 0.95][rng.below(5) as usize];
        (0..n_rows).filter(|_| rng.chance(density)).map(|r| r as u16).collect()
    }

    fn collect(acc: &Acc) -> Vec<u16> {
        let mut v = Vec::new();
        acc.for_each(|r| v.push(r));
        let mut d = Vec::new();
        acc.for_each_desc(|r| {
            d.push(r);
            true
        });
        d.reverse();
        assert_eq!(v, d);
        assert_eq!(v.len(), acc.len());
        assert_eq!(v.is_empty(), acc.is_empty());
        v
    }

    #[test]
    fn round_trip() {
        let mut rng = Rng::new(1);
        for _ in 0..200 {
            let n_rows = [1, 63, 64, 65, 1000, 4097, 65536][rng.below(7) as usize];
            let rows = random_set(&mut rng, n_rows);
            let mut buf = Vec::new();
            encode(&rows, n_rows, &mut buf);
            assert_eq!(buf.len() % 8, 0);
            let aligned = crate::store::AlignedBuf::from_bytes(&buf);
            let (c, used) = decode(crate::Blob::bytes(&aligned)).unwrap();
            assert_eq!(used, buf.len());
            assert_eq!(c.len(), rows.len());
            let mut got = Vec::new();
            c.for_each(|r| got.push(r));
            assert_eq!(got, rows);
            for probe in 0..n_rows.min(300) {
                assert_eq!(c.contains(probe as u16), rows.binary_search(&(probe as u16)).is_ok());
            }
        }
    }

    #[test]
    fn acc_matches_reference() {
        let mut rng = Rng::new(2);
        let mut acc = Acc::new();
        for round in 0..400 {
            let n_rows = [200, 4097, 65536][rng.below(3) as usize];
            let a = rng.below(n_rows as u64) as usize;
            let b = a + rng.below((n_rows - a) as u64 + 1) as usize;
            let mut want: BTreeSet<u16> = (a..b).map(|r| r as u16).collect();
            acc.reset(a, b);
            for _ in 0..rng.below(4) {
                let rows = random_set(&mut rng, n_rows);
                let mut buf = Vec::new();
                // Sometimes encode against a shorter block so bitsets are short.
                let enc_rows = if rng.chance(0.3) { rows.last().map_or(1, |&r| r as usize + 1) } else { n_rows };
                encode(&rows, enc_rows, &mut buf);
                let aligned = crate::store::AlignedBuf::from_bytes(&buf);
                let (c, _) = decode(crate::Blob::bytes(&aligned)).unwrap();
                acc.and(c);
                let set: BTreeSet<u16> = rows.into_iter().collect();
                want = want.intersection(&set).copied().collect();
                assert_eq!(collect(&acc), want.iter().copied().collect::<Vec<_>>(), "round {round}");
            }
            if rng.chance(0.5) {
                acc.retain(|r| r % 3 != 0);
                want.retain(|r| r % 3 != 0);
            }
            if b > a {
                for _ in 0..rng.below(5) {
                    let r = rng.range(a as u64, b as u64) as u16;
                    if rng.chance(0.5) {
                        acc.insert(r);
                        want.insert(r);
                    } else {
                        acc.remove(r);
                        want.remove(&r);
                    }
                }
            }
            assert_eq!(collect(&acc), want.iter().copied().collect::<Vec<_>>(), "round {round}");
        }
    }

    #[test]
    fn intersect_matches_reference() {
        let mut rng = Rng::new(3);
        let mut out = Vec::new();
        for _ in 0..300 {
            let a = random_set(&mut rng, 5000);
            let b = random_set(&mut rng, 5000);
            intersect(&a, &b, &mut out);
            let sb: BTreeSet<u16> = b.iter().copied().collect();
            let want: Vec<u16> = a.iter().copied().filter(|x| sb.contains(x)).collect();
            assert_eq!(out, want);
        }
    }
}
