//! Little-endian writer and a bounds-checked reader for metadata blobs.

use talash_types::{Error, Result};

#[derive(Default)]
pub(crate) struct W(pub Vec<u8>);

impl W {
    pub fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u128(&mut self, v: u128) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
}

pub(crate) struct R<'a> {
    b: &'a [u8],
    at: usize,
}

pub(crate) fn corrupt(what: &str) -> Error {
    Error::Corrupt(format!("talash-text: {what}"))
}

impl<'a> R<'a> {
    pub fn new(b: &'a [u8]) -> R<'a> {
        R { b, at: 0 }
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.at.checked_add(n).filter(|&e| e <= self.b.len()).ok_or_else(|| corrupt("truncated metadata"))?;
        let s = &self.b[self.at..end];
        self.at = end;
        Ok(s)
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub fn u128(&mut self) -> Result<u128> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }
    /// A u32 element count, checked against the bytes left so a corrupt count
    /// cannot trigger a huge allocation.
    pub fn count(&mut self, elem: usize) -> Result<usize> {
        let n = self.u32()? as usize;
        if n.saturating_mul(elem) > self.b.len() - self.at {
            return Err(corrupt("count past end of metadata"));
        }
        Ok(n)
    }
    pub fn done(&self) -> bool {
        self.at == self.b.len()
    }
}
