//! Where immutable blobs live. The engine only ever writes whole blobs and
//! reads them back as byte slices, so the same code runs on memory, a local
//! disk (memory-mapped), or a cache in front of object storage.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::{Error, Result};

/// A readable blob. `bytes()` is aligned to at least 16 bytes so sections at
/// 16-byte offsets can be viewed as typed slices without copying.
pub trait Blob: Send + Sync {
    fn bytes(&self) -> &[u8];
}

pub trait BlobStore: Send + Sync {
    /// Write a whole blob. Replaces any existing blob of that name atomically.
    fn put(&self, name: &str, data: &[u8]) -> Result<()>;
    fn get(&self, name: &str) -> Result<Arc<dyn Blob>>;
    /// Names starting with `prefix`, ascending.
    fn list(&self, prefix: &str) -> Result<Vec<String>>;
    fn delete(&self, name: &str) -> Result<()>;
    fn size(&self, name: &str) -> Result<u64>;
}

/// A byte buffer with 16-byte alignment.
pub struct AlignedBuf {
    words: Vec<u128>,
    len: usize,
}

impl AlignedBuf {
    pub fn from_bytes(b: &[u8]) -> AlignedBuf {
        let mut words = vec![0u128; b.len().div_ceil(16)];
        bytemuck::cast_slice_mut::<u128, u8>(&mut words)[..b.len()].copy_from_slice(b);
        AlignedBuf { words, len: b.len() }
    }
}

impl Blob for AlignedBuf {
    fn bytes(&self) -> &[u8] {
        &bytemuck::cast_slice::<u128, u8>(&self.words)[..self.len]
    }
}

/// Blobs held in memory. For tests and for hosts that manage persistence themselves.
#[derive(Default)]
pub struct MemStore {
    blobs: Mutex<BTreeMap<String, Arc<AlignedBuf>>>,
}

impl MemStore {
    pub fn new() -> MemStore {
        MemStore::default()
    }
}

impl BlobStore for MemStore {
    fn put(&self, name: &str, data: &[u8]) -> Result<()> {
        self.blobs.lock().unwrap().insert(name.to_string(), Arc::new(AlignedBuf::from_bytes(data)));
        Ok(())
    }
    fn get(&self, name: &str) -> Result<Arc<dyn Blob>> {
        match self.blobs.lock().unwrap().get(name) {
            Some(b) => Ok(b.clone()),
            None => Err(Error::NotFound(name.to_string())),
        }
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self.blobs.lock().unwrap().keys().filter(|k| k.starts_with(prefix)).cloned().collect())
    }
    fn delete(&self, name: &str) -> Result<()> {
        self.blobs.lock().unwrap().remove(name);
        Ok(())
    }
    fn size(&self, name: &str) -> Result<u64> {
        match self.blobs.lock().unwrap().get(name) {
            Some(b) => Ok(b.len as u64),
            None => Err(Error::NotFound(name.to_string())),
        }
    }
}

struct Mapped(memmap2::Mmap);

impl Blob for Mapped {
    fn bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Blobs as files under a directory, read through memory maps. Names may
/// contain `/` to form subdirectories.
pub struct FsStore {
    root: PathBuf,
    sync: bool,
}

impl FsStore {
    /// Blobs are synced to disk before `put` returns.
    pub fn new(root: impl AsRef<Path>) -> Result<FsStore> {
        fs::create_dir_all(root.as_ref())?;
        Ok(FsStore { root: root.as_ref().to_path_buf(), sync: true })
    }

    /// Skip the sync on `put`: faster, but a power loss can lose blobs the
    /// engine believes are stored. For tests and throwaway data.
    pub fn without_sync(root: impl AsRef<Path>) -> Result<FsStore> {
        fs::create_dir_all(root.as_ref())?;
        Ok(FsStore { root: root.as_ref().to_path_buf(), sync: false })
    }

    fn path(&self, name: &str) -> PathBuf {
        let mut p = self.root.clone();
        for part in name.split('/') {
            p.push(part);
        }
        p
    }

    fn walk(dir: &Path, rel: &str, out: &mut Vec<String>) -> Result<()> {
        for e in fs::read_dir(dir)? {
            let e = e?;
            let name = e.file_name().to_string_lossy().into_owned();
            let rel = if rel.is_empty() { name } else { format!("{rel}/{name}") };
            if e.file_type()?.is_dir() {
                Self::walk(&e.path(), &rel, out)?;
            } else if !rel.ends_with(".tmp") {
                out.push(rel);
            }
        }
        Ok(())
    }
}

impl BlobStore for FsStore {
    fn put(&self, name: &str, data: &[u8]) -> Result<()> {
        let p = self.path(name);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = p.with_extension("tmp");
        {
            use std::io::Write;
            let mut f = fs::File::create(&tmp)?;
            f.write_all(data)?;
            if self.sync {
                // A commit deletes log files on the strength of these blobs
                // being on disk, so they must really be there first.
                f.sync_all()?;
            }
        }
        fs::rename(&tmp, &p)?;
        if self.sync {
            #[cfg(unix)]
            if let Some(Ok(d)) = p.parent().map(fs::File::open) {
                let _ = d.sync_all();
            }
        }
        Ok(())
    }
    fn get(&self, name: &str) -> Result<Arc<dyn Blob>> {
        let f = match fs::File::open(self.path(name)) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(Error::NotFound(name.to_string()))
            }
            Err(e) => return Err(e.into()),
        };
        if f.metadata()?.len() == 0 {
            return Ok(Arc::new(AlignedBuf::from_bytes(&[])));
        }
        // Safety: blobs are immutable once written; `put` replaces by rename.
        let map = unsafe { memmap2::Mmap::map(&f)? };
        Ok(Arc::new(Mapped(map)))
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = Vec::new();
        Self::walk(&self.root, "", &mut out)?;
        out.retain(|n| n.starts_with(prefix));
        out.sort();
        Ok(out)
    }
    fn delete(&self, name: &str) -> Result<()> {
        match fs::remove_file(self.path(name)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
    fn size(&self, name: &str) -> Result<u64> {
        match fs::metadata(self.path(name)) {
            Ok(m) => Ok(m.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(Error::NotFound(name.to_string())),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exercise(s: &dyn BlobStore) {
        s.put("a/one", b"hello").unwrap();
        s.put("a/two", &[7u8; 100]).unwrap();
        s.put("b", b"").unwrap();
        assert_eq!(s.get("a/one").unwrap().bytes(), b"hello");
        assert_eq!(s.get("a/two").unwrap().bytes().as_ptr() as usize % 16, 0);
        assert_eq!(s.get("b").unwrap().bytes(), b"");
        assert_eq!(s.size("a/two").unwrap(), 100);
        assert_eq!(s.list("a/").unwrap(), vec!["a/one".to_string(), "a/two".to_string()]);
        s.put("a/one", b"replaced").unwrap();
        assert_eq!(s.get("a/one").unwrap().bytes(), b"replaced");
        s.delete("a/one").unwrap();
        assert!(matches!(s.get("a/one"), Err(Error::NotFound(_))));
    }

    #[test]
    fn mem_store() {
        exercise(&MemStore::new());
    }

    #[test]
    fn fs_store() {
        let dir = std::env::temp_dir().join(format!("talash-store-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        exercise(&FsStore::new(&dir).unwrap());
        let _ = fs::remove_dir_all(&dir);
    }
}
