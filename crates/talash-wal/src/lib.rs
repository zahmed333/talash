//! A write-ahead log of trace events.
//!
//! A host appends each event here and syncs before acknowledging it, then
//! hands it to the lake under the sequence number the log assigned. After a
//! crash it replays from `Lake::replay_from`. After each lake commit it
//! truncates everything older than that.
//!
//! An agent re-sends its whole conversation with every model call, so logging
//! events verbatim would write the same messages over and over. Within one
//! log file each distinct message body is written once; later uses are a
//! 16-byte reference. Replaying a file therefore reads it from its start.

mod codec;

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use hashbrown::{HashMap, HashSet};
use talash_types::util::hash64_seed;
use talash_types::{Error, Event, Result};

const MAGIC: u64 = 0x3130_4c41_574c_5454; // "TTLWAL01"
const HEADER: usize = 24; // magic, first sequence number, hash seed
const RECORD_HEADER: usize = 16; // payload length u32, check u32, sequence u64
/// Larger than any sane event; a longer length means a torn or corrupt record.
const MAX_RECORD: usize = 1 << 30;

#[derive(Clone, Debug)]
pub struct WalConfig {
    /// Start a new file once the current one reaches this size.
    pub file_bytes: u64,
}

impl Default for WalConfig {
    fn default() -> WalConfig {
        WalConfig { file_bytes: 64 << 20 }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplayStats {
    /// Records handed to the callback.
    pub applied: u64,
    /// Records read only to rebuild a file's message dictionary.
    pub skipped: u64,
    pub bytes: u64,
}

struct Current {
    out: BufWriter<File>,
    bytes: u64,
    seed: u64,
    /// Message bodies already written to this file.
    seen: HashSet<u128>,
}

pub struct Wal {
    dir: PathBuf,
    cfg: WalConfig,
    /// (first sequence number, path), ascending. The last may be `current`.
    files: Vec<(u64, PathBuf)>,
    current: Option<Current>,
    next_seq: u64,
    scratch: Vec<u8>,
    new_keys: Vec<u128>,
    /// A write failed: the file may hold half a record, so nothing more is
    /// appended until the log is reopened (which cuts the file back).
    failed: bool,
}

fn file_name(first_seq: u64) -> String {
    format!("wal-{first_seq:020}.log")
}

/// Covers the payload and every bit of the sequence number.
fn check(seq: u64, payload: &[u8]) -> u32 {
    let h = hash64_seed(payload, seq);
    (h ^ (h >> 32)) as u32
}

impl Wal {
    /// Open the log in `dir`. New records are numbered from the larger of
    /// what the log itself implies and `min_next_seq` (pass the lake's
    /// `last_seq() + 1`, so numbers keep increasing after a full truncation).
    /// A torn record at the end of the newest file is cut off.
    pub fn open(dir: impl AsRef<Path>, cfg: WalConfig, min_next_seq: u64) -> Result<Wal> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let mut files: Vec<(u64, PathBuf)> = Vec::new();
        for e in fs::read_dir(&dir)? {
            let e = e?;
            let name = e.file_name().to_string_lossy().into_owned();
            if let Some(first) = name.strip_prefix("wal-").and_then(|s| s.strip_suffix(".log")) {
                if let Ok(first) = first.parse::<u64>() {
                    files.push((first, e.path()));
                }
            }
        }
        files.sort();
        let mut next_seq = min_next_seq.max(1);
        // Only the newest file can end in a torn record: older ones were
        // closed by a later open, which cut any torn tail off then.
        if let Some((first, path)) = files.last().cloned() {
            let (last, valid_len) = scan_tail(&path, first)?;
            if valid_len < fs::metadata(&path)?.len() {
                // Normally a write cut short by a crash. Keep the bytes being
                // cut beside the log in case they were something else.
                let mut all = Vec::new();
                File::open(&path)?.read_to_end(&mut all)?;
                fs::write(path.with_extension("torn"), &all[valid_len as usize..])?;
                OpenOptions::new().write(true).open(&path)?.set_len(valid_len)?;
            }
            next_seq = next_seq.max(last.map_or(first, |s| s + 1));
        }
        Ok(Wal { dir, cfg, files, current: None, next_seq, scratch: Vec::new(), new_keys: Vec::new(), failed: false })
    }

    /// The sequence number the next appended event will get.
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub fn file_count(&self) -> usize {
        self.files.len()
    }

    /// The first sequence number of each log file, oldest first.
    pub fn file_starts(&self) -> Vec<u64> {
        self.files.iter().map(|f| f.0).collect()
    }

    fn roll(&mut self) -> Result<()> {
        if let Some(mut c) = self.current.take() {
            c.out.flush()?;
            c.out.get_ref().sync_data()?;
        }
        let path = self.dir.join(file_name(self.next_seq));
        let mut out = BufWriter::with_capacity(1 << 20, File::create(&path)?);
        let seed = {
            use std::hash::{BuildHasher, Hasher};
            std::collections::hash_map::RandomState::new().build_hasher().finish()
        };
        out.write_all(&MAGIC.to_le_bytes())?;
        out.write_all(&self.next_seq.to_le_bytes())?;
        out.write_all(&seed.to_le_bytes())?;
        // A stale file of the same name (left by a crash before anything in
        // it was synced) is simply replaced.
        self.files.retain(|f| f.0 != self.next_seq);
        self.files.push((self.next_seq, path));
        sync_dir(&self.dir);
        self.current = Some(Current { out, bytes: HEADER as u64, seed, seen: HashSet::new() });
        Ok(())
    }

    /// Append an event and return its sequence number. Buffered: the event is
    /// durable only after [`Wal::sync`].
    pub fn append(&mut self, ev: &Event) -> Result<u64> {
        if self.failed {
            return Err(Error::Invalid("the log failed a write; reopen it before appending".into()));
        }
        if self.current.as_ref().is_none_or(|c| c.bytes >= self.cfg.file_bytes) {
            if let Err(e) = self.roll() {
                self.failed = true;
                return Err(e);
            }
        }
        let c = self.current.as_mut().expect("rolled above");
        let seq = self.next_seq;
        self.scratch.clear();
        self.new_keys.clear();
        codec::encode(ev, c.seed, &c.seen, &mut self.new_keys, &mut self.scratch);
        if self.scratch.len() > MAX_RECORD {
            // Nothing was written, and no body was recorded as written.
            return Err(Error::Invalid("event too large for the log".into()));
        }
        let (len, sum) = ((self.scratch.len() as u32).to_le_bytes(), check(seq, &self.scratch).to_le_bytes());
        let wrote = c
            .out
            .write_all(&len)
            .and_then(|_| c.out.write_all(&sum))
            .and_then(|_| c.out.write_all(&seq.to_le_bytes()))
            .and_then(|_| c.out.write_all(&self.scratch));
        if let Err(e) = wrote {
            self.failed = true;
            return Err(e.into());
        }
        c.seen.extend(self.new_keys.drain(..));
        c.bytes += (RECORD_HEADER + self.scratch.len()) as u64;
        self.next_seq += 1;
        Ok(seq)
    }

    /// Make everything appended so far durable.
    pub fn sync(&mut self) -> Result<()> {
        if let Some(c) = self.current.as_mut() {
            if let Err(e) = c.out.flush().and_then(|_| c.out.get_ref().sync_data()) {
                self.failed = true;
                return Err(e.into());
            }
        }
        Ok(())
    }

    /// Sync and close the file being written, so that a following
    /// `truncate_before` may remove it and the next append starts a new one.
    pub fn finish(&mut self) -> Result<()> {
        if let Some(mut c) = self.current.take() {
            c.out.flush()?;
            c.out.get_ref().sync_data()?;
        }
        Ok(())
    }

    /// Call `f(sequence number, event)` for every record numbered `from` or
    /// later, in order. Call before appending.
    pub fn replay(&mut self, from: u64, mut f: impl FnMut(u64, Event) -> Result<()>) -> Result<ReplayStats> {
        self.sync()?;
        let mut stats = ReplayStats::default();
        // Where the previous file read left off: the next must carry on from there.
        let mut carry_on: Option<u64> = None;
        for i in 0..self.files.len() {
            // A file is needed only if it can hold a record numbered `from` or later.
            if self.files.get(i + 1).is_some_and(|next| next.0 <= from) {
                continue;
            }
            let (first, path) = &self.files[i];
            let mut bytes = Vec::new();
            File::open(path)?.read_to_end(&mut bytes)?;
            stats.bytes += bytes.len() as u64;
            let last_file = i + 1 == self.files.len();
            if bytes.len() < HEADER && last_file {
                break; // a file created just before a crash, never synced
            }
            let Some(seed) = read_header(&bytes, *first) else {
                return Err(Error::Corrupt(format!("log file {} has a bad header", path.display())));
            };
            if carry_on.is_some_and(|next| next != *first) {
                return Err(Error::Corrupt(format!(
                    "log file {} starts at {first} but the file before it ends at {}: a file is missing",
                    path.display(),
                    carry_on.unwrap_or(0).saturating_sub(1)
                )));
            }
            let mut dict: HashMap<u128, Arc<str>> = HashMap::new();
            let (mut at, mut expect) = (HEADER, *first);
            while let Some((seq, payload, next)) = read_record(&bytes, at) {
                if seq != expect {
                    break; // records in a file are numbered consecutively
                }
                expect += 1;
                let ev = codec::decode(payload, seed, &mut dict)?;
                if seq >= from {
                    f(seq, ev)?;
                    stats.applied += 1;
                } else {
                    stats.skipped += 1;
                }
                at = next;
            }
            if at != bytes.len() && !last_file {
                return Err(Error::Corrupt(format!("log file {} is damaged at byte {at}", path.display())));
            }
            carry_on = Some(expect);
        }
        Ok(stats)
    }

    /// Delete files that hold only records numbered below `seq`. Returns how
    /// many were deleted.
    pub fn truncate_before(&mut self, seq: u64) -> Result<usize> {
        let mut deleted = 0;
        // File i can go once the file after it starts at or below `seq`.
        while self.files.len() > 1 && self.files[1].0 <= seq {
            let (_, path) = self.files.remove(0);
            fs::remove_file(&path)?;
            let _ = fs::remove_file(path.with_extension("torn"));
            deleted += 1;
        }
        // The only file left can go too if the log has moved past it and it is closed.
        if self.files.len() == 1 && self.next_seq <= seq && self.current.is_none() {
            let (_, path) = self.files.remove(0);
            fs::remove_file(&path)?;
            deleted += 1;
        }
        Ok(deleted)
    }
}

/// Make a newly created or removed file name durable. Only Unix can sync a
/// directory; elsewhere the file system's own journal is relied on.
fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    #[cfg(not(unix))]
    let _ = dir;
}

fn read_header(bytes: &[u8], first_seq: u64) -> Option<u64> {
    let u = |at: usize| Some(u64::from_le_bytes(bytes.get(at..at + 8)?.try_into().ok()?));
    (u(0)? == MAGIC && u(8)? == first_seq).then_some(())?;
    u(16)
}

/// The record at `at`: (sequence number, payload, offset of the next record),
/// or `None` if there is no intact record there.
fn read_record(bytes: &[u8], at: usize) -> Option<(u64, &[u8], usize)> {
    let head = bytes.get(at..at + RECORD_HEADER)?;
    let len = u32::from_le_bytes(head[0..4].try_into().ok()?) as usize;
    let sum = u32::from_le_bytes(head[4..8].try_into().ok()?);
    let seq = u64::from_le_bytes(head[8..16].try_into().ok()?);
    if len > MAX_RECORD {
        return None;
    }
    let payload = bytes.get(at + RECORD_HEADER..at + RECORD_HEADER + len)?;
    (check(seq, payload) == sum).then_some((seq, payload, at + RECORD_HEADER + len))
}

/// The last intact record's sequence number in a file, and the length of the
/// file's intact prefix.
fn scan_tail(path: &Path, first_seq: u64) -> Result<(Option<u64>, u64)> {
    let mut bytes = Vec::new();
    File::open(path)?.read_to_end(&mut bytes)?;
    if bytes.len() < HEADER {
        return Ok((None, 0)); // created just before a crash, never synced
    }
    if read_header(&bytes, first_seq).is_none() {
        if bytes.iter().all(|&b| b == 0) {
            return Ok((None, 0)); // space was reserved but nothing reached the disk
        }
        return Err(Error::Corrupt(format!("log file {} has a bad header", path.display())));
    }
    let (mut at, mut last) = (HEADER, None);
    while let Some((seq, _, next)) = read_record(&bytes, at) {
        if seq != last.map_or(first_seq, |s: u64| s + 1) {
            break;
        }
        last = Some(seq);
        at = next;
    }
    Ok((last, at as u64))
}
