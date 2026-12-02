//! Review: targeted cases for defects found by reading the write path.
//! Each test here failed against the code as reviewed.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use talash_core::{Config, Lake, PlainText};
use talash_gen::Oracle;
use talash_types::{
    BlobStore, Event, Filter, Id, MemStore, RunEnd, RunKind, RunStart, Stats, Status, TraceEngine,
};

fn start(run: Id, trace: Id, parent: Id, thread: Id, project: &str, ts: u64, inputs: &[&str]) -> Event {
    Event::Start(RunStart {
        run_id: run,
        trace_id: trace,
        parent_id: parent,
        thread_id: thread,
        project: Arc::from(project),
        ts,
        kind: RunKind::Chain,
        name: Arc::from("n"),
        attrs: vec![],
        tags: vec![],
        inputs: inputs.iter().map(|s| Arc::from(*s)).collect(),
    })
}

fn end(run: Id, trace: Id, thread: Id, project: &str, ts: u64, outputs: &[&str]) -> Event {
    Event::End(RunEnd {
        run_id: run,
        trace_id: trace,
        thread_id: thread,
        project: Arc::from(project),
        ts,
        status: Status::Success,
        tokens: 1,
        cost_nanos: 1,
        outputs: outputs.iter().map(|s| Arc::from(*s)).collect(),
    })
}

/// Search attributes a run's output messages to the thread named on its End
/// event; the contract (and the oracle) use the run's thread, from its Start.
#[test]
fn search_attributes_outputs_to_the_end_events_thread() {
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), Config::default()).unwrap();
    let mut oracle = Oracle::default();
    for ev in [
        start(1, 10, 0, 7, "p", 100, &["hello"]),
        // Many producers only know the run id when they report the end.
        end(1, 10, 0, "p", 200, &["needle"]),
    ] {
        lake.ingest(&ev).unwrap();
        oracle.ingest(&ev).unwrap();
    }
    let mut st = Stats::default();
    assert_eq!(lake.search("p", "needle", &mut st), oracle.search("p", "needle", &mut st));
}

/// The thread id is stored once per (trace id) in the open table and once per
/// trace in a segment, taken from the first run seen. A trace id reused by
/// another project (or runs of one trace on different threads) report the
/// wrong thread through `scan`.
#[test]
fn scan_reports_the_first_runs_thread_for_every_run_of_a_trace_id() {
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), Config::default()).unwrap();
    for ev in [
        start(1, 10, 0, 7, "a", 100, &[]),
        start(2, 10, 0, 9, "b", 110, &[]), // same trace id, another project, another thread
        end(1, 10, 7, "a", 200, &[]),
        end(2, 10, 9, "b", 210, &[]),
    ] {
        lake.ingest(&ev).unwrap();
    }
    for sealed in [false, true] {
        if sealed {
            lake.flush().unwrap();
            assert_eq!(lake.unsealed_rows(), 0);
        }
        let mut got = Vec::new();
        lake.scan(&Filter::new("b"), &mut |d| {
            got.push(d.thread_id);
            true
        });
        assert_eq!(got, vec![9], "sealed={sealed}");
    }
}

/// `Config::expire_every = 0` is accepted by `open` and then divides by zero
/// on the first `ingest`.
#[test]
fn expire_every_zero_is_rejected_or_harmless() {
    let cfg = Config { expire_every: 0, ..Default::default() };
    let Ok(mut lake) = Lake::<PlainText>::open(Arc::new(MemStore::new()), cfg) else { return };
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = lake.ingest(&start(1, 1, 0, 0, "p", 1, &[]));
    }));
    assert!(r.is_ok(), "ingest panicked with expire_every = 0");
}

/// Fails the n-th segment write from the moment it is armed.
struct FailNth {
    inner: MemStore,
    armed: AtomicBool,
    seen: AtomicUsize,
    nth: usize,
}

impl BlobStore for FailNth {
    fn put(&self, name: &str, data: &[u8]) -> talash_types::Result<()> {
        if name.starts_with("seg/") && self.armed.load(Ordering::Relaxed) {
            if self.seen.fetch_add(1, Ordering::Relaxed) + 1 == self.nth {
                return Err(talash_types::Error::Io(std::io::Error::other("disk full")));
            }
        }
        self.inner.put(name, data)
    }
    fn get(&self, name: &str) -> talash_types::Result<Arc<dyn talash_types::Blob>> {
        self.inner.get(name)
    }
    fn list(&self, prefix: &str) -> talash_types::Result<Vec<String>> {
        self.inner.list(prefix)
    }
    fn delete(&self, name: &str) -> talash_types::Result<()> {
        self.inner.delete(name)
    }
    fn size(&self, name: &str) -> talash_types::Result<u64> {
        self.inner.size(name)
    }
}

/// A seal (or compaction) job that writes several segments and fails part
/// way leaves the segments it did write in the store: nothing records them,
/// so they survive every later checkpoint (until the next `open`).
#[test]
fn partly_failed_job_leaves_its_written_segments_behind() {
    let store = Arc::new(FailNth { inner: MemStore::new(), armed: AtomicBool::new(false), seen: AtomicUsize::new(0), nth: 2 });
    let cfg = Config { segment_rows: 65_536, ..Default::default() };
    let mut lake: Lake<PlainText> = Lake::open(store.clone(), cfg).unwrap();
    // 70,000 single-run traces: more than one segment's worth, all frozen in one batch by seal_all.
    for i in 0..70_000u128 {
        let ts = 1_000 + i as u64;
        lake.ingest(&start(i + 1, i + 1, 0, 0, "p", ts, &[])).unwrap();
        if i < 60_000 {
            lake.ingest(&end(i + 1, i + 1, 0, "p", ts + 1, &[])).unwrap();
        }
    }
    assert_eq!(lake.segment_count(), 0);
    store.armed.store(true, Ordering::Relaxed);
    assert!(lake.seal_all().is_err(), "the second segment write should fail");
    store.armed.store(false, Ordering::Relaxed);
    lake.seal_all().unwrap(); // retry succeeds
    lake.checkpoint().unwrap();
    assert_eq!(
        store.inner.list("seg/").unwrap().len(),
        lake.segment_count(),
        "segment blobs not referenced by the lake are left in the store"
    );
}

/// A segment whose field table does not start at ordinal 0 passes
/// `Segment::open`'s checks, then `val_field` underflows (a panic, not
/// `Error::Corrupt`) on the first scan or compaction.
#[test]
fn malformed_field_table_panics_instead_of_corrupt() {
    let store = Arc::new(MemStore::new());
    {
        let mut lake: Lake<PlainText> = Lake::open(store.clone(), Config::default()).unwrap();
        lake.ingest(&start(1, 1, 0, 0, "p", 10, &[])).unwrap();
        lake.ingest(&end(1, 1, 0, "p", 20, &[])).unwrap();
        lake.flush().unwrap();
        assert_eq!(lake.segment_count(), 1);
    }
    let name = store.list("seg/").unwrap().pop().unwrap();
    let mut b = store.get(&name).unwrap().bytes().to_vec();
    let u64_at = |b: &[u8], at: usize| u64::from_le_bytes(b[at..at + 8].try_into().unwrap()) as usize;
    let len = b.len();
    let (table_off, count) = (u64_at(&b, len - 24), u64_at(&b, len - 16));
    let mut fields_off = None;
    for i in 0..count {
        let e = table_off + i * 24;
        if u64_at(&b, e) == 40 {
            fields_off = Some(u64_at(&b, e + 8));
        }
    }
    // FieldEntry { project, field, first, n }: shift the first entry to start at ordinal 1.
    let at = fields_off.expect("fields section");
    let n = u32::from_le_bytes(b[at + 12..at + 16].try_into().unwrap());
    assert!(n >= 1);
    b[at + 8..at + 12].copy_from_slice(&1u32.to_le_bytes());
    b[at + 12..at + 16].copy_from_slice(&(n - 1).to_le_bytes());
    store.put(&name, &b).unwrap();

    let lake: Lake<PlainText> = match Lake::open(store.clone(), Config::default()) {
        Ok(l) => l,
        Err(_) => return, // rejected as corrupt: fine
    };
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        lake.scan(&Filter::new("p"), &mut |_| true);
    }));
    assert!(r.is_ok(), "scan over a malformed segment panicked");
}
