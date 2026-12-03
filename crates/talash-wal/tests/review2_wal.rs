//! Review 2: defects in the write-ahead log, each confirmed by a failing test.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use talash_types::{Event, RunKind, RunStart};
use talash_wal::{Wal, WalConfig};

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("talash-review2-wal-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn start(run: u128, inputs: Vec<Arc<str>>) -> Event {
    Event::Start(RunStart {
        run_id: run,
        trace_id: run,
        parent_id: 0,
        thread_id: 0,
        project: Arc::from("p"),
        ts: run as u64,
        kind: RunKind::Llm,
        name: Arc::from("n"),
        attrs: vec![],
        tags: vec![],
        inputs,
    })
}

/// `Wal::append` runs the encoder (which records every message body it
/// emits in the file's `seen` set) before it checks the size limit. When the
/// check rejects the record, nothing is written but the bodies stay marked as
/// written. The next event carrying the same body is then encoded as a
/// 16-byte reference to a body that is not in the file: it is accepted and
/// synced, and every later replay of the file fails with `Corrupt`, so
/// `Durable::open` can never open the shard again. Any other error after
/// `encode` (an I/O error on `write_all`) poisons the set the same way.
#[test]
fn rejected_append_leaves_its_bodies_marked_as_written() {
    let d = dir("poison");
    let mut wal = Wal::open(&d, WalConfig::default(), 1).unwrap();
    let small: Arc<str> = Arc::from("a normal message");
    wal.append(&start(1, vec![small.clone()])).unwrap();

    // One body just over the record limit (1 GiB): rejected, as documented.
    let big: Arc<str> = Arc::from("x".repeat((1 << 30) + 1));
    assert!(wal.append(&start(2, vec![big.clone()])).is_err(), "oversized event must be rejected");

    // As fixed: the rejected record wrote nothing, so its body is not treated
    // as present. An event repeating that body must carry it in full, which
    // makes it too large as well, instead of becoming a dangling reference.
    assert!(wal.append(&start(3, vec![small.clone(), big.clone()])).is_err(), "the body was never written");
    drop(big);
    // The log carries on normally with the next acceptable event.
    let seq = wal.append(&start(4, vec![small.clone()])).expect("a normal event after the rejections");
    assert_eq!(seq, 2, "rejected events take no sequence number");
    wal.sync().unwrap();
    drop(wal);

    // Recovery: the log must replay what it acknowledged.
    let mut wal = Wal::open(&d, WalConfig::default(), 1).unwrap();
    let mut got = Vec::new();
    let res = wal.replay(1, |s, _| {
        got.push(s);
        Ok(())
    });
    let _ = fs::remove_dir_all(&d);
    assert!(res.is_ok(), "replay of an acknowledged log fails: {:?} (record {seq} refers to a body never written)", res.err());
    assert_eq!(got, vec![1, seq]);
}
