//! Review: a job carries its own copy of the segment-id counter. A job still
//! running when its lake is dropped and the store reopened (a host recovering
//! in-process while a worker holds a job) allocates ids the new lake also
//! allocates, and overwrites a committed segment.

use std::sync::Arc;

use talash_core::{Config, Lake, PlainText};
use talash_types::{BlobStore, Event, Filter, MemStore, RunEnd, RunKind, RunStart, Stats, Status, TraceEngine};

fn run(lake: &mut Lake<PlainText>, id: u128, ts: u64) {
    lake.ingest(&Event::Start(RunStart {
        run_id: id,
        trace_id: id,
        parent_id: 0,
        thread_id: 0,
        project: Arc::from("p"),
        ts,
        kind: RunKind::Chain,
        name: Arc::from("n"),
        attrs: vec![],
        tags: vec![],
        inputs: vec![],
    }))
    .unwrap();
    lake.ingest(&Event::End(RunEnd {
        run_id: id,
        trace_id: id,
        thread_id: 0,
        project: Arc::from("p"),
        ts: ts + 1,
        status: Status::Success,
        tokens: 1,
        cost_nanos: 1,
        outputs: vec![],
    }))
    .unwrap();
}

#[test]
fn job_outliving_its_lake_overwrites_a_committed_segment() {
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let cfg = Config { segment_rows: 1, inline_jobs: false, ..Default::default() };

    let mut first: Lake<PlainText> = Lake::open(store.clone(), cfg.clone()).unwrap();
    run(&mut first, 1, 100);
    first.checkpoint().unwrap(); // commits the project, no segments
    let zombie = first.take_job().expect("seal job for run 1");
    drop(first);

    let mut second: Lake<PlainText> = Lake::open(store.clone(), cfg.clone()).unwrap();
    run(&mut second, 2, 200);
    while let Some(job) = second.take_job() {
        second.finish_job(job.run()).unwrap();
    }
    second.checkpoint().unwrap(); // commits run 2's segment
    drop(second);

    let _ = zombie.run(); // the old worker finally gets to it

    let third: Lake<PlainText> = Lake::open(store, cfg).unwrap();
    let mut st = Stats::default();
    let got: Vec<u128> = third.top_runs(&Filter::new("p"), 10, &mut st).iter().map(|r| r.run_id).collect();
    assert_eq!(got, vec![2], "the committed run was replaced by the zombie job's output");
}
