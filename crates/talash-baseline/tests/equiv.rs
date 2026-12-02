//! The event-log baseline must return exactly what the brute-force oracle
//! returns, at every point in the stream, sealed or not.

use std::collections::HashSet;
use std::sync::Arc;

use talash_baseline::Baseline;
use talash_gen::{generate, GenConfig, GenInfo, Oracle};
use talash_types::util::Rng;
use talash_types::{Event, Filter, Id, NumField, Stats, TraceEngine, Value};

fn filters(project: &str, info: &GenInfo, rng: &mut Rng, t0: u64, t1: u64) -> Vec<Filter> {
    let f = || Filter::new(project);
    let from = rng.range(t0, t1);
    let mut v = vec![
        f(),
        f().eq("kind", "llm"),
        f().eq("status", "error"),
        f().eq("status", "open"),
        f().eq("status", "success").eq("env", "staging"),
        f().eq("status", "error").eq("kind", "tool"),
        f().eq("model", "tiny-rare"),
        f().eq("tag", "vip"),
        f().eq("tag", "beta").eq("status", "error"),
        f().eq("name", "shell"),
        f().eq("name", "agent").eq("status", "success"),
        f().eq("model", "nope"),
        f().eq("no_such_key", "x"),
        f().eq("status", "bogus"),
        f().eq("status", "open").eq("status", "error"),
        f().eq("status", "error").eq("status", "error"),
        f().eq_value("model", Value::Int(3)),
        f().time(from, from + 3_600_000_000),
        f().time(from, from + 900_000_000).eq("kind", "tool"),
        f().time(from, from + 900_000_000).eq("status", "error"),
        f().time(t1, t0),
        f().range(NumField::LatencyMicros, 5_000_000, u64::MAX),
        f().range(NumField::LatencyMicros, 0, 200_000).eq("status", "success"),
        f().range(NumField::Tokens, 1, 400).eq("kind", "llm"),
        f().range(NumField::Tokens, 0, 0),
        f().range(NumField::CostNanos, 1_000_000, u64::MAX).eq("status", "error"),
        f().eq("status", "open").range(NumField::Tokens, 0, 10),
    ];
    for _ in 0..3 {
        let m = &info.models[rng.below(info.models.len() as u64) as usize];
        v.push(f().eq("model", m).eq("status", "success"));
    }
    v
}

fn check(lake: &Baseline, oracle: &Oracle, events: &[Event], info: &GenInfo, seed: u64, label: &str) {
    let mut rng = Rng::new(seed);
    let mut st = Stats::default();
    let (t0, t1) = (events[0].ts(), events[events.len() - 1].ts() + 1);
    let mut nonempty = 0;
    for project in info.projects.iter().map(String::as_str).chain(["no-such-project"]) {
        for f in filters(project, info, &mut rng, t0, t1) {
            for k in [0, 1, 20, 5000] {
                let want = oracle.top_runs(&f, k, &mut st);
                nonempty += !want.is_empty() as u32;
                assert_eq!(lake.top_runs(&f, k, &mut st), want, "{label}: top_runs k={k} {f:?}");
            }
            assert_eq!(lake.aggregate(&f, &mut st), oracle.aggregate(&f, &mut st), "{label}: aggregate {f:?}");
        }
        for max in [0.0, 0.5, 1.0, f64::NAN] {
            for k in [1, 50] {
                assert_eq!(
                    lake.feedback(project, "user_score", max, k, &mut st),
                    oracle.feedback(project, "user_score", max, k, &mut st),
                    "{label}: feedback {project} {max} {k}"
                );
            }
        }
        assert!(lake.feedback(project, "other_key", 1.0, 5, &mut st).is_empty());
    }
    assert!(nonempty > 100, "{label}: too few non-empty results ({nonempty})");

    let mut traces: Vec<(Arc<str>, Id)> = Vec::new();
    for ev in events {
        if let Event::Start(s) = ev {
            if s.parent_id == 0 {
                traces.push((s.project.clone(), s.trace_id));
            }
            if rng.chance(0.01) {
                if let Some((_, c)) = s.attrs.iter().find(|(k, _)| &**k == "customer") {
                    let f = Filter::new(&s.project).eq_value("customer", c.clone());
                    assert_eq!(lake.top_runs(&f, 20, &mut st), oracle.top_runs(&f, 20, &mut st), "{label}: {f:?}");
                    assert_eq!(lake.aggregate(&f, &mut st), oracle.aggregate(&f, &mut st), "{label}: {f:?}");
                }
            }
        }
    }
    for (project, tid) in &traces {
        for payload in [false, true] {
            let want = oracle.trace(project, *tid, payload, &mut st);
            assert!(!want.runs.is_empty());
            assert_eq!(lake.trace(project, *tid, payload, &mut st), want, "{label}: trace {tid} payload={payload}");
        }
        // Wrong project sees nothing.
        assert!(lake.trace("no-such-project", *tid, true, &mut st).runs.is_empty());
    }
    assert!(lake.trace("proj-a", 12345, true, &mut st).runs.is_empty());

    let terms = info.needles.iter().chain(&info.vocab[..3]).chain(&info.vocab[3000..3010]);
    for term in terms.map(String::as_str).chain(["absentterm"]) {
        for project in &info.projects[..3] {
            assert_eq!(
                lake.search(project, term, &mut st),
                oracle.search(project, term, &mut st),
                "{label}: search {project} {term}"
            );
        }
    }
}

fn workload() -> (Vec<Event>, GenInfo) {
    generate(&GenConfig { threads: 260, seed: 3, p_crash: 0.06, p_late: 0.06, ..Default::default() })
}

#[test]
fn matches_oracle_throughout_the_stream() {
    let (events, info) = workload();
    let mut lake = Baseline::with_segment_events(1500);
    let mut oracle = Oracle::default();
    let checkpoints = [events.len() / 5, events.len() / 2, events.len() * 4 / 5, events.len()];
    let mut done = 0;
    for (i, &upto) in checkpoints.iter().enumerate() {
        for ev in &events[done..upto] {
            lake.ingest(ev).unwrap();
            oracle.ingest(ev).unwrap();
        }
        done = upto;
        check(&lake, &oracle, &events[..upto], &info, 10 + i as u64, &format!("checkpoint {i}"));
        if i == 1 {
            lake.flush().unwrap(); // flushing mid-stream must not change answers
            check(&lake, &oracle, &events[..upto], &info, 20, "after mid flush");
        }
    }
    assert!(lake.segment_count() > 10, "only {} segments", lake.segment_count());
    check(&lake, &oracle, &events, &info, 30, "before flush");

    lake.flush().unwrap();
    assert_eq!(lake.unsealed_rows(), 0);
    check(&lake, &oracle, &events, &info, 31, "after flush");
}

#[test]
fn ignores_duplicate_and_orphan_events() {
    let (events, info) = workload();
    let mut lake = Baseline::with_segment_events(1500);
    let mut oracle = Oracle::default();
    let mut rng = Rng::new(5);
    let mut replay: Vec<&Event> = Vec::new();
    for ev in &events[..events.len() / 3] {
        lake.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
        // Re-deliver some events at once and remember some ends for much later.
        if rng.chance(0.05) {
            lake.ingest(ev).unwrap();
            oracle.ingest(ev).unwrap();
        }
        if matches!(ev, Event::End(_)) && rng.chance(0.05) {
            replay.push(ev);
        }
    }
    for ev in replay {
        lake.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
    }
    if let Some(Event::End(e)) = events.iter().find(|e| matches!(e, Event::End(_))) {
        let mut orphan = e.clone();
        orphan.run_id = 42;
        lake.ingest(&Event::End(orphan.clone())).unwrap();
        oracle.ingest(&Event::End(orphan)).unwrap();
    }
    check(&lake, &oracle, &events[..events.len() / 3], &info, 40, "duplicates");
}

#[test]
fn sizes_are_sane() {
    let (events, _) = workload();
    let mut lake = Baseline::with_segment_events(1500);
    let mut distinct: HashSet<&str> = HashSet::new();
    let mut distinct_compressed = 0u64;
    for ev in &events {
        lake.ingest(ev).unwrap();
        let msgs = match ev {
            Event::Start(s) => &s.inputs[..],
            Event::End(e) => &e.outputs[..],
            _ => &[],
        };
        for m in msgs {
            if distinct.insert(m) {
                distinct_compressed += lz4_flex::block::compress(m.as_bytes()).len() as u64;
            }
        }
    }
    let s = lake.sizes();
    assert!(s.core_bytes > 0 && s.payload_bytes > 0 && s.text_index_bytes > 0);
    // Whole conversations are re-stored per event, so payloads dwarf the unique text.
    assert!(
        s.payload_bytes > 3 * distinct_compressed,
        "payload {} vs distinct compressed {}",
        s.payload_bytes,
        distinct_compressed
    );
    assert_eq!(lake.name(), "event-log");
}
