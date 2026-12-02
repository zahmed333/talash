use std::collections::HashSet;
use std::sync::Arc;

use talash_types::*;

use crate::*;

fn cfg(threads: usize) -> GenConfig {
    GenConfig { threads, ..Default::default() }
}

fn ev_key(e: &Event) -> String {
    format!("{e:?}")
}

#[test]
fn deterministic() {
    let (a, _) = generate(&cfg(40));
    let (b, _) = generate(&cfg(40));
    assert_eq!(a.len(), b.len());
    assert!(a.iter().zip(&b).all(|(x, y)| ev_key(x) == ev_key(y)));
    let (c, _) = generate(&GenConfig { seed: 8, ..cfg(40) });
    assert_ne!(ev_key(&a[0]), ev_key(&c[0]));
}

#[test]
fn sorted_and_start_before_end() {
    let (ev, _) = generate(&GenConfig { p_late: 0.3, ..cfg(80) });
    assert!(ev.windows(2).all(|w| w[0].ts() <= w[1].ts()));
    let mut started = HashSet::new();
    let mut ended = 0;
    for e in &ev {
        match e {
            Event::Start(s) => {
                assert!(started.insert(s.run_id), "unique run ids");
            }
            Event::End(r) => {
                assert!(started.contains(&r.run_id), "End before Start");
                ended += 1;
            }
            Event::Feedback(_) => {}
        }
    }
    assert!(ended > 0);
}

#[test]
fn crash_and_late_paths() {
    let (ev, _) = generate(&GenConfig { p_crash: 0.2, p_late: 0.5, ..cfg(100) });
    let mut open: HashSet<Id> = HashSet::new();
    let mut roots = HashSet::new();
    let mut late = 0;
    let mut start_ts = std::collections::HashMap::new();
    for e in &ev {
        match e {
            Event::Start(s) => {
                open.insert(s.run_id);
                if s.parent_id == 0 {
                    roots.insert(s.run_id);
                }
                start_ts.insert(s.run_id, s.ts);
            }
            Event::End(r) => {
                open.remove(&r.run_id);
                if roots.contains(&r.run_id) && r.ts - start_ts[&r.run_id] > 7_000_000_000 {
                    late += 1;
                }
            }
            _ => {}
        }
    }
    assert!(open.iter().any(|id| roots.contains(id)), "crashed root has no End");
    assert!(open.len() > 5);
    assert!(late > 0, "late root ends occur");
    // Ids are time-prefixed.
    let Event::Start(s) = ev.iter().find(|e| matches!(e, Event::Start(_))).unwrap() else { unreachable!() };
    assert!((s.run_id >> 32) as u64 >= EPOCH_MICROS);
}

#[test]
fn feedback_and_shape() {
    let (ev, info) = generate(&cfg(200));
    let fb: Vec<_> = ev.iter().filter_map(|e| if let Event::Feedback(f) = e { Some(f) } else { None }).collect();
    assert!(!fb.is_empty());
    assert!(fb.iter().all(|f| &*f.key == "user_score" && (f.score == 0.0 || f.score == 1.0)));
    assert_eq!(info.projects.len(), 8);
    assert_eq!(info.needles.len(), 40);
    assert_eq!(info.vocab.len(), 20_000);
    // Tool runs have no model attr; model runs do. Cost follows the price table.
    for e in &ev {
        if let Event::Start(s) = e {
            let has_model = s.attrs.iter().any(|(k, _)| &**k == "model");
            assert_eq!(has_model, s.kind != RunKind::Tool);
        }
        if let Event::End(r) = e {
            assert!(r.cost_nanos == 0 || r.tokens > 0);
        }
    }
}

#[test]
fn history_shares_arcs() {
    let (ev, _) = generate(&cfg(30));
    let llms: Vec<&RunStart> = ev
        .iter()
        .filter_map(|e| match e {
            Event::Start(s) if s.kind == RunKind::Llm => Some(s),
            _ => None,
        })
        .collect();
    // Within a thread, a later call's history starts with the same Arcs.
    let mut checked = 0;
    for a in &llms {
        for b in &llms {
            if a.thread_id == b.thread_id && a.inputs.len() < b.inputs.len() {
                assert!(a.inputs.iter().zip(&b.inputs).all(|(x, y)| Arc::ptr_eq(x, y)));
                checked += 1;
            }
        }
        if checked > 200 {
            break;
        }
    }
    assert!(checked > 0);
    // The system prompt is shared across a project's threads.
    let mut by_proj: std::collections::HashMap<&str, Vec<&Arc<str>>> = Default::default();
    for s in &llms {
        by_proj.entry(&s.project).or_default().push(&s.inputs[0]);
    }
    for v in by_proj.values() {
        assert!(v.iter().all(|m| Arc::ptr_eq(m, v[0])));
    }
}

// ------------------------------------------------------------ oracle rules

fn arc(s: &str) -> Arc<str> {
    Arc::from(s)
}

#[allow(clippy::too_many_arguments)]
fn start(run: Id, trace: Id, parent: Id, thread: Id, proj: &str, ts: u64, kind: RunKind, name: &str,
         attrs: &[(&str, &str)], tags: &[&str], inputs: &[&Arc<str>]) -> Event {
    Event::Start(RunStart {
        run_id: run,
        trace_id: trace,
        parent_id: parent,
        thread_id: thread,
        project: arc(proj),
        ts,
        kind,
        name: arc(name),
        attrs: attrs.iter().map(|(k, v)| (arc(k), Value::str(v))).collect(),
        tags: tags.iter().map(|t| arc(t)).collect(),
        inputs: inputs.iter().map(|m| (*m).clone()).collect(),
    })
}

fn end(run: Id, proj: &str, ts: u64, status: Status, tokens: u32, outputs: &[&Arc<str>]) -> Event {
    Event::End(RunEnd {
        run_id: run,
        trace_id: 0,
        thread_id: 0,
        project: arc(proj),
        ts,
        status,
        tokens,
        cost_nanos: tokens as u64 * 10,
        outputs: outputs.iter().map(|m| (*m).clone()).collect(),
    })
}

fn fb(trace: Id, proj: &str, ts: u64, key: &str, score: f64) -> Event {
    Event::Feedback(Feedback { trace_id: trace, project: arc(proj), ts, key: arc(key), score })
}

fn feed(evs: &[Event]) -> Oracle {
    let mut o = Oracle::default();
    for e in evs {
        o.ingest(e).unwrap();
    }
    o
}

fn top(o: &Oracle, f: &Filter, k: usize) -> Vec<(u64, Id)> {
    o.top_runs(f, k, &mut Stats::default()).into_iter().map(|r| (r.start, r.run_id)).collect()
}

#[test]
fn oracle_filters_and_ignore_rules() {
    let hello = arc("Hello world");
    let evs = vec![
        start(1, 1, 0, 7, "p", 100, RunKind::Chain, "agent", &[("model", "m1"), ("env", "prod")], &["vip"], &[&hello]),
        start(2, 1, 1, 7, "p", 200, RunKind::Llm, "chat", &[("model", "m1")], &[], &[&hello]),
        start(3, 1, 1, 7, "p", 200, RunKind::Tool, "shell", &[], &["vip", "beta"], &[]),
        start(4, 4, 0, 8, "q", 300, RunKind::Llm, "chat", &[("model", "m1")], &[], &[]),
        end(2, "p", 1_000_000_200, Status::Error, 5, &[]),
        // ignored: End for unknown run, second End, duplicate Start.
        end(99, "p", 500, Status::Success, 1, &[]),
        end(2, "p", 600, Status::Success, 9, &[]),
        start(2, 1, 1, 7, "p", 900, RunKind::Tool, "other", &[], &[], &[]),
        end(1, "p", 400, Status::Success, 50, &[]),
    ];
    let o = feed(&evs);
    let p = || Filter::new("p");
    assert_eq!(o.run_count(), 4);
    // newest first, ties by run_id descending
    assert_eq!(top(&o, &p(), 10), vec![(200, 3), (200, 2), (100, 1)]);
    assert_eq!(top(&o, &p(), 2), vec![(200, 3), (200, 2)]);
    assert_eq!(top(&o, &p().eq("status", "error"), 10), vec![(200, 2)]);
    assert_eq!(top(&o, &p().eq("status", "open"), 10), vec![(200, 3)]);
    assert_eq!(top(&o, &p().eq("kind", "llm"), 10), vec![(200, 2)]);
    assert_eq!(top(&o, &p().eq("name", "shell"), 10), vec![(200, 3)]);
    assert_eq!(top(&o, &p().eq("tag", "vip"), 10), vec![(200, 3), (100, 1)]);
    assert_eq!(top(&o, &p().eq("tag", "vip").eq("tag", "beta"), 10), vec![(200, 3)]);
    assert_eq!(top(&o, &p().eq("model", "m1"), 10), vec![(200, 2), (100, 1)]);
    assert_eq!(top(&o, &p().eq_value("model", Value::Int(1)), 10), vec![]);
    assert_eq!(top(&o, &p().eq("status", "nope"), 10), vec![]);
    assert_eq!(top(&o, &Filter::new("q"), 10), vec![(300, 4)]);
    // half-open time range
    assert_eq!(top(&o, &p().time(100, 200), 10), vec![(100, 1)]);
    assert_eq!(top(&o, &p().time(100, 201), 10).len(), 3);
    // latency range: inclusive; open runs (run 3) never match
    let lat = |lo, hi| p().range(NumField::LatencyMicros, lo, hi);
    assert_eq!(top(&o, &lat(0, u64::MAX), 10), vec![(200, 2), (100, 1)]);
    assert_eq!(top(&o, &lat(300, 300), 10), vec![(100, 1)]);
    assert_eq!(top(&o, &lat(1_000_000_000, u64::MAX), 10), vec![(200, 2)]);
    // tokens range includes open runs (0 tokens)
    assert_eq!(top(&o, &p().range(NumField::Tokens, 0, 0), 10), vec![(200, 3)]);
    // aggregate: the ignored duplicate End and Start changed nothing
    let a = o.aggregate(&p(), &mut Stats::default());
    assert_eq!(a, Agg { count: 3, tokens: 55, cost_nanos: 550 });
    let a = o.aggregate(&p().eq("kind", "llm"), &mut Stats::default());
    assert_eq!(a, Agg { count: 1, tokens: 5, cost_nanos: 50 });
}

#[test]
fn oracle_trace_and_search() {
    let a = arc("Alpha beta_1 GAMMA");
    let b = arc("delta, ALPHA!");
    let c = arc("naïve café");
    let evs = vec![
        start(10, 10, 0, 5, "p", 1000, RunKind::Chain, "agent", &[], &[], &[&a]),
        start(11, 10, 10, 5, "p", 1000, RunKind::Llm, "chat", &[], &[], &[&a, &b]),
        start(12, 12, 0, 0, "p", 3000, RunKind::Chain, "agent", &[], &[], &[&c]),
        start(13, 13, 0, 6, "p", 4000, RunKind::Chain, "agent", &[], &[], &[&c]),
        start(14, 14, 0, 9, "other", 4000, RunKind::Chain, "agent", &[], &[], &[&a]),
        end(11, "p", 2000, Status::Success, 3, &[&b]),
    ];
    let o = feed(&evs);
    let mut st = Stats::default();
    let t = o.trace("p", 10, true, &mut st);
    assert_eq!(t.runs.iter().map(|r| r.run_id).collect::<Vec<_>>(), vec![10, 11]); // (start, run_id)
    // run 10: a; run 11: a + b in, b out; each reference counts
    assert_eq!(t.payload_bytes, (a.len() * 2 + b.len() * 2) as u64);
    assert_eq!(o.trace("p", 10, false, &mut st).payload_bytes, 0);
    assert_eq!(t.runs[1].status, Status::Success);
    assert_eq!(t.runs[1].end, 2000);
    assert_eq!(t.runs[0].end, 0);
    assert!(o.trace("p", 999, true, &mut st).runs.is_empty());
    assert!(o.trace("other", 10, true, &mut st).runs.is_empty());
    // search: distinct, non-zero thread ids, ascending, per project
    assert_eq!(o.search("p", "alpha", &mut st), vec![5]);
    assert_eq!(o.search("p", "gamma", &mut st), vec![5]);
    assert_eq!(o.search("p", "beta_1", &mut st), vec![5]);
    assert_eq!(o.search("p", "beta", &mut st), Vec::<Id>::new()); // whole tokens only
    assert_eq!(o.search("p", "delta", &mut st), vec![5]); // from an output
    assert_eq!(o.search("p", "café", &mut st), vec![6]); // thread 0 excluded
    assert_eq!(o.search("other", "alpha", &mut st), vec![9]);
    assert_eq!(o.search("p", "alpha", &mut st), vec![5]); // cached path agrees
}

#[test]
fn oracle_feedback() {
    let evs = vec![
        // trace 1: root 1 (success), trace 2: root open, trace 3: no root known
        start(1, 1, 0, 1, "p", 10, RunKind::Chain, "agent", &[], &[], &[]),
        start(2, 2, 0, 1, "p", 20, RunKind::Chain, "agent", &[], &[], &[]),
        start(4, 3, 3, 1, "p", 30, RunKind::Llm, "chat", &[], &[], &[]),
        end(1, "p", 15, Status::Error, 1, &[]),
        fb(1, "p", 100, "s", 1.0),
        fb(1, "p", 300, "s", 0.0), // latest matching for max 1.0 is 300; for max 0.0 also 300
        fb(2, "p", 300, "s", 0.5),
        fb(3, "p", 200, "s", 0.0),
        fb(3, "p", 500, "s", 1.0), // not matching max 0.0
        fb(1, "p", 50, "other", 0.0),
        fb(1, "q", 50, "s", 0.0),
    ];
    let o = feed(&evs);
    let mut st = Stats::default();
    // max 1.0: trace 1 @300, trace 2 @300 (tie -> trace id desc), trace 3 @500
    assert_eq!(
        o.feedback("p", "s", 1.0, 10, &mut st),
        vec![(3, Status::Open), (2, Status::Open), (1, Status::Error)]
    );
    // max 0.0: trace 1 @300, trace 3 @200; trace 2 (0.5) excluded; 3's later 1.0 ignored
    assert_eq!(o.feedback("p", "s", 0.0, 10, &mut st), vec![(1, Status::Error), (3, Status::Open)]);
    assert_eq!(o.feedback("p", "s", 1.0, 1, &mut st), vec![(3, Status::Open)]);
    assert_eq!(o.feedback("q", "s", 1.0, 10, &mut st), vec![(1, Status::Open)]);
    assert!(o.feedback("p", "missing", 1.0, 10, &mut st).is_empty());
    assert_eq!(o.name(), "oracle");
    assert_eq!(o.sizes(), Sizes::default());
}

#[test]
fn oracle_ingests_generated_workload() {
    let (ev, info) = generate(&cfg(50));
    let o = feed(&ev);
    let mut st = Stats::default();
    let f = Filter::new(&info.projects[0]);
    let hits = o.top_runs(&f, 50, &mut st);
    assert_eq!(hits.len(), 50);
    assert!(hits.windows(2).all(|w| w[0] > w[1]));
    assert!(o.aggregate(&f, &mut st).count >= 50);
}
