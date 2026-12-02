//! `Lake::scan` must hand back every stored field of every matching run.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use talash_core::{Config, Lake, PlainText};
use talash_gen::{generate, GenConfig, Oracle};
use talash_types::{Event, Filter, MemStore, Stats, TraceEngine, Value};

#[test]
fn scan_exports_every_field() {
    let (events, _) =
        generate(&GenConfig { threads: 200, seed: 9, p_crash: 0.06, p_late: 0.06, ..Default::default() });
    let cfg = Config { segment_rows: 700, expire_every: 256, ..Default::default() };
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), cfg).unwrap();
    let mut oracle = Oracle::default();
    let (mut starts, mut ends) = (HashMap::new(), HashMap::new());
    for ev in &events {
        lake.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
        match ev {
            Event::Start(s) => {
                starts.entry(s.run_id).or_insert(s);
            }
            Event::End(e) => {
                ends.entry(e.run_id).or_insert(e);
            }
            _ => {}
        }
    }
    assert!(lake.patch_count() > 0 && lake.unsealed_rows() > 0);
    let mut st = Stats::default();
    for project in ["proj-a", "proj-d"] {
        for f in [Filter::new(project), Filter::new(project).eq("status", "error").eq("kind", "tool")] {
            let want = oracle.aggregate(&f, &mut st);
            let mut seen = HashSet::new();
            let mut tokens = 0u64;
            let mut checked_payloads = 0;
            lake.scan(&f, &mut |d| {
                assert!(seen.insert(d.row.run_id), "run visited twice");
                tokens += d.row.tokens as u64;
                let s = starts[&d.row.run_id];
                assert_eq!(
                    (d.trace_id, d.thread_id, d.row.parent_id, d.row.start, d.row.kind),
                    (s.trace_id, s.thread_id, s.parent_id, s.ts, s.kind)
                );
                let get = |key: &str| -> Vec<Value> {
                    d.values.iter().filter(|(k, _)| *k == key).map(|(_, b)| Value::decode(b).unwrap()).collect()
                };
                assert_eq!(get("name"), vec![Value::Str(s.name.clone())]);
                let tags: HashSet<&str> = s.tags.iter().map(|t| &**t).collect();
                assert_eq!(get("tag").len(), tags.len());
                for (k, v) in &s.attrs {
                    assert_eq!(get(k), vec![v.clone()], "attr {k}");
                }
                if checked_payloads < 40 {
                    checked_payloads += 1;
                    let mut msgs = Vec::new();
                    lake.read_messages(project, d.inputs, &mut msgs).unwrap();
                    assert_eq!(msgs, s.inputs.iter().map(|m| m.to_string()).collect::<Vec<_>>());
                    msgs.clear();
                    lake.read_messages(project, d.outputs, &mut msgs).unwrap();
                    let want: Vec<String> =
                        ends.get(&d.row.run_id).map_or(vec![], |e| e.outputs.iter().map(|m| m.to_string()).collect());
                    assert_eq!(msgs, want);
                    // A visitor may query the lake.
                    assert!(!lake.trace(project, d.trace_id, false, &mut Stats::default()).runs.is_empty());
                }
                true
            });
            assert_eq!((seen.len() as u64, tokens), (want.count, want.tokens), "{f:?}");
            let mut n = 0;
            lake.scan(&f, &mut |_| {
                n += 1;
                n < 7
            });
            assert_eq!(n, 7.min(want.count));
        }
    }
}
