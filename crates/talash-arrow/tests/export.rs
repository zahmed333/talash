use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, TimestampMicrosecondType, UInt32Type, UInt64Type};
use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::{DataType, TimeUnit};
use talash_arrow::{export, write_ipc_file, ExportOptions};
use talash_core::{Config, Lake, PlainText};
use talash_gen::{generate, GenConfig, Oracle, EPOCH_MICROS};
use talash_types::{Event, Filter, MemStore, RunEnd, RunKind, RunStart, Stats, Status, TraceEngine, Value};

type Starts = HashMap<u128, RunStart>;
type Ends = HashMap<u128, RunEnd>;

struct World {
    lake: Lake<PlainText>,
    oracle: Oracle,
    starts: Starts,
    ends: Ends,
}

fn world(threads: usize) -> World {
    let (events, _) = generate(&GenConfig { threads, seed: 5, p_crash: 0.06, p_late: 0.06, ..Default::default() });
    let cfg = Config { segment_rows: (threads * 4).min(700), expire_every: 256, compaction: false, ..Default::default() };
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), cfg).unwrap();
    let mut oracle = Oracle::default();
    let (mut starts, mut ends) = (HashMap::new(), HashMap::new());
    for ev in &events {
        lake.ingest(ev).unwrap();
        oracle.ingest(ev).unwrap();
        match ev {
            Event::Start(s) => {
                starts.entry(s.run_id).or_insert_with(|| s.clone());
            }
            Event::End(e) => {
                ends.entry(e.run_id).or_insert_with(|| e.clone());
            }
            _ => {}
        }
    }
    assert!(lake.segment_count() > 1, "want many segments");
    World { lake, oracle, starts, ends }
}

fn col<'a>(b: &'a RecordBatch, name: &str) -> &'a dyn Array {
    b.column_by_name(name).unwrap_or_else(|| panic!("no column {name}")).as_ref()
}

fn id_at(a: &dyn Array, i: usize) -> Option<u128> {
    let a = a.as_fixed_size_binary();
    (!a.is_null(i)).then(|| u128::from_be_bytes(a.value(i).try_into().unwrap()))
}

fn dict_at(a: &dyn Array, i: usize) -> Option<String> {
    let d = a.as_dictionary::<Int32Type>();
    (!d.is_null(i)).then(|| {
        let v = d.values().as_any().downcast_ref::<StringArray>().unwrap();
        v.value(d.keys().value(i) as usize).to_string()
    })
}

fn attr_at(a: &dyn Array, i: usize) -> Option<Value> {
    if a.is_null(i) {
        return None;
    }
    Some(match a.data_type() {
        DataType::Dictionary(..) => Value::str(&dict_at(a, i).unwrap()),
        DataType::Utf8 => Value::str(a.as_string::<i32>().value(i)),
        DataType::Int64 => Value::Int(a.as_primitive::<arrow_array::types::Int64Type>().value(i)),
        DataType::Float64 => Value::Float(a.as_primitive::<arrow_array::types::Float64Type>().value(i)),
        DataType::Boolean => Value::Bool(a.as_boolean().value(i)),
        t => panic!("unexpected type {t}"),
    })
}

fn strings(a: &dyn Array, i: usize) -> Vec<String> {
    let l = a.as_list::<i32>().value(i);
    let s = l.as_string::<i32>();
    (0..s.len()).map(|j| s.value(j).to_string()).collect()
}

/// Check every row of the export against the generator's events.
fn check_rows(w: &World, f: &Filter, batches: &[RecordBatch], payloads: bool) -> (u64, u64) {
    let mut seen = HashSet::new();
    let (mut tokens, mut cost) = (0u64, 0u64);
    let mut payload_checked = 0;
    for b in batches {
        for i in 0..b.num_rows() {
            let run = id_at(col(b, "run_id"), i).unwrap();
            assert!(seen.insert(run), "duplicate run id");
            let s = &w.starts[&run];
            assert_eq!(dict_at(col(b, "project"), i).unwrap(), &*f.project);
            assert_eq!(id_at(col(b, "trace_id"), i), Some(s.trace_id));
            assert_eq!(id_at(col(b, "parent_id"), i), (s.parent_id != 0).then_some(s.parent_id));
            assert_eq!(id_at(col(b, "thread_id"), i), (s.thread_id != 0).then_some(s.thread_id));
            let start = col(b, "start").as_primitive::<TimestampMicrosecondType>();
            assert_eq!(start.value(i), s.ts as i64);
            let end = col(b, "end").as_primitive::<TimestampMicrosecondType>();
            let lat = col(b, "latency_micros").as_primitive::<UInt64Type>();
            let status = dict_at(col(b, "status"), i).unwrap();
            match w.ends.get(&run) {
                Some(e) => {
                    assert_eq!(end.value(i), e.ts as i64);
                    assert_eq!(lat.value(i), e.ts - s.ts);
                    assert_eq!(status, e.status.as_str());
                    tokens += col(b, "tokens").as_primitive::<UInt32Type>().value(i) as u64;
                    cost += col(b, "cost_nanos").as_primitive::<UInt64Type>().value(i);
                    assert_eq!(col(b, "tokens").as_primitive::<UInt32Type>().value(i), e.tokens);
                    assert_eq!(col(b, "cost_nanos").as_primitive::<UInt64Type>().value(i), e.cost_nanos);
                }
                None => {
                    assert!(end.is_null(i) && lat.is_null(i));
                    assert_eq!(status, Status::Open.as_str());
                    assert_eq!(col(b, "tokens").as_primitive::<UInt32Type>().value(i), 0);
                }
            }
            assert_eq!(dict_at(col(b, "kind"), i).unwrap(), s.kind.as_str());
            assert_eq!(dict_at(col(b, "name"), i).unwrap(), &*s.name);
            let got: HashSet<String> = strings(col(b, "tags"), i).into_iter().collect();
            let want: HashSet<String> = s.tags.iter().map(|t| t.to_string()).collect();
            assert_eq!(got, want);
            for field in b.schema().fields() {
                if let Some(key) = field.name().strip_prefix("attr.") {
                    let want = s.attrs.iter().find(|(k, _)| &**k == key).map(|(_, v)| v.clone());
                    assert_eq!(attr_at(col(b, field.name()), i), want, "attr {key}");
                }
            }
            for (k, _) in &s.attrs {
                assert!(b.schema().index_of(&format!("attr.{k}")).is_ok());
            }
            if payloads && payload_checked < 60 {
                payload_checked += 1;
                let ins: Vec<String> = s.inputs.iter().map(|m| m.to_string()).collect();
                let outs: Vec<String> =
                    w.ends.get(&run).map_or(vec![], |e| e.outputs.iter().map(|m| m.to_string()).collect());
                assert_eq!(strings(col(b, "inputs"), i), ins);
                assert_eq!(strings(col(b, "outputs"), i), outs);
            }
        }
    }
    (tokens, cost)
}

#[test]
fn export_matches_events_and_oracle() {
    let w = world(150);
    let t0 = EPOCH_MICROS + 86_400_000_000 / 4;
    let filters = [
        Filter::new("proj-a"),
        Filter::new("proj-b").eq("status", "error"),
        Filter::new("proj-a").eq("kind", "llm").time(t0, t0 + 86_400_000_000 / 3),
        Filter::new("proj-d"),
    ];
    for f in &filters {
        let want = w.oracle.aggregate(f, &mut Stats::default());
        assert!(want.count > 0, "{f:?}");
        for payloads in [false, true] {
            let opts = ExportOptions { batch_rows: 333, payloads, limit: None };
            let (schema, batches) = export(&w.lake, f, &opts).unwrap();
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows as u64, want.count, "{f:?}");
            assert!(batches.iter().all(|b| b.num_rows() <= 333 && b.schema() == schema));
            assert!(batches.iter().rev().skip(1).all(|b| b.num_rows() == 333));
            let (tokens, cost) = check_rows(&w, f, &batches, payloads);
            assert_eq!((tokens, cost), (want.tokens, want.cost_nanos), "{f:?}");
            assert_eq!(schema.column_with_name("inputs").is_some(), payloads);
        }
        // limit
        for limit in [0usize, 1, 500, 100_000] {
            let opts = ExportOptions { batch_rows: 64, limit: Some(limit), ..Default::default() };
            let (_, batches) = export(&w.lake, f, &opts).unwrap();
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows as u64, (limit as u64).min(want.count));
            check_rows(&w, f, &batches, false);
        }
    }
}

#[test]
fn schema_layout() {
    let w = world(30);
    let (schema, _) = export(&w.lake, &Filter::new("proj-a"), &ExportOptions::default()).unwrap();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        &names[..14],
        ["project", "run_id", "trace_id", "parent_id", "thread_id", "start", "end", "status", "kind", "name",
         "tokens", "cost_nanos", "latency_micros", "tags"]
    );
    let attrs: Vec<&str> = names[14..].to_vec();
    let mut sorted = attrs.clone();
    sorted.sort();
    assert_eq!(attrs, sorted);
    assert!(attrs.iter().all(|n| n.starts_with("attr.")));
    assert_eq!(
        schema.field_with_name("start").unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(schema.field_with_name("run_id").unwrap().data_type(), &DataType::FixedSizeBinary(16));
    assert!(schema.field_with_name("parent_id").unwrap().is_nullable());
    assert!(schema.field_with_name("end").unwrap().is_nullable());
}

fn start(id: u128, ts: u64, attrs: Vec<(&str, Value)>) -> Event {
    Event::Start(RunStart {
        run_id: id,
        trace_id: 1,
        parent_id: 0,
        thread_id: 0,
        project: Arc::from("p"),
        ts,
        kind: RunKind::Tool,
        name: Arc::from("n"),
        attrs: attrs.into_iter().map(|(k, v)| (Arc::from(k), v)).collect(),
        tags: vec![],
        inputs: vec![],
    })
}

#[test]
fn mixed_attribute_types() {
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), Config::default()).unwrap();
    let evs = [
        // run 1..=5; `a` Int/Str, `b` Int/Float, `c` Bool, `d` Str, `e` Int only, `f` Float only, `g` Bool/Int
        start(1, 10, vec![("a", Value::Int(7)), ("b", Value::Int(2)), ("c", Value::Bool(true)), ("e", Value::Int(-4))]),
        start(2, 20, vec![("a", Value::str("x")), ("b", Value::Float(2.5)), ("d", Value::str("s")), ("g", Value::Bool(false))]),
        start(3, 30, vec![("c", Value::Bool(false)), ("d", Value::str("t")), ("f", Value::Float(0.5)), ("g", Value::Int(3))]),
        start(4, 40, vec![("d", Value::str("s"))]),
        start(5, 50, vec![("a", Value::Float(1.5))]),
    ];
    for e in &evs {
        lake.ingest(e).unwrap();
    }
    let (schema, batches) = export(&lake, &Filter::new("p"), &ExportOptions { batch_rows: 2, ..Default::default() }).unwrap();
    let ty = |k: &str| schema.field_with_name(&format!("attr.{k}")).unwrap().data_type().clone();
    let dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    assert_eq!(ty("a"), DataType::Utf8);
    assert_eq!(ty("b"), DataType::Float64);
    assert_eq!(ty("c"), DataType::Boolean);
    assert_eq!(ty("d"), dict);
    assert_eq!(ty("e"), DataType::Int64);
    assert_eq!(ty("f"), DataType::Float64);
    assert_eq!(ty("g"), DataType::Utf8);
    let keys: Vec<&str> = schema.fields().iter().skip(14).map(|f| f.name().as_str()).collect();
    assert_eq!(keys, ["attr.a", "attr.b", "attr.c", "attr.d", "attr.e", "attr.f", "attr.g"]);
    assert_eq!(batches.len(), 3);

    let mut got: HashMap<u128, HashMap<String, Value>> = HashMap::new();
    for b in &batches {
        for i in 0..b.num_rows() {
            let id = id_at(col(b, "run_id"), i).unwrap();
            let m = got.entry(id).or_default();
            for f in b.schema().fields().iter().skip(14) {
                if let Some(v) = attr_at(col(b, f.name()), i) {
                    m.insert(f.name().clone(), v);
                }
            }
            // Open runs: null end, status open.
            assert!(col(b, "end").is_null(i));
            assert_eq!(dict_at(col(b, "status"), i).unwrap(), "open");
        }
    }
    let v = |pairs: &[(&str, Value)]| -> HashMap<String, Value> {
        pairs.iter().map(|(k, v)| (format!("attr.{k}"), v.clone())).collect()
    };
    assert_eq!(got[&1], v(&[("a", Value::str("7")), ("b", Value::Float(2.0)), ("c", Value::Bool(true)), ("e", Value::Int(-4))]));
    assert_eq!(got[&2], v(&[("a", Value::str("x")), ("b", Value::Float(2.5)), ("d", Value::str("s")), ("g", Value::str("false"))]));
    assert_eq!(got[&3], v(&[("c", Value::Bool(false)), ("d", Value::str("t")), ("f", Value::Float(0.5)), ("g", Value::str("3"))]));
    assert_eq!(got[&4], v(&[("d", Value::str("s"))]));
    assert_eq!(got[&5], v(&[("a", Value::str("1.5"))]));
}

#[test]
fn ipc_roundtrip() {
    let w = world(60);
    let f = Filter::new("proj-a");
    let want = w.oracle.aggregate(&f, &mut Stats::default());
    let (_, batches) = export(&w.lake, &f, &ExportOptions { batch_rows: 200, ..Default::default() }).unwrap();
    let path = std::env::temp_dir().join(format!("talash-arrow-{}.arrow", std::process::id()));
    let n = write_ipc_file(&w.lake, &f, &ExportOptions { batch_rows: 200, ..Default::default() }, &path).unwrap();
    assert_eq!(n as u64, want.count);
    let reader = arrow_ipc::reader::FileReader::try_new(std::fs::File::open(&path).unwrap(), None).unwrap();
    let back: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
    std::fs::remove_file(&path).ok();
    assert_eq!(back.len(), batches.len());
    assert_eq!(back.iter().map(|b| b.num_rows()).sum::<usize>() as u64, want.count);
    for (a, b) in back.iter().zip(&batches) {
        assert_eq!(a.schema(), b.schema());
        assert_eq!(a.num_rows(), b.num_rows());
        for i in 0..a.num_rows() {
            assert_eq!(id_at(col(a, "run_id"), i), id_at(col(b, "run_id"), i));
            assert_eq!(dict_at(col(a, "name"), i), dict_at(col(b, "name"), i));
        }
    }
}

#[test]
#[ignore]
fn throughput() {
    let w = world(5000);
    let mut best = 0f64;
    for _ in 0..3 {
        for f in [Filter::new("proj-a")] {
            let t = Instant::now();
            let (_, batches) = export(&w.lake, &f, &ExportOptions::default()).unwrap();
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            let rate = rows as f64 / t.elapsed().as_secs_f64();
            best = best.max(rate);
            println!("proj-a: {rows} rows, {:.0} rows/s ({:?})", rate, t.elapsed());
        }
    }
    println!("best {best:.0} rows/s");
}
