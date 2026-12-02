//! Benchmark harness: every query draw is checked against the oracle, then
//! timed. Workloads are deterministic from a seed.

use std::fmt::Write as _;
use std::hint::black_box;
use std::time::Instant;

use serde_json::{json, Value as Json};
use talash_gen::{GenInfo, Oracle, PROJECT_WEIGHTS};
use talash_types::util::Rng;
use talash_types::{
    Agg, Event, Filter, Id, NumField, RunKind, RunRef, Sizes, Stats, Status, TraceEngine, TraceView,
    Value,
};

pub type Engines = Vec<(String, Box<dyn TraceEngine>)>;

const TIMED_PASSES: usize = 3;
const HOUR_MICROS: u64 = 3_600_000_000;

#[derive(Debug)]
pub struct BenchError(pub String);

impl std::fmt::Display for BenchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BenchError {}

#[derive(Clone, Debug)]
pub enum Draw {
    Trace { project: String, trace: Id, payload: bool },
    Top(Filter),
    Agg(Filter),
    Search { project: String, term: String },
    Feedback { project: String, max_score: f64 },
}

#[derive(Clone, Debug, PartialEq)]
pub enum Answer {
    Trace(TraceView),
    Top(Vec<RunRef>),
    Agg(Agg),
    Search(Vec<Id>),
    Feedback(Vec<(Id, Status)>),
}

impl Answer {
    fn size(&self) -> u64 {
        match self {
            Answer::Trace(t) => t.runs.len() as u64,
            Answer::Top(v) => v.len() as u64,
            Answer::Agg(a) => a.count,
            Answer::Search(v) => v.len() as u64,
            Answer::Feedback(v) => v.len() as u64,
        }
    }
}

const TOP_K: usize = 50;
const FEEDBACK_KEY: &str = "user_score";

pub fn execute(e: &dyn TraceEngine, d: &Draw, st: &mut Stats) -> Answer {
    match d {
        Draw::Trace { project, trace, payload } => Answer::Trace(e.trace(project, *trace, *payload, st)),
        Draw::Top(f) => Answer::Top(e.top_runs(f, TOP_K, st)),
        Draw::Agg(f) => Answer::Agg(e.aggregate(f, st)),
        Draw::Search { project, term } => Answer::Search(e.search(project, term, st)),
        Draw::Feedback { project, max_score } => {
            Answer::Feedback(e.feedback(project, FEEDBACK_KEY, *max_score, TOP_K, st))
        }
    }
}

pub struct Workload {
    pub title: &'static str,
    /// What an answer's size counts.
    pub unit: &'static str,
    pub draws: Vec<Draw>,
}

/// Engine measurements for one workload.
#[derive(Clone, Debug)]
pub struct EngineResult {
    pub engine: String,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub mean_segs: f64,
    pub mean_rows: f64,
    pub mean_bytes: f64,
    pub mean_postings: f64,
}

#[derive(Clone, Debug)]
pub struct WorkloadResult {
    pub title: String,
    pub unit: String,
    pub draws: usize,
    /// Draws whose (oracle) answer was non-empty.
    pub nonempty: usize,
    pub avg_result: f64,
    pub engines: Vec<EngineResult>,
}

#[derive(Clone, Debug)]
pub struct IngestTiming {
    pub events: usize,
    pub secs: f64,
    pub events_per_sec: f64,
}

pub struct Report {
    pub meta: Meta,
    pub sizes: Vec<(String, Sizes)>,
    pub ingest: Vec<(String, IngestTiming)>,
    pub workloads: Vec<WorkloadResult>,
}

#[derive(Clone, Debug, Default)]
pub struct Meta {
    pub threads: usize,
    pub seed: u64,
    pub events: usize,
    pub runs: usize,
    pub traces: usize,
    pub gen_secs: f64,
}

/// Feed `events` to an engine and flush, timing the whole thing.
pub fn timed_ingest(e: &mut dyn TraceEngine, events: &[Event]) -> Result<IngestTiming, BenchError> {
    let t0 = Instant::now();
    for ev in events {
        e.ingest(ev).map_err(|x| BenchError(format!("ingest into {}: {x}", e.name())))?;
    }
    e.flush().map_err(|x| BenchError(format!("flush {}: {x}", e.name())))?;
    let secs = t0.elapsed().as_secs_f64();
    Ok(IngestTiming { events: events.len(), secs, events_per_sec: events.len() as f64 / secs.max(1e-9) })
}

fn pct(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((q * sorted.len() as f64) as usize).min(sorted.len() - 1)]
}

fn pick_project(rng: &mut Rng, info: &GenInfo) -> String {
    info.projects[rng.weighted(&PROJECT_WEIGHTS)].clone()
}

fn truncated(x: &impl std::fmt::Debug) -> String {
    let s = format!("{x:?}");
    if s.len() > 300 {
        let mut n = 300;
        while !s.is_char_boundary(n) {
            n -= 1;
        }
        format!("{}...", &s[..n])
    } else {
        s
    }
}

fn str_of(v: &Value) -> Option<&str> {
    if let Value::Str(s) = v {
        Some(s)
    } else {
        None
    }
}

/// Build every workload's draws. Deterministic from `seed`, `events` and `info`.
pub fn build_workloads(events: &[Event], info: &GenInfo, seed: u64) -> Vec<Workload> {
    let mut rng = Rng::new(seed ^ 0x7ace_1a4e);
    let starts: Vec<&talash_types::RunStart> =
        events.iter().filter_map(|e| if let Event::Start(s) = e { Some(s) } else { None }).collect();
    let roots: Vec<&&talash_types::RunStart> = starts.iter().filter(|s| s.parent_id == 0).collect();
    let (min_ts, max_ts) = events.iter().fold((u64::MAX, 0), |(lo, hi), e| (lo.min(e.ts()), hi.max(e.ts())));

    // Distinct random traces (partial shuffle).
    let mut idx: Vec<usize> = (0..roots.len()).collect();
    let n_tr = idx.len().min(300);
    for i in 0..n_tr {
        let j = i + rng.below((idx.len() - i) as u64) as usize;
        idx.swap(i, j);
    }
    let trace_draws: Vec<(String, Id)> =
        idx[..n_tr].iter().map(|&i| (roots[i].project.to_string(), roots[i].trace_id)).collect();

    let mut w = Vec::new();
    let tr = |payload: bool, n: usize| -> Vec<Draw> {
        trace_draws
            .iter()
            .take(n)
            .map(|(p, t)| Draw::Trace { project: p.clone(), trace: *t, payload })
            .collect()
    };
    w.push(Workload { title: "Trace tree load", unit: "runs", draws: tr(false, 300) });
    w.push(Workload { title: "Trace load with payloads", unit: "runs", draws: tr(true, 100) });

    let top = |f: Filter| Draw::Top(f);
    let common: Vec<Draw> = (0..100)
        .map(|_| {
            let f = Filter::new(&pick_project(&mut rng, info));
            top(match rng.below(4) {
                0 => f.eq("kind", "llm"),
                1 => f.eq("env", "prod"),
                2 => f.eq("status", "success"),
                _ => f,
            })
        })
        .collect();
    w.push(Workload { title: "Newest 50, common filter", unit: "runs", draws: common });

    let rare: Vec<Draw> = (0..100)
        .map(|_| {
            let f = Filter::new(&pick_project(&mut rng, info));
            top(match rng.below(5) {
                0 => f.eq("status", "error").eq("model", "tiny-rare"),
                1 => f.eq("status", "error").eq("tag", "vip").eq("kind", "tool"),
                2 => f.eq("model", "tiny-rare").eq("env", "dev"),
                3 => f.eq("status", "open").eq("kind", "llm"),
                _ => f.eq("status", "error").eq("env", "staging").eq("kind", "llm"),
            })
        })
        .collect();
    w.push(Workload { title: "Newest 50, rare filter", unit: "runs", draws: rare });

    let customer: Vec<Draw> = (0..100.min(starts.len()))
        .map(|_| {
            let s = starts[rng.below(starts.len() as u64) as usize];
            let c = s.attrs.iter().find(|(k, _)| &**k == "customer").and_then(|(_, v)| str_of(v));
            let mut f = Filter::new(&s.project);
            if let Some(c) = c {
                f = f.eq("customer", c);
            }
            top(f)
        })
        .collect();
    w.push(Workload { title: "Newest 50, one customer", unit: "runs", draws: customer });

    let slow: Vec<Draw> = (0..50)
        .map(|_| {
            top(Filter::new(&pick_project(&mut rng, info)).range(NumField::LatencyMicros, 5_000_000, u64::MAX))
        })
        .collect();
    w.push(Workload { title: "Newest 50, slow runs", unit: "runs", draws: slow });

    let window: Vec<Draw> = (0..50)
        .map(|_| {
            let from = min_ts + rng.below(max_ts.saturating_sub(min_ts).max(1));
            top(Filter::new(&pick_project(&mut rng, info)).time(from, from + HOUR_MICROS).eq("kind", RunKind::Llm.as_str()))
        })
        .collect();
    w.push(Workload { title: "Newest 50 in a time window", unit: "runs", draws: window });

    let mut aggs = Vec::new();
    for p in &info.projects {
        aggs.push(Draw::Agg(Filter::new(p).eq("status", "error")));
        aggs.push(Draw::Agg(Filter::new(p).eq("kind", "llm").eq("model", "haiku-5")));
        aggs.push(Draw::Agg(Filter::new(p)));
    }
    w.push(Workload { title: "Aggregate over all time", unit: "runs counted", draws: aggs });

    let rare_terms: Vec<&String> =
        info.needles.iter().chain(info.vocab.iter().skip(3000).take(20)).collect();
    let rare_search: Vec<Draw> = rare_terms
        .iter()
        .map(|t| Draw::Search { project: pick_project(&mut rng, info), term: (*t).clone() })
        .collect();
    w.push(Workload { title: "Text search, rare term", unit: "threads", draws: rare_search });
    let common_search: Vec<Draw> = info
        .vocab
        .iter()
        .take(10)
        .map(|t| Draw::Search { project: info.projects[0].clone(), term: t.clone() })
        .collect();
    w.push(Workload { title: "Text search, common term", unit: "threads", draws: common_search });

    let mut fbs = Vec::new();
    for p in &info.projects {
        for max_score in [0.0, 1.0] {
            fbs.push(Draw::Feedback { project: p.clone(), max_score });
        }
    }
    w.push(Workload { title: "Feedback filter", unit: "traces", draws: fbs });
    w
}

/// Verify every engine against the oracle on every draw, then time them.
pub fn run_suite(
    events: &[Event],
    info: &GenInfo,
    oracle: &Oracle,
    engines: &[(String, Box<dyn TraceEngine>)],
    seed: u64,
) -> Result<Vec<WorkloadResult>, BenchError> {
    let mut out = Vec::new();
    for w in build_workloads(events, info, seed) {
        let want: Vec<Answer> = w.draws.iter().map(|d| execute(oracle, d, &mut Stats::default())).collect();
        let n = w.draws.len().max(1) as f64;
        let mut results = Vec::new();
        for (label, eng) in engines {
            let eng: &dyn TraceEngine = eng.as_ref();
            let mut tot = Stats::default();
            for (d, expect) in w.draws.iter().zip(&want) {
                let mut st = Stats::default();
                let got = execute(eng, d, &mut st);
                if &got != expect {
                    return Err(BenchError(format!(
                        "MISMATCH in workload '{}', engine '{}'\n  draw: {}\n  engine: {}\n  oracle: {}",
                        w.title, label, truncated(d), truncated(&got), truncated(expect)
                    )));
                }
                tot.add(&st);
            }
            // Per-draw minimum over several timed passes.
            let mut best = vec![f64::MAX; w.draws.len()];
            for _ in 0..TIMED_PASSES {
                for (d, b) in w.draws.iter().zip(best.iter_mut()) {
                    let mut st = Stats::default();
                    // The clock ticks every 100 ns here, so sub-microsecond
                    // queries are repeated and averaged within one reading.
                    let reps = if *b < 20.0 { ((20.0 / b.max(0.05)).ceil() as usize).clamp(1, 256) } else { 1 };
                    let t0 = Instant::now();
                    for _ in 0..reps {
                        black_box(execute(eng, black_box(d), &mut st));
                    }
                    *b = b.min(t0.elapsed().as_nanos() as f64 / 1000.0 / reps as f64);
                }
            }
            best.sort_by(|a, b| a.total_cmp(b));
            results.push(EngineResult {
                engine: label.clone(),
                p50_us: pct(&best, 0.5),
                p95_us: pct(&best, 0.95),
                p99_us: pct(&best, 0.99),
                mean_segs: tot.segs as f64 / n,
                mean_rows: tot.rows as f64 / n,
                mean_bytes: tot.bytes as f64 / n,
                mean_postings: tot.postings as f64 / n,
            });
        }
        out.push(WorkloadResult {
            title: w.title.to_string(),
            unit: w.unit.to_string(),
            draws: w.draws.len(),
            nonempty: want.iter().filter(|a| a.size() > 0).count(),
            avg_result: want.iter().map(|a| a.size()).sum::<u64>() as f64 / n,
            engines: results,
        });
    }
    Ok(out)
}

fn mb(b: u64) -> String {
    format!("{:.1} MB", b as f64 / 1e6)
}

fn num(x: f64) -> String {
    if x >= 100.0 {
        format!("{x:.0}")
    } else {
        format!("{x:.1}")
    }
}

pub fn render_markdown(r: &Report) -> String {
    let m = &r.meta;
    let mut s = String::new();
    let _ = writeln!(s, "# talash benchmark (Rust)\n");
    let _ = writeln!(
        s,
        "{} threads, {} traces, {} runs, {} events (seed {}). Generated in {:.2}s. Timings are hot, in-process, \
         per-draw minimum of {} passes. Every query result was checked against the brute-force oracle.\n",
        m.threads, m.traces, m.runs, m.events, m.seed, m.gen_secs, TIMED_PASSES
    );
    let _ = writeln!(s, "## Storage\n\n| Engine | Run columns and indexes | Payloads | Full-text index |\n|---|---|---|---|");
    for (name, z) in &r.sizes {
        let _ = writeln!(s, "| {name} | {} | {} | {} |", mb(z.core_bytes), mb(z.payload_bytes), mb(z.text_index_bytes));
    }
    let _ = writeln!(
        s,
        "\n## Queries\n\n| Query | Engine | p50 us | p95 us | p99 us | Segments read | Rows read | Bytes read | Postings read |\n|---|---|---|---|---|---|---|---|---|"
    );
    for w in &r.workloads {
        for e in &w.engines {
            let _ = writeln!(
                s,
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                w.title, e.engine, num(e.p50_us), num(e.p95_us), num(e.p99_us), num(e.mean_segs),
                num(e.mean_rows), num(e.mean_bytes),
                if e.mean_postings > 0.0 { num(e.mean_postings) } else { "-".into() }
            );
        }
    }
    let _ = writeln!(s, "\n## Average result sizes\n\n| Query | Draws | Non-empty | Average result |\n|---|---|---|---|");
    for w in &r.workloads {
        let _ = writeln!(s, "| {} | {} | {} | {} {} |", w.title, w.draws, w.nonempty, num(w.avg_result), w.unit);
    }
    let _ = writeln!(s, "\n## Ingest\n\n| Engine | Events | Wall time | Events/s |\n|---|---|---|---|");
    for (name, t) in &r.ingest {
        let _ = writeln!(s, "| {name} | {} | {:.2}s | {:.0} |", t.events, t.secs, t.events_per_sec);
    }
    s
}

pub fn render_json(r: &Report) -> Json {
    json!({
        "meta": {
            "threads": r.meta.threads, "seed": r.meta.seed, "events": r.meta.events,
            "runs": r.meta.runs, "traces": r.meta.traces, "gen_secs": r.meta.gen_secs,
        },
        "sizes": r.sizes.iter().map(|(n, z)| json!({
            "engine": n, "core_bytes": z.core_bytes, "payload_bytes": z.payload_bytes,
            "text_index_bytes": z.text_index_bytes,
        })).collect::<Vec<_>>(),
        "ingest": r.ingest.iter().map(|(n, t)| json!({
            "engine": n, "events": t.events, "secs": t.secs, "events_per_sec": t.events_per_sec,
        })).collect::<Vec<_>>(),
        "queries": r.workloads.iter().map(|w| json!({
            "title": w.title, "unit": w.unit, "draws": w.draws, "nonempty": w.nonempty,
            "avg_result": w.avg_result,
            "engines": w.engines.iter().map(|e| json!({
                "engine": e.engine, "p50_us": e.p50_us, "p95_us": e.p95_us, "p99_us": e.p99_us,
                "segs": e.mean_segs, "rows": e.mean_rows, "bytes": e.mean_bytes,
                "postings": e.mean_postings,
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use talash_gen::{generate, GenConfig};
    use talash_types::{Filter, Result, Sizes};

    fn setup(threads: usize) -> (Vec<Event>, GenInfo, Oracle) {
        let (events, info) = generate(&GenConfig { threads, ..Default::default() });
        let mut o = Oracle::default();
        for e in &events {
            o.ingest(e).unwrap();
        }
        (events, info, o)
    }

    fn engine_of(events: &[Event]) -> Engines {
        let mut e = Oracle::default();
        timed_ingest(&mut e, events).unwrap();
        vec![("oracle-self".to_string(), Box::new(e) as Box<dyn TraceEngine>)]
    }

    #[test]
    fn tiny_suite_completes_with_nonempty_results() {
        let (events, info, oracle) = setup(60);
        let engines = engine_of(&events);
        let res = run_suite(&events, &info, &oracle, &engines, 1).unwrap();
        assert_eq!(res.len(), 11);
        for w in &res {
            assert!(w.nonempty > 0, "workload '{}' had no non-empty result", w.title);
            assert_eq!(w.engines.len(), 1);
        }
        let r = Report {
            meta: Meta::default(),
            sizes: vec![("oracle-self".into(), Sizes::default())],
            ingest: vec![],
            workloads: res,
        };
        assert!(render_markdown(&r).contains("Text search, rare term"));
        assert!(render_json(&r)["queries"].as_array().unwrap().len() == 11);
    }

    /// Wraps an oracle and drops the last row of every non-empty top-k answer.
    struct Lossy(Oracle);

    impl TraceEngine for Lossy {
        fn name(&self) -> &str {
            "lossy"
        }
        fn ingest(&mut self, ev: &Event) -> Result<()> {
            self.0.ingest(ev)
        }
        fn flush(&mut self) -> Result<()> {
            Ok(())
        }
        fn top_runs(&self, f: &Filter, k: usize, st: &mut Stats) -> Vec<RunRef> {
            let mut v = self.0.top_runs(f, k, st);
            v.pop();
            v
        }
        fn aggregate(&self, f: &Filter, st: &mut Stats) -> Agg {
            self.0.aggregate(f, st)
        }
        fn trace(&self, p: &str, t: Id, pl: bool, st: &mut Stats) -> TraceView {
            self.0.trace(p, t, pl, st)
        }
        fn search(&self, p: &str, t: &str, st: &mut Stats) -> Vec<Id> {
            self.0.search(p, t, st)
        }
        fn feedback(&self, p: &str, k: &str, m: f64, n: usize, st: &mut Stats) -> Vec<(Id, Status)> {
            self.0.feedback(p, k, m, n, st)
        }
        fn sizes(&self) -> Sizes {
            Sizes::default()
        }
    }

    #[test]
    fn wrong_engine_fails_verification() {
        let (events, info, oracle) = setup(60);
        let mut bad = Lossy(Oracle::default());
        timed_ingest(&mut bad, &events).unwrap();
        let engines: Engines = vec![("lossy".into(), Box::new(bad))];
        let err = run_suite(&events, &info, &oracle, &engines, 1).unwrap_err();
        assert!(err.0.contains("MISMATCH") && err.0.contains("lossy") && err.0.contains("common filter"), "{err}");
    }
}
