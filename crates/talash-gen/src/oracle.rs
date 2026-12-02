//! Brute-force reference engine. Every query is answered by scanning state;
//! the only cache is the per-message token test, which is pure.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use talash_types::util::for_each_token;
use talash_types::{
    Agg, Event, Feedback, Filter, Id, NumField, Result, RunEnd, RunRef, RunRow, RunStart, Sizes,
    Stats, Status, TraceEngine, TraceView, Value,
};

struct Run {
    start: RunStart,
    end: Option<RunEnd>,
}

impl Run {
    fn status(&self) -> Status {
        self.end.as_ref().map_or(Status::Open, |e| e.status)
    }

    fn num(&self, f: NumField) -> Option<u64> {
        match f {
            // Open runs have no latency, so they never match a range on it.
            NumField::LatencyMicros => self.end.as_ref().map(|e| e.ts.saturating_sub(self.start.ts)),
            NumField::Tokens => Some(self.end.as_ref().map_or(0, |e| e.tokens as u64)),
            NumField::CostNanos => Some(self.end.as_ref().map_or(0, |e| e.cost_nanos)),
        }
    }

    fn matches(&self, f: &Filter) -> bool {
        let s = &self.start;
        if s.project != f.project {
            return false;
        }
        for (k, v) in &f.eq {
            let ok = match &**k {
                "status" => str_is(v, self.status().as_str()),
                "kind" => str_is(v, s.kind.as_str()),
                "name" => str_is(v, &s.name),
                "tag" => matches!(v, Value::Str(t) if s.tags.iter().any(|x| x == t)),
                _ => s.attrs.iter().any(|(ak, av)| ak == k && av == v),
            };
            if !ok {
                return false;
            }
        }
        if let Some((from, to)) = f.time {
            if !(from <= s.ts && s.ts < to) {
                return false;
            }
        }
        f.ranges.iter().all(|&(field, lo, hi)| self.num(field).is_some_and(|x| lo <= x && x <= hi))
    }

    fn row(&self) -> RunRow {
        let e = self.end.as_ref();
        RunRow {
            start: self.start.ts,
            run_id: self.start.run_id,
            parent_id: self.start.parent_id,
            end: e.map_or(0, |e| e.ts),
            status: self.status(),
            kind: self.start.kind,
            tokens: e.map_or(0, |e| e.tokens),
            cost_nanos: e.map_or(0, |e| e.cost_nanos),
        }
    }
}

fn str_is(v: &Value, want: &str) -> bool {
    matches!(v, Value::Str(s) if &**s == want)
}

fn contains_token(text: &str, term: &str) -> bool {
    let mut buf = String::new();
    let mut hit = false;
    for_each_token(text, &mut buf, |t| hit |= t == term);
    hit
}

#[derive(Default)]
pub struct Oracle {
    runs: HashMap<Id, Run>,
    by_project: HashMap<Arc<str>, Vec<Id>>,
    by_trace: HashMap<Id, Vec<Id>>,
    feedback: Vec<Feedback>,
    /// term -> message address -> contains term. Messages are kept alive by
    /// `runs`, so an address always names the same text.
    tok_cache: Mutex<HashMap<String, HashMap<usize, bool>>>,
}

impl Oracle {
    pub fn run_count(&self) -> usize {
        self.runs.len()
    }

    pub fn trace_count(&self) -> usize {
        self.by_trace.len()
    }

    fn project_runs<'a>(&'a self, project: &str) -> impl Iterator<Item = &'a Run> + 'a {
        self.by_project.get(project).into_iter().flatten().map(|id| &self.runs[id])
    }
}

impl TraceEngine for Oracle {
    fn name(&self) -> &str {
        "oracle"
    }

    fn ingest(&mut self, ev: &Event) -> Result<()> {
        match ev {
            Event::Start(s) => {
                if !self.runs.contains_key(&s.run_id) {
                    self.by_project.entry(s.project.clone()).or_default().push(s.run_id);
                    self.by_trace.entry(s.trace_id).or_default().push(s.run_id);
                    self.runs.insert(s.run_id, Run { start: s.clone(), end: None });
                }
            }
            Event::End(e) => {
                if let Some(r) = self.runs.get_mut(&e.run_id) {
                    if r.end.is_none() {
                        r.end = Some(e.clone());
                    }
                }
            }
            Event::Feedback(f) => self.feedback.push(f.clone()),
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    fn top_runs(&self, f: &Filter, k: usize, _st: &mut Stats) -> Vec<RunRef> {
        let mut hits: Vec<RunRef> = self
            .project_runs(&f.project)
            .filter(|r| r.matches(f))
            .map(|r| RunRef { start: r.start.ts, run_id: r.start.run_id })
            .collect();
        hits.sort_by(|a, b| b.cmp(a));
        hits.truncate(k);
        hits
    }

    fn aggregate(&self, f: &Filter, _st: &mut Stats) -> Agg {
        let mut a = Agg::default();
        for r in self.project_runs(&f.project).filter(|r| r.matches(f)) {
            a.count += 1;
            if let Some(e) = &r.end {
                a.tokens += e.tokens as u64;
                a.cost_nanos += e.cost_nanos;
            }
        }
        a
    }

    fn trace(&self, project: &str, trace_id: Id, payload: bool, _st: &mut Stats) -> TraceView {
        let runs: Vec<&Run> = self
            .by_trace
            .get(&trace_id)
            .into_iter()
            .flatten()
            .map(|id| &self.runs[id])
            .filter(|r| &*r.start.project == project)
            .collect();
        let mut rows: Vec<RunRow> = runs.iter().map(|r| r.row()).collect();
        rows.sort_by_key(|r| (r.start, r.run_id));
        let mut payload_bytes = 0u64;
        if payload {
            for r in &runs {
                let outs = r.end.iter().flat_map(|e| e.outputs.iter());
                payload_bytes += r.start.inputs.iter().chain(outs).map(|m| m.len() as u64).sum::<u64>();
            }
        }
        TraceView { runs: rows, payload_bytes }
    }

    fn search(&self, project: &str, term: &str, _st: &mut Stats) -> Vec<Id> {
        let mut cache = self.tok_cache.lock().unwrap();
        let seen = cache.entry(term.to_string()).or_default();
        let mut threads = BTreeSet::new();
        for r in self.project_runs(project) {
            let tid = r.start.thread_id;
            if tid == 0 || threads.contains(&tid) {
                continue;
            }
            let outs = r.end.iter().flat_map(|e| e.outputs.iter());
            for m in r.start.inputs.iter().chain(outs) {
                let key = Arc::as_ptr(m) as *const u8 as usize;
                let hit = *seen.entry(key).or_insert_with(|| contains_token(m, term));
                if hit {
                    threads.insert(tid);
                    break;
                }
            }
        }
        threads.into_iter().collect()
    }

    fn feedback(&self, project: &str, key: &str, max_score: f64, k: usize, _st: &mut Stats)
        -> Vec<(Id, Status)> {
        // Latest matching timestamp per trace.
        let mut latest: HashMap<Id, u64> = HashMap::new();
        for f in &self.feedback {
            if &*f.project == project && &*f.key == key && f.score <= max_score {
                let e = latest.entry(f.trace_id).or_insert(f.ts);
                *e = (*e).max(f.ts);
            }
        }
        let mut hits: Vec<(u64, Id)> = latest.into_iter().map(|(t, ts)| (ts, t)).collect();
        hits.sort_by(|a, b| b.cmp(a));
        hits.truncate(k);
        hits.into_iter()
            .map(|(_, trace)| {
                let root = self
                    .by_trace
                    .get(&trace)
                    .into_iter()
                    .flatten()
                    .map(|id| &self.runs[id])
                    .filter(|r| r.start.parent_id == 0 && &*r.start.project == project)
                    .min_by_key(|r| (r.start.ts, r.start.run_id));
                (trace, root.map_or(Status::Open, |r| r.status()))
            })
            .collect()
    }

    fn sizes(&self) -> Sizes {
        Sizes::default()
    }
}
