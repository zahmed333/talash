//! Port of the prototype generator onto the event model.
//!
//! A thread is 1-5 turns; each turn is one trace (root chain run, then
//! alternating model calls and tool calls). Every model call's input is the
//! whole thread history, held as clones of shared `Arc`s.

use std::sync::Arc;

use talash_types::util::Rng;
use talash_types::{Event, Feedback, Id, Micros, RunEnd, RunKind, RunStart, Status, Value};

pub const EPOCH_MICROS: Micros = 1_790_000_000_000_000;

const PROJECTS: [&str; 8] =
    ["proj-a", "proj-b", "proj-c", "proj-d", "proj-e", "proj-f", "proj-g", "proj-h"];
pub const PROJECT_WEIGHTS: [f64; 8] = [40.0, 20.0, 15.0, 10.0, 6.0, 4.0, 3.0, 2.0];
const MODELS: [&str; 6] = ["fable-5", "opus-5", "sonnet-5", "haiku-5", "kimi-k3", "tiny-rare"];
const MODEL_WEIGHTS: [f64; 6] = [30.0, 25.0, 25.0, 15.0, 4.0, 1.0];
/// Integer prices, nano-units per token, parallel to `MODELS`.
const PRICE_NANOS: [u64; 6] = [15_000, 10_000, 3_000, 1_000, 600, 100];
pub const ENVS: [&str; 3] = ["prod", "staging", "dev"];
pub const ENV_WEIGHTS: [f64; 3] = [85.0, 10.0, 5.0];
const TAGS: [&str; 8] = ["beta", "canary", "internal", "vip", "batch", "eval", "retry", "mobile"];
const TOOLS: [&str; 12] = [
    "read_file", "shell", "search", "grep", "write_file", "http_get", "sql", "browser", "lint",
    "test", "git", "plan",
];
const N_NEEDLES: usize = 40;
const VOCAB: usize = 20_000;

#[derive(Clone, Debug)]
pub struct GenConfig {
    pub threads: usize,
    pub seed: u64,
    pub span_micros: u64,
    pub customers: usize,
    pub p_crash: f64,
    pub p_late: f64,
}

impl Default for GenConfig {
    fn default() -> Self {
        GenConfig {
            threads: 1000,
            seed: 7,
            span_micros: 86_400_000_000,
            customers: 2000,
            p_crash: 0.004,
            p_late: 0.003,
        }
    }
}

#[derive(Clone, Debug)]
pub struct GenInfo {
    pub projects: Vec<String>,
    pub models: Vec<String>,
    pub tags: Vec<String>,
    /// Most frequent word first.
    pub vocab: Vec<String>,
    pub needles: Vec<String>,
}

fn make_vocab(rng: &mut Rng, n: usize) -> Vec<String> {
    let (cons, vow) = (b"bcdfghjklmnprstvz", b"aeiou");
    let mut set = std::collections::BTreeSet::new();
    while set.len() < n {
        let mut w = String::new();
        for _ in 0..rng.range(2, 5) {
            w.push(cons[rng.below(cons.len() as u64) as usize] as char);
            w.push(vow[rng.below(vow.len() as u64) as usize] as char);
        }
        set.insert(w);
    }
    // Sorted then shuffled, so rank does not follow spelling.
    let mut v: Vec<String> = set.into_iter().collect();
    for i in (1..v.len()).rev() {
        v.swap(i, rng.below(i as u64 + 1) as usize);
    }
    v
}

/// Milliseconds (as the prototype used) to microseconds.
fn ms(x: f64) -> u64 {
    (x * 1000.0) as u64
}

struct Gen<'a> {
    rng: Rng,
    vocab: &'a [String],
    cum: Vec<f64>,
    needles: Vec<String>,
    counter: u64,
    events: Vec<Event>,
}

impl Gen<'_> {
    fn mk_id(&mut self, t: u64) -> Id {
        self.counter += 1;
        (((EPOCH_MICROS + t) as u128) << 32) | self.counter as u128
    }

    fn words(&mut self, n: u64) -> String {
        let total = *self.cum.last().unwrap();
        let mut s = String::new();
        for i in 0..n {
            if i > 0 {
                s.push(' ');
            }
            let x = self.rng.f64() * total;
            let idx = self.cum.partition_point(|c| *c <= x).min(self.vocab.len() - 1);
            s.push_str(&self.vocab[idx]);
        }
        if self.rng.chance(0.005) {
            s.push(' ');
            s.push_str(&self.needles[self.rng.below(N_NEEDLES as u64) as usize]);
        }
        s
    }

    fn words_in(&mut self, lo: u64, hi: u64) -> String {
        let n = self.rng.range(lo, hi);
        self.words(n)
    }

    /// `k` distinct items, in random order.
    fn sample<T: Clone>(&mut self, items: &[T], k: usize) -> Vec<T> {
        let mut v = items.to_vec();
        for i in 0..k {
            let j = i + self.rng.below((v.len() - i) as u64) as usize;
            v.swap(i, j);
        }
        v.truncate(k);
        v
    }
}

pub fn generate(cfg: &GenConfig) -> (Vec<Event>, GenInfo) {
    let mut rng = Rng::new(cfg.seed);
    let vocab = make_vocab(&mut rng, VOCAB);
    let cum: Vec<f64> = (0..vocab.len())
        .scan(0.0, |acc, r| {
            *acc += 1.0 / (r as f64 + 2.7).powf(1.05);
            Some(*acc)
        })
        .collect();
    let needles: Vec<String> = (0..N_NEEDLES).map(|i| format!("needle{i:03}")).collect();
    let mut g = Gen { rng, vocab: &vocab, cum, needles: needles.clone(), counter: 0, events: Vec::new() };

    let arcs = |xs: &[&str]| -> Vec<Arc<str>> { xs.iter().map(|s| Arc::from(*s)).collect() };
    let projects = arcs(&PROJECTS);
    let models = arcs(&MODELS);
    let envs = arcs(&ENVS);
    let tags = arcs(&TAGS);
    let tools = arcs(&TOOLS);
    let k_model: Arc<str> = Arc::from("model");
    let k_env: Arc<str> = Arc::from("env");
    let k_cust: Arc<str> = Arc::from("customer");
    let n_agent: Arc<str> = Arc::from("agent");
    let n_chat: Arc<str> = Arc::from("chat");
    let key_score: Arc<str> = Arc::from("user_score");
    // One shared system prompt per project.
    let system: Vec<Arc<str>> =
        (0..projects.len()).map(|_| Arc::from(format!("system: {}", g.words(300)))).collect();

    for _ in 0..cfg.threads {
        let pi = g.rng.weighted(&PROJECT_WEIGHTS);
        let proj = projects[pi].clone();
        let cust_n = (cfg.customers as f64 * g.rng.f64().powi(2)) as usize;
        let cust: Arc<str> = Arc::from(format!("cust_{cust_n:05}"));
        let mi = g.rng.weighted(&MODEL_WEIGHTS);
        let env = envs[g.rng.weighted(&ENV_WEIGHTS)].clone();
        let ntags = [0usize, 0, 1, 1, 2][g.rng.below(5) as usize];
        let run_tags: Vec<Arc<str>> = g.sample(&tags, ntags);
        let mut t = g.rng.below(cfg.span_micros.max(1));
        let thread_id = g.mk_id(t);
        let mut hist: Vec<Arc<str>> = vec![system[pi].clone()];
        let mut hist_chars = hist[0].len();

        let start = |g: &mut Gen, run_id: Id, trace_id: Id, parent: Id, kind: RunKind,
                     name: &Arc<str>, model: Option<usize>, inputs: Vec<Arc<str>>, ts: u64| {
            let mut attrs = Vec::with_capacity(3);
            if let Some(m) = model {
                attrs.push((k_model.clone(), Value::Str(models[m].clone())));
            }
            attrs.push((k_env.clone(), Value::Str(env.clone())));
            attrs.push((k_cust.clone(), Value::Str(cust.clone())));
            g.events.push(Event::Start(RunStart {
                run_id,
                trace_id,
                parent_id: parent,
                thread_id,
                project: proj.clone(),
                ts: EPOCH_MICROS + ts,
                kind,
                name: name.clone(),
                attrs,
                tags: run_tags.clone(),
                inputs,
            }));
        };
        let end = |g: &mut Gen, run_id: Id, trace_id: Id, status: Status, tokens: u32,
                   model: Option<usize>, outputs: Vec<Arc<str>>, ts: u64| {
            let price = model.map_or(0, |m| PRICE_NANOS[m]);
            g.events.push(Event::End(RunEnd {
                run_id,
                trace_id,
                thread_id,
                project: proj.clone(),
                ts: EPOCH_MICROS + ts,
                status,
                tokens,
                cost_nanos: tokens as u64 * price,
                outputs,
            }));
        };

        let mut crashed = false;
        let turns = [1, 2, 2, 3, 3, 4, 5][g.rng.below(7) as usize];
        for turn in 0..turns {
            if turn > 0 {
                t += ms(g.rng.range(10_000, 600_000) as f64);
            }
            let root = g.mk_id(t);
            let user: Arc<str> = Arc::from(format!("user: {}", g.words_in(15, 61)));
            hist.push(user.clone());
            hist_chars += user.len();
            start(&mut g, root, root, 0, RunKind::Chain, &n_agent, Some(mi), vec![user], t);
            t += ms(5.0);
            let steps = g.rng.range(2, 13) as usize;
            let crash_at = if g.rng.chance(cfg.p_crash) { g.rng.below(steps as u64) as i64 } else { -1 };
            let mut total: u32 = 0;
            let mut out: Arc<str> = Arc::from("");
            for s in 0..steps {
                let m = if g.rng.chance(0.9) { mi } else { g.rng.weighted(&MODEL_WEIGHTS) };
                let rid = g.mk_id(t);
                start(&mut g, rid, root, root, RunKind::Llm, &n_chat, Some(m), hist.clone(), t);
                if s as i64 == crash_at {
                    crashed = true;
                    break;
                }
                t += ms(g.rng.lognormal(7.3, 0.7)).max(1);
                out = Arc::from(format!("assistant: {}", g.words_in(20, 91)));
                let ntok = ((hist_chars + out.len()) / 5) as u32;
                let st = if g.rng.chance(0.01) { Status::Error } else { Status::Success };
                end(&mut g, rid, root, st, ntok, Some(m), vec![out.clone()], t);
                hist.push(out.clone());
                hist_chars += out.len();
                total += ntok;
                if s < steps - 1 {
                    let ti = g.rng.below(TOOLS.len() as u64) as usize;
                    t += ms(3.0);
                    let tid = g.mk_id(t);
                    let args: Arc<str> = Arc::from(format!("args: {} {}", TOOLS[ti], g.words_in(3, 11)));
                    start(&mut g, tid, root, root, RunKind::Tool, &tools[ti], None, vec![args], t);
                    t += ms(g.rng.lognormal(6.0, 1.2) + 20.0);
                    let res: Arc<str> =
                        Arc::from(format!("tool[{}]: {}", TOOLS[ti], g.words_in(60, 261)));
                    let st = if g.rng.chance(0.04) { Status::Error } else { Status::Success };
                    end(&mut g, tid, root, st, 0, None, vec![res.clone()], t);
                    hist.push(res.clone());
                    hist_chars += res.len();
                    t += ms(3.0);
                }
            }
            if crashed {
                break;
            }
            t += ms(5.0);
            let late = if g.rng.chance(cfg.p_late) { 7_200_000_000 } else { 0 };
            let st = if g.rng.chance(0.03) { Status::Error } else { Status::Success };
            end(&mut g, root, root, st, total, Some(mi), vec![out.clone()], t + late);
            if g.rng.chance(0.08) {
                let delay = ms(g.rng.range(60_000, 3_600_000) as f64);
                let score = if g.rng.chance(0.7) { 1.0 } else { 0.0 };
                g.events.push(Event::Feedback(Feedback {
                    trace_id: root,
                    project: proj.clone(),
                    ts: EPOCH_MICROS + t + delay,
                    key: key_score.clone(),
                    score,
                }));
            }
        }
    }

    let mut events = g.events;
    // Stable: equal timestamps keep emission order, so a Start precedes its End.
    events.sort_by_key(|e| e.ts());
    let info = GenInfo {
        projects: PROJECTS.iter().map(|s| s.to_string()).collect(),
        models: MODELS.iter().map(|s| s.to_string()).collect(),
        tags: TAGS.iter().map(|s| s.to_string()).collect(),
        vocab,
        needles,
    };
    (events, info)
}
