//! Review 2: search against a brute-force model with thousands of threads
//! (so `ThreadSet` switches from its list to its bitmap), messages shared by
//! many threads and thread 0, terms living only in the open or a frozen
//! chunk, chunk-size boundaries, jobs held / dropped / finished late or out
//! of order, failed flush-free reopens, and reopen after every phase.
//!
//! Evidence for "checked and found fine": this passes.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use talash_text::{Config, Store};
use talash_types::util::{for_each_token, Rng};
use talash_types::{BlobStore, Id, MemStore, MsgId, Stats, TextDone, TextJob, TextStore};

#[derive(Default)]
struct Model {
    ids: HashMap<String, MsgId>,
    bodies: Vec<String>,
    threads: Vec<BTreeSet<Id>>,
    terms: HashMap<String, BTreeSet<MsgId>>,
}

impl Model {
    fn put(&mut self, msgs: &[Arc<str>], thread: Id) {
        for m in msgs {
            let id = *self.ids.entry(m.to_string()).or_insert_with(|| {
                let id = self.bodies.len() as MsgId;
                self.bodies.push(m.to_string());
                self.threads.push(BTreeSet::new());
                let mut buf = String::new();
                for_each_token(m, &mut buf, |t| {
                    self.terms.entry(t.to_string()).or_default().insert(id);
                });
                id
            });
            if thread != 0 {
                self.threads[id as usize].insert(thread);
            }
        }
    }
    fn search(&self, t: &str) -> Vec<Id> {
        let mut s = BTreeSet::new();
        for &m in self.terms.get(t).into_iter().flatten() {
            s.extend(self.threads[m as usize].iter().copied());
        }
        s.into_iter().collect()
    }
}

fn search(s: &Store, t: &str) -> Vec<Id> {
    let mut out = vec![];
    s.search(t, &mut out, &mut Stats::default());
    out
}

fn check(s: &Store, m: &Model, label: &str) {
    assert_eq!(s.msg_count(), m.bodies.len(), "{label}");
    let mut terms: Vec<&String> = m.terms.keys().collect();
    terms.sort();
    for t in terms {
        assert_eq!(search(s, t), m.search(t), "{label}: term {t}");
    }
    let mut st = Stats::default();
    let mut buf = Vec::new();
    for (i, b) in m.bodies.iter().enumerate().step_by(7) {
        buf.clear();
        s.get(i as MsgId, &mut buf, &mut st).unwrap();
        assert_eq!(buf, b.as_bytes(), "{label}: message {i}");
    }
}

#[test]
fn search_with_thousands_of_threads_and_jobs_in_any_order() {
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let cfg = Config { block_size: 1024, chunk_size: 97, open_blocks: 7, open_bytes: 6 << 10, max_frozen_chunks: 2, max_meta_blobs: 3, ..Config::default() };
    let mut rng = Rng::new(9);
    let mut m = Model::default();
    let mut s = Store::open_with(store.clone(), "q", cfg.clone()).unwrap();
    let words: Vec<String> = (0..60).map(|i| format!("w{i}")).collect();
    let shared: Vec<Arc<str>> = (0..30).map(|i| Arc::from(format!("shared prompt {i} common w1 w2"))).collect();
    let mut jobs: Vec<TextJob> = Vec::new();
    let mut done: Vec<TextDone> = Vec::new();
    let mut n = 0u64;
    for phase in 0..4 {
        for _ in 0..2500 {
            n += 1;
            let thread: Id = if rng.chance(0.05) { 0 } else { 1 + rng.below(3000) as Id };
            let mut list: Vec<Arc<str>> = Vec::new();
            if rng.chance(0.5) {
                list.push(shared[rng.below(shared.len() as u64) as usize].clone());
            }
            for _ in 0..1 + rng.below(3) {
                let k = 1 + rng.below(6);
                let mut body: String = (0..k).map(|_| words[rng.below(words.len() as u64) as usize].as_str()).collect::<Vec<_>>().join(" ");
                body.push_str(&format!(" uniq{n}x{}", rng.below(1000)));
                if rng.chance(0.3) {
                    body.push_str(&format!(" P{phase}ONLY"));
                }
                list.push(Arc::from(body));
            }
            m.put(&list, thread);
            s.put_list(&list, thread);
            match rng.below(4) {
                0 => {}
                1 => {
                    while let Some(j) = s.take_job() {
                        jobs.push(j);
                    }
                }
                2 => {
                    while !jobs.is_empty() && rng.chance(0.5) {
                        let j = jobs.swap_remove(rng.below(jobs.len() as u64) as usize);
                        if rng.chance(0.1) {
                            drop(j);
                        } else {
                            done.push(j());
                        }
                    }
                }
                _ => {
                    while !done.is_empty() && rng.chance(0.5) {
                        let d = done.swap_remove(rng.below(done.len() as u64) as usize);
                        if rng.chance(0.1) {
                            drop(d);
                        } else {
                            s.finish_job(d).unwrap();
                        }
                    }
                }
            }
            if rng.chance(0.01) {
                s.flush().unwrap();
            }
        }
        check(&s, &m, &format!("phase {phase} live"));
        s.flush().unwrap();
        check(&s, &m, &format!("phase {phase} flushed"));
        drop(s);
        // Late results from the dropped store must not be accepted by the new one.
        for j in jobs.drain(..) {
            done.push(j());
        }
        s = Store::open_with(store.clone(), "q", cfg.clone()).unwrap();
        for d in done.drain(..) {
            assert!(s.finish_job(d).is_err());
        }
        check(&s, &m, &format!("phase {phase} reopened"));
    }
}
