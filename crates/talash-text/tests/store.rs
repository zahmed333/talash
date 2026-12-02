use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};

use talash_text::{Config, Store};
use talash_types::util::{for_each_token, Rng};
use talash_types::{
    Blob, BlobStore, Error, FsStore, Id, ListRef, MemStore, MsgId, Result, Stats, TextDone, TextJob, TextStore,
};

fn test_cfg() -> Config {
    Config { block_size: 4096, chunk_size: 300, cache_blocks: 4, open_blocks: 5, open_bytes: 12 << 10, ..Config::default() }
}

#[derive(Default, Clone)]
struct Model {
    ids: HashMap<String, MsgId>,
    bodies: Vec<String>,
    threads: Vec<BTreeSet<Id>>,
    term_msgs: HashMap<String, BTreeSet<MsgId>>,
    lists: Vec<(ListRef, Vec<MsgId>)>,
}

impl Model {
    fn put(&mut self, msgs: &[Arc<str>], thread: Id) -> Vec<MsgId> {
        let mut out = Vec::new();
        for m in msgs {
            let id = match self.ids.get(&**m) {
                Some(&id) => id,
                None => {
                    let id = self.bodies.len() as MsgId;
                    self.ids.insert(m.to_string(), id);
                    self.bodies.push(m.to_string());
                    self.threads.push(BTreeSet::new());
                    let mut buf = String::new();
                    for_each_token(m, &mut buf, |t| {
                        self.term_msgs.entry(t.to_string()).or_default().insert(id);
                    });
                    id
                }
            };
            if thread != 0 {
                self.threads[id as usize].insert(thread);
            }
            out.push(id);
        }
        out
    }

    fn search(&self, term: &str) -> Vec<Id> {
        let mut s = BTreeSet::new();
        if let Some(ms) = self.term_msgs.get(term) {
            for &m in ms {
                s.extend(self.threads[m as usize].iter().copied());
            }
        }
        s.into_iter().collect()
    }
}

struct Gen {
    rng: Rng,
    vocab: Vec<String>,
    system: Arc<str>,
    thread_ids: Vec<Id>,
    histories: Vec<Vec<Arc<str>>>,
    seq: u64,
}

impl Gen {
    fn new(seed: u64, n_threads: usize) -> Gen {
        let mut rng = Rng::new(seed);
        let mut vocab = Vec::new();
        for i in 0..400 {
            let len = 2 + rng.below(9) as usize;
            let mut w: String = (0..len).map(|_| (b'a' + rng.below(26) as u8) as char).collect();
            if i % 7 == 0 {
                w.make_ascii_uppercase();
            } else if i % 5 == 0 {
                w[..1].make_ascii_uppercase();
            }
            vocab.push(w);
        }
        for w in ["naïve", "café", "日本語", "Ünïcode", "Straße", "ДАННЫЕ", "emoji🙂ok", "snake_case_id", "x86_64", "42"] {
            vocab.push(w.to_string());
        }
        let system: Arc<str> = Arc::from("You are a helpful agent. SystemPromptMarker: use tools carefully; reply in JSON.");
        let thread_ids = (0..n_threads).map(|_| (rng.next_u64() as u128) << 64 | rng.next_u64() as u128 | 1).collect();
        Gen { rng, vocab, system, thread_ids, histories: vec![Vec::new(); n_threads], seq: 0 }
    }

    fn message(&mut self) -> Arc<str> {
        self.seq += 1;
        let r = self.rng.f64();
        if r < 0.02 {
            return Arc::from("");
        }
        if r < 0.03 {
            // Larger than a test block.
            let s: String = (0..1500).map(|i| format!("big{} ", (i * 7 + self.seq) % 97)).collect();
            return Arc::from(s + &format!("uniq{}", self.seq));
        }
        let n = 5 + self.rng.below(150) as usize;
        let seps = [" ", ", ", "\n", "::", "-", "/", "\t", "(", ") "];
        let mut s = String::new();
        for _ in 0..n {
            let w = &self.vocab[self.rng.below(self.vocab.len() as u64) as usize];
            s.push_str(w);
            s.push_str(seps[self.rng.below(seps.len() as u64) as usize]);
        }
        s.push_str(&format!("Msg{}", self.seq));
        Arc::from(s)
    }
}

fn step(g: &mut Gen, s: &mut Store, m: &mut Model) {
    let r = g.rng.f64();
    let nt = g.thread_ids.len();
    if r < 0.03 {
        assert_eq!(s.put_list(&[], g.thread_ids[0]), ListRef::EMPTY);
        return;
    }
    if r < 0.08 {
        // An unrelated list, sometimes without a thread.
        let k = g.rng.below(4) as usize;
        let list: Vec<Arc<str>> = (0..k).map(|_| g.message()).collect();
        let thread = if g.rng.chance(0.5) { 0 } else { g.thread_ids[g.rng.below(nt as u64) as usize] };
        let ids = m.put(&list, thread);
        let lr = s.put_list(&list, thread);
        m.lists.push((lr, ids));
        return;
    }
    if r < 0.11 && !m.lists.is_empty() {
        // Re-put an existing list, possibly under another thread.
        let i = g.rng.below(m.lists.len() as u64) as usize;
        let (lr, ids) = m.lists[i].clone();
        let list: Vec<Arc<str>> = ids.iter().map(|&id| Arc::from(m.bodies[id as usize].as_str())).collect();
        let thread = g.thread_ids[g.rng.below(nt as u64) as usize];
        let before = s.node_count();
        m.put(&list, thread);
        assert_eq!(s.put_list(&list, thread), lr);
        assert_eq!(s.node_count(), before);
        return;
    }
    let k = g.rng.below(nt as u64) as usize;
    let tid = g.thread_ids[k];
    if g.histories[k].is_empty() || g.rng.chance(0.03) {
        g.histories[k] = vec![g.system.clone(), Arc::from(format!("Thread{k}Token start: {}", g.seq))];
    }
    let new = 1 + g.rng.below(2) as usize;
    for _ in 0..new {
        let msg = if g.rng.chance(0.05) {
            // A message copied from another thread's history.
            let o = &g.histories[g.rng.below(nt as u64) as usize];
            if o.is_empty() { g.message() } else { o[g.rng.below(o.len() as u64) as usize].clone() }
        } else {
            g.message()
        };
        g.histories[k].push(msg);
    }
    let list = g.histories[k].clone();
    let ids = m.put(&list, tid);
    let lr = s.put_list(&list, tid);
    m.lists.push((lr, ids));
    // The model's output: a one-message list that joins the history.
    if g.rng.chance(0.5) {
        let out = [g.message()];
        let ids = m.put(&out, tid);
        let lr = s.put_list(&out, tid);
        m.lists.push((lr, ids));
        g.histories[k].push(out[0].clone());
    }
}

fn check(s: &Store, m: &Model, g: &Gen) {
    assert_eq!(s.msg_count(), m.bodies.len());
    let mut ids = Vec::new();
    for (lr, want) in &m.lists {
        ids.clear();
        ids.push(7); // read_list appends
        s.read_list(*lr, &mut ids);
        assert_eq!(&ids[1..], &want[..]);
        assert_eq!(lr.len as usize, want.len());
    }
    let mut st = Stats::default();
    let mut buf = Vec::new();
    for (id, body) in m.bodies.iter().enumerate() {
        assert_eq!(s.msg_len(id as MsgId) as usize, body.len());
        buf.clear();
        s.get(id as MsgId, &mut buf, &mut st).unwrap();
        assert_eq!(buf, body.as_bytes(), "message {id}");
    }
    assert!(s.get(m.bodies.len() as MsgId, &mut buf, &mut st).is_err());
    assert_eq!(s.msg_len(m.bodies.len() as MsgId), 0);

    let mut terms: Vec<&String> = m.term_msgs.keys().collect();
    terms.sort();
    let mut out = Vec::new();
    for t in terms {
        out.clear();
        s.search(t, &mut out, &mut st);
        assert_eq!(out, m.search(t), "term {t:?}");
        // Neighbours in sort order, mostly absent.
        let mut near = vec![format!("{t}0"), format!("0{t}")];
        if let Some((i, _)) = t.char_indices().last() {
            near.push(t[..i].to_string());
        }
        for n in &near {
            assert_eq!(s_search(s, n), m.search(n), "near term {n:?}");
        }
    }
    let shared = s_search(s, "systempromptmarker");
    assert_eq!(shared, m.search("systempromptmarker"));
    assert!(shared.len() >= g.thread_ids.len() / 2, "shared prompt should hit many threads");
    for absent in ["zzzabsentzzz", "", "SystemPromptMarker", "naïv", "big"] {
        assert_eq!(s_search(s, absent), m.search(absent), "absent {absent:?}");
    }
    let rare = s_search(s, "thread3token");
    assert_eq!(rare, m.search("thread3token"));
}

fn s_search(s: &Store, t: &str) -> Vec<Id> {
    let mut out = vec![];
    s.search(t, &mut out, &mut Stats::default());
    out
}

fn scenario(cfg: Config, store: Arc<dyn BlobStore>, reopen: &dyn Fn() -> Arc<dyn BlobStore>) {
    let prefix = "proj/text";
    let mut g = Gen::new(11, 12);
    let mut m = Model::default();
    let mut s = Store::open_with(store.clone(), prefix, cfg.clone()).unwrap();
    s.flush().unwrap(); // flushing an empty store is a no-op
    for _ in 0..1500 {
        step(&mut g, &mut s, &mut m);
    }
    assert!(m.bodies.len() > 6 * 300, "should cross several chunks: {}", m.bodies.len());
    check(&s, &m, &g);
    s.flush().unwrap();
    check(&s, &m, &g);
    let sizes = s.sizes();
    assert!(sizes.0 > 0 && sizes.1 > 0);
    s.flush().unwrap();
    assert_eq!(s.sizes(), sizes);
    drop(s);

    // A different chunk size in the config must not matter on reopen.
    let cfg2 = Config { chunk_size: 1000, ..cfg };
    let mut s = Store::open_with(reopen(), prefix, cfg2).unwrap();
    assert_eq!(s.config().chunk_size, 300);
    check(&s, &m, &g);
    assert_eq!(s.sizes(), sizes);

    // Keep ingesting on the reopened store, flushing at odd points.
    for i in 0..900 {
        step(&mut g, &mut s, &mut m);
        if i % 250 == 17 {
            s.flush().unwrap();
        }
    }
    check(&s, &m, &g);
    s.flush().unwrap();
    check(&s, &m, &g);

    // A flush with new threads and shared messages but no new message.
    let n_before = s.msg_count();
    for k in 0..3 {
        let (lr, ids) = m.lists[m.lists.len() / 2 + k].clone();
        let list: Vec<Arc<str>> = ids.iter().map(|&id| Arc::from(m.bodies[id as usize].as_str())).collect();
        let tid: Id = 0xabc0 + k as Id;
        m.put(&list, tid);
        assert_eq!(s.put_list(&list, tid), lr);
    }
    assert_eq!(s.msg_count(), n_before);
    s.flush().unwrap();
    check(&s, &m, &g);
    let sizes = s.sizes();
    drop(s);
    let mut s = Store::open(reopen(), prefix).unwrap();
    check(&s, &m, &g);
    // ... and ingest continues correctly after that reopen.
    for _ in 0..200 {
        step(&mut g, &mut s, &mut m);
    }
    s.flush().unwrap();
    let sizes2 = s.sizes();
    assert!(sizes2.0 > sizes.0);
    let sizes = sizes2;
    drop(s);
    let s = Store::open(reopen(), prefix).unwrap();
    check(&s, &m, &g);
    assert_eq!(s.sizes(), sizes);
    // Superseded tail and partial-chunk blobs are deleted.
    let store = reopen();
    assert!(store.list("proj/text/p").unwrap().len() <= 1);
    assert!(store.list("proj/text/t").unwrap().len() <= Config::default().open_blocks);

    // Another prefix in the same blob store is independent.
    let other = Store::open(reopen(), "proj/other").unwrap();
    assert_eq!(other.msg_count(), 0);
    assert!(s_search(&other, "systempromptmarker").is_empty());
}

#[test]
fn randomized_mem_store() {
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let s2 = store.clone();
    scenario(test_cfg(), store, &move || s2.clone());
}

#[test]
fn randomized_fs_store() {
    let dir = std::env::temp_dir().join(format!("talash-text-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store: Arc<dyn BlobStore> = Arc::new(FsStore::new(&dir).unwrap());
    let d2 = dir.clone();
    scenario(test_cfg(), store, &move || Arc::new(FsStore::new(&d2).unwrap()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn prefix_tree_nodes() {
    let mut s = Store::open(Arc::new(MemStore::new()), "p").unwrap();
    let v: Vec<Arc<str>> = ["sys", "a", "b", "c", "d"].iter().map(|x| Arc::from(*x)).collect();
    let l3 = s.put_list(&v[..3], 1);
    assert_eq!(s.node_count(), 3);
    let l4 = s.put_list(&v[..4], 1);
    assert_eq!(s.node_count(), 4);
    assert_eq!(s.put_list(&v[..3], 1), l3);
    assert_eq!(s.put_list(&v[..4], 2), l4);
    assert_eq!(s.node_count(), 4);
    s.put_list(&v[..5], 1);
    assert_eq!(s.node_count(), 5);
    // Same message under a different parent is a new node but not a new message.
    s.put_list(&v[1..2], 3);
    assert_eq!((s.node_count(), s.msg_count()), (6, 5));
    let mut ids = vec![];
    s.read_list(l4, &mut ids);
    assert_eq!(ids, [0, 1, 2, 3]);
    s.read_list(ListRef::EMPTY, &mut ids);
    assert_eq!(ids.len(), 4);
    assert_eq!(s_search(&s, "a"), [1, 2, 3]);
    assert_eq!(s_search(&s, "d"), [1]);
    assert_eq!(s_search(&s, "c"), [1, 2]);
}

#[test]
fn corrupt_metadata_is_an_error() {
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut s = Store::open(store.clone(), "p").unwrap();
    s.put_list(&[Arc::from("hello world")], 5);
    s.flush().unwrap();
    drop(s);
    let name = store.list("p/m").unwrap().pop().unwrap();
    let good = store.get(&name).unwrap().bytes().to_vec();
    for cut in [0, 7, 20, good.len() - 1] {
        store.put(&name, &good[..cut]).unwrap();
        assert!(matches!(Store::open(store.clone(), "p"), Err(talash_types::Error::Corrupt(_))));
    }
    let mut bad = good.clone();
    let n = bad.len();
    bad[n - 9] ^= 0xff; // inside the last block record
    store.put(&name, &bad).unwrap();
    assert!(Store::open(store.clone(), "p").is_err());
    store.put(&name, &good).unwrap();
    assert!(Store::open(store, "p").is_ok());
}

#[test]
fn store_is_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Store>();
}

#[test]
fn randomized_single_open_block() {
    // One open block shared by all threads, as in a plain append-only log.
    let cfg = Config { open_blocks: 1, ..test_cfg() };
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let s2 = store.clone();
    scenario(cfg, store, &move || s2.clone());
}

#[test]
fn damaged_data_blobs_are_errors_not_panics() {
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let cfg = Config { block_size: 256, chunk_size: 8, ..test_cfg() };
    let mut s = Store::open_with(store.clone(), "p", cfg.clone()).unwrap();
    let msgs: Vec<Arc<str>> = (0..30).map(|i| Arc::from(format!("message number {i} with some words {}", "pad ".repeat(i)))).collect();
    s.put_list(&msgs, 9);
    s.flush().unwrap();
    drop(s);
    let names = store.list("p/").unwrap();
    for kind in ["p/b", "p/t", "p/c", "p/p"] {
        for name in names.iter().filter(|n| n.starts_with(kind)) {
            let good = store.get(name).unwrap().bytes().to_vec();
            for cut in [0, good.len() / 2] {
                store.put(name, &good[..cut]).unwrap();
                // Either open fails or every read is an error or correct; nothing panics.
                if let Ok(s) = Store::open_with(store.clone(), "p", cfg.clone()) {
                    let mut buf = Vec::new();
                    for id in 0..s.msg_count() as MsgId {
                        buf.clear();
                        if s.get(id, &mut buf, &mut Stats::default()).is_ok() {
                            assert_eq!(buf, msgs[id as usize].as_bytes());
                        }
                    }
                    s_search(&s, "words");
                }
            }
            store.put(name, &good).unwrap();
        }
    }
    assert!(names.iter().any(|n| n.starts_with("p/b")) && names.iter().any(|n| n.starts_with("p/c")));
    assert_eq!(Store::open_with(store, "p", cfg).unwrap().msg_count(), 30);
}

// ---- background jobs ----

/// A blob store whose `put` fails while `fail` is set.
struct FailStore {
    inner: Arc<dyn BlobStore>,
    fail: AtomicBool,
}

impl BlobStore for FailStore {
    fn put(&self, name: &str, data: &[u8]) -> Result<()> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(Error::Invalid(format!("injected failure writing {name}")));
        }
        self.inner.put(name, data)
    }
    fn get(&self, name: &str) -> Result<Arc<dyn Blob>> {
        self.inner.get(name)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix)
    }
    fn delete(&self, name: &str) -> Result<()> {
        self.inner.delete(name)
    }
    fn size(&self, name: &str) -> Result<u64> {
        self.inner.size(name)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    /// Never take jobs: everything happens inline.
    Never,
    /// Take, run and finish at once.
    Immediate,
    /// Hold jobs and results for a while, finish in random order.
    Held,
    /// Drop some jobs before running them and some results unfinished.
    Dropped,
    /// Fail some jobs (their blob writes fail), then retry.
    Failing,
}

struct Host {
    mode: Mode,
    rng: Rng,
    fail: Option<Arc<FailStore>>,
    jobs: Vec<TextJob>,
    /// Results with the number of further operations to wait.
    done: Vec<(TextDone, u64)>,
    finished: usize,
    errors: usize,
}

impl Host {
    fn new(mode: Mode, seed: u64, fail: Option<Arc<FailStore>>) -> Host {
        Host { mode, rng: Rng::new(seed), fail, jobs: Vec::new(), done: Vec::new(), finished: 0, errors: 0 }
    }

    fn finish(&mut self, s: &mut Store, d: TextDone) {
        s.finish_job(d).unwrap();
        self.finished += 1;
    }

    /// Called between store operations.
    fn tick(&mut self, s: &mut Store) {
        match self.mode {
            Mode::Never => {}
            Mode::Immediate => {
                while let Some(j) = s.take_job() {
                    let d = j();
                    self.finish(s, d);
                }
            }
            Mode::Held => {
                if self.rng.chance(0.4) {
                    while let Some(j) = s.take_job() {
                        self.jobs.push(j);
                    }
                }
                while !self.jobs.is_empty() && self.rng.chance(0.3) {
                    let j = self.jobs.swap_remove(self.rng.below(self.jobs.len() as u64) as usize);
                    let wait = self.rng.below(25);
                    self.done.push((j(), wait));
                }
                for d in &mut self.done {
                    d.1 = d.1.saturating_sub(1);
                }
                loop {
                    let ready: Vec<usize> = (0..self.done.len()).filter(|&i| self.done[i].1 == 0).collect();
                    if ready.is_empty() {
                        break;
                    }
                    let i = ready[self.rng.below(ready.len() as u64) as usize];
                    let (d, _) = self.done.swap_remove(i);
                    self.finish(s, d);
                }
            }
            Mode::Dropped => {
                while let Some(j) = s.take_job() {
                    match self.rng.below(3) {
                        0 => drop(j),
                        1 => drop(j()),
                        _ => {
                            let d = j();
                            self.finish(s, d);
                        }
                    }
                }
            }
            Mode::Failing => {
                let fs = self.fail.clone().expect("fail store");
                while let Some(j) = s.take_job() {
                    let fail = self.rng.chance(0.4);
                    fs.fail.store(fail, Ordering::SeqCst);
                    let d = j();
                    fs.fail.store(false, Ordering::SeqCst);
                    match s.finish_job(d) {
                        Ok(()) => self.finished += 1,
                        // Cleanup jobs only delete, so only a write can fail.
                        Err(e) => {
                            assert!(fail, "unexpected job error {e}");
                            self.errors += 1;
                        }
                    }
                }
            }
        }
    }

    /// The store is gone: run what is still held and throw the results away.
    fn abandon(&mut self) {
        for j in self.jobs.drain(..) {
            drop(j());
        }
        self.done.clear();
    }
}

/// Cheap checks run after every operation: a few gets, searches and lists,
/// biased to recent messages (open and frozen chunks).
fn spot_check(s: &Store, m: &Model, rng: &mut Rng) {
    assert_eq!(s.msg_count(), m.bodies.len());
    let n = m.bodies.len() as u64;
    if n == 0 {
        return;
    }
    let mut st = Stats::default();
    let mut buf = Vec::new();
    let mut tb = String::new();
    for k in 0..6 {
        let id = if k % 2 == 0 { n - 1 - rng.below(n.min(400)) } else { rng.below(n) } as usize;
        buf.clear();
        s.get(id as MsgId, &mut buf, &mut st).unwrap();
        assert_eq!(buf, m.bodies[id].as_bytes(), "message {id}");
        assert_eq!(s.msg_len(id as MsgId) as usize, m.bodies[id].len());
        let mut toks = Vec::new();
        for_each_token(&m.bodies[id], &mut tb, |t| toks.push(t.to_string()));
        if !toks.is_empty() {
            let t = &toks[rng.below(toks.len() as u64) as usize];
            assert_eq!(s_search(s, t), m.search(t), "term {t:?}");
        }
    }
    for _ in 0..2 {
        if m.lists.is_empty() {
            break;
        }
        let (lr, want) = &m.lists[rng.below(m.lists.len() as u64) as usize];
        let mut ids = Vec::new();
        s.read_list(*lr, &mut ids);
        assert_eq!(&ids, want);
    }
}

fn job_cfg() -> Config {
    // One frozen chunk at most, so held jobs often force an inline build.
    Config { chunk_size: 64, max_meta_blobs: 4, max_frozen_chunks: 1, ..test_cfg() }
}

fn job_scenario(mode: Mode, base: Arc<dyn BlobStore>, reopen: &dyn Fn() -> Arc<dyn BlobStore>) {
    let prefix = "proj/text";
    let wrap = |inner: Arc<dyn BlobStore>| -> (Arc<dyn BlobStore>, Option<Arc<FailStore>>) {
        if mode == Mode::Failing {
            let f = Arc::new(FailStore { inner, fail: AtomicBool::new(false) });
            (f.clone(), Some(f))
        } else {
            (inner, None)
        }
    };
    let cfg = job_cfg();
    let mut g = Gen::new(5 + mode as u64, 12);
    let mut m = Model::default();
    let mut rng = Rng::new(99 + mode as u64);
    let (store, fail) = wrap(base);
    let mut host = Host::new(mode, 7 + mode as u64, fail);
    let mut s = Store::open_with(store, prefix, cfg.clone()).unwrap();
    assert!(s.take_job().is_none(), "nothing to do in an empty store");

    let mut run = |s: &mut Store, m: &mut Model, g: &mut Gen, host: &mut Host, steps: usize| {
        for i in 0..steps {
            step(g, s, m);
            host.tick(s);
            spot_check(s, m, &mut rng);
            if rng.chance(0.06) {
                s.flush().unwrap();
                spot_check(s, m, &mut rng);
            }
            if rng.chance(0.3) {
                host.tick(s);
                spot_check(s, m, &mut rng);
            }
            if i % 300 == 299 {
                check(s, m, g);
            }
        }
    };
    run(&mut s, &mut m, &mut g, &mut host, 1200);
    assert!(m.bodies.len() > 20 * 64, "should seal many chunks: {}", m.bodies.len());
    check(&s, &m, &g);
    s.flush().unwrap();
    check(&s, &m, &g);
    // Whatever is outstanding stays so: reopen must not depend on it.
    drop(s);
    host.abandon();

    let (store, fail) = wrap(reopen());
    host.fail = fail;
    let mut s = Store::open_with(store, prefix, cfg.clone()).unwrap();
    check(&s, &m, &g);
    run(&mut s, &mut m, &mut g, &mut host, 400);
    check(&s, &m, &g);
    s.flush().unwrap();
    drop(s);
    host.abandon();
    let (store, _) = wrap(reopen());
    let s = Store::open_with(store, prefix, cfg).unwrap();
    check(&s, &m, &g);
    match mode {
        Mode::Never => assert_eq!(host.finished, 0),
        Mode::Failing => assert!(host.errors > 0 && host.finished > 0, "{} errors, {} finished", host.errors, host.finished),
        _ => assert!(host.finished > 10, "{} finished", host.finished),
    }
    // Metadata stays bounded whatever the host does with jobs.
    let metas = reopen().list("proj/text/").unwrap().iter().filter(|n| n[10..].starts_with(['m', 'r'])).count();
    assert!(metas <= 3 * 4 + 1, "{metas} metadata blobs");
}

fn job_modes_on(fs: bool) {
    for mode in [Mode::Never, Mode::Immediate, Mode::Held, Mode::Dropped, Mode::Failing] {
        if fs {
            let dir = std::env::temp_dir().join(format!("talash-text-jobs-{}-{mode:?}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let store: Arc<dyn BlobStore> = Arc::new(FsStore::new(&dir).unwrap());
            let d2 = dir.clone();
            job_scenario(mode, store, &move || Arc::new(FsStore::new(&d2).unwrap()));
            let _ = std::fs::remove_dir_all(&dir);
        } else {
            let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
            let s2 = store.clone();
            job_scenario(mode, store, &move || s2.clone());
        }
    }
}

#[test]
fn randomized_jobs_mem_store() {
    job_modes_on(false);
}

#[test]
fn randomized_jobs_fs_store() {
    job_modes_on(true);
}

#[test]
fn jobs_on_a_worker_thread() {
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let cfg = Config { chunk_size: 128, ..job_cfg() };
    let mut s = Store::open_with(store.clone(), "w", cfg.clone()).unwrap();
    let mut g = Gen::new(21, 12);
    let mut m = Model::default();
    let mut rng = Rng::new(3);
    let (job_tx, job_rx) = mpsc::channel::<TextJob>();
    let (done_tx, done_rx) = mpsc::channel::<TextDone>();
    let worker = std::thread::spawn(move || {
        for j in job_rx {
            if done_tx.send(j()).is_err() {
                break;
            }
        }
    });
    let mut sent = 0;
    for i in 0..1500 {
        step(&mut g, &mut s, &mut m);
        while let Some(j) = s.take_job() {
            job_tx.send(j).unwrap();
            sent += 1;
        }
        while let Ok(d) = done_rx.try_recv() {
            s.finish_job(d).unwrap();
        }
        spot_check(&s, &m, &mut rng);
        if rng.chance(0.05) {
            s.flush().unwrap();
        }
        if i % 500 == 499 {
            check(&s, &m, &g);
        }
    }
    drop(job_tx);
    for d in done_rx.iter() {
        s.finish_job(d).unwrap();
    }
    worker.join().unwrap();
    assert!(sent > 10, "{sent} jobs");
    check(&s, &m, &g);
    s.flush().unwrap();
    let sizes = s.sizes();
    drop(s);
    let s = Store::open_with(store, "w", cfg).unwrap();
    check(&s, &m, &g);
    assert_eq!(s.sizes(), sizes);
}

#[test]
fn foreign_job_results_are_rejected() {
    let cfg = Config { chunk_size: 4, ..test_cfg() };
    let mut a = Store::open_with(Arc::new(MemStore::new()), "a", cfg.clone()).unwrap();
    let mut b = Store::open_with(Arc::new(MemStore::new()), "b", cfg).unwrap();
    // A host that takes jobs: until then chunks are built inline.
    assert!(a.take_job().is_none());
    let msgs: Vec<Arc<str>> = (0..6).map(|i| Arc::from(format!("m{i}"))).collect();
    a.put_list(&msgs, 1);
    let j = a.take_job().expect("a frozen chunk to build");
    assert!(b.finish_job(j()).is_err());
    assert!(a.finish_job(Box::new(5u32)).is_err());
    // The job is offered again once its result is gone.
    let j = a.take_job().expect("offered again");
    a.finish_job(j()).unwrap();
    assert_eq!(s_search(&a, "m1"), [1]);
}

#[test]
fn open_blocks_survive_many_flushes() {
    // Blocks never fill, so each gets bytes in many tail blobs and the oldest
    // tail must be retired by rewriting the blocks that use it.
    let cfg = Config { block_size: 1 << 20, open_bytes: 8 << 20, open_blocks: 4, chunk_size: 64, ..test_cfg() };
    let store: Arc<dyn BlobStore> = Arc::new(MemStore::new());
    let mut s = Store::open_with(store.clone(), "o", cfg.clone()).unwrap();
    let mut m = Model::default();
    for i in 0..300u64 {
        let t = (i % 4) as Id + 1;
        let msg: [Arc<str>; 1] = [Arc::from(format!("tail message {i} thread{t} {}", "x".repeat(i as usize % 7)))];
        let ids = m.put(&msg, t);
        let lr = s.put_list(&msg, t);
        m.lists.push((lr, ids));
        s.flush().unwrap();
        let tails = store.list("o/t").unwrap().len();
        assert!(tails <= 8, "{tails} tail blobs");
        if i % 37 == 36 {
            drop(s);
            s = Store::open_with(store.clone(), "o", cfg.clone()).unwrap();
            assert_eq!(diff(&s, &m), None, "after {i}");
        }
    }
    drop(s);
    let s = Store::open_with(store, "o", cfg).unwrap();
    assert_eq!(diff(&s, &m), None);
}

// ---- metadata compaction ----

type Snapshot = Vec<(String, Vec<u8>)>;

/// A memory store that, while `on`, saves a copy of every blob after each
/// put and delete: each copy is what a crash at that point would leave.
#[derive(Default)]
struct SnapStore {
    inner: MemStore,
    on: AtomicBool,
    snaps: Mutex<Vec<Snapshot>>,
}

impl SnapStore {
    fn snap(&self) {
        if self.on.load(Ordering::SeqCst) {
            let all = self.inner.list("").unwrap();
            let copy = all.into_iter().map(|n| (n.clone(), self.inner.get(&n).unwrap().bytes().to_vec())).collect();
            self.snaps.lock().unwrap().push(copy);
        }
    }
}

impl BlobStore for SnapStore {
    fn put(&self, name: &str, data: &[u8]) -> Result<()> {
        self.inner.put(name, data)?;
        self.snap();
        Ok(())
    }
    fn get(&self, name: &str) -> Result<Arc<dyn Blob>> {
        self.inner.get(name)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix)
    }
    fn delete(&self, name: &str) -> Result<()> {
        self.inner.delete(name)?;
        self.snap();
        Ok(())
    }
    fn size(&self, name: &str) -> Result<u64> {
        self.inner.size(name)
    }
}

/// The first difference between the store and the model, if any.
fn diff(s: &Store, m: &Model) -> Option<String> {
    if s.msg_count() != m.bodies.len() {
        return Some(format!("{} messages, want {}", s.msg_count(), m.bodies.len()));
    }
    let mut st = Stats::default();
    let mut buf = Vec::new();
    for (id, body) in m.bodies.iter().enumerate() {
        buf.clear();
        if s.get(id as MsgId, &mut buf, &mut st).is_err() || buf != body.as_bytes() {
            return Some(format!("message {id}"));
        }
    }
    for (lr, want) in &m.lists {
        let mut ids = Vec::new();
        s.read_list(*lr, &mut ids);
        if &ids != want {
            return Some(format!("list {lr:?}"));
        }
    }
    for t in m.term_msgs.keys() {
        if s_search(s, t) != m.search(t) {
            return Some(format!("term {t:?}"));
        }
    }
    None
}

#[test]
fn metadata_compaction_is_bounded_and_crash_safe() {
    let max = 3;
    let cfg = Config { chunk_size: 50, max_meta_blobs: max, ..test_cfg() };
    let snaps = Arc::new(SnapStore::default());
    let store: Arc<dyn BlobStore> = snaps.clone();
    let mut s = Store::open_with(store.clone(), "p", cfg.clone()).unwrap();
    let mut g = Gen::new(77, 6);
    let mut m = Model::default();
    let mut rng = Rng::new(5);
    let mut prev = Model::default();
    let (mut crash_points, mut merged_seen) = (0, 0);
    for f in 1..=90 {
        for _ in 0..1 + rng.below(6) {
            step(&mut g, &mut s, &mut m);
        }
        snaps.on.store(true, Ordering::SeqCst);
        s.flush().unwrap();
        // Early on the host never takes jobs (merges happen inline in flush);
        // later it runs them at once on some flushes.
        if f > 40 && f % 2 == 0 {
            while let Some(j) = s.take_job() {
                let d = j();
                s.finish_job(d).unwrap();
            }
        }
        snaps.on.store(false, Ordering::SeqCst);
        for snap in std::mem::take(&mut *snaps.snaps.lock().unwrap()) {
            merged_seen += snap.iter().any(|(n, _)| n.starts_with("p/r")) as usize;
            let ms = MemStore::new();
            for (n, b) in &snap {
                ms.put(n, b).unwrap();
            }
            let r = Store::open_with(Arc::new(ms), "p", cfg.clone()).unwrap();
            let (a, b) = (diff(&r, &prev), diff(&r, &m));
            assert!(a.is_none() || b.is_none(), "flush {f}: reopened state is neither old ({a:?}) nor new ({b:?})");
            crash_points += 1;
        }
        prev = m.clone();
        let metas = store.list("p/").unwrap().iter().filter(|n| n.starts_with("p/m") || n.starts_with("p/r")).count();
        assert!(metas <= 3 * max + 1, "flush {f}: {metas} metadata blobs");
    }
    assert!(merged_seen > 0 && crash_points > 200, "{merged_seen} merged, {crash_points} crash points");
    let names = store.list("p/").unwrap();
    assert!(names.iter().filter(|n| n.starts_with("p/m") || n.starts_with("p/r")).count() <= 2 * max + 1);
    drop(s);
    let s = Store::open_with(store, "p", cfg).unwrap();
    assert_eq!(diff(&s, &m), None);
}
