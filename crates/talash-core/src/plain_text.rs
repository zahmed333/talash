//! A minimal in-memory [`TextStore`]: no compression, no index, no
//! persistence. It exists so the core can be tested on its own and as the
//! simplest example of plugging in a different message store.

use std::collections::BTreeSet;
use std::sync::Arc;

use hashbrown::HashMap;
use talash_types::util::for_each_token;
use talash_types::{BlobStore, Id, ListRef, MsgId, Result, Stats, TextStore};

#[derive(Default)]
pub struct PlainText {
    bodies: Vec<Arc<str>>,
    by_body: HashMap<Arc<str>, MsgId>,
    threads: Vec<BTreeSet<Id>>,
    /// List `i` is `flat[starts[i]..starts[i + 1]]`.
    starts: Vec<u32>,
    flat: Vec<MsgId>,
}

impl TextStore for PlainText {
    fn open(_store: Arc<dyn BlobStore>, _prefix: &str) -> Result<Self> {
        Ok(PlainText { starts: vec![0], ..Default::default() })
    }

    fn put_list(&mut self, msgs: &[Arc<str>], thread: Id) -> ListRef {
        if msgs.is_empty() {
            return ListRef::EMPTY;
        }
        for m in msgs {
            let id = match self.by_body.get(&**m) {
                Some(&id) => id,
                None => {
                    let id = self.bodies.len() as MsgId;
                    self.bodies.push(m.clone());
                    self.threads.push(BTreeSet::new());
                    self.by_body.insert(m.clone(), id);
                    id
                }
            };
            if thread != 0 {
                self.threads[id as usize].insert(thread);
            }
            self.flat.push(id);
        }
        self.starts.push(self.flat.len() as u32);
        ListRef { node: self.starts.len() as u32 - 2, len: msgs.len() as u32 }
    }

    fn read_list(&self, list: ListRef, out: &mut Vec<MsgId>) {
        if !list.is_empty() {
            let i = list.node as usize;
            out.extend_from_slice(&self.flat[self.starts[i] as usize..self.starts[i + 1] as usize]);
        }
    }

    fn msg_len(&self, id: MsgId) -> u32 {
        self.bodies[id as usize].len() as u32
    }

    fn get(&self, id: MsgId, out: &mut Vec<u8>, st: &mut Stats) -> Result<()> {
        let b = self.bodies[id as usize].as_bytes();
        st.bytes += b.len() as u64;
        out.extend_from_slice(b);
        Ok(())
    }

    fn search(&self, term: &str, out: &mut Vec<Id>, st: &mut Stats) {
        let mut hits = BTreeSet::new();
        let mut buf = String::new();
        for (body, threads) in self.bodies.iter().zip(&self.threads) {
            st.bytes += body.len() as u64;
            let mut found = false;
            for_each_token(body, &mut buf, |t| found |= t == term);
            if found {
                hits.extend(threads.iter().copied());
            }
        }
        out.extend(hits);
    }

    fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    fn sizes(&self) -> (u64, u64) {
        (self.bodies.iter().map(|b| b.len() as u64).sum(), 0)
    }
}
