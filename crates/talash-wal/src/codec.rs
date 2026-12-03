//! Binary encoding of events for the log, with message bodies written once
//! per file and referenced by hash afterwards.

use std::sync::Arc;

use hashbrown::{HashMap, HashSet};
use talash_types::util::{hash128_seed, hash64};
use talash_types::{Error, Event, Feedback, Result, RunEnd, RunKind, RunStart, Status, Value};

const START: u8 = 0;
const END: u8 = 1;
const FEEDBACK: u8 = 2;
const BODY: u8 = 0;
const REF: u8 = 1;

fn put_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

/// Identity of a message body within one log file. Scoped by project, and
/// seeded per file, so one tenant cannot arrange for its message to stand in
/// for another's.
fn body_key(project: &str, body: &str, seed: u64) -> u128 {
    hash128_seed(body.as_bytes(), seed ^ hash64(project.as_bytes()))
}

fn put_msgs(
    out: &mut Vec<u8>,
    project: &str,
    msgs: &[Arc<str>],
    seed: u64,
    seen: &HashSet<u128>,
    new: &mut Vec<u128>,
) {
    out.extend_from_slice(&(msgs.len() as u32).to_le_bytes());
    for m in msgs {
        let key = body_key(project, m, seed);
        if !seen.contains(&key) && !new.contains(&key) {
            new.push(key);
            out.push(BODY);
            put_str(out, m);
        } else {
            out.push(REF);
            out.extend_from_slice(&key.to_le_bytes());
        }
    }
}

/// Encode one event. Bodies not yet in the file are written in full and
/// their keys appended to `new`; the caller adds those to `seen` only once
/// the record is really in the file, so a record that is never written
/// cannot leave later records pointing at bodies that are not there.
pub(crate) fn encode(ev: &Event, seed: u64, seen: &HashSet<u128>, new: &mut Vec<u128>, out: &mut Vec<u8>) {
    match ev {
        Event::Start(e) => {
            out.push(START);
            for id in [e.run_id, e.trace_id, e.parent_id, e.thread_id] {
                out.extend_from_slice(&id.to_le_bytes());
            }
            out.extend_from_slice(&e.ts.to_le_bytes());
            out.push(e.kind as u8);
            put_str(out, &e.project);
            put_str(out, &e.name);
            out.extend_from_slice(&(e.attrs.len() as u32).to_le_bytes());
            let mut val = Vec::new();
            for (k, v) in &e.attrs {
                put_str(out, k);
                val.clear();
                v.encode(&mut val);
                out.extend_from_slice(&(val.len() as u32).to_le_bytes());
                out.extend_from_slice(&val);
            }
            out.extend_from_slice(&(e.tags.len() as u32).to_le_bytes());
            for t in &e.tags {
                put_str(out, t);
            }
            put_msgs(out, &e.project, &e.inputs, seed, seen, new);
        }
        Event::End(e) => {
            out.push(END);
            for id in [e.run_id, e.trace_id, e.thread_id] {
                out.extend_from_slice(&id.to_le_bytes());
            }
            out.extend_from_slice(&e.ts.to_le_bytes());
            out.push(e.status as u8);
            out.extend_from_slice(&e.tokens.to_le_bytes());
            out.extend_from_slice(&e.cost_nanos.to_le_bytes());
            put_str(out, &e.project);
            put_msgs(out, &e.project, &e.outputs, seed, seen, new);
        }
        Event::Feedback(e) => {
            out.push(FEEDBACK);
            out.extend_from_slice(&e.trace_id.to_le_bytes());
            out.extend_from_slice(&e.ts.to_le_bytes());
            out.extend_from_slice(&e.score.to_bits().to_le_bytes());
            put_str(out, &e.project);
            put_str(out, &e.key);
        }
    }
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

fn bad(what: &str) -> Error {
    Error::Corrupt(format!("log record: {what}"))
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.at.checked_add(n).ok_or_else(|| bad("length"))?;
        let s = self.b.get(self.at..end).ok_or_else(|| bad("truncated"))?;
        self.at = end;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn u128(&mut self) -> Result<u128> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }
    fn str(&mut self) -> Result<&'a str> {
        let n = self.u32()? as usize;
        std::str::from_utf8(self.take(n)?).map_err(|_| bad("text is not UTF-8"))
    }
    fn arc(&mut self) -> Result<Arc<str>> {
        Ok(Arc::from(self.str()?))
    }
    /// A count that the remaining bytes could plausibly hold, so a corrupt
    /// count cannot ask for a huge allocation.
    fn count(&mut self, min_item: usize) -> Result<usize> {
        let n = self.u32()? as usize;
        if n.saturating_mul(min_item) > self.b.len() - self.at {
            return Err(bad("count"));
        }
        Ok(n)
    }
    fn msgs(&mut self, project: &str, seed: u64, dict: &mut HashMap<u128, Arc<str>>) -> Result<Vec<Arc<str>>> {
        let n = self.count(5)?;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            match self.u8()? {
                BODY => {
                    let body = self.arc()?;
                    dict.insert(body_key(project, &body, seed), body.clone());
                    out.push(body);
                }
                REF => {
                    let key = self.u128()?;
                    out.push(dict.get(&key).ok_or_else(|| bad("reference to an unknown message"))?.clone());
                }
                _ => return Err(bad("message tag")),
            }
        }
        Ok(out)
    }
}

/// Decode one record. `dict` carries the message bodies seen so far in the
/// same file, in order.
pub(crate) fn decode(payload: &[u8], seed: u64, dict: &mut HashMap<u128, Arc<str>>) -> Result<Event> {
    let mut r = Reader { b: payload, at: 0 };
    let ev = match r.u8()? {
        START => {
            let (run_id, trace_id, parent_id, thread_id) = (r.u128()?, r.u128()?, r.u128()?, r.u128()?);
            let ts = r.u64()?;
            let kind = RunKind::from_u8(r.u8()?);
            let project = r.arc()?;
            let name = r.arc()?;
            let n = r.count(8)?;
            let mut attrs = Vec::with_capacity(n);
            for _ in 0..n {
                let key = r.arc()?;
                let len = r.u32()? as usize;
                let value = Value::decode(r.take(len)?).ok_or_else(|| bad("attribute value"))?;
                attrs.push((key, value));
            }
            let n = r.count(4)?;
            let mut tags = Vec::with_capacity(n);
            for _ in 0..n {
                tags.push(r.arc()?);
            }
            let inputs = r.msgs(&project, seed, dict)?;
            Event::Start(RunStart { run_id, trace_id, parent_id, thread_id, project, ts, kind, name, attrs, tags, inputs })
        }
        END => {
            let (run_id, trace_id, thread_id) = (r.u128()?, r.u128()?, r.u128()?);
            let ts = r.u64()?;
            let status = match r.u8()? {
                1 => Status::Success,
                2 => Status::Error,
                0 => Status::Open,
                _ => return Err(bad("status")),
            };
            let (tokens, cost_nanos) = (r.u32()?, r.u64()?);
            let project = r.arc()?;
            let outputs = r.msgs(&project, seed, dict)?;
            Event::End(RunEnd { run_id, trace_id, thread_id, project, ts, status, tokens, cost_nanos, outputs })
        }
        FEEDBACK => {
            let trace_id = r.u128()?;
            let ts = r.u64()?;
            let score = f64::from_bits(r.u64()?);
            let project = r.arc()?;
            let key = r.arc()?;
            Event::Feedback(Feedback { trace_id, project, ts, key, score })
        }
        _ => return Err(bad("event tag")),
    };
    if r.at != payload.len() {
        return Err(bad("trailing bytes"));
    }
    Ok(ev)
}
