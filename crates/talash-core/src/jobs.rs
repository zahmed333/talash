//! Slow work detached from the lake so a host can run it on another thread:
//! turning a frozen batch of finished runs into segments, merging segments,
//! and whatever the message stores hand out.
//!
//! A [`Job`] owns everything it needs and touches no lake state. Its
//! [`Done`] goes back to `Lake::finish_job`, which installs the result in one
//! step on the writer.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use hashbrown::HashMap;
use talash_types::bits::MAX_ROWS;
use talash_types::util::{hash64, mix64};
use talash_types::{BlobStore, ListRef, Result, TextDone, TextJob};

use crate::mem::{Mem, OPEN};
use crate::seg::{self, value_key, SealRow, Segment};

/// The end of a run that was sealed while still open.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Patch {
    pub end: u64,
    pub cost: u64,
    pub tokens: u32,
    pub status: u8,
    pub out_list: ListRef,
}

/// What a job needs to write segments.
#[derive(Clone)]
pub(crate) struct Ctx {
    pub store: Arc<dyn BlobStore>,
    /// Next segment id; shared so concurrent jobs never collide.
    pub ids: Arc<AtomicU32>,
    /// Identifies the lake instance in blob names, so a job that outlives its
    /// lake can never overwrite a blob written by a later instance.
    pub nonce: u64,
    pub bloom_bits: usize,
    pub status_field: u32,
    pub status_vals: [(u64, &'static [u8]); 3],
}

/// One freshly written segment and its runs that are still open.
pub(crate) struct Built {
    pub id: u32,
    pub name: String,
    pub seg: Arc<Segment>,
    pub open_rows: Vec<(u128, u16)>,
}

pub(crate) struct CompactInput {
    pub id: u32,
    pub seg: Arc<Segment>,
    /// Patches as of when the job was created, sorted by row.
    pub patches: Vec<(u16, Patch)>,
}

pub(crate) fn seg_name(nonce: u64, id: u32) -> String {
    format!("seg/{nonce:016x}-{id:08}.tls")
}

pub(crate) enum JobKind {
    Seal { ctx: Ctx, frozen: u64, mem: Arc<Mem> },
    Compact { ctx: Ctx, inputs: Vec<CompactInput>, level: u8 },
    Text { project: u32, job: TextJob },
}

/// A unit of background work from `Lake::take_job`. Run it on any thread.
pub struct Job {
    pub(crate) kind: JobKind,
    /// The lake instance that issued it.
    pub(crate) lake: u64,
}

pub(crate) enum DoneKind {
    Seal { frozen: u64, result: Result<Vec<Built>> },
    Compact { inputs: Vec<u32>, level: u8, result: Result<Vec<Built>> },
    Text { project: u32, done: TextDone },
}

/// The outcome of a [`Job`], including any failure. Hand it to
/// `Lake::finish_job` on the lake that issued the job.
pub struct Done {
    pub(crate) kind: DoneKind,
    pub(crate) lake: u64,
}

impl Job {
    /// "seal", "compact" or "text".
    pub fn kind(&self) -> &'static str {
        match self.kind {
            JobKind::Seal { .. } => "seal",
            JobKind::Compact { .. } => "compact",
            JobKind::Text { .. } => "text",
        }
    }

    /// Do the work. Never panics on I/O failure: the error travels in `Done`.
    pub fn run(self) -> Done {
        let kind = match self.kind {
            JobKind::Seal { ctx, frozen, mem } => DoneKind::Seal { frozen, result: seal_mem(&ctx, &mem) },
            JobKind::Compact { ctx, inputs, level } => {
                let ids = inputs.iter().map(|i| i.id).collect();
                DoneKind::Compact { inputs: ids, level, result: compact(&ctx, &inputs) }
            }
            JobKind::Text { project, job } => DoneKind::Text { project, done: job() },
        };
        Done { kind, lake: self.lake }
    }
}

/// Write `rows` (already in segment order) as one or more segments, cutting
/// at trace boundaries where possible. All or nothing: if one write fails,
/// the segments already written by this call are removed.
fn write_run<'a>(
    ctx: &Ctx,
    rows: &[SealRow<'_>],
    resolve: &dyn Fn(u32) -> (u32, u64, &'a [u8]),
) -> Result<Vec<Built>> {
    let mut out = Vec::new();
    match write_run_into(ctx, rows, resolve, &mut out) {
        Ok(()) => Ok(out),
        Err(e) => {
            let names: Vec<String> = out.iter().map(|b| b.name.clone()).collect();
            drop(out); // unmap before deleting
            for name in names {
                let _ = ctx.store.delete(&name);
            }
            Err(e)
        }
    }
}

fn write_run_into<'a>(
    ctx: &Ctx,
    rows: &[SealRow<'_>],
    resolve: &dyn Fn(u32) -> (u32, u64, &'a [u8]),
    out: &mut Vec<Built>,
) -> Result<()> {
    let mut from = 0;
    while from < rows.len() {
        let mut to = (from + MAX_ROWS).min(rows.len());
        if to < rows.len() {
            let same = |i: usize| rows[i - 1].trace_id == rows[i].trace_id && rows[i - 1].project == rows[i].project;
            let mut cut = to;
            while cut > from && same(cut) {
                cut -= 1;
            }
            if cut > from {
                to = cut;
            }
        }
        let chunk = &rows[from..to];
        let bytes = seg::build(chunk, resolve, (ctx.status_field, ctx.status_vals), ctx.bloom_bits);
        let id = ctx.ids.fetch_add(1, Ordering::Relaxed);
        let name = seg_name(ctx.nonce, id);
        ctx.store.put(&name, &bytes)?;
        let seg = match ctx.store.get(&name).and_then(Segment::open) {
            Ok(seg) => Arc::new(seg),
            Err(e) => {
                let _ = ctx.store.delete(&name);
                return Err(e);
            }
        };
        let open_rows =
            chunk.iter().enumerate().filter(|(_, r)| r.status == OPEN).map(|(i, r)| (r.run_id, i as u16)).collect();
        out.push(Built { id, name, seg, open_rows });
        from = to;
    }
    Ok(())
}

/// Seal every sealable trace of a frozen open-run table.
fn seal_mem(ctx: &Ctx, m: &Mem) -> Result<Vec<Built>> {
    // (project, trace start, trace id, run start, run id, row)
    let mut keys: Vec<(u32, u64, u128, u64, u128, u32)> = Vec::with_capacity(m.sealable_rows);
    for (&tid, t) in &m.traces {
        if !t.sealable() {
            continue;
        }
        let first = t.rows.iter().map(|&r| m.start[r as usize]).min().unwrap_or(0);
        for &r in &t.rows {
            keys.push((m.project[r as usize], first, tid, m.start[r as usize], m.run_id[r as usize], r));
        }
    }
    keys.sort_unstable();
    let rows: Vec<SealRow<'_>> = keys
        .iter()
        .map(|&(_, _, tid, _, _, r)| {
            let i = r as usize;
            SealRow {
                run_id: m.run_id[i],
                parent: m.parent[i],
                trace_id: tid,
                thread: m.thread[i],
                start: m.start[i],
                end: m.end[i],
                cost: m.cost[i],
                tokens: m.tokens[i],
                status: m.status[i],
                kind: m.kind[i],
                project: m.project[i],
                in_list: m.in_list[i],
                out_list: m.out_list[i],
                vals: m.row_vals(r),
            }
        })
        .collect();
    write_run(ctx, &rows, &|c| {
        let v = &m.vals[c as usize];
        (v.field, v.hash, &*v.bytes)
    })
}

/// Merge segments: apply their patches, bring split traces back together,
/// re-sort everything by (project, trace start, trace id, run) and write full
/// segments. After this a project's rows sit in as few segments as possible.
fn compact(ctx: &Ctx, inputs: &[CompactInput]) -> Result<Vec<Built>> {
    struct Row {
        project: u32,
        trace_start: u64,
        trace_id: u128,
        start: u64,
        run_id: u128,
        parent: u128,
        thread: u128,
        end: u64,
        cost: u64,
        tokens: u32,
        status: u8,
        kind: u8,
        in_list: ListRef,
        out_list: ListRef,
        vals: (u32, u32),
    }
    const UNSEEN: u32 = u32::MAX;
    const SKIP: u32 = u32::MAX - 1;

    let total: usize = inputs.iter().map(|i| i.seg.n).sum();
    let mut rows: Vec<Row> = Vec::with_capacity(total);
    let mut codes: Vec<u32> = Vec::new();
    // code -> (project, field, hash, bytes); bytes borrow from the inputs.
    let mut vals: Vec<(u32, u32, u64, &[u8])> = Vec::new();
    let mut by_key: HashMap<u64, u32> = HashMap::new();
    let mut first: HashMap<(u32, u128), u64> = HashMap::new();

    for inp in inputs {
        let seg = &*inp.seg;
        let mut code_of = vec![UNSEEN; seg.val_count().len()];
        for pe in seg.projects() {
            for i in pe.a as usize..pe.b as usize {
                let at = codes.len() as u32;
                for &o in seg.row_vals(i) {
                    let mut c = code_of[o as usize];
                    if c == UNSEEN {
                        let field = seg.val_field(o);
                        c = if field == ctx.status_field {
                            SKIP // rebuilt from the row's (patched) status
                        } else {
                            let bytes = seg.val_bytes(o as usize);
                            let hash = hash64(bytes);
                            let mut k = value_key(pe.project, field, hash);
                            loop {
                                match by_key.get(&k) {
                                    Some(&c) => {
                                        let v = &vals[c as usize];
                                        if v.0 == pe.project && v.1 == field && v.3 == bytes {
                                            break c;
                                        }
                                        k = mix64(k.wrapping_add(1));
                                    }
                                    None => {
                                        vals.push((pe.project, field, hash, bytes));
                                        by_key.insert(k, vals.len() as u32 - 1);
                                        break vals.len() as u32 - 1;
                                    }
                                }
                            }
                        };
                        code_of[o as usize] = c;
                    }
                    if c != SKIP {
                        codes.push(c);
                    }
                }
                let pt = inp.patches.binary_search_by_key(&(i as u16), |&(r, _)| r).ok().map(|j| inp.patches[j].1);
                let t = seg.trace_ord()[i] as usize;
                let (trace_id, start) = (seg.tr_id()[t], seg.start()[i]);
                first.entry((pe.project, trace_id)).and_modify(|s| *s = (*s).min(start)).or_insert(start);
                rows.push(Row {
                    project: pe.project,
                    trace_start: 0,
                    trace_id,
                    start,
                    run_id: seg.run_id()[i],
                    parent: seg.parent()[i],
                    thread: seg.thread()[i],
                    end: pt.map_or(seg.end()[i], |p| p.end),
                    cost: pt.map_or(seg.cost()[i], |p| p.cost),
                    tokens: pt.map_or(seg.tokens()[i], |p| p.tokens),
                    status: pt.map_or(seg.status()[i], |p| p.status),
                    kind: seg.kind()[i],
                    in_list: seg.in_list(i),
                    out_list: pt.map_or(seg.out_list(i), |p| p.out_list),
                    vals: (at, codes.len() as u32),
                });
            }
        }
    }
    for r in &mut rows {
        r.trace_start = first[&(r.project, r.trace_id)];
    }
    rows.sort_unstable_by_key(|r| (r.project, r.trace_start, r.trace_id, r.start, r.run_id));
    let seal: Vec<SealRow<'_>> = rows
        .iter()
        .map(|r| SealRow {
            run_id: r.run_id,
            parent: r.parent,
            trace_id: r.trace_id,
            thread: r.thread,
            start: r.start,
            end: r.end,
            cost: r.cost,
            tokens: r.tokens,
            status: r.status,
            kind: r.kind,
            project: r.project,
            in_list: r.in_list,
            out_list: r.out_list,
            vals: &codes[r.vals.0 as usize..r.vals.1 as usize],
        })
        .collect();
    write_run(ctx, &seal, &|c| {
        let v = vals[c as usize];
        (v.1, v.2, v.3)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jobs_can_cross_threads() {
        fn is_send<T: Send>() {}
        is_send::<Job>();
        is_send::<Done>();
    }
}
