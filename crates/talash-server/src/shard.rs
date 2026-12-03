//! One shard = one OS thread that owns a `Durable` (the single writer) and
//! serves every command for it: appends, queries and stats.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value as J};
use talash_core::Config as LakeConfig;
use talash_host::{Durable, DurableOptions};
use talash_types::{Event, Stats, TraceEngine};
use talash_wire::{execute_read, Request};

use crate::queue::Queue;

pub type Text = talash_text::Store;
pub type Reply<T> = Sender<Result<T, String>>;

pub enum Cmd {
    Append { events: Vec<Event>, reply: Reply<u64> },
    Query { req: Request, reply: Reply<(J, Stats)> },
    Stats { reply: Reply<J> },
    /// `close` = clean shutdown; otherwise the lake is dropped as a crash would.
    Stop { close: bool },
}

pub struct ShardSpec {
    pub index: usize,
    pub dir: PathBuf,
    pub lake: LakeConfig,
    pub opts: DurableOptions,
    pub delay: Duration,
}

pub type ShardQueue = Queue<Cmd>;

/// Open the shard on its own thread and serve until `Stop`. `ready` gets the
/// open result. The thread's return value is the result of the final close.
pub fn spawn(
    spec: ShardSpec,
    queue: Arc<ShardQueue>,
    ready: Sender<Result<(), String>>,
) -> std::io::Result<std::thread::JoinHandle<Result<(), String>>> {
    std::thread::Builder::new().name(format!("talash-shard-{}", spec.index)).spawn(move || {
        let opened = Durable::<Text>::open(&spec.dir, spec.lake.clone(), spec.opts.clone());
        let mut d = match opened {
            Ok(d) => {
                let _ = ready.send(Ok(()));
                d
            }
            Err(e) => {
                let msg = format!("shard {}: {e}", spec.index);
                queue.close();
                let _ = ready.send(Err(msg.clone()));
                return Err(msg);
            }
        };
        let result = serve(&mut d, &queue, &spec);
        // From here nothing is served: waiting requests must fail, not hang.
        queue.close();
        match result {
            Some(true) => d.close().map_err(|e| format!("shard {}: close: {e}", spec.index)),
            _ => Ok(()), // crash or stop without close: just drop
        }
    })
}

/// Returns Some(close) when stopped by command.
fn serve(d: &mut Durable<Text>, queue: &ShardQueue, spec: &ShardSpec) -> Option<bool> {
    // After a panic inside append the in-memory state may not match the log.
    // Reads stay available; writes are refused until a restart replays the log.
    let mut broken = false;
    loop {
        let cmd = queue.pop();
        if let Cmd::Stop { close } = cmd {
            return Some(close);
        }
        if !spec.delay.is_zero() {
            std::thread::sleep(spec.delay);
        }
        match cmd {
            Cmd::Append { events, reply } => {
                let r = if broken {
                    Err("shard is unavailable after an internal error; restart the server".to_string())
                } else {
                    match catch_unwind(AssertUnwindSafe(|| d.append(&events))) {
                        Ok(r) => r.map_err(|e| e.to_string()),
                        Err(_) => {
                            broken = true;
                            Err("internal error".to_string())
                        }
                    }
                };
                let _ = reply.send(r);
            }
            Cmd::Query { req, reply } => {
                let r = match catch_unwind(AssertUnwindSafe(|| execute_read(d.lake(), req))) {
                    Ok(r) => r,
                    Err(_) => Err("internal error".to_string()),
                };
                let _ = reply.send(r);
            }
            Cmd::Stats { reply } => {
                let _ = reply.send(Ok(shard_stats(d, spec.index, broken)));
            }
            Cmd::Stop { .. } => unreachable!(),
        }
    }
}

fn shard_stats(d: &Durable<Text>, index: usize, broken: bool) -> J {
    let lake = d.lake();
    let z = lake.sizes();
    let r = d.replayed();
    json!({
        "shard": index,
        "segments": lake.segment_count(),
        "unsealed_rows": lake.unsealed_rows(),
        "last_seq": lake.last_seq(),
        "replay_from": lake.replay_from(),
        "log_files": d.log_files(),
        "projects": lake.projects().len(),
        "sizes": {
            "core_bytes": z.core_bytes,
            "payload_bytes": z.payload_bytes,
            "text_index_bytes": z.text_index_bytes,
        },
        "replayed_at_open": {"applied": r.applied, "skipped": r.skipped},
        "failed": broken,
    })
}
