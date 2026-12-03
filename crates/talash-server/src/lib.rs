//! HTTP front door for talash: receives traces in OTLP/JSON, LangSmith,
//! native JSON-lines and feedback form, makes them durable, and answers
//! queries in the talash-wire JSON format.
//!
//! Structure: a small pool of HTTP threads parses requests and hands commands
//! to shard threads. Each shard thread owns one `Durable` (the single writer)
//! and serves every request for it, queries included. A request is answered
//! only after the shard(s) it touched returned from `Durable::append`.
//!
//! There is no authentication and no TLS. Bind to loopback or put it behind
//! something that provides both.

mod http;
mod queue;
mod router;
mod shard;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use talash_core::Config as LakeConfig;
use talash_host::DurableOptions;
use talash_wal::WalConfig;

use crate::queue::Queue;
use crate::router::Router;
use crate::shard::{Cmd, ShardQueue, ShardSpec};

pub use crate::router::shard_of;

pub type Result<T> = std::result::Result<T, String>;

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub data_dir: PathBuf,
    /// Address to listen on; port 0 picks a free one (see `Server::local_addr`).
    pub listen: String,
    /// Fixed for the life of a data directory: projects are placed by hash.
    pub shards: usize,
    /// Background job threads (sealing, compaction) per shard.
    pub workers: usize,
    pub http_threads: usize,
    /// `DurableOptions::commit_every_events`.
    pub commit_every_events: u64,
    pub max_body_bytes: usize,
    /// Commands a shard may have waiting before requests get 503.
    pub queue_capacity: usize,
    /// Run ids remembered for routing project-less updates.
    pub run_map_cap: usize,
    pub lake: LakeConfig,
    pub wal: WalConfig,
    /// Sleep before every command a shard handles. For tests that need a
    /// slow shard; leave at zero.
    pub shard_delay: Duration,
}

impl ServerConfig {
    pub fn new(data_dir: impl Into<PathBuf>) -> ServerConfig {
        ServerConfig {
            data_dir: data_dir.into(),
            listen: "127.0.0.1:4318".into(),
            shards: 1,
            workers: DurableOptions::default().workers,
            http_threads: 8,
            commit_every_events: DurableOptions::default().commit_every_events,
            max_body_bytes: 32 << 20,
            queue_capacity: 64,
            run_map_cap: 1_000_000,
            lake: LakeConfig::default(),
            wal: WalConfig::default(),
            shard_delay: Duration::ZERO,
        }
    }
}

pub(crate) struct Shared {
    pub max_body: usize,
    pub queues: Vec<Arc<ShardQueue>>,
    pub router: Router,
    pub stop: AtomicBool,
}

pub struct Server {
    addr: SocketAddr,
    shared: Arc<Shared>,
    http: Vec<JoinHandle<()>>,
    shards: Vec<JoinHandle<Result<()>>>,
}

fn shard_dir(data: &Path, i: usize) -> PathBuf {
    data.join(format!("shard-{i:02}"))
}

impl Server {
    /// Open (replaying any log a crash left), bind and start serving.
    pub fn start(cfg: ServerConfig) -> Result<Server> {
        if cfg.shards == 0 || cfg.shards > 256 {
            return Err("shards must be between 1 and 256".into());
        }
        if cfg.http_threads == 0 {
            return Err("http_threads must be at least 1".into());
        }
        std::fs::create_dir_all(&cfg.data_dir).map_err(|e| format!("{}: {e}", cfg.data_dir.display()))?;
        let existing = (0..)
            .take_while(|&i| shard_dir(&cfg.data_dir, i).is_dir())
            .count();
        if existing != 0 && existing != cfg.shards {
            return Err(format!(
                "{} holds {existing} shard(s) but --shards is {}; projects are placed by hash, so the count cannot change",
                cfg.data_dir.display(),
                cfg.shards
            ));
        }

        let queues: Vec<Arc<ShardQueue>> = (0..cfg.shards).map(|_| Arc::new(Queue::new(cfg.queue_capacity))).collect();
        let (ready_tx, ready_rx) = channel();
        let mut shards = Vec::new();
        let opts = DurableOptions { workers: cfg.workers, wal: cfg.wal.clone(), commit_every_events: cfg.commit_every_events };
        for (i, q) in queues.iter().enumerate() {
            let spec = ShardSpec {
                index: i,
                dir: shard_dir(&cfg.data_dir, i),
                lake: cfg.lake.clone(),
                opts: opts.clone(),
                delay: cfg.shard_delay,
            };
            shards.push(shard::spawn(spec, q.clone(), ready_tx.clone()).map_err(|e| e.to_string())?);
        }
        drop(ready_tx);
        let mut failure = None;
        for _ in 0..cfg.shards {
            match ready_rx.recv() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => failure = failure.or(Some(e)),
                Err(_) => failure = failure.or(Some("a shard thread died while opening".into())),
            }
        }
        let shared = Arc::new(Shared {
            max_body: cfg.max_body_bytes,
            queues,
            router: Router::new(cfg.shards, cfg.run_map_cap),
            stop: AtomicBool::new(false),
        });
        let mut server = Server { addr: "0.0.0.0:0".parse().unwrap(), shared, http: Vec::new(), shards };
        if let Some(e) = failure {
            let _ = server.stop(false);
            return Err(e);
        }
        let listener = match tiny_http::Server::http(&cfg.listen) {
            Ok(l) => Arc::new(l),
            Err(e) => {
                let _ = server.stop(false);
                return Err(format!("listen on {}: {e}", cfg.listen));
            }
        };
        server.addr = listener.server_addr().to_ip().ok_or("listener has no IP address")?;
        for i in 0..cfg.http_threads {
            let (l, sh) = (listener.clone(), server.shared.clone());
            let h = std::thread::Builder::new()
                .name(format!("talash-http-{i}"))
                .spawn(move || http::run(&l, &sh))
                .map_err(|e| e.to_string())?;
            server.http.push(h);
        }
        Ok(server)
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop accepting, finish requests in flight, then close every shard
    /// cleanly (seal, commit, cut the log), so the next start replays nothing.
    pub fn shutdown(mut self) -> Result<()> {
        self.stop(true)
    }

    /// Stop the threads without closing anything: what a crash leaves behind.
    pub fn kill(mut self) {
        let _ = self.stop(false);
    }

    fn stop(&mut self, close: bool) -> Result<()> {
        self.shared.stop.store(true, Ordering::SeqCst);
        for h in self.http.drain(..) {
            let _ = h.join();
        }
        for q in &self.shared.queues {
            let _ = q.push_force(Cmd::Stop { close });
        }
        let mut first_err = None;
        for h in self.shards.drain(..) {
            let r = h.join().unwrap_or_else(|_| Err("shard thread panicked".into()));
            if let Err(e) = r {
                first_err.get_or_insert(e);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Dropped without shutdown: behave like a crash rather than block.
        if !self.http.is_empty() || !self.shards.is_empty() {
            let _ = self.stop(false);
        }
    }
}
