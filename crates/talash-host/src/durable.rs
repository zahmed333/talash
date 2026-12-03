//! A shard whose acknowledged events survive a crash.
//!
//! Every event is appended to a write-ahead log and synced before it is
//! applied. On open, the log is replayed from the lake's watermark. After
//! each commit, the log is cut back to that watermark.
//!
//! Delivery is at-least-once. If `append` returns an error, its events may
//! already be in the log. The shard then stops accepting writes and commits
//! (so the log is never cut past them), and the next open applies them even
//! though the caller was told the call failed.

use std::path::Path;
use std::sync::Arc;

use talash_core::{Config, Lake};
use talash_types::{
    Agg, BlobStore, Error, Event, Filter, FsStore, Id, Result, RunRef, Sizes, Stats, Status, TextStore, TraceEngine,
    TraceView,
};
use talash_wal::{ReplayStats, Wal, WalConfig};

use crate::Shard;

#[derive(Clone, Debug)]
pub struct DurableOptions {
    /// Threads running sealing, compaction and index building.
    pub workers: usize,
    pub wal: WalConfig,
    /// Commit, and cut the log back, after this many events. 0 leaves it to
    /// the caller. Smaller means less to replay after a crash.
    pub commit_every_events: u64,
}

impl Default for DurableOptions {
    fn default() -> DurableOptions {
        DurableOptions { workers: 2, wal: WalConfig::default(), commit_every_events: 50_000 }
    }
}

pub struct Durable<T: TextStore> {
    shard: Shard<T>,
    wal: Wal,
    opts: DurableOptions,
    since_commit: u64,
    replayed: ReplayStats,
    /// Set when the log and the lake may disagree; only a reopen fixes that.
    failed: Option<String>,
    commit_error: Option<Error>,
}

impl<T: TextStore> Durable<T> {
    /// Open (or create) a durable shard in `dir`: segments and messages under
    /// `dir/data`, the log under `dir/wal`. Replays whatever a crash left
    /// unapplied before returning.
    pub fn open(dir: impl AsRef<Path>, cfg: Config, opts: DurableOptions) -> Result<Durable<T>> {
        let dir = dir.as_ref();
        let store: Arc<dyn BlobStore> = Arc::new(FsStore::new(dir.join("data"))?);
        let mut shard: Shard<T> = Shard::open(store, cfg, opts.workers)?;
        let (from, committed) = (shard.lake().replay_from(), shard.lake().last_seq());
        let mut wal = Wal::open(dir.join("wal"), opts.wal.clone(), committed + 1)?;
        let (mut first_seen, mut last_seen) = (None, 0);
        let replayed = wal.replay(from, |seq, ev| {
            first_seen.get_or_insert(seq);
            last_seen = seq;
            shard.ingest_at(seq, &ev)
        })?;
        // Committed state depends on every event from `from` up to `committed`
        // (runs that were not yet sealed at the commit). If the log does not
        // hold all of them, they cannot be rebuilt, and saying so beats
        // silently serving a lake with runs missing.
        if from <= committed && (first_seen != Some(from) || last_seen < committed) {
            return Err(Error::Corrupt(format!(
                "write-ahead log does not cover events {from}..={committed} needed to recover (it holds {}..={last_seen})",
                first_seen.unwrap_or(0)
            )));
        }
        Ok(Durable { shard, wal, opts, since_commit: replayed.applied, replayed, failed: None, commit_error: None })
    }

    /// The lake, for queries.
    pub fn lake(&self) -> &Lake<T> {
        self.shard.lake()
    }

    /// What the last `open` had to replay.
    pub fn replayed(&self) -> ReplayStats {
        self.replayed
    }

    pub fn log_files(&self) -> usize {
        self.wal.file_count()
    }

    /// The first sequence number of each log file, oldest first.
    pub fn log_starts(&self) -> Vec<u64> {
        self.wal.file_starts()
    }

    /// Log, sync, then apply a batch. When this returns `Ok`, the events are
    /// durable and visible to queries. Returns the last sequence number.
    pub fn append(&mut self, events: &[Event]) -> Result<u64> {
        self.check_usable()?;
        let first = self.wal.next_seq();
        let logged = events.iter().try_for_each(|ev| self.wal.append(ev).map(|_| ())).and_then(|_| self.wal.sync());
        if let Err(e) = logged {
            return Err(self.fail("logging", e));
        }
        for (i, ev) in events.iter().enumerate() {
            if let Err(e) = self.shard.ingest_at(first + i as u64, ev) {
                // In the log but not in the lake. Stop here, so that no commit
                // can cut the log past it; the next open replays it.
                return Err(self.fail("applying a logged event", e));
            }
        }
        self.since_commit += events.len() as u64;
        if self.opts.commit_every_events > 0 && self.since_commit >= self.opts.commit_every_events {
            // The events are durable and applied whatever happens to this
            // commit, so its failure is not the append's.
            if let Err(e) = self.commit() {
                self.commit_error.get_or_insert(e);
            }
        }
        Ok(self.wal.next_seq() - 1)
    }

    fn check_usable(&self) -> Result<()> {
        match &self.failed {
            Some(why) => Err(Error::Invalid(format!("shard stopped after an earlier failure ({why}); reopen it"))),
            None => Ok(()),
        }
    }

    fn fail(&mut self, doing: &str, e: Error) -> Error {
        self.failed = Some(format!("{doing}: {e}"));
        e
    }

    /// The failure that stopped this shard, if it has stopped.
    pub fn failure(&self) -> Option<&str> {
        self.failed.as_deref()
    }

    /// The first failed automatic commit or background job since last asked.
    /// Neither loses data: the work is retried.
    pub fn take_maintenance_error(&mut self) -> Option<Error> {
        self.commit_error.take().or_else(|| self.shard.take_job_error())
    }

    /// Commit what has been sealed and drop the part of the log no longer needed.
    pub fn commit(&mut self) -> Result<()> {
        self.check_usable()?;
        self.shard.commit()?;
        self.wal.truncate_before(self.shard.lake().replay_from())?;
        self.since_commit = 0;
        Ok(())
    }

    /// Finish background work, seal everything and commit, so the next open
    /// has nothing to replay.
    pub fn close(mut self) -> Result<()> {
        // A stopped shard must not seal or cut the log: the next open's
        // replay is what puts it right.
        self.check_usable()?;
        self.shard.drain()?;
        self.shard.lake_mut().seal_all()?;
        self.wal.finish()?;
        self.wal.truncate_before(self.shard.lake().replay_from())?;
        Ok(())
    }
}

impl<T: TextStore> TraceEngine for Durable<T> {
    fn name(&self) -> &str {
        "lake (durable)"
    }
    fn ingest(&mut self, ev: &Event) -> Result<()> {
        self.append(std::slice::from_ref(ev)).map(|_| ())
    }
    fn flush(&mut self) -> Result<()> {
        self.commit()
    }
    fn top_runs(&self, f: &Filter, k: usize, st: &mut Stats) -> Vec<RunRef> {
        self.lake().top_runs(f, k, st)
    }
    fn aggregate(&self, f: &Filter, st: &mut Stats) -> Agg {
        self.lake().aggregate(f, st)
    }
    fn trace(&self, project: &str, trace_id: Id, payload: bool, st: &mut Stats) -> TraceView {
        self.lake().trace(project, trace_id, payload, st)
    }
    fn search(&self, project: &str, term: &str, st: &mut Stats) -> Vec<Id> {
        self.lake().search(project, term, st)
    }
    fn feedback(&self, project: &str, key: &str, max_score: f64, k: usize, st: &mut Stats) -> Vec<(Id, Status)> {
        self.lake().feedback(project, key, max_score, k, st)
    }
    fn sizes(&self) -> Sizes {
        self.lake().sizes()
    }
}
