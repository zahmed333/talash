//! A ready-made host for one shard: a [`Lake`] plus worker threads that run
//! its background jobs (sealing, compaction, message-store work), so calls to
//! [`Shard::ingest`] stay short.
//!
//! The lake itself never spawns a thread. This crate is one way to drive it;
//! a host with its own executor would do the same three things: take jobs
//! after writing, run them elsewhere, and hand the results back to the writer.

mod durable;

pub use durable::{Durable, DurableOptions};

use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use talash_core::{Config, Done, Job, Lake};
use talash_types::{
    Agg, BlobStore, Error, Event, Filter, Id, Result, RunRef, Sizes, Stats, Status, TextStore, TraceEngine, TraceView,
};

pub struct Shard<T: TextStore> {
    lake: Lake<T>,
    jobs: Option<Sender<Job>>,
    done: Receiver<Done>,
    workers: Vec<JoinHandle<()>>,
    outstanding: usize,
    /// The first failure of a background job since it was last asked for.
    job_error: Option<Error>,
}

impl<T: TextStore> Shard<T> {
    /// Open a lake in `store` with background jobs handed to `workers` threads.
    pub fn open(store: Arc<dyn BlobStore>, cfg: Config, workers: usize) -> Result<Shard<T>> {
        let lake = Lake::open(store, Config { inline_jobs: false, ..cfg })?;
        let (job_tx, job_rx) = channel::<Job>();
        let (done_tx, done_rx) = channel::<Done>();
        let job_rx = Arc::new(Mutex::new(job_rx));
        let workers = (0..workers.max(1))
            .map(|_| {
                let (job_rx, done_tx) = (job_rx.clone(), done_tx.clone());
                std::thread::spawn(move || loop {
                    // Hold the lock only to receive, never while working.
                    let job = match job_rx.lock() {
                        Ok(rx) => rx.recv(),
                        Err(_) => return,
                    };
                    let Ok(job) = job else { return };
                    if done_tx.send(job.run()).is_err() {
                        return;
                    }
                })
            })
            .collect();
        Ok(Shard { lake, jobs: Some(job_tx), done: done_rx, workers, outstanding: 0, job_error: None })
    }

    /// The lake, for queries.
    pub fn lake(&self) -> &Lake<T> {
        &self.lake
    }

    /// Jobs handed to workers and not yet installed.
    pub fn outstanding(&self) -> usize {
        self.outstanding
    }

    /// Ingest one event. An error means the event itself was not applied. A
    /// background job failing is not an error here (the work is offered
    /// again, and nothing is lost); it is kept for [`Shard::take_job_error`].
    pub fn ingest(&mut self, ev: &Event) -> Result<()> {
        self.lake.ingest(ev)?;
        self.pump_quietly();
        Ok(())
    }

    /// Ingest under the host's own sequence number; see `Lake::ingest_at`.
    pub fn ingest_at(&mut self, seq: u64, ev: &Event) -> Result<()> {
        self.lake.ingest_at(seq, ev)?;
        self.pump_quietly();
        Ok(())
    }

    fn pump_quietly(&mut self) {
        if let Err(e) = self.pump() {
            self.job_error.get_or_insert(e);
        }
    }

    /// The first background-job failure since this was last called, if any.
    pub fn take_job_error(&mut self) -> Option<Error> {
        self.job_error.take()
    }

    /// Commit whatever is installed, without waiting for outstanding jobs
    /// and without forcing anything to seal. Cheap enough to call often.
    pub fn commit(&mut self) -> Result<()> {
        self.pump()?;
        self.lake.checkpoint()
    }

    pub(crate) fn lake_mut(&mut self) -> &mut Lake<T> {
        &mut self.lake
    }

    /// Hand ready jobs to the workers and install any results that are back.
    /// Never waits.
    pub fn pump(&mut self) -> Result<()> {
        while let Ok(done) = self.done.try_recv() {
            self.outstanding -= 1;
            self.lake.finish_job(done)?;
        }
        self.dispatch();
        Ok(())
    }

    fn dispatch(&mut self) {
        let Some(tx) = &self.jobs else { return };
        while let Some(job) = self.lake.take_job() {
            if tx.send(job).is_ok() {
                self.outstanding += 1;
            }
        }
    }

    /// Wait until no background work is ready or outstanding.
    pub fn drain(&mut self) -> Result<()> {
        loop {
            self.dispatch();
            if self.outstanding == 0 {
                return Ok(());
            }
            match self.done.recv() {
                Ok(done) => {
                    self.outstanding -= 1;
                    self.lake.finish_job(done)?;
                }
                Err(_) => return Ok(()), // workers are gone
            }
        }
    }

    /// Finish outstanding work, seal what is sealable and commit.
    pub fn checkpoint(&mut self) -> Result<()> {
        self.drain()?;
        self.lake.flush()
    }

    /// Finish outstanding work, seal everything (open runs included), commit,
    /// stop the workers and return the lake.
    pub fn close(mut self) -> Result<Lake<T>> {
        self.drain()?;
        self.lake.seal_all()?;
        self.stop();
        // `Shard` has a destructor, so move the lake out by swapping in an empty one.
        let empty = Lake::open(Arc::new(talash_types::MemStore::new()), Config::default())?;
        Ok(std::mem::replace(&mut self.lake, empty))
    }

    fn stop(&mut self) {
        self.jobs = None; // closes the channel; workers exit after their current job
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
    }
}

impl<T: TextStore> Drop for Shard<T> {
    fn drop(&mut self) {
        self.stop();
    }
}

impl<T: TextStore> TraceEngine for Shard<T> {
    fn name(&self) -> &str {
        "lake (background jobs)"
    }
    fn ingest(&mut self, ev: &Event) -> Result<()> {
        Shard::ingest(self, ev)
    }
    fn flush(&mut self) -> Result<()> {
        self.checkpoint()
    }
    fn top_runs(&self, f: &Filter, k: usize, st: &mut Stats) -> Vec<RunRef> {
        self.lake.top_runs(f, k, st)
    }
    fn aggregate(&self, f: &Filter, st: &mut Stats) -> Agg {
        self.lake.aggregate(f, st)
    }
    fn trace(&self, project: &str, trace_id: Id, payload: bool, st: &mut Stats) -> TraceView {
        self.lake.trace(project, trace_id, payload, st)
    }
    fn search(&self, project: &str, term: &str, st: &mut Stats) -> Vec<Id> {
        self.lake.search(project, term, st)
    }
    fn feedback(&self, project: &str, key: &str, max_score: f64, k: usize, st: &mut Stats) -> Vec<(Id, Status)> {
        self.lake.feedback(project, key, max_score, k, st)
    }
    fn sizes(&self) -> Sizes {
        self.lake.sizes()
    }
}
