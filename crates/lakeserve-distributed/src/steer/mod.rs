//! Steered scans: a leaf stage's pieces move between the workers that run it as it runs, so that
//! a worker that is slow, for the whole query or from some point in it, does not set the stage's
//! end while the others idle.
//!
//! Placement is unchanged: each worker gets the ranges that rendezvous hashing and the workers'
//! shares give it, in its plan, and reads them from a queue its scan's streams share. The
//! coordinator holds back a tail of each worker's smallest pieces (`dynamic_scans_tail` of its
//! bytes), uncommitted. A worker asks the coordinator for more while its streams still have a
//! piece each ([`worker`]); the coordinator ([`broker`]) gives it its own tail first, then
//! another worker's tail piece if it would finish it sooner than that worker, cache-cold, and
//! otherwise asks the worker that would finish last to give up unstarted pieces. That worker
//! decides, on its exact queue and what its streams read, which pieces finish sooner on the
//! asker ([`model::Release`]); the coordinator passes them on. A piece is in exactly one place at
//! a time: a worker's queue, or the coordinator's tail. A piece a stream took, read or planned
//! ahead, stays.
//!
//! The coordinator never takes a piece back on its own, and a worker's request waits at the
//! coordinator while a piece may still move to it: the coordinator answers that none comes only
//! once its tail is empty and every other worker of the scan took all it holds.
//!
//! Which pieces a task read is decided as it runs: a steered scan has no fingerprint by its
//! files, and nothing is kept or taken by them. A task that is rerun on another worker reads
//! what its first run held when it was lost, as the coordinator's ledger of the task holds it.

pub(crate) mod broker;
pub(crate) mod files;
pub(crate) mod model;
pub(crate) mod worker;

use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) use broker::{Brokers, ScanBroker, TaskSteering};
pub(crate) use worker::{SteerContext, SteeredQueues, Steering, install};

/// What steered scans did in this process, since it started.
#[derive(Debug)]
pub struct SteeringCounters {
    /// Scans planned as steered.
    pub scans: AtomicU64,
    /// Requests for more pieces that workers sent.
    pub requests: AtomicU64,
    /// Progress that workers told their coordinators unasked, as when a queue turned slower.
    pub reports: AtomicU64,
    /// Pieces workers received in answer.
    pub granted_pieces: AtomicU64,
    /// Of those, pieces of the asker's own tail.
    pub home_pieces: AtomicU64,
    /// Of those, pieces of another worker's tail.
    pub remote_pieces: AtomicU64,
    /// Of those, pieces another worker gave up.
    pub stolen_pieces: AtomicU64,
    /// Bytes of the pieces granted from another worker's tail or queue.
    pub moved_bytes: AtomicU64,
    /// Asks to a worker to give up pieces, and those it answered with none.
    pub releases: AtomicU64,
    pub releases_empty: AtomicU64,
    /// Asks to give up pieces that the coordinator did not send, as no move could pass by what
    /// the workers last reported.
    pub releases_skipped: AtomicU64,
    /// Pieces workers gave up.
    pub released_pieces: AtomicU64,
}

pub static STEERING: SteeringCounters = SteeringCounters {
    scans: AtomicU64::new(0),
    requests: AtomicU64::new(0),
    reports: AtomicU64::new(0),
    granted_pieces: AtomicU64::new(0),
    home_pieces: AtomicU64::new(0),
    remote_pieces: AtomicU64::new(0),
    stolen_pieces: AtomicU64::new(0),
    moved_bytes: AtomicU64::new(0),
    releases: AtomicU64::new(0),
    releases_empty: AtomicU64::new(0),
    releases_skipped: AtomicU64::new(0),
    released_pieces: AtomicU64::new(0),
};

impl SteeringCounters {
    pub(crate) fn add(counter: &AtomicU64, by: usize) {
        if by > 0 {
            counter.fetch_add(by as u64, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests;
