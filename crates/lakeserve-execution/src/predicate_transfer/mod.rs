//! Predicate transfer: Bloom filters passed along a tree of joins before the joins run.
//!
//! A hash join's dynamic filter carries the keys of its build side to its probe side, one hop and
//! in the direction the plan chose. When the plan builds on the larger input, or a selective
//! predicate sits on the side that probes, the rows it would rule out reach the join anyway, and
//! a join order chosen from a wrong estimate costs what the estimate missed. Predicate transfer
//! (Yang et al., CIDR 2024; Zhao et al., SIGMOD 2025) passes each input's keys, as a Bloom filter,
//! to the inputs it joins with, along a spanning tree of the join graph rooted at the largest
//! input, before the joins themselves run, so that every input reaches its joins reduced by the
//! predicates on all the inputs below it in the tree, whichever order the plan joins them in.
//!
//! A [`PredicateTransferExec`] sits on a tree of inner and semi hash joins, and a
//! [`TransferLeafExec`] on each of its inputs (its leaves) that takes part. A leaf is one of:
//!
//! - the **root**, the largest leaf, which streams once the filters of its children are in;
//! - **lazy**, a leaf whose keys already reach its parent through the dynamic filter of a hash
//!   join that builds on it and probes its parent: it streams when its consumer asks, once the
//!   filters of its children are in;
//! - **eager**, any other: it runs ahead of its consumer when the query starts, holding its rows
//!   for it, and publishes a filter of its keys (their bounds and a Bloom filter, hashed as the
//!   join hashes them) to its parent.
//!
//! Nothing waits on a join: an eager leaf waits only on its eager children, which run ahead too,
//! and a lazy leaf or the root only on its eager children. A filter only ever removes rows that
//! cannot reach the joins' output, so a leaf that runs out of its memory budget, fails or finds
//! the run gone lets every row through instead; correctness never depends on a filter.
//!
//! Each execution of the plan starts a run, kept by the tree until the plan is reset: the run
//! takes the leaves' inputs from the plan as it executes, so the rewrites applied after
//! planning (scans read in parts, joins in buckets on a rerun) are what it runs.

mod exec;
mod key_filter;
mod run;

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

pub use self::exec::{PredicateTransferExec, TransferLeafExec};
use self::run::Run;

/// What a leaf of a transfer tree does in a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeafRole {
    /// The largest leaf: it streams once the filters of its children are in.
    Root,
    /// A leaf whose keys reach its parent through a hash join's dynamic filter: it streams when
    /// asked, once the filters of its children are in.
    Lazy,
    /// A leaf that runs ahead of its consumer, holds its rows for it and publishes a filter of its
    /// keys to its parent.
    Eager,
}

impl fmt::Display for LeafRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Root => "root",
            Self::Lazy => "lazy",
            Self::Eager => "eager",
        })
    }
}

/// The part one leaf plays in its tree's transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafSchedule {
    pub role: LeafRole,
    /// For an eager leaf, its parent and its own columns whose values the filter it publishes
    /// holds, in the order of the parent's columns they equal.
    pub parent: Option<(usize, Vec<usize>)>,
    /// The eager children whose filters it applies, each with its own columns that the child's
    /// keys are tested against.
    pub children: Vec<(usize, Vec<usize>)>,
    /// What EXPLAIN calls the leaf: the tables it scans.
    pub label: String,
}

/// The limits of a tree's transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransferLimits {
    /// The most bytes of rows that one eager leaf holds for its consumer; past it, the leaf
    /// publishes no filter and streams.
    pub max_held_bytes: usize,
    /// The largest Bloom filter a leaf publishes; a larger one is left out, and the filter
    /// holds the bounds of the keys only.
    pub max_bloom_bytes: usize,
}

/// A tree of joins whose leaves pass filters: its schedule, and the run of the current execution.
pub struct TransferTree {
    id: usize,
    leaves: Vec<LeafSchedule>,
    limits: TransferLimits,
    run: Mutex<Option<Arc<Run>>>,
}

static TREE_IDS: AtomicUsize = AtomicUsize::new(0);

impl TransferTree {
    /// A tree of `leaves`, exactly one of which is the root, whose parents and children are
    /// indices among `leaves`.
    pub fn new(leaves: Vec<LeafSchedule>, limits: TransferLimits) -> Arc<Self> {
        Arc::new(Self {
            id: TREE_IDS.fetch_add(1, Ordering::Relaxed),
            leaves,
            limits,
            run: Mutex::new(None),
        })
    }

    pub fn leaves(&self) -> &[LeafSchedule] {
        &self.leaves
    }

    /// The run of the current execution, if one started.
    fn current_run(&self) -> Option<Arc<Run>> {
        lock(&self.run).clone()
    }

    /// Forgets the run of the last execution, so that the next one starts its own.
    fn reset(&self) {
        let run = lock(&self.run).take();
        if let Some(run) = run {
            run.let_go();
        }
    }
}

impl Drop for TransferTree {
    fn drop(&mut self) {
        self.reset();
    }
}

/// The value behind `mutex`, also after a thread panicked holding it: what it guards stays
/// consistent between statements.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl fmt::Debug for TransferTree {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransferTree")
            .field("id", &self.id)
            .field("leaves", &self.leaves)
            .field("limits", &self.limits)
            .finish()
    }
}
