//! Where a coordinator with workers ran its queries: on the workers, wholly or in part, or whole
//! in its own process, and why.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::planner::PlacementSummary;

/// Why a query of a coordinator with workers runs whole on the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unplaced {
    /// No live worker runs the coordinator's build.
    NoWorkers,
    /// The query reads a store with storage credentials of its own, which stay in this process.
    ScopedStore,
    /// A write that reads no more than one worker runs alone, which the coordinator writes.
    SmallWrite,
    /// The query reads no table files: values, metadata, a count kept in the table's metadata.
    NoFiles,
    /// The query reads files, but no part of it can run on the workers, as one whose stages
    /// cannot be encoded or whose scans promise an order or a limit across their files.
    NotStaged,
}

impl Unplaced {
    /// Every reason, in the order metrics list them.
    pub const ALL: [Self; 5] = [
        Self::NoWorkers,
        Self::ScopedStore,
        Self::SmallWrite,
        Self::NoFiles,
        Self::NotStaged,
    ];

    /// The label of the reason in metrics.
    pub fn label(self) -> &'static str {
        match self {
            Self::NoWorkers => "no_workers",
            Self::ScopedStore => "scoped_store",
            Self::SmallWrite => "small_write",
            Self::NoFiles => "no_files",
            Self::NotStaged => "not_staged",
        }
    }
}

/// How many queries a coordinator placed on its workers, wholly or in part, and how many it ran
/// whole itself, by why.
#[derive(Debug, Default)]
pub struct Placements {
    workers_full: AtomicU64,
    workers_partial: AtomicU64,
    stripped_filters: AtomicU64,
    unplaced: [AtomicU64; 5],
}

/// What [`Placements`] counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlacementCounts {
    /// Queries whose operators all ran on the workers, but for gathering and finishing rows.
    pub workers_full: u64,
    /// Queries that ran on the workers in part, and left more on the coordinator.
    pub workers_partial: u64,
    /// The dynamic filters that placed queries lost, as their producer and their scan ended up
    /// in different pieces of the plan.
    pub stripped_filters: u64,
    /// Queries that ran whole on the coordinator, by why.
    pub unplaced: [(Unplaced, u64); 5],
}

impl Placements {
    /// Counts a query placed on the workers.
    pub(crate) fn placed(&self, summary: &PlacementSummary) {
        let counter = match summary.full() {
            true => &self.workers_full,
            false => &self.workers_partial,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        self.stripped_filters
            .fetch_add(summary.stripped_filters as u64, Ordering::Relaxed);
    }

    /// Counts a query that runs whole on the coordinator.
    pub(crate) fn unplaced(&self, why: Unplaced) {
        self.unplaced[why as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub fn counts(&self) -> PlacementCounts {
        PlacementCounts {
            workers_full: self.workers_full.load(Ordering::Relaxed),
            workers_partial: self.workers_partial.load(Ordering::Relaxed),
            stripped_filters: self.stripped_filters.load(Ordering::Relaxed),
            unplaced: Unplaced::ALL
                .map(|why| (why, self.unplaced[why as usize].load(Ordering::Relaxed))),
        }
    }
}

#[cfg(test)]
mod tests {
    use lakeserve_common_datafusion::session::topology::PlacementClass;

    use super::*;

    #[test]
    fn every_reason_is_counted_in_its_own_place() {
        for (index, why) in Unplaced::ALL.into_iter().enumerate() {
            assert_eq!(why as usize, index);
        }
    }

    #[test]
    fn placements_are_counted_by_where_and_why() {
        let placements = Placements::default();
        let full = PlacementSummary {
            class: PlacementClass::FanOut { workers: 2 },
            residue: vec![],
            stripped_filters: 0,
        };
        let partial = PlacementSummary {
            class: PlacementClass::SingleWorker,
            residue: vec!["HashJoinExec".to_string()],
            stripped_filters: 3,
        };
        placements.placed(&full);
        placements.placed(&full);
        placements.placed(&partial);
        placements.unplaced(Unplaced::NoFiles);
        let counts = placements.counts();
        assert_eq!(counts.workers_full, 2);
        assert_eq!(counts.workers_partial, 1);
        assert_eq!(counts.stripped_filters, 3);
        assert_eq!(
            counts.unplaced,
            [
                (Unplaced::NoWorkers, 0),
                (Unplaced::ScopedStore, 0),
                (Unplaced::SmallWrite, 0),
                (Unplaced::NoFiles, 1),
                (Unplaced::NotStaged, 0)
            ]
        );
    }
}
