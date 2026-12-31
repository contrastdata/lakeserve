//! Planning of the background maintenance of Iceberg tables, and the backpressure that inserts
//! into them take from it.
//!
//! Everything here is a pure function of what Iceberg metadata says about a table, a
//! [`Policy`] and the time, which comes in as an argument: no session, catalog, clock or I/O.
//! [`TableFileCounts`] is what a reader of the table's manifests keeps of it (counts and bytes
//! of its files by partition, the files below the size at which a file is done, its snapshots
//! and the state of its statistics), [`plan`] what maintenance should do next, and
//! [`insert_pressure`] how an insert into the table should wait for it.
//!
//! The selection of files to compact follows ClickHouse's `SimpleMergeSelector`, which solves
//! the same problem: independent files in a partition that every query reads, traded against
//! the bytes rewritten to merge them (see [`compaction`]).

pub mod compaction;
mod counts;
mod plan;
mod policy;
mod pressure;

pub use counts::{
    DataFileInfo, PartitionFiles, PartitionId, SnapshotInfo, SortedSnapshot, StatisticsState,
    TableFileCounts,
};
pub use plan::{Action, Backlog, LastRuns, Plan, plan};
pub use policy::{
    GC_ENABLED, MAINTAINED_PROPERTY, MAX_SNAPSHOT_AGE_MS, MIN_SNAPSHOTS_TO_KEEP, Policy,
    RECLUSTER_PROPERTY, TARGET_FILE_SIZE, is_maintained,
};
pub use pressure::{InsertPressure, PressureLevel, insert_pressure, partition_pressure};

#[cfg(test)]
mod tests;
