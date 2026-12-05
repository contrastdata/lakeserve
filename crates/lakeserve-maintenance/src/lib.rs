//! Automatic maintenance of Iceberg tables that take a stream of small appends: the policy that
//! decides which files to merge and which snapshots to expire, and the scheduler that runs it
//! in the background.
//!
//! This crate knows no engine. It reads tables and runs actions through
//! [`MaintenanceBackend`], and every [`Action`] is one call of an Iceberg maintenance
//! procedure ([`Action::procedure_call`]). [`Policy`] is a pure function from a
//! [`TableState`] to an [`Assessment`]; [`Scheduler`] decides when to read a table and
//! runs one action per table at a time. Ingest reads each table's [`Pressure`] through
//! [`PressureHandle`] and holds back publication while it is hard.

mod action;
mod backend;
mod config;
mod error;
mod policy;
mod scheduler;
mod table;

#[cfg(test)]
mod simulation;
#[cfg(test)]
mod testing;

pub use action::{
    Action, Argument, ColumnPredicate, DeleteThresholds, EXPIRE_SNAPSHOTS, ExpireSnapshots,
    OPTION_DELETE_FILE_THRESHOLD, OPTION_DELETE_RATIO_THRESHOLD, OPTION_INPUT_MAX_FILE_SIZE,
    OPTION_INPUT_MIN_FILE_SIZE, OPTION_MAX_FILE_SIZE, OPTION_MAX_GROUP_SIZE, OPTION_MIN_FILE_SIZE,
    OPTION_MIN_INPUT_FILES, OPTION_TARGET_FILE_SIZE, Outcome, PartitionFilter, Predicate,
    ProcedureCall, REWRITE_DATA_FILES, REWRITE_MANIFESTS, RewriteDataFiles, RewriteStrategy,
    SizeRange,
};
pub use backend::{Clock, MaintenanceBackend, SystemClock};
pub use config::{MaintenanceConfig, PolicyConfig, SchedulerConfig};
pub use error::{MaintenanceError, Result};
pub use policy::{
    Assessment, Debt, Headroom, MAX_CANDIDATES, Pass, PlanKey, Planned, Policy, Pressure, Reason,
    Tier, TierBounds, TierDebt,
};
pub use scheduler::{
    Metrics, MetricsSnapshot, Phase, PressureHandle, PressureWatch, RunRecord, RunResult,
    Scheduler, Status, TableCounters, TableStatus,
};
pub use table::{
    DataFile, ManifestStats, PartitionField, PartitionKey, PartitionSpec, PartitionValue,
    SnapshotInfo, TableId, TableProperties, TableState, Transform,
};
