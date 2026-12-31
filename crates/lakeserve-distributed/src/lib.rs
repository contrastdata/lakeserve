//! Distributed execution on the Lakeserve mesh: the coordinator cuts each physical plan into
//! stages, places them on workers by where their data is cached, and gathers the workers' output
//! into the rest of the plan.

mod analyze;
mod cluster;
mod codec;
mod error;
mod extension;
mod fingerprint;
mod gather;
mod history;
mod ipc;
mod key_outcomes;
mod large_scans;
mod load;
mod locality;
mod options;
mod orderings;
mod ownership;
mod partitioned_union;
mod parts;
mod peer_blocks;
mod peers;
mod placements;
mod planner;
mod prepare;
mod priority;
mod progressive_limit;
mod proto;
mod query;
mod repeated_reads;
mod reports;
mod resize;
mod runner;
mod runtime_filter;
mod scan_predicates;
mod shared_build;
mod shedding;
mod shuffle;
mod spilling;
mod stage_input;
mod steal_joins;
mod steer;
mod task_times;
#[cfg(test)]
pub(crate) mod test;
mod topology;
mod warm;
mod worker;
mod write_input;
mod write_output;

pub use cluster::Cluster;
pub use extension::{
    DistributedScan, ExecutionCodec, ExecutionCodecs, ExecutionPlacement, RowCost, ScanUnit,
};
pub use options::CLUSTERED_SESSION_DEFAULTS;
pub use peer_blocks::serve_slices;
pub use placements::{PlacementCounts, Placements, Unplaced};
pub use planner::join_distribution::CostedJoinDistribution;
pub use runner::{
    BackgroundOptions, DistributedJobRunnerFactory, JOIN_PRUNING, JoinPruningCounters,
    MEMORY_ADMISSION, MemoryAdmissionCounters, REPEATED_PARTS, RepeatedPartsCounters, WAIT_BUCKETS,
    WaitHistogram,
};
pub use steer::{STEERING, SteeringCounters};
pub use worker::{WorkerOptions, run_worker, run_worker_until};
