//! Logical plan nodes for Spark operations that DataFusion lacks, such as `range`,
//! `sortWithinPartitions`, explicit repartitioning, `show` and the row-level writes of `DELETE`,
//! `UPDATE` and `MERGE`. `lakeserve-physical-plan` holds their execution plans.

pub mod append;
pub mod barrier;
pub mod merge;
pub mod monotonic_id;
pub mod observe;
pub mod range;
pub mod remote_checkpoint;
pub mod repartition;
pub mod row_level;
pub mod schema_pivot;
pub mod show_string;
pub mod sort;
pub mod spark_partition_id;
pub mod text_rows;
