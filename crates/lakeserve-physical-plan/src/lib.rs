//! Execution plans for the nodes of `lakeserve-logical-plan`, and for others that the planner adds:
//! catalog commands, lake procedures, scalar subqueries evaluated one at a time and data sources
//! wrapped for the plans sent to workers.

pub mod append;
pub mod barrier;
pub mod catalog_command;
pub mod coalesce;
pub mod data_source;
pub mod lake_procedure;
pub mod materialized_cte;
pub mod merge_cardinality_check;
pub mod monotonic_id;
pub mod observe;
pub mod range;
pub mod remote_checkpoint;
pub mod repartition;
pub mod reverse_runs;
pub mod schema_pivot;
pub mod serial_subqueries;
pub mod session_variable;
pub mod show_string;
pub mod spark_partition_id;
pub mod text_rows;
