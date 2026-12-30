//! How Lakeserve executes queries on a node: the memory pools of the server and its queries,
//! admission of queries, the operators and plan rewrites it adds to DataFusion's, the results of
//! parts of plans it keeps for later queries, and its session options.

pub mod admission;
pub mod group_limit;
pub mod inflight;
pub mod job_runner;
pub mod kept_rows;
pub mod memory_pool;
pub mod optimizer;
pub mod options;
pub mod pagination;
pub mod predicate_transfer;
pub mod pruning_keys;
pub mod reuse;
pub mod reuse_rows;
pub mod row_fetch;
pub mod shared_subplans;
#[cfg(test)]
mod test_source;
pub mod window_group_limit;
