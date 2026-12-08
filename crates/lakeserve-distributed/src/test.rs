//! Workers, rows and plans that the crate's tests build.
#![expect(clippy::unwrap_used)]

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::JoinType;
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::functions::core::{file_row_index, input_file_name};
use datafusion::logical_expr::ScalarUDF;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::{PhysicalExprRef, ScalarFunctionExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};
use lakeserve_execution::memory_pool::{Held, MemoryArbiter, ServerMemoryPool};
use lakeserve_mesh::WorkerInfo;

/// The memory pool of a server whose queries may hold `budget` bytes together, of which it uses
/// what they reserve.
pub(crate) fn server_pool(budget: usize) -> Arc<ServerMemoryPool> {
    struct Budget(usize);

    impl MemoryArbiter for Budget {
        fn admit(&self, held: Held, additional: usize, _can_spill: bool) -> bool {
            held.reserved + additional <= self.0
        }

        fn light_allowance(&self) -> usize {
            0
        }

        fn room(&self, held: Held) -> Option<usize> {
            Some(self.0.saturating_sub(held.reserved))
        }
    }

    Arc::new(ServerMemoryPool::new(
        Arc::new(GreedyMemoryPool::new(budget)),
        budget / 4,
        Some(Box::new(Budget(budget))),
    ))
}

/// A worker of `cores` cores that serves one coordinator.
pub(crate) fn worker(id: &str, cores: u32) -> WorkerInfo {
    WorkerInfo {
        id: id.to_string(),
        address: String::new(),
        cores,
        build_fingerprint: 0,
        coordinators: 1,
        memory_limit: None,
        spill_bytes: None,
        disk_cache_bytes: None,
    }
}

/// A batch of one `k` column holding `values`.
pub(crate) fn batch(values: Vec<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).unwrap()
}

/// Files at `paths` of 1000 bytes each.
pub(crate) fn files(paths: &[&str]) -> Vec<PartitionedFile> {
    paths
        .iter()
        .map(|path| {
            let mut file = PartitionedFile::new(*path, 1000);
            file.object_meta.e_tag = Some(format!("etag-{path}"));
            file
        })
        .collect()
}

/// A Parquet scan of an `a` column reading `files` in one group, filtered by `predicate`.
pub(crate) fn parquet_scan_of(
    files: Vec<PartitionedFile>,
    predicate: Option<PhysicalExprRef>,
) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    let mut source = ParquetSource::new(schema);
    if let Some(predicate) = predicate {
        source = source.with_predicate(predicate);
    }
    let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
        .with_file_group(files.into_iter().collect())
        .build();
    DataSourceExec::from_data_source(config)
}

/// A Parquet scan of `column` of a file of columns `a` and `b`, then the file name and row index
/// of each row.
pub(crate) fn scan_with_row_identity(column: &str) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ]));
    let function = |function: Arc<ScalarUDF>| -> PhysicalExprRef {
        let config = Arc::new(ConfigOptions::default());
        Arc::new(ScalarFunctionExpr::try_new(function, vec![], &schema, config).unwrap())
    };
    let projection = ProjectionExprs::new([
        ProjectionExpr::new(
            Arc::new(Column::new(column, schema.index_of(column).unwrap())),
            column,
        ),
        ProjectionExpr::new(function(input_file_name()), "file"),
        ProjectionExpr::new(function(file_row_index()), "row"),
    ]);
    let source = ParquetSource::new(Arc::clone(&schema))
        .try_pushdown_projection(&projection)
        .unwrap()
        .unwrap();
    let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
        .with_file_group(files(&["t.parquet"]).into_iter().collect())
        .build();
    DataSourceExec::from_data_source(config)
}

/// A hash join of `left` and `right` on their first columns.
pub(crate) fn hash_join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    join_type: JoinType,
    mode: PartitionMode,
) -> HashJoinExecBuilder {
    let first_column = |plan: &Arc<dyn ExecutionPlan>| -> PhysicalExprRef {
        Arc::new(Column::new(plan.schema().field(0).name(), 0))
    };
    let on = vec![(first_column(&left), first_column(&right))];
    HashJoinExecBuilder::new(left, right, on, join_type).with_partition_mode(mode)
}
