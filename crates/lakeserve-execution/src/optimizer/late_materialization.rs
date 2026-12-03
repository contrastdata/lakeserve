//! Late materialization of the rows of a top-N over a Parquet scan.
//!
//! A top-N keeps a few rows, yet its scan decodes every column of each row that reaches it.
//! This rule narrows the scan to the columns that the top-N orders by or the scan filters on,
//! with the file and index of each row, and reads the other columns of the rows that the top-N
//! keeps with a [`RowFetchExec`] above it.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::functions::core::{file_row_index, input_file_name};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use lakeserve_common_datafusion::scan::parquet_scan;

use crate::options::LakeserveOptions;
use crate::row_fetch::RowFetchExec;

/// Reads the columns a top-N does not need only for the rows it keeps.
///
/// Runs before the filter pushdown that hands the scan the top-N's dynamic filter, so that the
/// narrowed scan gets it.
#[derive(Debug, Default)]
pub struct LateMaterialization;

impl PhysicalOptimizerRule for LateMaterialization {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let max_rows = LakeserveOptions::of(config)?
            .optimizer
            .late_materialization_max_rows;
        if max_rows == 0 {
            return Ok(plan);
        }
        plan.transform_down(|node| {
            let rewritten = match node.downcast_ref::<SortPreservingMergeExec>() {
                Some(merge) => merge_of_fetched_rows(merge, max_rows, config)?,
                None => node
                    .downcast_ref::<SortExec>()
                    .filter(|sort| !sort.preserve_partitioning())
                    .map(|sort| fetched_top_rows(sort, None, max_rows, config))
                    .transpose()?
                    .flatten(),
            };
            Ok(match rewritten {
                // The scan below reads what its top-N needs.
                Some(plan) => Transformed::new(plan, true, TreeNodeRecursion::Jump),
                None => Transformed::no(node),
            })
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "LateMaterialization"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `merge` over the fetched rows of the top-N of its sorted partitions, if its input is a top-N
/// of each partition of a scan that can be narrowed.
///
/// The merge stays above the fetch: where a stage of the plan runs on workers, each fetches the
/// rows of the top-N of its own files, and the merge gathers the top-N of all.
fn merge_of_fetched_rows(
    merge: &SortPreservingMergeExec,
    max_rows: usize,
    config: &ConfigOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(sort) = merge
        .input()
        .downcast_ref::<SortExec>()
        .filter(|sort| sort.preserve_partitioning() && merge.fetch().is_some())
    else {
        return Ok(None);
    };
    let Some(fetched) = fetched_top_rows(sort, merge.fetch(), max_rows, config)? else {
        return Ok(None);
    };
    Ok(Some(Arc::new(
        SortPreservingMergeExec::new(merge.expr().clone(), fetched).with_fetch(merge.fetch()),
    )))
}

/// The rows of the top-N `sort` with the columns it does not order by read after it, if it is
/// over a Parquet scan with such columns; `merge_fetch` is the fetch of the merge of its sorted
/// partitions, if it keeps them.
fn fetched_top_rows(
    sort: &SortExec,
    merge_fetch: Option<usize>,
    max_rows: usize,
    config: &ConfigOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let scan = sort.input();
    let Some(narrowed) = sort
        .fetch()
        .filter(|&fetch| fetch <= max_rows)
        .and_then(|_| NarrowedScan::of(scan, sort.expr(), config).transpose())
        .transpose()?
    else {
        return Ok(None);
    };
    let schema = narrowed.scan.schema();
    let Some(ordering) = LexOrdering::new(
        sort.expr()
            .iter()
            .map(|sort_expr| {
                reassign_expr_columns(Arc::clone(&sort_expr.expr), &schema)
                    .map(|expr| PhysicalSortExpr::new(expr, sort_expr.options))
            })
            .collect::<Result<Vec<_>>>()?,
    ) else {
        return Ok(None);
    };
    let mut top: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(ordering.clone(), narrowed.scan)
            .with_fetch(sort.fetch())
            .with_preserve_partitioning(sort.preserve_partitioning()),
    );
    if sort.preserve_partitioning() {
        top = Arc::new(SortPreservingMergeExec::new(ordering, top).with_fetch(merge_fetch));
    }
    let fetch = RowFetchExec::try_new(top, narrowed.rest, narrowed.kept)?;
    if fetch.schema() != scan.schema() {
        log::debug!("not fetching the rows of a top-N late: the scan's schema would change");
        return Ok(None);
    }
    Ok(Some(Arc::new(fetch)))
}

/// A Parquet scan in two: the columns a top-N needs, and the rest.
struct NarrowedScan {
    /// The scan of the kept columns, then the file name and row index of each row.
    scan: Arc<dyn ExecutionPlan>,
    /// The scan of the other columns, then the file name and row index of each row, without
    /// the filter: it reads rows that passed it.
    rest: Arc<dyn ExecutionPlan>,
    /// The positions of the kept columns in the scan's output.
    kept: Vec<usize>,
}

impl NarrowedScan {
    /// `scan` narrowed to the columns that `ordering` or its filter read, if it is a Parquet
    /// scan of plain columns that reads others too.
    fn of(
        scan: &Arc<dyn ExecutionPlan>,
        ordering: &LexOrdering,
        config: &ConfigOptions,
    ) -> Result<Option<Self>> {
        let Some((file_scan, parquet)) = parquet_scan(scan) else {
            return Ok(None);
        };
        if file_scan.limit.is_some() || !file_scan.output_ordering.is_empty() {
            return Ok(None);
        }
        let Some(read) = parquet.projection().and_then(plain_columns) else {
            return Ok(None);
        };
        let filtered: HashSet<usize> = parquet
            .filter()
            .iter()
            .flat_map(collect_columns)
            .map(|column| column.index())
            .collect();
        let schema = scan.schema();
        let kept: BTreeSet<usize> = ordering
            .iter()
            .flat_map(|sort_expr| collect_columns(&sort_expr.expr))
            .map(|column| column.index())
            .chain((0..read.len()).filter(|&position| filtered.contains(&read[position])))
            .collect();
        if kept.len() == read.len() {
            return Ok(None);
        }
        let column = |position: usize| {
            let name = schema.field(position).name();
            ProjectionExpr::new(Arc::new(Column::new(name, position)), name.clone())
        };
        let identity = row_identity(&schema, config);
        let kept_columns = kept.iter().copied().map(column).chain(identity.clone());
        let Some(narrow) = scan
            .downcast_ref::<DataSourceExec>()
            .map(|scan| scan.data_source())
            .and_then(|source| {
                source
                    .try_swapping_with_projection(&ProjectionExprs::new(kept_columns))
                    .transpose()
            })
            .transpose()?
        else {
            return Ok(None);
        };
        let narrow: Arc<dyn ExecutionPlan> = Arc::new(DataSourceExec::new(narrow));
        if narrow.output_partitioning().partition_count()
            != scan.output_partitioning().partition_count()
        {
            return Ok(None);
        }
        let rest_columns = (0..read.len())
            .filter(|position| !kept.contains(position))
            .map(column)
            .chain(identity);
        let Some(rest) = unfiltered_scan(file_scan, parquet, ProjectionExprs::new(rest_columns))?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            scan: narrow,
            rest,
            kept: kept.into_iter().collect(),
        }))
    }
}

/// The table columns that `projection` reads, if it reads nothing else.
fn plain_columns(projection: &ProjectionExprs) -> Option<Vec<usize>> {
    projection
        .iter()
        .map(|projected| {
            projected
                .expr
                .downcast_ref::<Column>()
                .map(|column| column.index())
        })
        .collect()
}

/// The file name and the row index of each row of a scan with `schema`, under names it does
/// not use.
fn row_identity(schema: &Schema, config: &ConfigOptions) -> [ProjectionExpr; 2] {
    let config = Arc::new(config.clone());
    let unused = |base: &str| {
        let mut name = base.to_string();
        let mut suffix = 0;
        while schema.field_with_name(&name).is_ok() {
            suffix += 1;
            name = format!("{base}_{suffix}");
        }
        name
    };
    let file = ScalarFunctionExpr::new(
        "input_file_name",
        input_file_name(),
        vec![],
        Arc::new(Field::new("input_file_name", DataType::Utf8, true)),
        Arc::clone(&config),
    );
    let row = ScalarFunctionExpr::new(
        "file_row_index",
        file_row_index(),
        vec![],
        Arc::new(Field::new("file_row_index", DataType::Int64, true)),
        config,
    );
    [
        ProjectionExpr::new(Arc::new(file), unused("__file_name")),
        ProjectionExpr::new(Arc::new(row), unused("__file_row_index")),
    ]
}

/// The scan of `columns` of the output of the scan `file_scan` with the source `parquet`, of
/// each of its files once and whole, without its filter.
fn unfiltered_scan(
    file_scan: &FileScanConfig,
    parquet: &ParquetSource,
    columns: ProjectionExprs,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let mut source = ParquetSource::new(parquet.table_schema().clone())
        .with_table_parquet_options(parquet.table_parquet_options().clone())
        .with_statistics_bounds(parquet.statistics_bounds());
    if let Some(reader_factory) = parquet.parquet_file_reader_factory() {
        source = source.with_parquet_file_reader_factory(Arc::clone(reader_factory));
    }
    let mut source: Arc<dyn FileSource> = Arc::new(source);
    for projection in parquet.projection().into_iter().chain([&columns]) {
        let Some(projected) = source.try_pushdown_projection(projection)? else {
            return Ok(None);
        };
        source = projected;
    }
    let mut seen = HashSet::new();
    let files = file_scan
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .filter(|file| seen.insert(&file.object_meta.location))
        .map(|file| {
            let mut file = file.clone();
            file.range = None;
            file.statistics = None;
            file
        })
        .collect::<Vec<_>>();
    let statistics = Statistics::new_unknown(source.table_schema().table_schema());
    let config = FileScanConfigBuilder::from(file_scan.clone())
        .with_source(source)
        .with_file_groups(vec![FileGroup::new(files)])
        .with_statistics(statistics)
        .with_output_partitioning(None)
        .with_preserve_order(false)
        .build();
    Ok(Some(DataSourceExec::from_data_source(config)))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::execution::TaskContext;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::physical_expr::expressions::{BinaryExpr, lit};
    use datafusion::physical_plan::collect;

    use super::*;
    use crate::options::default_session_options;

    const ROWS: i32 = 5_000;

    /// A scan of two files in `partitions` partitions and a context that reads them. The files
    /// hold columns `a`, `b` and `c`, whose values in one file are even and in the other odd;
    /// the scan keeps the rows where `b` is under 3000.
    async fn scan(partitions: usize) -> (Arc<dyn ExecutionPlan>, Arc<TaskContext>) {
        let store = InMemory::new();
        let mut files = vec![];
        for (parity, name) in ["even.parquet", "odd.parquet"].into_iter().enumerate() {
            let column = |offset: i32| -> ArrayRef {
                Arc::new(Int32Array::from_iter_values(
                    (0..ROWS).map(|row| 2 * row + parity as i32 + offset),
                ))
            };
            let batch = RecordBatch::try_from_iter([
                ("a", column(0)),
                ("b", column(-ROWS)),
                ("c", column(ROWS)),
            ])
            .unwrap();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(2_000))
                .set_data_page_row_count_limit(100)
                .set_write_batch_size(100)
                .build();
            let mut bytes = vec![];
            let mut writer =
                ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            files.push(PartitionedFile::new(name.to_string(), bytes.len() as u64));
            store.put(&Path::from(name), bytes.into()).await.unwrap();
        }
        let url = ObjectStoreUrl::parse("memory://").unwrap();
        let context = Arc::new(TaskContext::default());
        context
            .runtime_env()
            .register_object_store(url.as_ref(), Arc::new(store) as Arc<dyn ObjectStore>);
        let schema = Arc::new(Schema::new(
            ["a", "b", "c"]
                .map(|name| Field::new(name, DataType::Int32, true))
                .to_vec(),
        ));
        let filter = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b", 1)),
            Operator::Lt,
            lit(3000),
        ));
        let source = ParquetSource::new(schema)
            .with_predicate(filter)
            .with_pushdown_filters(true);
        let groups = match partitions {
            1 => vec![FileGroup::new(files)],
            _ => files
                .into_iter()
                .map(|file| FileGroup::new(vec![file]))
                .collect(),
        };
        let config = FileScanConfigBuilder::new(url, Arc::new(source))
            .with_file_groups(groups)
            .build();
        (DataSourceExec::from_data_source(config), context)
    }

    /// The first `fetch` rows of `scan` by descending `column`, if any limit.
    fn top(
        scan: Arc<dyn ExecutionPlan>,
        column: &str,
        fetch: Option<usize>,
    ) -> Arc<dyn ExecutionPlan> {
        let index = scan.schema().index_of(column).unwrap();
        let ordering = LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new(column, index)),
            datafusion::arrow::compute::SortOptions::new(true, false),
        )])
        .unwrap();
        let partitions = scan.output_partitioning().partition_count();
        let sort = SortExec::new(ordering.clone(), scan)
            .with_fetch(fetch)
            .with_preserve_partitioning(partitions > 1);
        if partitions > 1 {
            Arc::new(SortPreservingMergeExec::new(ordering, Arc::new(sort)).with_fetch(fetch))
        } else {
            Arc::new(sort)
        }
    }

    fn optimize(plan: &Arc<dyn ExecutionPlan>, max_rows: usize) -> Arc<dyn ExecutionPlan> {
        let mut options = default_session_options();
        options
            .set(
                "lakeserve.optimizer.late_materialization_max_rows",
                &max_rows.to_string(),
            )
            .unwrap();
        LateMaterialization
            .optimize(Arc::clone(plan), &options)
            .unwrap()
    }

    fn nodes(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
        let mut names = vec![];
        plan.apply(|node| {
            names.push(node.name().to_string());
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        names
    }

    async fn rows(plan: &Arc<dyn ExecutionPlan>, context: &Arc<TaskContext>) -> String {
        let batches = collect(Arc::clone(plan), Arc::clone(context))
            .await
            .unwrap();
        pretty_format_batches(&batches).unwrap().to_string()
    }

    #[tokio::test]
    async fn top_n_of_partitions_reads_other_columns_late() {
        let (scan, context) = scan(2).await;
        let plan = top(scan, "a", Some(5));
        let optimized = optimize(&plan, 100);
        assert_eq!(
            nodes(&optimized),
            [
                "SortPreservingMergeExec",
                "RowFetchExec",
                "SortPreservingMergeExec",
                "SortExec(TopK)",
                "DataSourceExec"
            ]
        );
        // The scan reads the column ordered by and the column filtered on.
        let scan = &optimized.children()[0].children()[0].children()[0].children()[0];
        let read: Vec<_> = scan
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(read, ["a", "b", "__file_name", "__file_row_index"]);
        assert_eq!(optimized.schema(), plan.schema());
        let expected = rows(&plan, &context).await;
        assert!(expected.contains("| 7999 | 2999 | 12999 |"), "{expected}");
        assert_eq!(rows(&optimized, &context).await, expected);
    }

    #[tokio::test]
    async fn top_n_of_one_partition_reads_other_columns_late() {
        let (scan, context) = scan(1).await;
        let plan = top(scan, "c", Some(3));
        let optimized = optimize(&plan, 100);
        assert_eq!(
            nodes(&optimized),
            ["RowFetchExec", "SortExec(TopK)", "DataSourceExec"]
        );
        assert_eq!(
            rows(&optimized, &context).await,
            rows(&plan, &context).await
        );
    }

    #[tokio::test]
    async fn other_plans_read_every_column_in_the_scan() {
        let (scan, _) = scan(2).await;
        let unchanged =
            |plan: Arc<dyn ExecutionPlan>, max_rows| Arc::ptr_eq(&optimize(&plan, max_rows), &plan);
        // More rows than the setting, or the setting off.
        assert!(unchanged(top(Arc::clone(&scan), "a", Some(5)), 4));
        assert!(unchanged(top(Arc::clone(&scan), "a", Some(5)), 0));
        // A sort of every row.
        assert!(unchanged(top(Arc::clone(&scan), "a", None), 100));
        // A scan of the columns ordered by and filtered on only.
        let source = scan.downcast_ref::<DataSourceExec>().unwrap().data_source();
        let two = ["a", "b"].map(|name| {
            let index = scan.schema().index_of(name).unwrap();
            ProjectionExpr::new(Arc::new(Column::new(name, index)), name)
        });
        let narrow = source
            .try_swapping_with_projection(&ProjectionExprs::new(two))
            .unwrap()
            .unwrap();
        let narrow: Arc<dyn ExecutionPlan> = Arc::new(DataSourceExec::new(narrow));
        assert!(unchanged(top(narrow, "a", Some(5)), 100));
    }
}
