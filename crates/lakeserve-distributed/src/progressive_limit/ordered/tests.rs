use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::common::config::ConfigNonZeroUsize;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::Operator;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::scan::{ParquetPlanning, StatisticsForBounds, plan_parquet_files};
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_execution::job_runner::LocalJobRunner;

use super::*;

#[test]
fn ties_keep_cost_order_and_overlapping_ranges_keep_the_ordinary_queue() {
    let ranges = |ends: &[(i64, i64)]| {
        ends.iter()
            .enumerate()
            .map(|(i, &(a, b))| (a.into(), b.into(), PartitionedFile::new(format!("{i}"), 1)))
            .collect()
    };
    assert!(order(ranges(&[(1, 9), (2, 10), (3, 8)]), false).is_none());
    let files = order(ranges(&[(8, 9), (1, 3), (1, 4), (6, 8)]), false).unwrap();
    assert_eq!(
        files.iter().map(|f| f.path().as_ref()).collect::<Vec<_>>(),
        ["1", "2", "3", "0"]
    );
}

// A file with row-group statistics and no page statistics. Project the second
// column as the first and filter the other column, as with a pushed projection.
async fn scan(
    descending: bool,
    minimum: i64,
    bounded: bool,
) -> (Arc<TaskContext>, Arc<dyn ExecutionPlan>) {
    scan_with_rows(descending, minimum, bounded, None).await
}

async fn scan_with_rows(
    descending: bool,
    minimum: i64,
    bounded: bool,
    every: Option<usize>,
) -> (Arc<TaskContext>, Arc<dyn ExecutionPlan>) {
    let config = SessionConfig::new()
        .with_extension(Arc::new(Parallelism::default()))
        .with_extension(Arc::new(JobService::new(Box::new(LocalJobRunner::new(
            "test".into(),
        )))));
    let ctx = Arc::new(TaskContext::default().with_session_config(config));
    let url = ObjectStoreUrl::local_filesystem();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    ctx.runtime_env()
        .register_object_store(url.as_ref(), Arc::clone(&store));
    let batch = RecordBatch::try_from_iter([
        (
            "v",
            Arc::new(Int64Array::from_iter_values((0..2048).rev())) as _,
        ),
        ("k", Arc::new(Int64Array::from_iter_values(0..2048)) as _),
    ])
    .unwrap();
    let options = WriterProperties::builder()
        .set_max_row_group_row_count(Some(128))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut bytes = vec![];
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(options)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let path = Path::from("groups.parquet");
    store.put(&path, bytes.into()).await.unwrap();
    let file = PartitionedFile::from(store.head(&path).await.unwrap());
    let cache = file_metadata_cache_for(&ctx.runtime_env().cache_manager, &url);
    let groups = plan_parquet_files(
        vec![FileGroup::new(vec![file])],
        &store,
        &cache,
        None,
        ConfigNonZeroUsize::try_new(1).unwrap(),
        ParquetPlanning::default(),
    )
    .await
    .unwrap();
    let file = &groups[0][0];
    let meta = file.extensions.get::<ParquetScanMetadata>().unwrap();
    let groups = meta
        .row_groups
        .iter()
        .enumerate()
        .map(|(i, g)| {
            let end = meta
                .row_groups
                .get(i + 1)
                .map_or(file.object_meta.size as i64, |next| next.offset);
            let mut range = file.clone().with_range(g.offset, end);
            if bounded {
                use datafusion::common::Statistics;
                use datafusion::common::stats::Precision;
                let mut stats = Statistics::new_unknown(&batch.schema());
                stats.column_statistics[1].min_value = Precision::Exact(((128 * i) as i64).into());
                stats.column_statistics[1].max_value =
                    Precision::Exact(((128 * i + 127) as i64).into());
                range.statistics = Some(Arc::new(stats));
                range.extensions.insert(StatisticsForBounds);
            }
            if let Some(step) = every {
                use datafusion::arrow::buffer::BooleanBuffer;
                use datafusion::parquet::arrow::arrow_reader::RowSelection;
                let rows =
                    RowSelection::from_boolean_buffer(BooleanBuffer::collect_bool(2048, |j| {
                        j % step == 0
                    }));
                range.extensions.insert(ParquetRowSelection::new(rows));
                range.extensions.insert(RequiredRowSelection::default());
            }
            FileGroup::new(vec![range])
        })
        .rev()
        .collect();
    let filter = BinaryExpr::new(
        Arc::new(Column::new("v", 0)),
        Operator::LtEq,
        Arc::new(Literal::new((2047 - minimum).into())),
    );
    let source = ParquetSource::new(batch.schema())
        .with_predicate(Arc::new(filter))
        .with_statistics_bounds(bounded)
        .with_pushdown_filters(true);
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_file_groups(groups)
        .with_projection_indices(Some(vec![1]))
        .unwrap()
        .build();
    let ordering = LexOrdering::new([PhysicalSortExpr::new(
        Arc::new(Column::new("k", 0)),
        SortOptions::new(descending, false),
    )])
    .unwrap();
    let sort = SortExec::new(ordering.clone(), DataSourceExec::from_data_source(config))
        .with_fetch(Some(5))
        .with_preserve_partitioning(true);
    let plan: Arc<dyn ExecutionPlan> =
        Arc::new(SortPreservingMergeExec::new(ordering, Arc::new(sort)).with_fetch(Some(5)));
    assert!(ordered_files(&ctx, &plan).is_none());
    let plan = FilterPushdown::new_post_optimization()
        .optimize(plan, ctx.session_config().options())
        .unwrap();
    (ctx, plan)
}

#[tokio::test]
async fn every_range_still_reaches_the_filter_even_when_the_first_readers_find_nothing() {
    for (descending, minimum, expected) in [
        (false, 1800, vec![1800, 1801, 1802, 1803, 1804]),
        (true, 0, vec![2047, 2046, 2045, 2044, 2043]),
        (false, 2046, vec![2046, 2047]),
        (false, 2048, vec![]),
    ] {
        let (ctx, plan) = scan(descending, minimum, false).await;
        let (files, streams) = ordered_files(&ctx, &plan).unwrap();
        assert_eq!((files.len(), streams), (16, 16));
        let offsets: Vec<_> = files
            .iter()
            .map(|f| f.range.as_ref().unwrap().start)
            .collect();
        assert!(
            offsets
                .windows(2)
                .all(|w| if descending { w[0] > w[1] } else { w[0] < w[1] })
        );
        let (plan, producer) = crate::progressive_limit::install(&ctx, plan).unwrap();
        assert!(producer.is_some());
        let batches = collect(plan, ctx).await.unwrap();
        let rows: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(rows, expected);
    }
}

#[tokio::test]
async fn an_explicit_partition_count_or_a_missing_footer_keeps_the_normal_schedule() {
    let (ctx, plan) = scan(false, 0, false).await;
    let (source, producer) = queue(&ctx, &plan).unwrap();
    assert_eq!(source.queued(), MIN_READERS);
    drop(producer);
    let sizing = ctx.session_config().get_extension::<Parallelism>().unwrap();
    sizing.record_set(true);
    assert!(ordered_files(&ctx, &plan).is_none());
    sizing.record_set(false);
    assert!(ordered_files(&ctx, &plan).is_some());
    ctx.runtime_env()
        .cache_manager
        .get_file_metadata_cache()
        .clear();
    assert!(ordered_files(&ctx, &plan).is_none());
}

#[tokio::test]
async fn a_scan_already_ordered_by_part_bounds_keeps_its_queue() {
    let (ctx, plan) = scan(false, 0, true).await;
    let (unchanged, producer) = crate::progressive_limit::install(&ctx, Arc::clone(&plan)).unwrap();
    assert!(producer.is_none());
    assert!(Arc::ptr_eq(&plan, &unchanged));

    let stripped = crate::planner::without_key_summary_scans(Arc::clone(&plan)).unwrap();
    assert!(!Arc::ptr_eq(&plan, &stripped));
    let scan = crate::parts::filtered_top_n(&stripped, 1024).unwrap();
    assert!(!scan.indexed);
    assert!(
        scan.config
            .file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .all(|file| file.statistics.is_none())
    );
}

#[tokio::test]
async fn a_filtered_index_search_releases_the_queue_even_if_all_leaders_miss() {
    for (descending, minimum, expected) in [
        (false, 1800, vec![1800, 1802, 1804, 1806, 1808]),
        (true, 0, vec![2046, 2044, 2042, 2040, 2038]),
        (false, 2046, vec![2046]),
        (false, 2048, vec![]),
    ] {
        let (ctx, plan) = scan_with_rows(descending, minimum, true, Some(2)).await;
        let plan = crate::planner::without_key_summary_scans(plan).unwrap();
        let (source, task) = queue(&ctx, &plan).unwrap();
        assert_eq!(source.queued(), 2);
        drop(task);
        let (plan, producer) = crate::progressive_limit::install(&ctx, plan).unwrap();
        assert!(producer.is_some());
        let batches = collect(plan, ctx).await.unwrap();
        let rows: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(rows, expected);
    }
}

#[tokio::test]
async fn few_index_hits_or_missing_bounds_keep_readers_parallel() {
    for (bounded, stride) in [(true, 128), (false, 2)] {
        let (ctx, plan) = scan_with_rows(false, 0, bounded, Some(stride)).await;
        assert!(queue(&ctx, &plan).is_none());
    }
}
