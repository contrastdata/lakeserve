//! Across the streams of an unordered filtered LIMIT, start with the files likely to
//! fill it. DataFusion already does this *within* each stream, but otherwise every
//! stream opens a file even when the first returns enough rows.
//!
//! Only change the supply of work to an existing shared queue. The scan still applies
//! the predicate and the per-stream limit, and the merge still counts the actual rows.
//! Install after placement, once per execution, just like the queues in `steer`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::common::Result;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::intervals::utils::check_support;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::filter_statistics;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_datasource::file_stream::{FileFeed, SharedWorkSource, WorkObserver};
use lakeserve_common_datafusion::scan::{parquet_scan, steered};
use tokio::sync::Notify;

// Race two files so that a single slow reader does not delay the first rows.
const INITIAL: usize = 2;
// Spark's executeTake grows the next wave by up to four times the work so far.
// Wait for the initial readers together, then grow as each file falls short.
const GROWTH: usize = 4;
// The same wait as DataFusion's file stream uses before planning further ahead.
// Bound the head start over the entire scan, even if the first file stalls.
const HEAD_START: Duration = Duration::from_millis(2);

#[derive(Debug, Default)]
struct Progress {
    finished: AtomicUsize,
    changed: Notify,
}

impl WorkObserver for Progress {
    fn taken(&self, _: &PartitionedFile, _: usize) {}

    fn finished(&self, _: u64) {
        self.finished.fetch_add(1, Ordering::Relaxed);
        self.changed.notify_one();
    }
}

async fn supply(
    progress: Arc<Progress>,
    feed: FileFeed,
    mut remaining: std::vec::IntoIter<PartitionedFile>,
    streams: usize,
) {
    // A stream that reaches its limit stops on its final batch. An exhausted
    // file (including one pruned whole) instead notifies us that it fell short.
    let _ = tokio::time::timeout(HEAD_START, async {
        let mut sent = INITIAL;
        loop {
            progress.changed.notified().await;
            let done = progress.finished.load(Ordering::Relaxed);
            // A second reader can prune a file before the first even
            // decodes its first batch. Give both a chance to fill the limit.
            if done < INITIAL {
                continue;
            }
            let wanted = INITIAL + GROWTH * done;
            if wanted - done >= streams || wanted - sent >= remaining.len() {
                break;
            }
            feed.push(remaining.by_ref().take(wanted - sent));
            sent = wanted;
        }
    })
    .await;
    feed.push(remaining);
    feed.finish();
}

/// Only the final, unordered merge of the rows a scan filters and limits
/// itself. In particular, do not pass a residual filter, sort or exchange.
fn queue(
    ctx: &TaskContext,
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(SharedWorkSource, Option<SpawnedTask<()>>)> {
    let mut node = plan;
    let mut fetch = None;
    loop {
        if let Some(merge) = node.downcast_ref::<CoalescePartitionsExec>() {
            fetch = merge.fetch();
            node = merge.input();
        } else if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            node = projection.input();
        } else if let Some(coop) = node.downcast_ref::<CooperativeExec>() {
            node = coop.input();
        } else if let Some(limit) = node.downcast_ref::<GlobalLimitExec>() {
            node = limit.input();
        } else {
            break;
        }
    }
    let limit = fetch?;
    let (scan, _) = parquet_scan(node)?;
    let streams = scan.file_groups.len();
    let options = ctx.session_config().options();
    // Keep full parallelism on narrow scans where the second wave would
    // already occupy every stream. Racing all of them is often faster.
    if streams <= INITIAL * GROWTH
        || limit == 0
        || limit > options.execution.batch_size.get()
        || scan.limit != Some(limit)
    {
        return None;
    }
    // A generic fallback selectivity (e.g. for a regex) says nothing about
    // where the first match is. Require a filter that interval analysis can
    // estimate, and bounds on its inputs in the first files in cost order.
    let predicate = scan.file_source.exact_filter()?;
    // If a simple range misses the first file of a sampled group, let DataFusion
    // start all readers directly. Avoid sorting, estimating and rebuilding
    // the plan on the critical path of selective lookups. This only opts
    // out. The actual first files in cost order are still checked below.
    if let Some(binary) = predicate.downcast_ref::<BinaryExpr>()
        && let Some(column) = binary.left().downcast_ref::<Column>()
        && let Some(literal) = binary.right().downcast_ref::<Literal>()
    {
        let value = literal.value();
        for file in scan
            .file_groups
            .iter()
            .filter_map(|g| g.iter().next())
            .take(INITIAL)
        {
            let bounds = file
                .statistics
                .as_ref()?
                .column_statistics
                .get(column.index())?;
            let lo = bounds.min_value.get_value()?;
            let hi = bounds.max_value.get_value()?;
            let misses = match binary.op() {
                Operator::Lt => lo >= value,
                Operator::LtEq => lo > value,
                Operator::Gt => hi <= value,
                Operator::GtEq => hi < value,
                Operator::Eq => value < lo || value > hi,
                _ => false,
            };
            if misses {
                return None;
            }
        }
    }
    let schema = scan.file_source.table_schema().table_schema();
    if !check_support(&predicate, schema) || steered(scan).is_some() {
        return None;
    }
    let files = scan.shared_file_order(options)?;
    // Require both files to be promising. Even adjacent files can disagree
    // on a skewed layout. A point lookup can round up to one row, so require
    // more rows than the limit.
    let columns = collect_columns(&predicate);
    let estimated_rows = |file: &PartitionedFile| {
        let stats = file.statistics.as_deref()?;
        if stats.column_statistics.len() != schema.fields().len() {
            return None;
        }
        for column in &columns {
            let bounds = stats.column_statistics.get(column.index())?;
            bounds.min_value.get_value()?;
            bounds.max_value.get_value()?;
        }
        let matched = filter_statistics(schema, stats.clone(), &predicate).ok()?;
        matched.num_rows.get_value().copied()
    };
    if files.len() <= INITIAL * GROWTH
        || files
            .iter()
            .take(INITIAL)
            .any(|file| estimated_rows(file).is_none_or(|rows| rows <= limit))
    {
        // Reuse the ordinary queue order. Sorting and cloning all the files
        // twice can itself be expensive for a lookup on a large table.
        return Some((SharedWorkSource::new(files, streams), None));
    }
    let progress = Arc::new(Progress::default());
    let mut files = files.into_iter();
    let (source, feed) = SharedWorkSource::seeded(
        files.by_ref().take(INITIAL),
        streams,
        Some(progress.clone()),
    );
    let task = SpawnedTask::spawn(supply(progress, feed, files, streams));
    Some((source, Some(task)))
}

type Installed = (Arc<dyn ExecutionPlan>, Option<SpawnedTask<()>>);

/// The caller holds the producer only while the query runs. Dropping the stream
/// cancels the producer too, even when the plan is retained for its metrics.
pub(crate) fn install(ctx: &TaskContext, plan: Arc<dyn ExecutionPlan>) -> Result<Installed> {
    let Some((source, task)) = queue(ctx, &plan) else {
        return Ok((plan, None));
    };
    // The checked path is unary. Rebuild it once, retaining the scan's metrics.
    let plan = plan
        .transform_up(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let scan = scan.clone().with_execution_state(Arc::new(source.clone()));
            Ok(Transformed::yes(Arc::new(scan) as Arc<dyn ExecutionPlan>))
        })?
        .data;
    Ok((plan, task))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::common::Statistics;
    use datafusion::common::stats::Precision;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion::physical_plan::collect;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn files_are_released_on_progress_or_one_deadline() {
        let files = (0..32).map(|i| PartitionedFile::new(format!("{i}"), 1));
        let progress = Arc::new(Progress::default());
        let (source, feed) = SharedWorkSource::seeded([], 16, Some(progress.clone()));
        let task = SpawnedTask::spawn(supply(
            Arc::clone(&progress),
            feed,
            files.collect::<Vec<_>>().into_iter(),
            16,
        ));
        tokio::task::yield_now().await;
        assert_eq!(source.queued(), 0);
        progress.finished(1);
        tokio::task::yield_now().await;
        assert_eq!(source.queued(), 0);
        progress.finished(1);
        tokio::task::yield_now().await;
        assert_eq!(source.queued(), 8);
        // Notifications can coalesce. Count both files even if the producer wakes once.
        progress.finished(1);
        progress.finished(1);
        tokio::task::yield_now().await;
        assert_eq!(source.queued(), 16);
        tokio::time::advance(HEAD_START).await;
        task.join_unwind().await.unwrap();
        assert_eq!(source.queued(), 32);
    }

    // Unique ids in every file. The filter keeps the nonnegative ones. Deliberately
    // optimistic statistics exercise the fallback even when no file matches.
    async fn scan(
        kept: &[usize],
        limit: usize,
        streams: usize,
    ) -> (Arc<TaskContext>, Arc<dyn ExecutionPlan>) {
        let store = Arc::new(InMemory::new());
        let ctx = Arc::new(TaskContext::default());
        let url = ObjectStoreUrl::parse("memory://").unwrap();
        ctx.runtime_env()
            .register_object_store(url.as_ref(), store.clone() as Arc<dyn ObjectStore>);
        let mut groups = vec![vec![]; streams];
        let schema = crate::test::batch(vec![]).schema();
        for (i, &n) in kept.iter().enumerate() {
            let batch = crate::test::batch(
                (0..128)
                    .map(|j| if j < n { (128 * i + j) as i64 } else { -1 })
                    .collect(),
            );
            let mut bytes = vec![];
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let path = format!("{i}.parquet");
            let mut stats = Statistics::new_unknown(&schema);
            stats.num_rows = Precision::Exact(128);
            stats.column_statistics[0].min_value = Precision::Inexact(if n == 128 {
                0i64.into()
            } else {
                (-1i64).into()
            });
            stats.column_statistics[0].max_value =
                Precision::Inexact(((i as i64 + 1) * 128).into());
            groups[i % streams].push(
                PartitionedFile::new(path.clone(), bytes.len() as u64)
                    .with_statistics(Arc::new(stats)),
            );
            store.put(&Path::from(path), bytes.into()).await.unwrap();
        }
        let filter = BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            Operator::GtEq,
            Arc::new(Literal::new(0i64.into())),
        );
        let source = ParquetSource::new(schema)
            .with_predicate(Arc::new(filter))
            .with_pushdown_filters(true);
        let scan = FileScanConfigBuilder::new(url, Arc::new(source))
            .with_limit(Some(limit))
            .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
            .build();
        let plan = CoalescePartitionsExec::new(DataSourceExec::from_data_source(scan))
            .with_fetch(Some(limit));
        (ctx, Arc::new(plan))
    }

    fn opened(plan: &Arc<dyn ExecutionPlan>) -> usize {
        plan.children()[0]
            .metrics()
            .unwrap()
            .sum_by_name("files_opened")
            .unwrap()
            .as_usize()
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_two_files_can_satisfy_all_streams() {
        let (ctx, plan) = scan(&[128; 32], 10, 16).await;
        let (plan, task) = install(&ctx, plan).unwrap();
        assert!(task.is_some());
        let batches = collect(Arc::clone(&plan), ctx).await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
        assert!((1..=2).contains(&opened(&plan)));
    }

    #[tokio::test]
    async fn short_files_are_neither_omitted_nor_repeated() {
        for streams in [9, 16, 32] {
            for stride in [1, 3, 17, 64] {
                let kept: Vec<_> = (1..=35).map(|i| usize::from(i % stride == 0)).collect();
                let (ctx, plan) = scan(&kept, 20, streams).await;
                let (plan, task) = install(&ctx, plan).unwrap();
                assert!(task.is_some());
                let batches = collect(plan, ctx).await.unwrap();
                let mut ids = batches
                    .iter()
                    .flat_map(|b| {
                        b.column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .values()
                            .iter()
                            .copied()
                    })
                    .collect::<Vec<_>>();
                assert!(
                    ids.iter()
                        .all(|&id| id >= 0 && id % 128 == 0 && kept[id as usize / 128] == 1)
                );
                assert_eq!(ids.len(), (35 / stride).min(20));
                ids.sort_unstable();
                ids.dedup();
                assert_eq!(ids.len(), (35 / stride).min(20));
            }
        }
    }

    #[tokio::test]
    async fn keep_full_concurrency_when_the_first_file_is_unlikely_to_fill_the_limit() {
        for (streams, limit) in [(2, 10), (8, 10), (16, 1000), (16, 100_000)] {
            let (ctx, plan) = scan(&[128; 16], limit, streams).await;
            let (installed, task) = install(&ctx, plan).unwrap();
            assert!(task.is_none());
            let rows = collect(installed, ctx).await.unwrap();
            assert_eq!(
                rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
                limit.min(16 * 128)
            );
        }
    }

    #[tokio::test]
    async fn wide_scans_need_two_promising_files() {
        let (ctx, plan) = scan(&[128; 16], 10, 16).await;
        let (source, task) = queue(&ctx, &plan).unwrap();
        assert_eq!(source.queued(), 2);
        drop(task);

        let (config, _) = parquet_scan(plan.children()[0]).unwrap();
        let mut config = config.clone();
        let first = config
            .shared_file_order(ctx.session_config().options())
            .unwrap()
            .remove(0);
        for group in &mut config.file_groups {
            if group[0].object_meta.location != first.object_meta.location {
                group[0].statistics = None;
            }
        }
        let scan = DataSourceExec::from_data_source(config);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(scan).with_fetch(Some(10)));
        let (plan, task) = install(&ctx, plan).unwrap();
        assert!(task.is_none());
        let rows = collect(plan, ctx).await.unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
    }

    #[tokio::test]
    async fn selective_ranges_bypass_queue_construction() {
        let (ctx, plan) = scan(&[128; 16], 10, 16).await;
        let (config, _) = parquet_scan(plan.children()[0]).unwrap();
        // Only one file can contain k >= 0. The second group's maximum
        // rules it out before we order the files or estimate row counts.
        let mut config = config.clone();
        for group in config.file_groups.iter_mut().skip(1) {
            let stats = Arc::make_mut(group[0].statistics.as_mut().unwrap());
            stats.column_statistics[0].min_value = Precision::Exact((-2i64).into());
            stats.column_statistics[0].max_value = Precision::Exact((-1i64).into());
        }
        let scan = DataSourceExec::from_data_source(config);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(scan).with_fetch(Some(10)));
        let (installed, task) = install(&ctx, Arc::clone(&plan)).unwrap();
        assert!(task.is_none());
        assert!(Arc::ptr_eq(&installed, &plan));
    }

    #[tokio::test]
    async fn ordered_unfiltered_or_unlimited_scans_are_unchanged() {
        let (ctx, plan) = scan(&[128; 16], 10, 16).await;
        let (config, _) = parquet_scan(plan.children()[0]).unwrap();
        for builder in [
            FileScanConfigBuilder::from(config.clone()).with_preserve_order(true),
            FileScanConfigBuilder::from(config.clone()).with_limit(None),
            FileScanConfigBuilder::from(config.clone()).with_source(Arc::new(ParquetSource::new(
                crate::test::batch(vec![]).schema(),
            ))),
        ] {
            let scan = DataSourceExec::from_data_source(builder.build());
            let plan: Arc<dyn ExecutionPlan> =
                Arc::new(CoalescePartitionsExec::new(scan).with_fetch(Some(10)));
            let (installed, task) = install(&ctx, Arc::clone(&plan)).unwrap();
            assert!(task.is_none());
            assert!(Arc::ptr_eq(&installed, &plan));
        }
    }

    #[tokio::test]
    async fn a_cancelled_execution_does_not_consume_files_of_the_next_one() {
        let (ctx, plan) = scan(&[1; 32], 15, 16).await;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(plan, 5, Some(10)));
        let (first, producer) = install(&ctx, Arc::clone(&plan)).unwrap();
        assert!(producer.is_some());
        let stream = first.execute(0, Arc::clone(&ctx)).unwrap();
        drop(stream);
        drop(producer);
        let (again, producer) = install(&ctx, plan).unwrap();
        assert!(producer.is_some());
        let rows = collect(again, ctx).await.unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
    }

    #[tokio::test]
    async fn errors_in_later_files_still_reach_the_caller() {
        let (ctx, plan) = scan(&[0; 16], 10, 16).await;
        let (config, _) = parquet_scan(plan.children()[0]).unwrap();
        let files = config
            .shared_file_order(ctx.session_config().options())
            .unwrap();
        let store = ctx
            .runtime_env()
            .object_store(&config.object_store_url)
            .unwrap();
        store
            .delete(&files.last().unwrap().object_meta.location)
            .await
            .unwrap();
        let (plan, task) = install(&ctx, plan).unwrap();
        assert!(task.is_some());
        assert!(collect(plan, ctx).await.is_err());
    }
}
