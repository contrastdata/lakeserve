//! Across the streams of a Parquet LIMIT, start with files likely to fill it
//! or set a useful top-N cutoff. Otherwise all streams can open files before
//! any sees the first qualifying rows.
//!
//! Only change the supply of work to an existing shared queue. The scan still applies
//! the predicate and the per-stream limit, and the merge still counts the actual rows.
//! Install after placement, once per execution, just like the queues in `steer`.

mod ordered;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, Statistics};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::intervals::utils::check_support;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::filter_statistics;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion_datasource::file_stream::{FileFeed, SharedWorkSource, WorkObserver};
use lakeserve_common_datafusion::scan::{RowGroupStatistics, parquet_scan, steered};
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};

// Race two files so that a single slow reader does not delay the first rows.
const INITIAL: usize = 2;
// Spark's executeTake grows the next wave by up to four times the work so far.
// Wait for the initial readers together, then grow as each file falls short.
const GROWTH: usize = 4;
// Give the first readers time to decode a compressed page. Hedge once
// with a second pair, then release all work after twice this interval.
const HEAD_START: Duration = Duration::from_millis(6);

#[derive(Debug, Default)]
struct Progress {
    started: Notify,
    finished: AtomicUsize,
    changed: Notify,
}

impl WorkObserver for Progress {
    fn taken(&self, _: &PartitionedFile, queued: usize) {
        if queued == INITIAL - 1 {
            self.started.notify_one();
        }
    }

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
    // Starting the task or preparing the plan can precede the first read.
    progress.started.notified().await;
    let hedge = Instant::now() + HEAD_START;
    let deadline = hedge + HEAD_START;
    let mut sent = INITIAL;
    loop {
        let until = if sent == INITIAL { hedge } else { deadline };
        let elapsed = timeout_at(until, progress.changed.notified())
            .await
            .is_err();
        let done = progress.finished.load(Ordering::Relaxed);
        // A reader reaching its limit stops on its final batch. A finished
        // file (even one pruned whole) instead tells us it fell short.
        // Let both initial readers try before growing on that evidence.
        let wanted = if elapsed {
            if sent != INITIAL {
                break;
            }
            INITIAL * 2
        } else if done >= INITIAL {
            INITIAL + GROWTH * done
        } else {
            continue;
        };
        if wanted - done >= streams || wanted - sent >= remaining.len() {
            break;
        }
        feed.push(remaining.by_ref().take(wanted - sent));
        sent = wanted;
    }
    feed.push(remaining);
    feed.finish();
}

// Planning splits Parquet files into row-group ranges. For an ordinary
// Parquet scan the range's estimates are deliberately kept separate from
// the statistics the reader uses to prune it.
fn unit_statistics(file: &PartitionedFile) -> Option<&Statistics> {
    file.statistics.as_deref().or_else(|| {
        file.extensions
            .get::<RowGroupStatistics>()
            .map(|stats| stats.0.as_ref())
    })
}

/// Find a fetch at the merge and the same fetch in Parquet. A round-robin
/// repartition above the merge can parallelize a final projection (such
/// as a string cast). Never cross a repartition between merge and scan.
fn limited_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<(&FileScanConfig, usize)> {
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
        } else if fetch.is_none()
            && let Some(repartition) = node.downcast_ref::<RepartitionExec>()
            && matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
        {
            node = repartition.input();
        } else {
            break;
        }
    }
    let limit = fetch?;
    let (scan, _) = parquet_scan(node)?;
    (scan.limit == Some(limit)).then_some((scan, limit))
}

/// A simple range that misses the leading file of a sampled group can
/// rule out starting small before we sort the files or estimate counts.
fn misses(
    file: &PartitionedFile,
    column: &Column,
    op: &Operator,
    literal: &Literal,
) -> Option<bool> {
    let bounds = unit_statistics(file)?
        .column_statistics
        .get(column.index())?;
    let lo = bounds.min_value.get_value()?;
    let hi = bounds.max_value.get_value()?;
    let value = literal.value();
    Some(match op {
        Operator::Lt => lo >= value,
        Operator::LtEq => lo > value,
        Operator::Gt => hi <= value,
        Operator::GtEq => hi < value,
        Operator::Eq => value < lo || value > hi,
        _ => false,
    })
}

fn queue(
    ctx: &TaskContext,
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(SharedWorkSource, Option<SpawnedTask<()>>)> {
    let (scan, limit) = limited_scan(plan)?;
    let streams = scan.file_groups.len();
    let options = ctx.session_config().options();
    // On narrow scans racing all readers is often faster. Require room
    // for at least one full wave beyond the initial readers.
    if streams < INITIAL * GROWTH || limit == 0 || limit > options.execution.batch_size.get() {
        return None;
    }
    let schema = scan.file_source.table_schema().table_schema();
    // The optimizer may already have proved the predicate true. Otherwise
    // require a pushed filter we can estimate, never a generic selectivity.
    let predicate = if scan.file_source.filter().is_some() {
        let predicate = scan.file_source.exact_filter()?;
        if !check_support(&predicate, schema) {
            return None;
        }
        Some(predicate)
    } else {
        None
    };
    let sample = scan
        .file_groups
        .iter()
        .filter_map(|g| g.iter().next())
        .take(INITIAL);
    // The row-group extension is local to planning. A worker may receive
    // only the unprojected statistics of the whole scan for these ranges.
    let ranges = sample
        .clone()
        .all(|file| file.range.is_some() && unit_statistics(file).is_none());
    if let Some(predicate) = &predicate
        && let Some(binary) = predicate.downcast_ref::<BinaryExpr>()
        && let Some(column) = binary.left().downcast_ref::<Column>()
        && let Some(literal) = binary.right().downcast_ref::<Literal>()
    {
        if ranges && binary.op() == &Operator::Eq {
            return None;
        }
        if !ranges {
            for file in sample {
                if misses(file, column, binary.op(), literal)? {
                    return None;
                }
            }
        }
    }
    // Equal byte ranges of one file need not contain equal work. Some
    // contain no row group, while a short tail group can win the race
    // against the largest groups. Keep those reads parallel.
    let mut units = scan.file_groups.iter().flat_map(|group| group.iter());
    let first = units.next()?;
    if units.all(|file| file.object_meta.location == first.object_meta.location) {
        return None;
    }
    let columns = predicate.as_ref().map(collect_columns).unwrap_or_default();
    let estimate = |stats: &Statistics| {
        let Some(predicate) = &predicate else {
            return stats.num_rows.get_value().copied();
        };
        if stats.column_statistics.len() != schema.fields().len() {
            return None;
        }
        for column in &columns {
            let bounds = stats.column_statistics.get(column.index())?;
            bounds.min_value.get_value()?;
            bounds.max_value.get_value()?;
        }
        let matched = filter_statistics(schema, stats.clone(), predicate).ok()?;
        matched.num_rows.get_value().copied()
    };
    if ranges {
        // Be conservative without individual bounds. Even charging all
        // estimated misses to a single average range should leave enough
        // rows there to fill the limit. This never prunes a range.
        let stats = scan.statistics();
        let rows = *stats.num_rows.get_value()?;
        let units: usize = scan.file_groups.iter().map(|g| g.len()).sum();
        let misses = rows.saturating_sub(estimate(&stats)?);
        if rows.checked_div(units)?.saturating_sub(misses) <= limit {
            return None;
        }
    }
    // Checking for steering walks all the files. Keep it off the fast
    // path for lookups that the sample or the scan estimate ruled out.
    if steered(scan).is_some() {
        return None;
    }
    let files = scan.shared_file_order(options)?;
    // Both leaders in cost order must look able to fill the limit.
    // Min/max alone can make a rare value in every file look common.
    // Require one leader whose estimated misses, even across a full
    // wave of readers, amount to less than one file. Without individual
    // bounds the scan-wide check above already required this of all units.
    let promising = || {
        let mut covered = false;
        for file in files.iter().take(INITIAL) {
            let stats = unit_statistics(file)?;
            let rows = *stats.num_rows.get_value()?;
            let matched = estimate(stats)?;
            if matched <= limit {
                return Some(false);
            }
            covered |= rows.saturating_sub(matched).saturating_mul(streams) < rows;
        }
        Some(covered)
    };
    if files.len() < INITIAL * GROWTH || (!ranges && promising() != Some(true)) {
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
    let Some((source, task)) = queue(ctx, &plan).or_else(|| ordered::queue(ctx, &plan)) else {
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
    async fn short_files_grow_the_wave_without_resetting_the_deadline() {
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
        tokio::time::advance(HEAD_START).await;
        assert_eq!(source.queued(), 0);
        progress.taken(&PartitionedFile::new("first", 1), INITIAL - 1);
        tokio::task::yield_now().await;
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
        tokio::time::advance(HEAD_START * 2).await;
        task.join_unwind().await.unwrap();
        assert_eq!(source.queued(), 32);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_read_gets_one_extra_pair_before_full_parallelism() {
        let progress = Arc::new(Progress::default());
        let (source, feed) = SharedWorkSource::seeded([], 16, Some(progress.clone()));
        let files = (0..32).map(|i| PartitionedFile::new(format!("{i}"), 1));
        let task = SpawnedTask::spawn(supply(
            Arc::clone(&progress),
            feed,
            files.collect::<Vec<_>>().into_iter(),
            16,
        ));
        progress.taken(&PartitionedFile::new("first", 1), INITIAL - 1);
        tokio::task::yield_now().await;
        tokio::time::advance(HEAD_START + Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(source.queued(), INITIAL);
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

    #[tokio::test(start_paused = true)]
    async fn row_group_ranges_start_small_locally_and_after_worker_encoding() {
        use crate::codec::StageCodec;
        use crate::proto::{decode_remote_physical_plan, encode_remote_physical_plan};

        let (ctx, plan) = scan(&[128; 16], 10, 16).await;
        let (config, _) = parquet_scan(plan.children()[0]).unwrap();
        let mut config = config.clone();
        let mut stats = config.file_groups[0][0]
            .statistics
            .as_deref()
            .unwrap()
            .clone();
        stats.num_rows = Precision::Exact(16 * 128);
        stats.column_statistics[0].max_value = Precision::Exact(2047i64.into());
        for group in &mut config.file_groups {
            let file = &mut group[0];
            let stats = file.statistics.take().unwrap();
            *file = file.clone().with_range(0, file.object_meta.size as i64);
            file.extensions.insert(RowGroupStatistics(stats));
        }
        let ranged = |stats| -> Arc<dyn ExecutionPlan> {
            let scan = FileScanConfigBuilder::from(config.clone())
                .with_statistics(stats)
                .build();
            Arc::new(
                CoalescePartitionsExec::new(DataSourceExec::from_data_source(scan))
                    .with_fetch(Some(10)),
            )
        };
        let on_worker = |plan| {
            let bytes = encode_remote_physical_plan(&StageCodec, plan).unwrap();
            decode_remote_physical_plan(&ctx, &StageCodec, &bytes).unwrap()
        };
        // Losing the local extension in transit must not disable a dense scan.
        // Without it, estimates for the whole table need to be much stronger.
        let local = ranged(Statistics::new_unknown(&plan.schema()));
        let worker = on_worker(ranged(stats.clone()));
        stats.column_statistics[0].min_value = Precision::Exact((-2048i64).into());
        assert!(queue(&ctx, &on_worker(ranged(stats))).is_none());
        assert!(queue(&ctx, &on_worker(Arc::clone(&local))).is_none());
        for plan in [local, worker] {
            let (plan, task) = install(&ctx, plan).unwrap();
            assert!(task.is_some());
            let batches = collect(Arc::clone(&plan), Arc::clone(&ctx)).await.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
            assert!((1..=2).contains(&opened(&plan)));
        }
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
        for (streams, limit) in [(2, 10), (7, 10), (16, 1000), (16, 100_000)] {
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
    async fn byte_ranges_of_one_file_keep_full_concurrency() {
        let (ctx, plan) = scan(&[128; 16], 10, 16).await;
        let (config, _) = parquet_scan(plan.children()[0]).unwrap();
        let mut config = config.clone();
        let file = config.file_groups[0][0].clone();
        let size = file.object_meta.size as i64;
        for (i, group) in config.file_groups.iter_mut().enumerate() {
            let i = i as i64;
            group[0] = file.clone().with_range(i * size / 16, (i + 1) * size / 16);
        }
        let scan = DataSourceExec::from_data_source(config);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(scan).with_fetch(Some(10)));
        let (installed, task) = install(&ctx, Arc::clone(&plan)).unwrap();
        assert!(task.is_none());
        assert!(Arc::ptr_eq(&installed, &plan));
    }

    #[tokio::test]
    async fn broad_bounds_can_hide_a_rare_value_in_every_file() {
        let (ctx, plan) = scan(&[1; 16], 10, 16).await;
        let (config, _) = parquet_scan(plan.children()[0]).unwrap();
        let mut config = config.clone();
        for group in &mut config.file_groups {
            // k >= 0 looks likely to match most of this interval,
            // but a file can have just one nonnegative key.
            let stats = Arc::make_mut(group[0].statistics.as_mut().unwrap());
            stats.column_statistics[0].min_value = Precision::Inexact((-1024i64).into());
            stats.column_statistics[0].max_value = Precision::Inexact(2047i64.into());
        }
        let scan = DataSourceExec::from_data_source(config);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(scan).with_fetch(Some(10)));
        let (source, task) = queue(&ctx, &plan).unwrap();
        assert!(task.is_none());
        assert_eq!(source.queued(), 16);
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

    #[tokio::test(start_paused = true)]
    async fn round_robin_is_safe_only_above_the_merge() {
        let (ctx, plan) = scan(&[128; 16], 10, 8).await;
        let round_robin = |input| -> Arc<dyn ExecutionPlan> {
            Arc::new(RepartitionExec::try_new(input, Partitioning::RoundRobinBatch(8)).unwrap())
        };
        let below: Arc<dyn ExecutionPlan> = Arc::new(
            CoalescePartitionsExec::new(round_robin(Arc::clone(plan.children()[0])))
                .with_fetch(Some(10)),
        );
        assert!(queue(&ctx, &below).is_none());

        // Even if planning proved the predicate true, the remaining
        // Parquet row counts tell us how much work to start.
        let (config, _) = parquet_scan(plan.children()[0]).unwrap();
        let config = FileScanConfigBuilder::from(config.clone())
            .with_source(Arc::new(ParquetSource::new(plan.schema())))
            .build();
        let unfiltered: Arc<dyn ExecutionPlan> = Arc::new(
            CoalescePartitionsExec::new(DataSourceExec::from_data_source(config))
                .with_fetch(Some(10)),
        );
        for input in [plan, unfiltered] {
            let (plan, task) = install(&ctx, round_robin(input)).unwrap();
            assert!(task.is_some());
            let batches = collect(Arc::clone(&plan), Arc::clone(&ctx)).await.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
            assert!((1..=2).contains(&opened(plan.children()[0])));
        }
    }

    #[tokio::test]
    async fn ordered_unlimited_and_pruning_only_scans_are_unchanged() {
        let (ctx, plan) = scan(&[128; 16], 10, 16).await;
        let (config, _) = parquet_scan(plan.children()[0]).unwrap();
        let pruning_only = ParquetSource::new(plan.schema())
            .with_predicate(config.file_source.filter().unwrap())
            .with_pushdown_filters(false);
        for builder in [
            FileScanConfigBuilder::from(config.clone()).with_source(Arc::new(pruning_only)),
            FileScanConfigBuilder::from(config.clone()).with_preserve_order(true),
            FileScanConfigBuilder::from(config.clone()).with_limit(None),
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
