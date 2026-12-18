//! Start a filtered top-N on the row groups likeliest to set a useful cutoff.
//! All ranges still go to Parquet. Only the existing dynamic filter may prune them.

use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_datasource::file_stream::SharedWorkSource;
use lakeserve_common_datafusion::scan::{
    ParquetScanMetadata, RequiredRowSelection, file_metadata_cache_for,
};
use lakeserve_common_datafusion::session::parallelism::{Parallelism, session_topology};
use lakeserve_common_datafusion::session::topology::Deployment;

use super::Progress;
use crate::runner::RowGroupBounds;

const MIN_READERS: usize = 8;

/// A top-N has to finish the scan, even when its heap fills immediately.
/// Race a fraction of the readers to establish the shared cutoff. As soon
/// as any range finishes (even if pruned or empty), allow full parallelism.
/// Waiting for a full heap instead could stall on a selective predicate.
pub(super) fn queue(
    ctx: &TaskContext,
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(SharedWorkSource, Option<SpawnedTask<()>>)> {
    let (files, streams) = ordered_files(ctx, plan)?;
    // A bounded file with many index hits can set the cutoff on its own.
    // For ordinary row groups race more readers against an empty range.
    let minimum = if files.first()?.extensions.contains::<RequiredRowSelection>() {
        1
    } else {
        MIN_READERS
    };
    let initial = streams.div_ceil(8).max(minimum);
    let progress = Arc::new(Progress::default());
    let mut files = files.into_iter();
    let (source, feed) = SharedWorkSource::seeded(
        files.by_ref().take(initial),
        streams,
        Some(progress.clone()),
    );
    let task = SpawnedTask::spawn(async move {
        progress.changed.notified().await;
        feed.push(files);
        feed.finish();
    });
    Some((source, Some(task)))
}

/// Use only bounds already available to this reader. Never open a file to
/// estimate how many rows will survive the filter.
fn ordered_files(
    ctx: &TaskContext,
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(Vec<PartitionedFile>, usize)> {
    let config = ctx.session_config();
    let crate::parts::FilteredTopN {
        config: scan,
        column,
        descending,
        fetch,
        indexed,
    } = crate::parts::filtered_top_n(plan, config.options().execution.batch_size.get())?;
    let streams = scan.file_groups.len();
    if streams < 2 {
        return None;
    }
    if indexed {
        let files = scan.shared_file_order(config.options())?;
        return indexed_files(files, column, descending, fetch).map(|files| (files, streams));
    }
    if streams <= MIN_READERS
        || scan.object_store_url != ObjectStoreUrl::local_filesystem()
        || config.get_extension::<Parallelism>()?.is_set()
        || session_topology(config)?.deployment() != Deployment::SingleProcess
    {
        return None;
    }
    let files = scan.shared_file_order(config.options())?;
    if files.len() < streams {
        return None;
    }
    let cache = file_metadata_cache_for(&ctx.runtime_env().cache_manager, &scan.object_store_url);
    let mut bounds = RowGroupBounds::new(cache.as_ref());
    let mut keyed = Vec::with_capacity(files.len());
    for file in files {
        let meta = file.extensions.get::<ParquetScanMetadata>()?;
        // Row-group planning sets a positive scan cost. This also ensures
        // that a range pruned whole reports its completion to the queue.
        if file.scan_cost() == 0 {
            return None;
        }
        let range = file.range.as_ref()?;
        let index = meta
            .row_groups
            .binary_search_by_key(&range.start, |g| g.offset)
            .ok()?;
        if meta
            .row_groups
            .get(index + 1)
            .is_some_and(|g| g.offset < range.end)
        {
            return None;
        }
        let values = bounds.for_column(scan, &file, column, meta.row_groups.len())?;
        let (lo, hi) = values.get(index)?;
        if lo.is_null() || hi.is_null() || lo > hi {
            return None;
        }
        let (best, worst) = if descending { (hi, lo) } else { (lo, hi) };
        keyed.push((best.clone(), worst.clone(), file));
    }
    order(keyed, descending).map(|files| (files, streams))
}

/// An exact posting still has to pass the remaining SQL filter. Give the
/// best file a chance to tighten the dynamic filter before every stream
/// starts I/O, but only for well separated files with plenty of candidates.
/// A split can have fewer hits than its whole file. These counts only
/// influence scheduling. Even a fully rejected split releases the rest.
fn indexed_files(
    files: Vec<PartitionedFile>,
    column: usize,
    descending: bool,
    fetch: usize,
) -> Option<Vec<PartitionedFile>> {
    let mut keyed = Vec::with_capacity(files.len());
    for file in files {
        if file.scan_cost() == 0 {
            return None;
        }
        let stats = file.statistics.as_ref()?.column_statistics.get(column)?;
        let lo = stats.min_value.get_value()?;
        let hi = stats.max_value.get_value()?;
        if lo.is_null() || hi.is_null() || lo > hi {
            return None;
        }
        let (best, worst) = if descending { (hi, lo) } else { (lo, hi) };
        keyed.push((best.clone(), worst.clone(), file));
    }
    let files = order(keyed, descending)?;
    let hits = files
        .first()?
        .extensions
        .get::<ParquetRowSelection>()?
        .selection()
        .row_count();
    (hits >= fetch.saturating_mul(files.len())).then_some(files)
}

fn order(
    mut ranges: Vec<(ScalarValue, ScalarValue, PartitionedFile)>,
    descending: bool,
) -> Option<Vec<PartitionedFile>> {
    let before = |a: &ScalarValue, b: &ScalarValue| if descending { a > b } else { a < b };
    // A filter might reject even the best group. Use its far end only
    // to judge opportunity, never as a predicate.
    let end = ranges
        .iter()
        .map(|(_, worst, _)| worst)
        .reduce(|a, b| if before(a, b) { a } else { b })?;
    if ranges
        .iter()
        .filter(|(best, _, _)| before(end, best))
        .count()
        < ranges.len().div_ceil(2)
    {
        return None;
    }
    ranges.sort_by(|(a, _, _), (b, _, _)| {
        if descending {
            b.partial_cmp(a)
        } else {
            a.partial_cmp(b)
        }
        .unwrap_or(std::cmp::Ordering::Equal)
    });
    Some(ranges.into_iter().map(|(_, _, file)| file).collect())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
