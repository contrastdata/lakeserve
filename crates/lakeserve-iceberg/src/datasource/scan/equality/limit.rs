//! Early stopping for planned index probes before worker placement. An unordered limit
//! can trim a verified selection. An ordered one keeps all possible
//! contenders for the sort, including every tie on the leading key.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use datafusion::common::ScalarValue;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
use futures::{StreamExt, stream};
use lakeserve_common_datafusion::scan::FileBounds;
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::RowSelection;
use tokio::time::Instant;

use super::{EqualityLookup, IcebergScan, ProbeBudget};
use crate::datasource::type_converter::iceberg_field_id;

// Avoid probing a whole snapshot for a small LIMIT. Larger
// requests retain normal parallel planning and scan scheduling.
pub(in crate::datasource::scan) const SMALL_LIMIT: usize = 1024;

pub(in crate::datasource::scan) enum ProbeLimit {
    First(usize),
    // Only skip files that sort strictly after every row of the chosen
    // file. Never truncate a posting list in a sorted query.
    Ordered {
        fetch: usize,
        leader: usize,
        after: Vec<usize>,
    },
}

/// Keep the first n matches without changing file coordinates or expanding
/// a packed mask into all its runs. This only applies after exact filtering.
fn first_matches(selection: &RowSelection, n: usize) -> RowSelection {
    let end = if let Some(mask) = selection.as_mask() {
        mask.find_nth_set_bit_position(0, n)
    } else {
        let mut remaining = n;
        let mut end = 0;
        for run in selection.iter() {
            if !run.skip {
                if run.row_count >= remaining {
                    end += remaining;
                    break;
                }
                remaining -= run.row_count;
            }
            end += run.row_count;
        }
        end
    };
    let prefix =
        RowSelection::from_consecutive_ranges(std::iter::once(0..end), selection.total_row_count());
    selection.intersection(&prefix)
}

impl IcebergScan {
    /// Iceberg's top-N rewrite proves the leading sort key comes from
    /// this scan. Extend its file-bound argument to a file whose number
    /// of qualifying rows can only be known after consulting the index.
    pub(in crate::datasource::scan) fn probe_limit(
        &self,
        files: &[PartitionedFile],
        limit: Option<usize>,
    ) -> Option<ProbeLimit> {
        let Some(order) = &self.top_n else {
            return limit
                .filter(|n| (1..=SMALL_LIMIT).contains(n))
                .map(ProbeLimit::First);
        };
        if limit.is_some() || !(1..=SMALL_LIMIT).contains(&order.fetch) || files.len() < 2 {
            return None;
        }
        let key = self
            .arrow_schema
            .fields()
            .iter()
            .position(|field| iceberg_field_id(field).ok().flatten() == Some(order.field_id))?;
        // Work in the scan column's type. A smaller rank sorts first.
        // Widen before negating to cover the most negative key too.
        let rank = |value: &ScalarValue| {
            let n = match value {
                ScalarValue::Int32(Some(n)) | ScalarValue::Date32(Some(n)) => i128::from(*n),
                ScalarValue::Int64(Some(n))
                | ScalarValue::TimestampMicrosecond(Some(n), _)
                | ScalarValue::TimestampNanosecond(Some(n), _) => i128::from(*n),
                _ => return None,
            };
            Some(if order.descending { -n } else { n })
        };
        let bounds = |file: &PartitionedFile| {
            // The scan retains the manifest's bounds in this extension
            // even though it marks statistics inexact for aggregations.
            // Never use an estimate from a downstream physical plan.
            let column = file
                .extensions
                .get::<FileBounds>()?
                .0
                .column_statistics
                .get(key)?;
            if column.null_count.get_value() != Some(&0) {
                return None;
            }
            let (min, max) = (
                rank(column.min_value.get_value()?)?,
                rank(column.max_value.get_value()?)?,
            );
            let (best, worst) = if order.descending {
                (max, min)
            } else {
                (min, max)
            };
            (best <= worst).then_some((best, worst))
        };
        // Probe the file with the best worst-case key first. If it alone
        // supplies the requested rows, no later file can displace them.
        // Keep ties (including secondary sort keys), overlaps and unknowns.
        let (leader, cutoff) = files
            .iter()
            .enumerate()
            .filter_map(|(i, f)| Some((i, bounds(f)?.1)))
            .min_by_key(|&(_, worst)| worst)?;
        let after: Vec<_> = files
            .iter()
            .enumerate()
            .filter_map(|(i, f)| (bounds(f)?.0 > cutoff).then_some(i))
            .collect();
        (!after.is_empty()).then_some(ProbeLimit::Ordered {
            fetch: order.fetch,
            leader,
            after,
        })
    }
}

impl EqualityLookup {
    /// A slow probe must not block the next wave. Mark the files in place as
    /// probes finish, retaining input order for grouping and limits.
    pub(in crate::datasource::scan) async fn select_files(
        self: &Arc<Self>,
        store: &Arc<dyn ObjectStore>,
        mut files: Vec<PartitionedFile>,
        concurrency: usize,
        deadline: Instant,
        limit: Option<ProbeLimit>,
    ) -> Vec<PartitionedFile> {
        let mut keep = vec![true; files.len()];
        let budget = &Arc::new(ProbeBudget::new(deadline));
        let own_tasks = files.len() > 1;
        let mut probed = None;
        let mut remaining = None;
        if let Some([]) = self.row_residual() {
            match limit {
                Some(ProbeLimit::First(n)) => remaining = Some(n),
                Some(ProbeLimit::Ordered {
                    fetch,
                    leader,
                    after,
                }) => {
                    keep[leader] = self.select(store, &mut files[leader], budget).await;
                    probed = Some(leader);
                    if keep[leader]
                        && !self.needs_recheck.load(Ordering::Relaxed)
                        && let Some(hits) = files[leader].extensions.get::<ParquetRowSelection>()
                        && hits.selection().row_count() >= fetch
                    {
                        self.pruned.add(after.len());
                        for index in after {
                            keep[index] = false;
                        }
                    }
                }
                None => {}
            }
        }
        // Start with a single file. Grow the wave for rare matches. If a
        // lookup fails or needs verification, retain the entire scan and
        // its SQL filter. No masks are shortened until a wave proves enough.
        let mut start = 0;
        while start < files.len() {
            let end = if remaining.is_some() {
                (start * 2 + 1).min(files.len())
            } else {
                files.len()
            };
            let wave = files[start..end]
                .iter_mut()
                .zip(&mut keep[start..end])
                .enumerate()
                .filter_map(|(i, (file, keep))| {
                    (*keep && probed != Some(start + i)).then_some((file, keep))
                });
            stream::iter(wave)
                .for_each_concurrent(concurrency.max(1), |(file, keep)| async move {
                    *keep = if own_tasks {
                        self.probe_on_task(store, file, budget, false).await
                    } else {
                        self.probe_file(store, file, budget, false).await
                    }
                    .is_none();
                })
                .await;
            if self.needs_recheck.load(Ordering::Relaxed) {
                remaining = None;
            }
            if let Some(left) = &mut remaining {
                for i in start..end {
                    if !keep[i] {
                        continue;
                    }
                    let Some(selected) = files[i].extensions.get::<ParquetRowSelection>() else {
                        remaining = None;
                        break;
                    };
                    let n = selected.selection().row_count();
                    if n >= *left {
                        if n > *left {
                            let rows = first_matches(selected.selection(), *left);
                            files[i].extensions.insert(ParquetRowSelection::new(rows));
                            if let Some(stats) = files[i].statistics.take() {
                                files[i].statistics =
                                    Some(Arc::new(Arc::unwrap_or_clone(stats).to_inexact()));
                            }
                        }
                        files.truncate(i + 1);
                        break;
                    }
                    *left -= n;
                }
            }
            start = end;
        }
        let mut keep = keep.into_iter();
        files.retain(|_| keep.next().unwrap_or(true));
        files
    }
}
