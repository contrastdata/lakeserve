//! Keep locality already present in an Iceberg input when writing an unpartitioned copy.
//! Group whole source files into writers by file bounds. This reads no rows or extra metadata.

use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning, replace_children_if_necessary};
use datafusion_common::{Result, ScalarValue};
use datafusion_datasource::PartitionedFile;
use lakeserve_common_datafusion::scan::{FileBounds, parquet_scan, scan_table};
use lakeserve_physical_plan::coalesce::CoalesceExec;

/// Apply only to whole-column, whole-input copies (allow renaming) with no distribution
/// contract. Filters, joins, limits, repartitions or expressions retain their normal plans.
pub(super) fn group_scan(
    input: &Arc<dyn ExecutionPlan>,
    writers: usize,
    cores: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some((scan, _)) = parquet_scan(input) {
        if scan.file_source.filter().is_some()
            || scan_table(scan).is_none()
            || scan.file_source.projection().is_some_and(|p| {
                !p.iter().enumerate().all(|(i, expr)| {
                    expr.expr
                        .downcast_ref::<Column>()
                        .is_some_and(|c| c.index() == i)
                })
            })
            || scan.limit.is_some()
            || scan.preserve_order
            || !scan.output_ordering.is_empty()
            || scan.output_partitioning.is_some()
            || scan.file_schema().fields().len() != input.schema().fields().len()
        {
            return Ok(None);
        }
        let files: Vec<_> = scan.file_groups.iter().flat_map(FileGroup::iter).collect();
        let Some(groups) = locality_groups(&files, writers) else {
            return Ok(None);
        };
        // CoalesceExec starts its inputs concurrently with a bounded two-batch buffer, then
        // drains them in partition order. Preserve that scan concurrency for small writer counts
        // while keeping all of a writer's files contiguous in the chosen key.
        let lanes = (cores.min(files.len()) / writers).max(1);
        // A small count of large files in one interval must not cut read concurrency for
        // every other writer. The stock scan can instead subdivide input row groups.
        if groups.iter().any(|group| group.len() < lanes) {
            return Ok(None);
        }
        let groups = if lanes == 1 {
            groups
        } else {
            groups
                .into_iter()
                .flat_map(|group| {
                    let mut files = group.into_inner().into_iter();
                    (0..lanes).map(move |lane| {
                        let count = files.len() / (lanes - lane);
                        FileGroup::new(files.by_ref().take(count).collect())
                    })
                })
                .collect()
        };
        let tasks = groups.len();
        let scan = FileScanConfigBuilder::from(scan.clone())
            .with_file_groups(groups)
            // Keep optimizers and runtime work stealing from redistributing these files.
            // UnknownPartitioning declares only a task count, never SQL column ordering.
            .with_output_partitioning(Some(Partitioning::UnknownPartitioning(tasks)))
            .with_preserve_order(true)
            .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
        return Ok(Some(if lanes == 1 {
            scan
        } else {
            Arc::new(CoalesceExec::new(scan, writers))
        }));
    }
    if let Some(project) = input.downcast_ref::<ProjectionExec>() {
        if project.expr().len() != project.input().schema().fields().len()
            || !project.expr().iter().enumerate().all(|(i, p)| {
                p.expr
                    .downcast_ref::<Column>()
                    .is_some_and(|c| c.index() == i)
            })
        {
            return Ok(None);
        }
    } else if !input.is::<CooperativeExec>() {
        return Ok(None);
    }
    let children = input.children();
    let [child] = children.as_slice() else {
        return Ok(None);
    };
    group_scan(child, writers, cores)?
        .map(|child| replace_children_if_necessary(Arc::clone(input), vec![child]))
        .transpose()
}

type Bounds<'a> = (&'a ScalarValue, &'a ScalarValue);

fn bounds(file: &PartitionedFile, col: usize) -> Option<Bounds<'_>> {
    let stat = file
        .extensions
        .get::<FileBounds>()?
        .0
        .column_statistics
        .get(col)?;
    let lo = stat.min_value.get_value()?;
    let hi = stat.max_value.get_value()?;
    (!lo.is_null() && !hi.is_null() && lo <= hi).then_some((lo, hi))
}

/// Pairwise separation counts how often one file can be ruled out for *any* point in another.
/// Score it in O(F log F), summing the number of upper bounds strictly below each lower bound.
fn separated(bounds: &[Bounds<'_>]) -> Option<u128> {
    let typ = bounds.first()?.0.data_type();
    if !matches!(
        typ,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::LargeUtf8
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    ) || bounds
        .iter()
        .any(|(l, h)| l.data_type() != typ || h.data_type() != typ)
    {
        return None;
    }
    let mut highs = bounds.iter().map(|b| b.1).collect::<Vec<_>>();
    highs.sort_unstable_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
    let pairs = bounds
        .iter()
        .map(|(lo, _)| highs.partition_point(|hi| hi < lo) as u128)
        .sum::<u128>();
    let count = bounds.len() as u128;
    // Require three in four file pairs to have disjoint bounds.
    (pairs * 8 >= 3 * count * (count - 1)).then_some(pairs)
}

fn locality_groups(files: &[&PartitionedFile], writers: usize) -> Option<Vec<FileGroup>> {
    if writers < 2 || files.len() < writers || files.iter().any(|f| f.range.is_some()) {
        return None;
    }
    let n = files.len();
    let total = files
        .iter()
        .map(|f| u128::from(f.object_meta.size))
        .sum::<u128>();
    let largest = files.iter().map(|f| u128::from(f.object_meta.size)).max()?;
    // Oversized files benefit from row-group splitting. Require room for at least two
    // typical work units per writer and bound the cost of keeping each file intact.
    if total == 0 || largest * writers as u128 * 2 > total {
        return None;
    }
    let columns = files[0]
        .extensions
        .get::<FileBounds>()?
        .0
        .column_statistics
        .len();
    // Choose a candidate on a bounded sample, then validate it across *every* file.
    let stride = n.div_ceil(256);
    let mut best = None;
    for col in 0..columns {
        let sample = files
            .iter()
            .step_by(stride)
            .map(|f| bounds(f, col))
            .collect::<Option<Vec<_>>>();
        if let Some(score) = sample.as_deref().and_then(separated)
            && best.is_none_or(|(previous, _)| score > previous)
        {
            best = Some((score, col));
        }
    }
    let (_, col) = best?;
    let all = files
        .iter()
        .map(|f| bounds(f, col))
        .collect::<Option<Vec<_>>>()?;
    separated(&all)?;
    let mut indices = (0..n).collect::<Vec<_>>();
    indices.sort_unstable_by(|&a, &b| {
        all[a]
            .partial_cmp(&all[b])
            .unwrap_or(Ordering::Equal)
            .then_with(|| {
                files[a]
                    .object_meta
                    .location
                    .cmp(&files[b].object_meta.location)
            })
    });
    let mut groups = vec![Vec::new(); writers];
    let mut loads = vec![0u128; writers];
    let mut prior = 0u128;
    for i in indices {
        let size = u128::from(files[i].object_meta.size);
        let writer = (((prior + size / 2) * writers as u128 / total) as usize).min(writers - 1);
        groups[writer].push(files[i].clone());
        loads[writer] += size;
        prior += size;
    }
    // A contiguous grouping must also deliver a reasonably balanced write.
    if loads
        .iter()
        .any(|&load| load == 0 || load * writers as u128 * 4 > total * 5)
    {
        return None;
    }
    Some(groups.into_iter().map(FileGroup::new).collect())
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::datasource::physical_plan::ParquetSource;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::expressions::lit;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion_common::stats::Precision;
    use datafusion_common::{ColumnStatistics, Statistics};
    use lakeserve_common_datafusion::scan::ScanTable;

    use super::*;

    fn file(name: &str, lo: i64, hi: i64, bytes: u64) -> PartitionedFile {
        let col = ColumnStatistics {
            min_value: Precision::Inexact(ScalarValue::Int64(Some(lo))),
            max_value: Precision::Inexact(ScalarValue::Int64(Some(hi))),
            ..ColumnStatistics::new_unknown()
        };
        PartitionedFile::new(name, bytes).with_extension(FileBounds(Arc::new(Statistics {
            column_statistics: vec![col],
            ..Statistics::default()
        })))
    }

    #[test]
    fn groups_by_bounds_across_unrelated_files_and_manifest_order() {
        let files = [
            file("c", 20, 29, 1),
            file("d", 0, 9, 1),
            file("a", 30, 39, 1),
            file("b", 10, 19, 1),
        ];
        let groups = locality_groups(&files.iter().collect::<Vec<_>>(), 2)
            .expect("disjoint equally sized files");
        let names: Vec<Vec<_>> = groups
            .iter()
            .map(|g| g.iter().map(|f| f.object_meta.location.as_ref()).collect())
            .collect();
        assert_eq!(names, vec![vec!["d", "b"], vec!["c", "a"]]);
    }

    #[test]
    fn only_regroups_unfiltered_whole_table_scans_without_an_order_or_limit() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let source = ParquetSource::new(schema);
        let table = ScanTable {
            table: Arc::from("iceberg-uuid"),
            snapshot: 1,
            rows: Some(80),
        };
        let files = (0..8)
            .rev()
            .map(|i| file(&format!("f{i}"), i, i, 1).with_extension(table.clone()))
            .collect::<Vec<_>>();
        let config = |source: ParquetSource| {
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_groups(vec![FileGroup::new(files.clone())])
        };
        let base: Arc<dyn ExecutionPlan> =
            DataSourceExec::from_data_source(config(source.clone()).build());
        let grouped = group_scan(&base, 2, 2)?.expect("eligible copy");
        let (new_scan, _) = parquet_scan(&grouped).expect("Parquet scan");
        assert!(new_scan.preserve_order);
        assert_eq!(
            new_scan
                .file_groups
                .iter()
                .map(|g| g.len())
                .collect::<Vec<_>>(),
            [4, 4]
        );
        let parallel = group_scan(&base, 2, 6)?.expect("eligible parallel copy");
        let writers = parallel
            .downcast_ref::<CoalesceExec>()
            .expect("two writers");
        assert_eq!(writers.output_partitions(), 2);
        let (parallel_scan, _) = parquet_scan(writers.input()).expect("Parquet scan");
        assert_eq!(parallel_scan.file_groups.len(), 6);
        let (writer_inputs, rest) = parallel_scan.file_groups.as_chunks::<3>();
        assert!(rest.is_empty());
        let per_writer = writer_inputs
            .iter()
            .map(|tasks| {
                tasks
                    .iter()
                    .flat_map(FileGroup::iter)
                    .map(|f| f.object_meta.location.as_ref())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            per_writer,
            [vec!["f0", "f1", "f2", "f3"], vec!["f4", "f5", "f6", "f7"]]
        );
        // Two equally weighted ranges, with 32 one-byte files in the first and four
        // eight-byte files in the second. Keep the stock scan's parallelism.
        let skewed = (0..36)
            .map(|i| {
                file(&format!("s{i}"), i, i, if i < 32 { 1 } else { 8 })
                    .with_extension(table.clone())
            })
            .collect();
        let skewed: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
            config(source.clone())
                .with_file_groups(vec![FileGroup::new(skewed)])
                .build(),
        );
        assert!(group_scan(&skewed, 2, 32)?.is_none());
        let key = PhysicalSortExpr::new_default(Arc::new(Column::new("k", 0)));
        let ordered = LexOrdering::new([key]).expect("nonempty ordering");
        for excluded in [
            config(source.with_predicate(lit(true))),
            config(source.clone()).with_limit(Some(10)),
            config(source.clone()).with_output_ordering(vec![ordered]),
            config(source.clone()).with_preserve_order(true),
            config(source.clone())
                .with_output_partitioning(Some(Partitioning::UnknownPartitioning(1))),
            config(source).with_file_groups(vec![FileGroup::new(
                (0..8)
                    .map(|i| file(&format!("plain{i}"), i, i, 1))
                    .collect(),
            )]),
        ] {
            let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(excluded.build());
            assert!(group_scan(&plan, 2, 8)?.is_none());
        }
        let key: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(Column::new("k", 0));
        for expressions in [
            vec![(Arc::clone(&key), "k".to_string())],
            vec![(key, "k".to_string()), (lit(1i64), "v".to_string())],
        ] {
            let projection: Arc<dyn ExecutionPlan> =
                Arc::new(ProjectionExec::try_new(expressions, Arc::clone(&base))?);
            assert!(group_scan(&projection, 2, 8)?.is_none());
        }
        Ok(())
    }

    #[test]
    fn declines_overlap_missing_bounds_and_skew() {
        let same = file("a", 0, 99, 1);
        assert!(locality_groups(&[&same; 8], 2).is_none());
        let files = (0..8)
            .map(|i| file(&format!("f{i}"), i, i, 1))
            .collect::<Vec<_>>();
        let mut refs = files.iter().collect::<Vec<_>>();
        let missing = PartitionedFile::new("missing", 1);
        refs[0] = &missing;
        assert!(locality_groups(&refs, 2).is_none());
        let huge = file("large", 0, 0, 1000);
        refs[0] = &huge;
        assert!(locality_groups(&refs, 2).is_none());
    }
}
