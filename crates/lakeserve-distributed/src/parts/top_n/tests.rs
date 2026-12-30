use std::collections::HashMap;

use datafusion::arrow::array::{AsArray, Float64Array, Int64Array, RecordBatch};
use datafusion::arrow::compute::{SortOptions, concat_batches};
use datafusion::arrow::datatypes::{DataType, Float64Type, Int64Type};
use datafusion::config::{ConfigOptions, TableParquetOptions};
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlanProperties, ReplaceChildrenOptions, collect,
};
use lakeserve_common_datafusion::fingerprint::plan_fingerprints;

use super::*;

const ROWS: i64 = 1_600_000;

/// A field of the table's or a file's schema, with an Iceberg field id.
fn field(name: &str, id: u32) -> Field {
    Field::new(name, DataType::Int64, true).with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        id.to_string(),
    )]))
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![field("a", 1), field("b", 2)]))
}

/// Files of [`ROWS`] rows of columns `a` and `b`, in row groups of many pages. In file `i`,
/// `a` is `i * ROWS` plus the row's index if `sorted`, plus the row's index modulo 1000 if
/// not, so that every page holds the file's least value; `b` is the row's index.
async fn context(files: usize, sorted: bool) -> (Arc<TaskContext>, Vec<PartitionedFile>) {
    let store = InMemory::new();
    let mut scanned = vec![];
    for file in 0..files {
        let base = file as i64 * ROWS;
        let a = Int64Array::from_iter_values(
            (0..ROWS).map(|row| base + if sorted { row } else { row % 1_000 }),
        );
        let b = Int64Array::from_iter_values(0..ROWS);
        let batch = RecordBatch::try_new(schema(), vec![Arc::new(a), Arc::new(b)]).unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS as usize / 2))
            .set_data_page_row_count_limit(20_000)
            .set_write_batch_size(20_000)
            .build();
        let mut bytes = vec![];
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let path = Path::from(format!("{file}.parquet"));
        store.put(&path, bytes.into()).await.unwrap();
        let mut part = PartitionedFile::from(store.head(&path).await.unwrap());
        part.statistics = Some(Arc::new(Statistics {
            num_rows: Precision::Inexact(ROWS as usize),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics {
                    null_count: Precision::Inexact(0),
                    min_value: Precision::Inexact(ScalarValue::Int64(Some(base))),
                    max_value: Precision::Inexact(ScalarValue::Int64(Some(base + ROWS - 1))),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics::new_unknown(),
            ],
        }));
        scanned.push(part);
    }
    let ctx = Arc::new(TaskContext::default());
    ctx.runtime_env().register_object_store(
        ObjectStoreUrl::parse("memory://").unwrap().as_ref(),
        Arc::new(store) as Arc<dyn ObjectStore>,
    );
    (ctx, scanned)
}

/// The first `fetch` rows by `a`, descending if `descending`, of a scan of `columns` of
/// `files`, each partition's top-N handing the scan its filter.
fn top_n(
    files: Vec<PartitionedFile>,
    columns: Vec<usize>,
    fetch: usize,
    descending: bool,
) -> Arc<dyn ExecutionPlan> {
    top_n_of(
        ParquetSource::new(schema()),
        files,
        columns,
        fetch,
        descending,
    )
}

/// [`top_n`] through `source`.
fn top_n_of(
    source: ParquetSource,
    files: Vec<PartitionedFile>,
    columns: Vec<usize>,
    fetch: usize,
    descending: bool,
) -> Arc<dyn ExecutionPlan> {
    let source = Arc::new(source);
    let config = FileScanConfigBuilder::new(ObjectStoreUrl::parse("memory://").unwrap(), source)
        .with_file_groups(vec![FileGroup::new(files)])
        .with_projection_indices(Some(columns))
        .unwrap()
        .build();
    let scan = DataSourceExec::from_data_source(config);
    let ordering = LexOrdering::new([PhysicalSortExpr::new(
        Arc::new(Column::new("a", 0)),
        SortOptions::new(descending, false),
    )])
    .unwrap();
    let sort = SortExec::new(ordering.clone(), scan)
        .with_fetch(Some(fetch))
        .with_preserve_partitioning(true);
    Arc::new(SortPreservingMergeExec::new(ordering, Arc::new(sort)).with_fetch(Some(fetch)))
}

/// The scan of `top_n` in parts for `cores` cores.
async fn parted_scan(
    ctx: &TaskContext,
    top_n: &TopNScan,
    cores: usize,
) -> Option<Arc<dyn ExecutionPlan>> {
    let parts = top_n.in_parts(&ctx.runtime_env(), cores, 8).await?;
    let (config, source) = parquet_scan(top_n.scan())?;
    super::super::in_groups(config, source, parts)
}

/// `plan` with its top-N's scan in parts for `cores` cores, the top-N's filter handed to the
/// scan; `None` if the scan stays as planned.
async fn in_parts(
    ctx: &TaskContext,
    plan: &Arc<dyn ExecutionPlan>,
    cores: usize,
) -> Option<Arc<dyn ExecutionPlan>> {
    let [scan] = top_n_scans(plan).unwrap().try_into().ok()?;
    let parted = parted_scan(ctx, &scan, cores).await?;
    let replace = |plan: &Arc<dyn ExecutionPlan>, child| {
        let options = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
        Arc::clone(plan)
            .replace_children(vec![child], options)
            .unwrap()
    };
    let plan = replace(plan, replace(plan.children()[0], parted));
    Some(
        FilterPushdown::new_post_optimization()
            .optimize(plan, &ConfigOptions::default())
            .unwrap(),
    )
}

fn parquet_parts(plan: &Arc<dyn ExecutionPlan>) -> Vec<PartitionedFile> {
    let mut parts = vec![];
    plan.apply(|node| {
        if let Some((config, _)) = parquet_scan(node) {
            parts.extend(
                config
                    .file_groups
                    .iter()
                    .flat_map(|group| group.iter().cloned()),
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    parts
}

fn bound(part: &PartitionedFile, max: bool) -> i64 {
    let statistics = &part.statistics.as_ref().unwrap().column_statistics[0];
    let value = match max {
        false => statistics.min_value.get_value(),
        true => statistics.max_value.get_value(),
    };
    let Some(ScalarValue::Int64(Some(value))) = value else {
        unreachable!("a part of an integer column has bounds of its type: {value:?}");
    };
    *value
}

/// Two files of [`ROWS`] rows of a floating-point `a`, ascending from `i * ROWS` in file
/// `i`, and of `b`, the row's index. Row `nan` of the first file, if any, holds a NaN in `a`.
/// A file whose `bounds` are known carries Iceberg's file bounds, with `a`'s extrema if they
/// are `Some`, as Iceberg gives them where it records no NaN. The source prunes by Parquet
/// bounds only if every file records no NaN, as Iceberg's scan does.
async fn floating_point_context(
    nan: Option<usize>,
    bounds: [Option<bool>; 2],
) -> (Arc<TaskContext>, ParquetSource, Vec<PartitionedFile>) {
    let schema = Arc::new(Schema::new(vec![
        field("a", 1).with_data_type(DataType::Float64),
        field("b", 2),
    ]));
    let (ctx, mut files) = context(2, true).await;
    let store = ctx
        .runtime_env()
        .object_store(ObjectStoreUrl::parse("memory://").unwrap())
        .unwrap();
    for (index, (file, bounds)) in files.iter_mut().zip(bounds).enumerate() {
        let base = (index as i64 * ROWS) as f64;
        let a = Float64Array::from_iter_values((0..ROWS).map(|row| {
            if index == 0 && nan == Some(row as usize) {
                f64::NAN
            } else {
                base + row as f64
            }
        }));
        let b = Int64Array::from_iter_values(0..ROWS);
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(a), Arc::new(b)]).unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS as usize / 2))
            .set_data_page_row_count_limit(20_000)
            .set_write_batch_size(20_000)
            .build();
        let mut bytes = vec![];
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let path = file.object_meta.location.clone();
        store.put(&path, bytes.into()).await.unwrap();
        *file = PartitionedFile::from(store.head(&path).await.unwrap());
        let extrema = |value: f64| match bounds {
            Some(true) => Precision::Inexact(ScalarValue::Float64(Some(value))),
            _ => Precision::Absent,
        };
        let statistics = Arc::new(Statistics {
            num_rows: Precision::Inexact(ROWS as usize),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics {
                    min_value: extrema(base),
                    max_value: extrema(base + (ROWS - 1) as f64),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics::new_unknown(),
            ],
        });
        file.statistics = Some(Arc::clone(&statistics));
        if bounds.is_some() {
            file.extensions.insert(FileBounds(statistics));
        }
    }
    let mut options = TableParquetOptions::default();
    let nan_free = bounds == [Some(true); 2];
    options.global.pruning = nan_free;
    options.global.enable_page_index = nan_free;
    let source = ParquetSource::new(schema).with_table_parquet_options(options);
    (ctx, source, files)
}

#[tokio::test]
async fn floating_point_parts_take_page_bounds_where_the_file_records_no_nan() {
    // Plain Parquet files, and Iceberg files that may hold NaNs, are read whole.
    for bounds in [[None, None], [Some(false), Some(false)]] {
        let (ctx, source, files) = floating_point_context(None, bounds).await;
        let plan = top_n_of(source, files, vec![0, 1], 5, true);
        assert!(in_parts(&ctx, &plan, 2).await.is_none(), "{bounds:?}");
    }
    let (ctx, source, files) = floating_point_context(None, [Some(true), Some(true)]).await;
    let plan = top_n_of(source, files, vec![0, 1], 5, true);
    let parts = parquet_parts(&in_parts(&ctx, &plan, 2).await.unwrap());
    assert!(parts.len() > 2, "{}", parts.len());
    for part in &parts {
        let statistics = &part.statistics.as_ref().unwrap().column_statistics[0];
        assert!(statistics.max_value.is_exact().unwrap());
    }
}

#[tokio::test]
async fn a_nan_in_a_file_without_a_record_of_none_keeps_its_place() {
    // The NaN lies among the first file's least values, in a page whose bounds omit it.
    let (ctx, source, files) =
        floating_point_context(Some(900_000), [Some(false), Some(true)]).await;
    let plan = top_n_of(source, files, vec![0, 1], 3, true);
    let parted = in_parts(&ctx, &plan, 1).await.unwrap();
    let parts = parquet_parts(&parted);
    // Only the parts of the file that records no NaN have bounds of `a`.
    assert!(parts.iter().any(|part| {
        part.statistics.as_ref().unwrap().column_statistics[0]
            .max_value
            .get_value()
            .is_none()
    }));
    let batches = collect(parted, ctx).await.unwrap();
    let a: Vec<f64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Float64Type>()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(a.len(), 3);
    assert!(a[0].is_nan(), "{a:?}");
    assert_eq!(a[1..], [(2 * ROWS - 1) as f64, (2 * ROWS - 2) as f64]);
}

#[test]
fn floating_point_bounds_hold_both_zeros() {
    let (min, max) = signed_zeros(
        ScalarValue::Float64(Some(0.0)),
        ScalarValue::Float64(Some(-0.0)),
    );
    let bits = |value: ScalarValue| match value {
        ScalarValue::Float64(Some(value)) => value.to_bits(),
        value => unreachable!("{value:?}"),
    };
    assert_eq!(bits(min), (-0.0f64).to_bits());
    assert_eq!(bits(max), 0.0f64.to_bits());
    let (min, max) = signed_zeros(
        ScalarValue::Float64(Some(-1.0)),
        ScalarValue::Float64(Some(1.0)),
    );
    assert_eq!(
        (bits(min), bits(max)),
        ((-1.0f64).to_bits(), 1.0f64.to_bits())
    );
}

#[tokio::test]
async fn only_the_matching_global_top_n_may_expand_its_local_sort() {
    let (ctx, files) = context(1, true).await;
    let plan = top_n(files, vec![0, 1], 5, false);
    let local = plan.children()[0];
    let ordering = local.downcast_ref::<SortExec>().unwrap().expr().clone();
    let mismatched =
        Arc::new(SortPreservingMergeExec::new(ordering, Arc::clone(local)).with_fetch(Some(6)))
            as Arc<dyn ExecutionPlan>;
    for (input, parts) in [(local, 8), (&mismatched, 8), (&plan, 1)] {
        let result =
            super::super::scans_in_parts(&ctx.runtime_env(), Arc::clone(input), 2, parts, None)
                .await
                .unwrap();
        assert!(Arc::ptr_eq(input, &result));
    }
    let result = super::super::scans_in_parts(&ctx.runtime_env(), plan, 2, 8, None)
        .await
        .unwrap();
    assert!(parquet_parts(&result).len() > 2);
    let batches = collect(result, ctx).await.unwrap();
    let rows: Vec<i64> = batches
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
    assert_eq!(rows, [0, 1, 2, 3, 4]);
}

#[tokio::test]
async fn parts_carry_the_bounds_of_the_pages_they_read() {
    let (ctx, files) = context(1, true).await;
    let plan = top_n(files, vec![0, 1], 10, false);
    let parted = in_parts(&ctx, &plan, 2).await.unwrap();
    let parts = parquet_parts(&parted);
    assert!(parts.len() > 2, "{}", parts.len());
    for part in &parts {
        let statistics = &part.statistics.as_ref().unwrap().column_statistics[0];
        assert!(statistics.min_value.is_exact().unwrap());
        assert_eq!(statistics.null_count, Precision::Exact(0));
        // Each part's bounds hold its rows and are those of whole pages of them.
        let (min, max) = (bound(part, false), bound(part, true));
        assert!(min <= max && max - min < ROWS / 2, "{min} {max}");
        assert_eq!(min % 20_000, 0);
        assert_eq!(max % 20_000, 19_999);
    }
    // The partitions take the part with the first rows first.
    let first = parts.iter().map(|part| bound(part, false)).min().unwrap();
    assert_eq!(bound(&parts[0], false), first);
}

#[tokio::test]
async fn a_top_n_over_parts_has_the_fingerprint_of_one_over_the_ranges() {
    let (ctx, files) = context(2, true).await;
    let plan = top_n(files, vec![0, 1], 10, false);
    // A server's scans apply the filters handed to them.
    let mut options = ConfigOptions::default();
    options.execution.parquet.pushdown_filters = true;
    let handed = |plan| {
        FilterPushdown::new_post_optimization()
            .optimize(plan, &options)
            .unwrap()
    };
    let [scan] = top_n_scans(&plan).unwrap().try_into().ok().unwrap();
    let parts = parted_scan(&ctx, &scan, 2).await.unwrap();
    assert!(parquet_parts(&parts).len() > 2);
    let recompute = || ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
    let sort = Arc::clone(plan.children()[0]).replace_children(vec![parts], recompute());
    let parted = Arc::clone(&plan).replace_children(vec![sort.unwrap()], recompute());
    let (parted, planned) = (handed(parted.unwrap()), handed(plan));
    // The parts are one way to read the ranges, whichever of them the top-N's filter rules
    // out: the rows that it keeps of them are those of later queries of the same ranges.
    let fingerprint =
        |plan: &Arc<dyn ExecutionPlan>| plan_fingerprints(plan.as_ref(), &options).fingerprint;
    assert!(fingerprint(&parted).is_ok(), "{:?}", fingerprint(&parted));
    assert_eq!(fingerprint(&parted), fingerprint(&planned));
}

#[tokio::test]
async fn parts_of_files_without_statistics_carry_the_bounds_of_their_pages() {
    let (ctx, mut files) = context(1, true).await;
    for file in &mut files {
        file.statistics = None;
    }
    let plan = top_n(files, vec![0, 1], 10, false);
    let parts = parquet_parts(&in_parts(&ctx, &plan, 2).await.unwrap());
    assert!(parts.len() > 2, "{}", parts.len());
    for part in &parts {
        let statistics = &part.statistics.as_ref().unwrap().column_statistics[0];
        assert!(statistics.min_value.is_exact().unwrap());
        assert!(bound(part, true) - bound(part, false) < ROWS / 2);
    }
}

/// A file at `path` whose column `a` holds `rows` values from `min` to `max` and `nulls`
/// nulls, by its metadata; `exact` if its row count is, as a file without deletes' is.
fn bounded_file(
    path: &str,
    min: i64,
    max: i64,
    rows: usize,
    nulls: usize,
    exact: bool,
) -> PartitionedFile {
    let mut file = PartitionedFile::new(path.to_string(), 1_000);
    let statistics = Arc::new(Statistics {
        num_rows: if exact {
            Precision::Exact(rows)
        } else {
            Precision::Inexact(rows)
        },
        total_byte_size: Precision::Absent,
        column_statistics: vec![
            ColumnStatistics {
                null_count: Precision::Inexact(nulls),
                min_value: Precision::Inexact(ScalarValue::Int64(Some(min))),
                max_value: Precision::Inexact(ScalarValue::Int64(Some(max))),
                ..ColumnStatistics::new_unknown()
            },
            ColumnStatistics::new_unknown(),
        ],
    });
    file.statistics = Some(Arc::clone(&statistics));
    file.extensions.insert(FileBounds(statistics));
    file
}

/// The paths of the files the top-N of `plan` reads after it selects them, in the order its
/// one partition takes them; `None` if it reads every file.
fn selected(plan: &Arc<dyn ExecutionPlan>) -> Option<Vec<String>> {
    let [scan] = top_n_scans(plan).unwrap().try_into().ok()?;
    let selected = scan.select_files()?;
    let (config, _) = parquet_scan(selected.scan()).unwrap();
    Some(
        config
            .file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .map(|file| file.object_meta.location.to_string())
            .collect(),
    )
}

#[test]
fn a_top_n_reads_only_the_files_that_may_hold_its_first_rows() {
    // Files of 100 values each, 0..100, 100..200 and so on; the fifth overlaps the fourth.
    let files = || {
        let mut files: Vec<_> = (0..4)
            .map(|i| bounded_file(&format!("{i}.parquet"), i * 100, i * 100 + 99, 100, 0, true))
            .collect();
        files.push(bounded_file("x.parquet", 350, 360, 100, 0, true));
        files
    };
    let paths = |paths: &[&str]| paths.iter().map(ToString::to_string).collect::<Vec<_>>();
    // The last file holds the first 10 rows by `a` descending, at least 300; only the file
    // that overlaps it may hold some of them too.
    let plan = top_n(files(), vec![0, 1], 10, true);
    assert_eq!(selected(&plan), Some(paths(&["3.parquet", "x.parquet"])));
    let plan = top_n(files(), vec![0, 1], 10, false);
    assert_eq!(selected(&plan), Some(paths(&["0.parquet"])));
    // 250 rows take three files, at least 200: the files from 200 and the overlapping one.
    let plan = top_n(files(), vec![0, 1], 250, true);
    assert_eq!(
        selected(&plan),
        Some(paths(&["3.parquet", "x.parquet", "2.parquet"]))
    );
    // Ties at the worst value taken keep their files.
    let mut tied = files();
    tied.push(bounded_file("tie.parquet", 0, 300, 100, 0, true));
    let plan = top_n(tied, vec![0, 1], 10, true);
    assert_eq!(
        selected(&plan),
        Some(paths(&["3.parquet", "x.parquet", "tie.parquet"]))
    );
}

#[test]
fn a_top_n_reads_every_file_unless_its_metadata_proves_some_need_not_be() {
    let paths = |paths: &[&str]| paths.iter().map(ToString::to_string).collect::<Vec<_>>();
    // A file whose deletes leave its row count inexact counts no rows: the next one is taken.
    let files = vec![
        bounded_file("0.parquet", 0, 99, 100, 0, true),
        bounded_file("1.parquet", 100, 199, 100, 0, true),
        bounded_file("2.parquet", 200, 299, 100, 0, false),
    ];
    let plan = top_n(files.clone(), vec![0, 1], 10, true);
    assert_eq!(selected(&plan), Some(paths(&["2.parquet", "1.parquet"])));
    // Nulls are not among the first rows when they sort last, and count for none of them.
    let files = vec![
        bounded_file("0.parquet", 0, 99, 100, 0, true),
        bounded_file("1.parquet", 100, 199, 100, 95, true),
    ];
    let plan = top_n(files.clone(), vec![0, 1], 10, true);
    assert_eq!(selected(&plan), None);
    // Too few rows in all to rule any file out.
    let plan = top_n(files, vec![0, 1], 1_000, true);
    assert_eq!(selected(&plan), None);
    // A filter of the scan's own may drop the taken files' rows.
    let files = vec![
        bounded_file("0.parquet", 0, 99, 100, 0, true),
        bounded_file("1.parquet", 100, 199, 100, 0, true),
    ];
    let predicate: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
        Arc::new(datafusion::physical_expr::expressions::BinaryExpr::new(
            Arc::new(Column::new("b", 1)),
            datafusion::logical_expr::Operator::Gt,
            Arc::new(datafusion::physical_expr::expressions::Literal::new(
                ScalarValue::Int64(Some(5)),
            )),
        ));
    let source = ParquetSource::new(schema()).with_predicate(predicate);
    let plan = top_n_of(source, files, vec![0, 1], 10, true);
    assert_eq!(selected(&plan), None);
}

#[tokio::test]
async fn a_top_n_of_the_files_it_selects_keeps_its_rows() {
    let (ctx, files) = context(4, true).await;
    let files: Vec<PartitionedFile> = files
        .into_iter()
        .map(|mut file| {
            let mut statistics = Statistics::clone(file.statistics.as_ref().unwrap());
            statistics.num_rows = Precision::Exact(ROWS as usize);
            let statistics = Arc::new(statistics);
            file.statistics = Some(Arc::clone(&statistics));
            file.extensions.insert(FileBounds(statistics));
            file
        })
        .collect();
    for descending in [false, true] {
        let plan = || top_n(files.clone(), vec![0, 1], 5, descending);
        let rows = async |plan: Arc<dyn ExecutionPlan>| {
            let schema = plan.schema();
            let batches = collect(plan, Arc::clone(&ctx)).await.unwrap();
            concat_batches(&schema, &batches).unwrap()
        };
        let expected = rows(plan()).await;
        let [scan] = top_n_scans(&plan()).unwrap().try_into().ok().unwrap();
        let selected = scan.select_files().unwrap();
        let (config, _) = parquet_scan(selected.scan()).unwrap();
        assert_eq!(
            config.file_groups.iter().map(FileGroup::len).sum::<usize>(),
            1
        );
        let options = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
        let merge = Arc::clone(&scan.merge);
        let sort = Arc::clone(merge.children()[0])
            .replace_children(vec![Arc::clone(selected.scan())], options)
            .unwrap();
        let plan = merge.replace_children(vec![sort], options).unwrap();
        assert_eq!(rows(plan).await, expected, "descending: {descending}");
    }
}

#[tokio::test]
async fn a_top_n_rules_out_parts_by_their_bounds_and_keeps_its_rows() {
    let (ctx, files) = context(3, true).await;
    for descending in [false, true] {
        // Each plan runs once: its top-N's filter holds what the run saw.
        let plan = || top_n(files.clone(), vec![0, 1], 5, descending);
        let rows = async |plan: &Arc<dyn ExecutionPlan>| {
            let batches = collect(Arc::clone(plan), Arc::clone(&ctx)).await.unwrap();
            concat_batches(&plan.schema(), &batches).unwrap()
        };
        let expected = rows(&plan()).await;
        // On one core, the part with the first rows is read first.
        let parted = in_parts(&ctx, &plan(), 1).await.unwrap();
        assert_eq!(parted.output_partitioning().partition_count(), 1);
        let batch = rows(&parted).await;
        let columns = |batch: &RecordBatch| -> Vec<Vec<i64>> {
            batch
                .columns()
                .iter()
                .map(|column| column.as_primitive::<Int64Type>().values().to_vec())
                .collect()
        };
        assert_eq!(
            columns(&batch),
            columns(&expected),
            "descending: {descending}"
        );
        let values = batch
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();
        let first = if descending { 3 * ROWS - 1 } else { 0 };
        assert_eq!(values[0], first);
        // Every later part was ruled out when opened, before reading a page.
        let pruned: usize = parted.children()[0].children()[0]
            .metrics()
            .unwrap()
            .iter()
            .map(|metric| match metric.value() {
                MetricValue::PruningMetrics {
                    name,
                    pruning_metrics,
                } if name == "files_ranges_pruned_statistics" => pruning_metrics.pruned(),
                _ => 0,
            })
            .sum();
        let parts = parquet_parts(&parted).len();
        assert_eq!(pruned + 1, parts, "descending: {descending}");
    }
}

#[tokio::test]
async fn parts_pay_for_other_columns_or_narrower_bounds() {
    // Ordered by `a` alone and reading only `a`, of which every page holds the least value:
    // parts would spare nothing.
    let (ctx, files) = context(2, false).await;
    assert!(
        in_parts(&ctx, &top_n(files.clone(), vec![0], 10, false), 2)
            .await
            .is_none()
    );
    // Reading `b` as well, a tighter filter spares decoding it.
    assert!(
        in_parts(&ctx, &top_n(files, vec![0, 1], 10, false), 2)
            .await
            .is_some()
    );
    // With `a` in order, parts rule out what their ranges cannot.
    let (ctx, files) = context(2, true).await;
    assert!(
        in_parts(&ctx, &top_n(files, vec![0], 10, false), 2)
            .await
            .is_some()
    );
}

#[tokio::test]
async fn a_file_column_of_another_field_id_has_no_bounds_for_the_table_s() {
    let (ctx, files) = context(1, true).await;
    let store = ctx
        .runtime_env()
        .object_store(ObjectStoreUrl::parse("memory://").unwrap())
        .unwrap();
    let footer = datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata::new(
        store.as_ref(),
        &files[0].object_meta,
    )
    .with_page_index_policy(Some(
        datafusion::parquet::file::metadata::PageIndexPolicy::Optional,
    ))
    .fetch_metadata()
    .await
    .unwrap();
    let rows = vec![(0, std::iter::once(0..10).collect())];
    let row_groups = HashSet::from([0]);
    let pages =
        |field: Field| ColumnPages::of_file(&footer, &Schema::new(vec![field]), &[0], &row_groups);
    assert!(pages(field("a", 1))[0].bounds(&rows).is_some());
    assert!(pages(field("a", 7)).is_empty());
    assert!(pages(field("a", 1).with_data_type(DataType::Utf8)).is_empty());
    // A table column the file does not have.
    assert!(pages(field("c", 3)).is_empty());
}

#[tokio::test]
async fn a_file_column_stored_narrower_has_bounds_in_the_table_s_type() {
    use datafusion::arrow::array::{ArrayRef, Decimal128Array, Int32Array, StringArray};
    use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
    use datafusion::parquet::file::metadata::PageIndexPolicy;
    // As Snowflake writes an Iceberg table: `NUMBER` keys of `decimal(38, 0)` in the fewest
    // digits their values take, after a column the table places later, under other names.
    let with_id = |field: Field, id: u32| {
        field.with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]))
    };
    let comment: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..1_000).map(|i| format!("a comment longer than sixteen bytes {i}")),
    ));
    let key: ArrayRef = Arc::new(
        Decimal128Array::from_iter_values(1_000..2_000)
            .with_precision_and_scale(8, 0)
            .unwrap(),
    );
    let count: ArrayRef = Arc::new(Int32Array::from_iter_values(0..1_000));
    let schema = Arc::new(Schema::new(vec![
        with_id(Field::new("O_COMMENT", DataType::Utf8, false), 9),
        with_id(Field::new("O_ORDERKEY", key.data_type().clone(), false), 1),
        with_id(Field::new("O_COUNT", DataType::Int32, false), 2),
    ]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![comment, key, count]).unwrap();
    let mut bytes = vec![];
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let store = InMemory::new();
    let path = Path::from("snowflake.parquet");
    store.put(&path, bytes.into()).await.unwrap();
    let object = store.head(&path).await.unwrap();
    let footer = DFParquetMetadata::new(&store, &object)
        .with_page_index_policy(Some(PageIndexPolicy::Optional))
        .fetch_metadata()
        .await
        .unwrap();
    let rows = vec![(0, std::iter::once(0..1_000).collect())];
    let row_groups = HashSet::from([0]);
    let bounds = |field: Field| {
        let pages = ColumnPages::of_file(&footer, &Schema::new(vec![field]), &[0], &row_groups);
        let statistics = pages.first()?.bounds(&rows)?;
        Some((
            statistics.min_value.get_value()?.clone(),
            statistics.max_value.get_value()?.clone(),
        ))
    };
    let key = with_id(
        Field::new("o_orderkey", DataType::Decimal128(38, 0), false),
        1,
    );
    assert_eq!(
        bounds(key),
        Some((
            ScalarValue::Decimal128(Some(1_000), 38, 0),
            ScalarValue::Decimal128(Some(1_999), 38, 0)
        ))
    );
    let count = with_id(Field::new("o_count", DataType::Int64, false), 2);
    assert_eq!(
        bounds(count),
        Some((ScalarValue::Int64(Some(0)), ScalarValue::Int64(Some(999))))
    );
    // Narrowing, or a cast that need not keep the order, gives no bounds.
    let narrower = with_id(
        Field::new("o_orderkey", DataType::Decimal128(4, 0), false),
        1,
    );
    assert_eq!(bounds(narrower), None);
    let text = with_id(Field::new("o_count", DataType::Utf8, false), 2);
    assert_eq!(bounds(text), None);
}
