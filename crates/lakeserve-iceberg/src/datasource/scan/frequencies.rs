//! How often a scan's table holds the values that its filters compare columns with, from the
//! frequent items sketches that `compute_table_stats` writes to the table's statistics file, and
//! how the snapshot's files hold those values, for filter estimates, as PostgreSQL estimates
//! equalities from a column's most common values. The table's metadata does not list the
//! sketches; the footer of the statistics file does.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use datafusion::prelude::{col, lit};
use datasketches::frequencies::{ErrorType, FrequentItemsSketch};
use lakeserve_common_datafusion::scan::{ColumnFrequencies, FileRows, ValueFrequencies};
use lakeserve_function::aggregate::iceberg_frequent_items::{ValueBytes, decode};
use lakeserve_function::scalar::spark_string_cast::SparkStringCast;
use url::Url;

use super::IcebergScan;
use super::snapshot_files::SnapshotFiles;
use super::statistics::snapshot_statistics_file;
use super::value_index::BoundsIndex;
use crate::cache::IcebergMetadataCache;
use crate::datasource::predicate::Predicate;
use crate::datasource::type_converter::iceberg_field_id;
use crate::io::StoreContext;
use crate::operations::statistics_file::{FREQUENT_ITEMS_BLOB, read_statistics_blobs};
use crate::spec::types::Type;
use crate::spec::types::values::Literal;
use crate::spec::{TableMetadata, Transform};
use crate::utils::conversions::to_scalar;
use crate::utils::get_object_store_from_session;

/// The most bytes an index of a column's bounds takes for a snapshot to keep it.
const MAX_INDEX_BYTES: usize = 8 << 20;

/// The frequent items sketches of a statistics file, by the field ID of their column.
pub(crate) type FrequentItems = HashMap<i32, ColumnSketch>;

/// Values of a column with the rows of a table that hold each.
pub(crate) type ColumnValues = Arc<[(ScalarValue, f64)]>;

/// The frequent items sketches of a snapshot's columns, with the snapshot's rows for each row the
/// statistics were taken of, and the values of those columns that planning asked for, decoded
/// once for every copy of the scan.
#[derive(Debug)]
pub(crate) struct FrequentColumns {
    sketches: Arc<FrequentItems>,
    scale: f64,
    decoded: std::sync::Mutex<HashMap<i32, Option<ColumnValues>>>,
}

/// A frequent items sketch of a column, and every how many values it counted one.
#[derive(Debug)]
pub(crate) struct ColumnSketch {
    pub sketch: FrequentItemsSketch<ValueBytes>,
    pub stride: u64,
}

/// The statistics file of a snapshot, which may hold frequent items sketches.
#[derive(Debug, Clone)]
pub(super) struct FrequencyStatistics {
    path: String,
    file_size: u64,
    footer_size: u64,
    /// The rows of the snapshot the statistics were taken of.
    rows: u64,
    /// The fields whose sketches the table's metadata lists for the file.
    fields: std::collections::HashSet<i32>,
}

impl FrequencyStatistics {
    /// The statistics file of the snapshot, or of its nearest ancestor with one.
    pub(super) fn of(metadata: &TableMetadata, snapshot_id: i64) -> Option<Self> {
        let file = snapshot_statistics_file(metadata, snapshot_id)?;
        let rows = metadata
            .snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id == file.snapshot_id)?
            .summary
            .additional_properties
            .get("total-records")?
            .parse()
            .ok()?;
        Some(Self {
            path: file.statistics_path.clone(),
            file_size: u64::try_from(file.file_size_in_bytes).ok()?,
            footer_size: u64::try_from(file.file_footer_size_in_bytes).ok()?,
            rows,
            fields: file
                .blob_metadata
                .iter()
                .flat_map(|blob| blob.fields.iter().copied())
                .collect(),
        })
    }
}

impl IcebergScan {
    /// Reads the frequent items sketches of the snapshot's columns from its statistics file, if it
    /// has one, for [`IcebergScan::column_frequent_values`]: the values that each holds most
    /// often, which estimates of joins take where a few keys hold many of a table's rows. The
    /// metadata cache keeps them for the queries after. Statistics that cannot be read leave the
    /// scan without them.
    pub(crate) async fn load_frequent_values(&mut self, session: &dyn Session) {
        let Some(statistics) = self.frequency_statistics.clone() else {
            return;
        };
        let sketches = async {
            let cache = self.metadata_cache(session).ok()?;
            if let Some(sketches) = cache.frequent_items(&statistics.path) {
                return Some(sketches);
            }
            let url = Url::parse(&self.table_uri).ok()?;
            let store = get_object_store_from_session(session, &url).ok()?;
            let store_ctx = StoreContext::new(store, &url).ok()?;
            match read_frequent_items(&store_ctx, &statistics).await {
                Ok(sketches) => {
                    let sketches = Arc::new(sketches);
                    cache.insert_frequent_items(statistics.path.clone(), Arc::clone(&sketches));
                    Some(sketches)
                }
                Err(error) => {
                    log::warn!(
                        "cannot read the frequent values in {}: {error}",
                        statistics.path
                    );
                    None
                }
            }
        }
        .await;
        let Some(sketches) = sketches else {
            return;
        };
        let Some(table_rows) = self
            .snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.summary.additional_properties.get("total-records"))
            .and_then(|rows| rows.parse::<u64>().ok())
        else {
            return;
        };
        // The snapshot's rows may since have outgrown those the statistics were taken of.
        let scale = table_rows as f64 / statistics.rows.max(1) as f64;
        self.frequent_items = Some(Arc::new(FrequentColumns {
            sketches,
            scale,
            decoded: Default::default(),
        }));
    }

    /// The values of column `name` of the snapshot that its statistics count among the most
    /// frequent, with the rows of the snapshot that hold each, once
    /// [`IcebergScan::load_frequent_values`] read their sketch.
    pub fn column_frequent_values(&self, name: &str) -> Option<ColumnValues> {
        let columns = self.frequent_items.as_ref()?;
        let field = self.arrow_schema.field_with_name(name).ok()?;
        let field_id = iceberg_field_id(field).ok().flatten()?;
        if let Ok(decoded) = columns.decoded.lock()
            && let Some(values) = decoded.get(&field_id)
        {
            return values.clone();
        }
        let values = self.decode_frequent_values(columns, field_id);
        if let Ok(mut decoded) = columns.decoded.lock() {
            decoded.insert(field_id, values.clone());
        }
        values
    }

    /// The frequent values of field `field_id` that `columns` count, with the rows of the
    /// snapshot that hold each by the sketch's estimates: it counted every `stride`-th value.
    fn decode_frequent_values(
        &self,
        columns: &FrequentColumns,
        field_id: i32,
    ) -> Option<ColumnValues> {
        let ColumnSketch { sketch, stride } = columns.sketches.get(&field_id)?;
        let name = &self.schema.field_by_id(field_id)?.name;
        let frequent = self
            .frequent_values(field_id, name, sketch, true)?
            .into_iter()
            .filter(|(value, _)| !value.is_null())
            .map(|(value, count)| (value, count as f64 * *stride as f64 * columns.scale))
            .collect::<Arc<[_]>>();
        (!frequent.is_empty()).then_some(frequent)
    }

    /// The snapshot frequencies for a logical predicate even when manifest
    /// bounds prove it for every file and the Parquet scan drops it.
    pub async fn filter_value_frequencies(
        &self,
        session: &dyn Session,
        filters: &[Expr],
    ) -> Option<Arc<ValueFrequencies>> {
        self.frequency_statistics.as_ref()?;
        let url = Url::parse(&self.table_uri).ok()?;
        let store = get_object_store_from_session(session, &url).ok()?;
        let store_ctx = StoreContext::new(store, &url).ok()?;
        let cache = self.metadata_cache(session).ok()?;
        self.value_frequencies(filters, &cache, &store_ctx).await
    }

    /// How often the table holds the values that `filters` compare columns with for equality, and
    /// how the snapshot's files hold them, if the table's statistics count the columns' values.
    /// Statistics that cannot be read leave the filters to estimates without them.
    pub(super) async fn value_frequencies(
        &self,
        filters: &[Expr],
        cache: &IcebergMetadataCache,
        store_ctx: &StoreContext,
    ) -> Option<Arc<ValueFrequencies>> {
        let statistics = self.frequency_statistics.as_deref()?;
        let compared = compared_values(filters)
            .into_iter()
            .filter_map(|(name, values)| {
                let field = self.arrow_schema.field_with_name(&name).ok()?;
                let field_id = iceberg_field_id(field).ok().flatten()?;
                // The values as the column holds them, as the counts are.
                let values = values
                    .iter()
                    .filter_map(|value| value.cast_to(field.data_type()).ok())
                    .collect::<Vec<_>>();
                Some((name, field_id, values))
            })
            .collect::<Vec<_>>();
        if compared.is_empty() {
            return None;
        }
        let sketches = match cache.frequent_items(&statistics.path) {
            Some(sketches) => sketches,
            None => match read_frequent_items(store_ctx, statistics).await {
                Ok(sketches) => {
                    let sketches = Arc::new(sketches);
                    cache.insert_frequent_items(statistics.path.clone(), Arc::clone(&sketches));
                    sketches
                }
                Err(error) => {
                    log::warn!(
                        "cannot read the frequent values in {}: {error}",
                        statistics.path
                    );
                    return None;
                }
            },
        };
        let table_rows = self
            .snapshot
            .as_ref()?
            .summary
            .additional_properties
            .get("total-records")?
            .parse()
            .ok()?;
        let mut columns = Vec::with_capacity(compared.len());
        for (name, field_id, values) in compared {
            let Some(ColumnSketch { sketch, stride }) = sketches.get(&field_id) else {
                continue;
            };
            let Some(frequent) = self.frequent_values(field_id, &name, sketch, false) else {
                continue;
            };
            let files = match self
                .file_rows(&name, field_id, &values, cache, store_ctx)
                .await
            {
                Ok(files) => files,
                Err(error) => {
                    log::warn!("cannot measure the files holding values of {name}: {error}");
                    continue;
                }
            };
            columns.push((
                name,
                ColumnFrequencies {
                    rows: statistics.rows,
                    counted: sketch.total_weight(),
                    frequent,
                    max_error: sketch.maximum_error(),
                    stride: *stride,
                    table_rows,
                    files,
                },
            ));
        }
        (!columns.is_empty()).then(|| Arc::new(ValueFrequencies(columns)))
    }

    /// The values that `sketch` counted in column `name` at least as often as its error, as values
    /// of the column's type, with their counts: the least each may have, or with `estimated`, the
    /// sketch's estimates of them.
    fn frequent_values(
        &self,
        field_id: i32,
        name: &str,
        sketch: &FrequentItemsSketch<ValueBytes>,
        estimated: bool,
    ) -> Option<Vec<(ScalarValue, u64)>> {
        let field = self.schema.field_by_id(field_id)?;
        let Type::Primitive(primitive) = field.field_type.as_ref() else {
            return None;
        };
        let data_type = self.arrow_schema.field_with_name(name).ok()?.data_type();
        sketch
            .frequent_items(ErrorType::NoFalsePositives)
            .into_iter()
            .map(|row| {
                let literal = primitive.literal_from_bytes(&row.item().0).ok()?;
                let value = to_scalar(&Literal::Primitive(literal), field.field_type.as_ref())
                    .and_then(|value| value.cast_to(data_type))
                    .ok()?;
                let count = if estimated {
                    row.estimate()
                } else {
                    row.lower_bound()
                };
                Some((value, count))
            })
            .collect()
    }

    /// The rows of the snapshot's files that may hold each of `values` in column `name`, and of
    /// those that hold no other value. Manifests whose partition summaries rule a value out hold
    /// none of it; of the others, those that planning has not read count all their rows as rows
    /// that may hold it, rather than being read for an estimate.
    ///
    /// The counts are a query over the snapshot's files relation that depends only on the column
    /// and the value, which the snapshot keeps once every manifest it reads was decoded: the
    /// queries that compare the column with the same value take them from there.
    pub(super) async fn file_rows(
        &self,
        name: &str,
        field_id: i32,
        values: &[ScalarValue],
        cache: &IcebergMetadataCache,
        store_ctx: &StoreContext,
    ) -> Result<Vec<(ScalarValue, FileRows)>> {
        let snapshot_files = self.load_snapshot_files(cache, store_ctx).await?;
        let kept = values
            .iter()
            .map(|value| snapshot_files.value_rows(field_id, value))
            .collect::<Vec<_>>();
        let counted = values
            .iter()
            .zip(&kept)
            .filter(|(_, kept)| kept.is_none())
            .map(|(value, _)| value)
            .collect::<Vec<_>>();
        let mut rows = vec![FileRows::default(); counted.len()];
        // The values the index of the column's bounds answers, and those left to count.
        let mut indexed = vec![false; counted.len()];
        if !counted.is_empty()
            && let Some(index) = self.bounds_index(field_id, &snapshot_files, cache).await
        {
            for ((value, rows), indexed) in counted.iter().zip(&mut rows).zip(&mut indexed) {
                let equality = Predicate::new(&self.schema, &col(name).eq(lit((*value).clone())));
                if let Some(answer) = index.rows(field_id, &equality) {
                    *rows = answer;
                    *indexed = true;
                }
            }
        }
        let uncounted = counted
            .iter()
            .zip(&indexed)
            .filter(|(_, indexed)| !**indexed)
            .map(|(value, _)| *value)
            .collect::<Vec<_>>();
        if !uncounted.is_empty() {
            let mut uncounted_rows = vec![FileRows::default(); uncounted.len()];
            let complete = self
                .count_file_rows(
                    name,
                    &uncounted,
                    &mut uncounted_rows,
                    &snapshot_files,
                    cache,
                )
                .await;
            if complete {
                for (value, rows) in uncounted.iter().zip(&uncounted_rows) {
                    snapshot_files.keep_value_rows(field_id, (*value).clone(), *rows);
                }
            }
            let mut counted_rows = uncounted_rows.into_iter();
            for (rows, indexed) in rows.iter_mut().zip(&indexed) {
                if !indexed && let Some(counted) = counted_rows.next() {
                    *rows = counted;
                }
            }
        }
        let mut counted_rows = rows.into_iter();
        Ok(values
            .iter()
            .zip(kept)
            .map(|(value, kept)| {
                let rows = kept.or_else(|| counted_rows.next()).unwrap_or_default();
                (value.clone(), rows)
            })
            .collect())
    }

    /// The index of the bounds of the column with field ID `field_id` in the snapshot's files,
    /// built once every data manifest of the snapshot is decoded: `None` while one is not, or if
    /// a partition of the snapshot is derived from the column, whose manifests then answer for
    /// its values by their partitions, or if the index would take more than
    /// [`MAX_INDEX_BYTES`].
    async fn bounds_index(
        &self,
        field_id: i32,
        snapshot_files: &SnapshotFiles,
        cache: &IcebergMetadataCache,
    ) -> Option<Arc<BoundsIndex>> {
        let primitive = match self.schema.field_by_id(field_id)?.field_type.as_ref() {
            Type::Primitive(primitive) => primitive.clone(),
            _ => return None,
        };
        if let Some(kept) = snapshot_files.bounds_index(field_id, &primitive) {
            return kept;
        }
        let partitioned = snapshot_files.data_manifests().iter().any(|manifest| {
            self.partition_specs
                .iter()
                .find(|spec| spec.spec_id() == manifest.entry.partition_spec_id)
                .is_some_and(|spec| {
                    spec.fields().iter().any(|field| {
                        field.source_id == field_id
                            && !matches!(field.transform, Transform::Void | Transform::Unknown)
                    })
                })
        });
        if partitioned {
            snapshot_files.keep_bounds_index(field_id, primitive, None);
            return None;
        }
        let mut manifests = Vec::with_capacity(snapshot_files.data_manifests().len());
        for manifest in snapshot_files.data_manifests().iter() {
            manifests.push(manifest.cached_files(&cache.manifests).await?);
        }
        let files = manifests
            .iter()
            .flat_map(|files| files.iter())
            .map(|file| &file.data_file);
        let index = Arc::new(BoundsIndex::new(files, field_id, &primitive));
        // An index too large to keep answers the values it was built for.
        let kept = (index.bytes() <= MAX_INDEX_BYTES).then(|| Arc::clone(&index));
        snapshot_files.keep_bounds_index(field_id, primitive, kept);
        Some(index)
    }

    /// Adds to `rows` what the snapshot's files hold of each of `values` in column `name`;
    /// returns whether every manifest that may hold one of them was decoded, rather than counted
    /// whole.
    pub(super) async fn count_file_rows(
        &self,
        name: &str,
        values: &[&ScalarValue],
        rows: &mut [FileRows],
        snapshot_files: &SnapshotFiles,
        cache: &IcebergMetadataCache,
    ) -> bool {
        let predicates = values
            .iter()
            .map(|value| Predicate::new(&self.schema, &col(name).eq(lit((*value).clone()))))
            .collect::<Vec<_>>();
        let spec = |id: i32| {
            self.partition_specs
                .iter()
                .find(|spec| spec.spec_id() == id)
        };
        let mut complete = true;
        for manifest in snapshot_files.data_manifests().iter() {
            let spec = spec(manifest.entry.partition_spec_id);
            let may_hold = predicates
                .iter()
                .map(
                    |predicate| match (spec, manifest.entry.partitions.as_ref()) {
                        (Some(spec), Some(summaries)) => {
                            predicate.manifest(spec, summaries).may_match()
                        }
                        _ => true,
                    },
                )
                .collect::<Vec<_>>();
            if !may_hold.contains(&true) {
                continue;
            }
            let Some(files) = manifest.cached_files(&cache.manifests).await else {
                complete = false;
                let count = manifest
                    .entry
                    .added_rows_count
                    .unwrap_or(0)
                    .saturating_add(manifest.entry.existing_rows_count.unwrap_or(0));
                let count = u64::try_from(count).unwrap_or(0);
                for (rows, may_hold) in rows.iter_mut().zip(&may_hold) {
                    if *may_hold {
                        rows.may_hold += count;
                    }
                }
                continue;
            };
            for file in files.iter() {
                let count = file.data_file.record_count();
                for ((predicate, rows), may_hold) in
                    predicates.iter().zip(rows.iter_mut()).zip(&may_hold)
                {
                    if !*may_hold {
                        continue;
                    }
                    let truth = predicate.file(&file.data_file, spec);
                    if truth.all_match() {
                        rows.hold_only += count;
                        rows.may_hold += count;
                    } else if truth.may_match() {
                        rows.may_hold += count;
                    }
                }
            }
        }
        complete
    }
}

impl IcebergScan {
    /// Keeps, for the frequencies of column `c`, what planning the scan's files by its one filter
    /// `c = v` found: the files that may hold `v` are those it kept, and those that hold no other
    /// value are those whose metrics show every row to pass the filter. The frequencies then
    /// find the counts kept instead of evaluating the filter on every file again. Planning must
    /// have kept every file that may hold `v`: by the filter alone, with no limit, top-N, sample
    /// or rewrite candidates.
    pub(super) fn keep_planned_value_rows(
        &self,
        filters: &[Expr],
        pruning_filters: &[Expr],
        tasks: &[super::planning::IcebergFileScanTask],
        snapshot_files: &SnapshotFiles,
    ) {
        let ([filter], [_]) = (filters, pruning_filters) else {
            return;
        };
        if self.top_n.is_some()
            || self.copy_on_write_predicate.is_some()
            || self.file_sample.is_some()
        {
            return;
        }
        let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) = filter
        else {
            return;
        };
        let (column, value) = match (left.as_ref(), right.as_ref()) {
            (Expr::Column(column), Expr::Literal(value, _))
            | (Expr::Literal(value, _), Expr::Column(column)) => (column, value),
            _ => return,
        };
        let Ok(field) = self.arrow_schema.field_with_name(&column.name) else {
            return;
        };
        if value.is_null() || field.data_type() != &value.data_type() {
            return;
        }
        let Some(field_id) = iceberg_field_id(field).ok().flatten() else {
            return;
        };
        let mut rows = FileRows::default();
        for task in tasks {
            let count = task.data_file.record_count();
            rows.may_hold += count;
            if task.residual.is_empty() {
                rows.hold_only += count;
            }
        }
        snapshot_files.keep_value_rows(field_id, value.clone(), rows);
    }
}

/// The literals that `filters` compare each column with for equality or inequality: `c = v`,
/// `c <> v` and `c IN (v, ...)`, possibly of a cast of the column, and `true` for a boolean
/// column `c` that a filter tests as `c`, `false` as `NOT c`.
fn compared_values(filters: &[Expr]) -> Vec<(String, Vec<ScalarValue>)> {
    let mut compared: Vec<(String, Vec<ScalarValue>)> = vec![];
    let mut add = |column: &str, value: &ScalarValue| {
        if value.is_null() {
            return;
        }
        match compared.iter_mut().find(|(name, _)| name == column) {
            Some((_, values)) if values.contains(value) => {}
            Some((_, values)) => values.push(value.clone()),
            None => compared.push((column.to_string(), vec![value.clone()])),
        }
    };
    let mut pending = filters.iter().collect::<Vec<_>>();
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And | Operator::Or => pending.extend([left.as_ref(), right.as_ref()]),
                Operator::Eq | Operator::NotEq => match (column_name(left), right.as_ref()) {
                    (Some(name), Expr::Literal(value, _)) => add(name, value),
                    _ => {
                        if let (Some(name), Expr::Literal(value, _)) =
                            (column_name(right), left.as_ref())
                        {
                            add(name, value)
                        }
                    }
                },
                _ => {}
            },
            Expr::InList(list) if !list.negated => {
                if let Some(name) = column_name(&list.expr) {
                    for value in &list.list {
                        if let Expr::Literal(value, _) = value {
                            add(name, value);
                        }
                    }
                }
            }
            Expr::Column(column) => add(&column.name, &ScalarValue::Boolean(Some(true))),
            Expr::Not(expr) => match expr.as_ref() {
                Expr::Column(column) => add(&column.name, &ScalarValue::Boolean(Some(false))),
                _ => pending.push(expr),
            },
            _ => {}
        }
    }
    compared
}

/// The name of the column `expr` reads, if it is a column or a cast of one.
fn column_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column(column) => Some(&column.name),
        Expr::Cast(cast) => column_name(&cast.expr),
        Expr::TryCast(cast) => column_name(&cast.expr),
        expr => column_name(SparkStringCast::input_of(expr)?),
    }
}

/// Reads the frequent items sketches of a statistics file.
async fn read_frequent_items(
    store_ctx: &StoreContext,
    statistics: &FrequencyStatistics,
) -> Result<FrequentItems> {
    read_statistics_blobs(
        store_ctx,
        &statistics.path,
        statistics.file_size,
        statistics.footer_size,
        |blob| {
            blob.r#type == FREQUENT_ITEMS_BLOB
                && blob
                    .fields
                    .first()
                    .is_some_and(|field| statistics.fields.contains(field))
        },
    )
    .await?
    .into_iter()
    .map(|(blob, payload)| {
        let stride = blob
            .properties
            .get("stride")
            .and_then(|stride| stride.parse().ok())
            .unwrap_or(1);
        let sketch = decode(&payload)?;
        Ok((blob.fields[0], ColumnSketch { sketch, stride }))
    })
    .collect()
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::{col, lit};

    use super::*;

    #[test]
    fn filters_compare_columns_with_literals() {
        let filters = [
            col("flag").eq(lit("R")),
            col("status")
                .in_list(vec![lit("F"), lit("O")], false)
                .or(lit("P").eq(col("status"))),
            col("mode").in_list(vec![lit("AIR")], true),
            col("date").gt(lit(5)),
        ];
        let mut compared = compared_values(&filters);
        compared.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            compared,
            vec![
                ("flag".to_string(), vec![ScalarValue::from("R")]),
                (
                    "status".to_string(),
                    vec![
                        ScalarValue::from("P"),
                        ScalarValue::from("F"),
                        ScalarValue::from("O")
                    ]
                ),
            ]
        );
    }

    #[test]
    fn filters_test_boolean_columns_for_their_values() {
        let filters = [
            !col("exposed"),
            col("active"),
            col("either").or(!col("either")),
        ];
        let mut compared = compared_values(&filters);
        compared.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            compared,
            vec![
                ("active".to_string(), vec![ScalarValue::from(true)]),
                (
                    "either".to_string(),
                    vec![ScalarValue::from(false), ScalarValue::from(true)]
                ),
                ("exposed".to_string(), vec![ScalarValue::from(false)]),
            ]
        );
    }
}
