//! Which delete manifests of a snapshot may hold deletes for the data files a scan selected, as
//! decided from the manifest list alone, before any delete manifest is read.
//!
//! A delete file applies to a data file only when both have the same partition spec and partition
//! tuple, unless the delete file's spec is unpartitioned (a global equality delete), and only when
//! the delete file's data sequence number is not lower than the data file's (see
//! [`DeleteFileIndex::for_data_file`](crate::spec::delete_index::DeleteFileIndex::for_data_file)).
//! The live delete files of a manifest have data sequence numbers no greater than the sequence
//! number the manifest list gives the manifest, and partition tuples within its partition
//! summaries. So a delete manifest is skipped when no selected data file of its spec has a
//! partition tuple inside those summaries and a data sequence number at or below the manifest's.
//! Anything the decision cannot read, such as a spec, a type or a bound it does not know, keeps
//! the manifest.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use ordered_float::OrderedFloat;

use crate::datasource::predicate::compare;
use crate::spec::delete_index::{PartitionKey, PartitionKeys};
use crate::spec::manifest_list::FieldSummary;
use crate::spec::types::{Literal, PrimitiveLiteral, PrimitiveType, Type};
use crate::spec::{DataFile, ManifestFile, PartitionField, PartitionSpec, Schema, Transform};

/// How many partition values a scan compares with the summaries of delete manifests that span
/// several partitions before it keeps the rest unchecked. The budget bounds the check at about
/// the time of one GET of an object store (see `exact_check_cost`).
const COMPARISON_BUDGET: usize = 1 << 20;

/// The partitions and sequence numbers of the data files a scan selected.
pub(crate) struct SelectedPartitions<'a> {
    specs: HashMap<i32, &'a PartitionSpec>,
    schema: &'a Schema,
    history: &'a [Schema],
    /// The keys of the table's partitions.
    partition_keys: &'a PartitionKeys,
    /// The lowest data sequence number of any selected file.
    min_sequence_number: i64,
    by_spec: HashMap<i32, SpecPartitions<'a>>,
}

/// The distinct partition tuples of the selected files of one spec.
struct SpecPartitions<'a> {
    /// The lowest data sequence number of the spec's selected files.
    min_sequence_number: i64,
    /// The types of the partition fields that identify a column, by position.
    identities: Vec<Option<&'a PrimitiveType>>,
    /// Each distinct tuple, with the lowest data sequence number of its files.
    tuples: Vec<(Vec<TupleValue<'a>>, i64)>,
    /// The index in `tuples` of each tuple, by its canonical encoding.
    keys: HashMap<PartitionKey, usize>,
    /// For each partition field, the range of the tuples' values.
    ranges: Vec<ValueRange>,
    /// Whether deletes of other buckets of a timestamp may apply to the files (see
    /// [`PartitionKeys::data_in_any_bucket`]).
    any_bucket: bool,
}

/// One value of a selected tuple in the units of its column's type, which a manifest older than
/// the promotion of a date does not have it in; `Err` if the type cannot represent it.
type TupleValue<'a> = std::result::Result<Option<Cow<'a, Literal>>, ()>;

fn tuple_value<'a>(value: Option<&'a Literal>, identity: Option<&PrimitiveType>) -> TupleValue<'a> {
    match (value, identity) {
        (Some(Literal::Primitive(literal)), Some(primitive)) => match primitive.in_units(literal) {
            Some(Cow::Owned(literal)) => Ok(Some(Cow::Owned(Literal::Primitive(literal)))),
            Some(Cow::Borrowed(_)) => Ok(value.map(Cow::Borrowed)),
            None => Err(()),
        },
        _ => Ok(value.map(Cow::Borrowed)),
    }
}

/// The values of one partition field among selected tuples.
#[derive(Default)]
struct ValueRange {
    lower: Option<PrimitiveLiteral>,
    upper: Option<PrimitiveLiteral>,
    null: bool,
    nan: bool,
    /// Whether a value was not a primitive, or two values could not be compared.
    unknown: bool,
    /// The kind of the primitive values, as partition keys encode them, unless they differ.
    kind: Option<Kind>,
    mixed: bool,
}

/// The kind of a primitive value; a partition key encodes ints as longs and floats as doubles.
type Kind = std::mem::Discriminant<PrimitiveLiteral>;

fn kind(value: &PrimitiveLiteral) -> Kind {
    match value {
        PrimitiveLiteral::Int(v) => std::mem::discriminant(&PrimitiveLiteral::Long(i64::from(*v))),
        PrimitiveLiteral::Float(v) => {
            std::mem::discriminant(&PrimitiveLiteral::Double(OrderedFloat(f64::from(v.0))))
        }
        value => std::mem::discriminant(value),
    }
}

impl ValueRange {
    fn add(&mut self, value: Option<&Literal>) {
        if let Some(Literal::Primitive(value)) = value {
            match self.kind {
                None => self.kind = Some(kind(value)),
                Some(seen) => self.mixed |= seen != kind(value),
            }
        }
        match value {
            None => self.null = true,
            Some(Literal::Primitive(value)) if is_nan(value) => self.nan = true,
            Some(Literal::Primitive(value)) => {
                for (bound, replace) in [
                    (&mut self.lower, Ordering::Greater),
                    (&mut self.upper, Ordering::Less),
                ] {
                    match bound.as_ref().map(|bound| compare(bound, value)) {
                        None => *bound = Some(value.clone()),
                        Some(Some(order)) if order == replace => *bound = Some(value.clone()),
                        Some(Some(_)) => {}
                        Some(None) => self.unknown = true,
                    }
                }
            }
            Some(_) => self.unknown = true,
        }
    }
}

impl<'a> SelectedPartitions<'a> {
    /// `files` with their data sequence numbers. The types of partition summaries are those of
    /// their source columns in `schema`, the current schema, or else the latest of `history`
    /// that has them.
    pub fn new(
        files: &'a [(Arc<DataFile>, i64)],
        partition_specs: &'a [PartitionSpec],
        schema: &'a Schema,
        history: &'a [Schema],
        partition_keys: &'a PartitionKeys,
    ) -> Self {
        let specs: HashMap<i32, &PartitionSpec> = partition_specs
            .iter()
            .map(|spec| (spec.spec_id(), spec))
            .collect();
        let mut by_spec = HashMap::<i32, SpecPartitions>::new();
        let mut min_sequence_number = i64::MAX;
        for (file, sequence_number) in files {
            min_sequence_number = min_sequence_number.min(*sequence_number);
            let spec = by_spec
                .entry(file.partition_spec_id)
                .or_insert_with(|| SpecPartitions {
                    min_sequence_number: i64::MAX,
                    identities: specs
                        .get(&file.partition_spec_id)
                        .map_or_else(Vec::new, |spec| {
                            (spec.fields().iter())
                                .map(|field| {
                                    if field.transform != Transform::Identity {
                                        return None;
                                    }
                                    match source_type(field, schema, history)? {
                                        Type::Primitive(primitive) => Some(primitive),
                                        _ => None,
                                    }
                                })
                                .collect()
                        }),
                    tuples: Vec::new(),
                    keys: HashMap::new(),
                    ranges: Vec::new(),
                    any_bucket: false,
                });
            spec.any_bucket |= partition_keys.data_in_any_bucket(file).is_some();
            spec.min_sequence_number = spec.min_sequence_number.min(*sequence_number);
            let key = partition_keys.of(file);
            match spec.keys.get(&key) {
                Some(&index) => {
                    let lowest = &mut spec.tuples[index].1;
                    *lowest = (*lowest).min(*sequence_number);
                }
                None => {
                    spec.keys.insert(key, spec.tuples.len());
                    let tuple = (file.partition.iter().enumerate())
                        .map(|(index, value)| {
                            let identity = spec.identities.get(index).copied().flatten();
                            tuple_value(value.as_ref(), identity)
                        })
                        .collect::<Vec<_>>();
                    if spec.ranges.len() < tuple.len() {
                        spec.ranges.resize_with(tuple.len(), ValueRange::default);
                    }
                    for (range, value) in spec.ranges.iter_mut().zip(&tuple) {
                        match value {
                            Ok(value) => range.add(value.as_deref()),
                            Err(()) => range.unknown = true,
                        }
                    }
                    spec.tuples.push((tuple, *sequence_number));
                }
            }
        }
        Self {
            specs,
            schema,
            history,
            partition_keys,
            min_sequence_number,
            by_spec,
        }
    }

    /// Whether no data file is selected.
    pub fn is_empty(&self) -> bool {
        self.by_spec.is_empty()
    }

    /// Which of `manifests`, delete manifests of the snapshot, may hold a delete file that
    /// applies to a selected data file.
    pub fn may_apply(&self, manifests: &[&ManifestFile]) -> Vec<bool> {
        self.may_apply_within(manifests, COMPARISON_BUDGET)
    }

    fn may_apply_within(&self, manifests: &[&ManifestFile], mut budget: usize) -> Vec<bool> {
        manifests
            .iter()
            .map(|manifest| self.manifest_may_apply(manifest, &mut budget))
            .collect()
    }

    fn manifest_may_apply(&self, manifest: &ManifestFile, budget: &mut usize) -> bool {
        if !has_live_files(manifest) || self.is_empty() {
            return false;
        }
        let Some(spec) = self.specs.get(&manifest.partition_spec_id) else {
            return true;
        };
        if spec.is_unpartitioned() {
            // Global equality deletes apply to the files of every spec.
            return self.min_sequence_number <= manifest.sequence_number;
        }
        let Some(selected) = self.by_spec.get(&manifest.partition_spec_id) else {
            return false;
        };
        if selected.min_sequence_number > manifest.sequence_number {
            return false;
        }
        let Some(summaries) = manifest
            .partitions
            .as_ref()
            .filter(|summaries| summaries.len() == spec.fields().len())
        else {
            return true;
        };
        let fields =
            spec.fields()
                .iter()
                .zip(summaries)
                .enumerate()
                .map(|(index, (field, summary))| {
                    if selected.any_bucket
                        && (self.partition_keys).is_bucketed_timestamp(spec.spec_id(), index)
                    {
                        return SummaryRange::unknown();
                    }
                    let result_type = source_type(field, self.schema, self.history).and_then(
                        |source| match field.transform.result_type(source).ok()? {
                            Type::Primitive(primitive) => Some(primitive),
                            _ => None,
                        },
                    );
                    result_type.map_or_else(SummaryRange::unknown, |primitive| {
                        SummaryRange::new(summary, &primitive)
                    })
                })
                .collect::<Vec<_>>();
        if fields
            .iter()
            .zip(&selected.ranges)
            .any(|(field, range)| selected.ranges.len() == fields.len() && !field.overlaps(range))
        {
            return false;
        }
        if fields.iter().all(|field| field.point) {
            // The manifest holds deletes of one partition, which one lookup finds or rules out.
            let values = (fields.iter())
                .map(|field| field.lower.clone().map(Literal::Primitive))
                .collect::<Vec<_>>();
            let key = (self.partition_keys).key(manifest.partition_spec_id, &values);
            if let Some(&index) = selected.keys.get(&key)
                && selected.tuples[index].1 <= manifest.sequence_number
            {
                return true;
            }
            // Keys of values of one kind are equal only for equal values; else compare them.
            let comparable = selected.ranges.len() == fields.len()
                && fields.iter().zip(&selected.ranges).all(|(field, range)| {
                    !range.unknown
                        && !range.mixed
                        && range
                            .kind
                            .is_none_or(|seen| field.lower.as_ref().map(kind) == Some(seen))
                });
            if comparable {
                return false;
            }
        }
        let cost = selected.tuples.len().saturating_mul(fields.len());
        if cost > *budget {
            return true;
        }
        *budget -= cost;
        selected.tuples.iter().any(|(tuple, sequence_number)| {
            *sequence_number <= manifest.sequence_number
                && tuple.len() == fields.len()
                && fields
                    .iter()
                    .zip(tuple.iter())
                    .all(|(field, value)| match value {
                        Ok(value) => field.contains(value.as_deref()),
                        Err(()) => true,
                    })
        })
    }
}

/// The type of the column that the partition field `field` is derived from: the one of `schema`,
/// or else of the latest of `history` that has it.
fn source_type<'a>(
    field: &PartitionField,
    schema: &'a Schema,
    history: &'a [Schema],
) -> Option<&'a Type> {
    let source_id = field.source_id().ok()?;
    std::iter::once(schema)
        .chain(history.iter().rev())
        .find_map(|schema| schema.field_by_id(source_id))
        .map(|source| source.field_type.as_ref())
}

/// Whether the manifest list does not say that `manifest` has no live entries, as Iceberg
/// Java's `ManifestFile.hasAddedFiles() || hasExistingFiles()` decides.
pub(crate) fn has_live_files(manifest: &ManifestFile) -> bool {
    manifest.added_files_count.is_none_or(|count| count > 0)
        || manifest.existing_files_count.is_none_or(|count| count > 0)
}

/// The values a partition summary allows for one field.
struct SummaryRange {
    lower: Option<PrimitiveLiteral>,
    upper: Option<PrimitiveLiteral>,
    null: bool,
    nan: bool,
    /// Whether values other than NULL and NaN may be present.
    ordinary: bool,
    /// Whether the summary could not be read, which allows every value.
    unknown: bool,
    /// Whether the summary allows exactly one value: its bounds have the same bytes, and it
    /// has no NULL or NaN.
    point: bool,
}

impl SummaryRange {
    fn unknown() -> Self {
        Self {
            lower: None,
            upper: None,
            null: true,
            nan: true,
            ordinary: true,
            unknown: true,
            point: false,
        }
    }

    fn new(summary: &FieldSummary, primitive: &PrimitiveType) -> Self {
        let decode = |bytes: &Option<Vec<u8>>| {
            bytes
                .as_ref()
                .map(|bytes| primitive.literal_from_bytes(bytes).ok())
        };
        let (lower, upper) = (
            decode(&summary.lower_bound_bytes),
            decode(&summary.upper_bound_bytes),
        );
        // A bound that does not decode, or decodes to NaN, bounds nothing.
        if [&lower, &upper]
            .iter()
            .any(|bound| matches!(bound, Some(None)) || matches!(bound, Some(Some(v)) if is_nan(v)))
        {
            return Self::unknown();
        }
        // Bounds of one value bound it in any order. Iceberg Java wrote others of UUIDs in
        // signed order, and of strings in UTF-16 order, which differs from this one only for
        // characters from U+E000; a range in another order may leave out values it holds.
        let one_value = summary.lower_bound_bytes.is_some()
            && summary.lower_bound_bytes == summary.upper_bound_bytes;
        let legacy_order = match primitive {
            PrimitiveType::Uuid => true,
            PrimitiveType::String => [&lower, &upper].iter().any(|bound| {
                matches!(bound, Some(Some(PrimitiveLiteral::String(v))) if v.chars().any(|c| c >= '\u{E000}'))
            }),
            _ => false,
        };
        let inverted = match (&lower, &upper) {
            (Some(Some(lower)), Some(Some(upper))) => {
                compare(lower, upper).is_none_or(|order| order == Ordering::Greater)
            }
            _ => false,
        };
        if !one_value && (legacy_order || inverted) {
            return Self::unknown();
        }
        let floating = matches!(primitive, PrimitiveType::Float | PrimitiveType::Double);
        let nan = floating && summary.contains_nan != Some(false);
        let point = one_value && !summary.contains_null && !nan;
        Self {
            ordinary: lower.is_some() || upper.is_some() || !summary.contains_null,
            lower: lower.flatten(),
            upper: upper.flatten(),
            null: summary.contains_null,
            nan,
            unknown: false,
            point,
        }
    }

    /// Whether a value with these bounds may be `value`.
    fn contains(&self, value: Option<&Literal>) -> bool {
        if self.unknown {
            return true;
        }
        match value {
            None => self.null,
            Some(Literal::Primitive(value)) if is_nan(value) => self.nan,
            Some(Literal::Primitive(value)) => {
                self.ordinary
                    && self
                        .lower
                        .as_ref()
                        .is_none_or(|lower| compare(lower, value) != Some(Ordering::Greater))
                    && self
                        .upper
                        .as_ref()
                        .is_none_or(|upper| compare(upper, value) != Some(Ordering::Less))
            }
            Some(_) => true,
        }
    }

    /// Whether a value with these bounds may be one of `range`.
    fn overlaps(&self, range: &ValueRange) -> bool {
        if self.unknown || range.unknown {
            return true;
        }
        if (range.null && self.null) || (range.nan && self.nan) {
            return true;
        }
        let (Some(lower), Some(upper)) = (&range.lower, &range.upper) else {
            return false;
        };
        self.ordinary
            && self
                .lower
                .as_ref()
                .is_none_or(|bound| compare(bound, upper) != Some(Ordering::Greater))
            && self
                .upper
                .as_ref()
                .is_none_or(|bound| compare(bound, lower) != Some(Ordering::Less))
    }
}

fn is_nan(value: &PrimitiveLiteral) -> bool {
    matches!(value, PrimitiveLiteral::Float(value) if value.is_nan())
        || matches!(value, PrimitiveLiteral::Double(value) if value.is_nan())
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]
    use super::*;
    use crate::spec::types::NestedField;
    use crate::spec::{ManifestContentType, Transform};

    /// `x LONG` (promoted from INT), `f DOUBLE`, partitioned by both in spec 1.
    fn table() -> (Schema, Vec<PartitionSpec>) {
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "x",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "f",
                    Type::Primitive(PrimitiveType::Double),
                )),
            ])
            .build()
            .unwrap();
        let spec = PartitionSpec::builder()
            .with_spec_id(1)
            .add_field_with_id(1, 1000, "x", Transform::Identity)
            .add_field_with_id(2, 1001, "f", Transform::Identity)
            .build();
        (schema, vec![PartitionSpec::unpartitioned_spec(), spec])
    }

    fn data(x: Option<PrimitiveLiteral>, f: Option<f64>, seq: i64) -> (Arc<DataFile>, i64) {
        let mut file: DataFile = serde_json::from_value(serde_json::json!({
            "content": "DATA", "file_path": "d.parquet", "file_format": "PARQUET",
            "partition": [], "record_count": 1, "file_size_in_bytes": 1,
            "partition_spec_id": 1
        }))
        .unwrap();
        file.partition = vec![
            x.map(Literal::Primitive),
            f.map(|f| Literal::Primitive(PrimitiveLiteral::Double(OrderedFloat(f)))),
        ];
        (Arc::new(file), seq)
    }

    fn summary(bounds: Option<(Vec<u8>, Vec<u8>)>, null: bool, nan: Option<bool>) -> FieldSummary {
        let mut summary = FieldSummary::new(null);
        summary.contains_nan = nan;
        if let Some((lower, upper)) = bounds {
            summary = summary
                .with_lower_bound_bytes(lower)
                .with_upper_bound_bytes(upper);
        }
        summary
    }

    fn manifest(summaries: Vec<FieldSummary>, seq: i64) -> ManifestFile {
        ManifestFile {
            manifest_path: "m.avro".into(),
            manifest_length: 1,
            partition_spec_id: 1,
            content: ManifestContentType::Deletes,
            sequence_number: seq,
            min_sequence_number: seq,
            added_snapshot_id: 1,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(1),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: Some(summaries),
            key_metadata: None,
            first_row_id: None,
        }
    }

    fn int(v: i32) -> Vec<u8> {
        v.to_le_bytes().to_vec()
    }

    fn long(v: i64) -> Vec<u8> {
        v.to_le_bytes().to_vec()
    }

    fn double(v: f64) -> Vec<u8> {
        v.to_le_bytes().to_vec()
    }

    fn may_apply(files: &[(Arc<DataFile>, i64)], manifests: &[ManifestFile]) -> Vec<bool> {
        let (schema, specs) = table();
        SelectedPartitions::new(files, &specs, &schema, &[], &PartitionKeys::default())
            .may_apply(&manifests.iter().collect::<Vec<_>>())
    }

    #[test]
    fn summaries_written_before_a_promotion_bound_promoted_values() {
        // Data files of the INT era and of the LONG era, against bounds of four and eight bytes.
        let files = [
            data(Some(PrimitiveLiteral::Int(5)), Some(1.0), 1),
            data(Some(PrimitiveLiteral::Long(7)), Some(1.0), 1),
        ];
        let f = || summary(Some((double(1.0), double(1.0))), false, Some(false));
        let point = |bytes: Vec<u8>| {
            manifest(
                vec![
                    summary(Some((bytes.clone(), bytes)), false, Some(false)),
                    f(),
                ],
                2,
            )
        };
        assert_eq!(
            may_apply(
                &files,
                &[
                    point(int(5)),
                    point(long(5)),
                    point(int(7)),
                    point(long(7)),
                    point(int(6)),
                    point(long(6))
                ]
            ),
            [true, true, true, true, false, false]
        );
    }

    #[test]
    fn nulls_and_nans_match_only_summaries_that_hold_them() {
        let x = || summary(Some((long(1), long(1))), false, None);
        let with_f = |f: FieldSummary| manifest(vec![x(), f], 2);
        let nan = [data(Some(PrimitiveLiteral::Long(1)), Some(f64::NAN), 1)];
        let null = [data(Some(PrimitiveLiteral::Long(1)), None, 1)];
        let manifests = [
            // Only ordinary values.
            with_f(summary(
                Some((double(0.0), double(2.0))),
                false,
                Some(false),
            )),
            // NaN, as a summary says.
            with_f(summary(Some((double(0.0), double(2.0))), false, Some(true))),
            // A writer that does not count NaN.
            with_f(summary(Some((double(0.0), double(2.0))), false, None)),
            // Only NULL.
            with_f(summary(None, true, Some(false))),
        ];
        assert_eq!(may_apply(&nan, &manifests), [false, true, true, false]);
        assert_eq!(may_apply(&null, &manifests), [false, false, false, true]);
        // A NULL partition value of `x` against a summary without NULLs.
        let null_x = [data(None, Some(1.0), 1)];
        assert_eq!(may_apply(&null_x, &manifests), [false, false, false, false]);
    }

    #[test]
    fn bounds_that_do_not_decode_bound_nothing() {
        let files = [data(Some(PrimitiveLiteral::Long(1)), Some(1.0), 1)];
        let f = || summary(Some((double(1.0), double(1.0))), false, Some(false));
        let manifests = [
            manifest(
                vec![
                    summary(Some((vec![1, 2, 3], vec![1, 2, 3])), false, None),
                    f(),
                ],
                2,
            ),
            manifest(vec![summary(Some((long(2), long(3))), false, None), f()], 2),
            // NaN as a bound.
            manifest(
                vec![
                    summary(Some((long(1), long(1))), false, None),
                    summary(
                        Some((double(f64::NAN), double(f64::NAN))),
                        false,
                        Some(false),
                    ),
                ],
                2,
            ),
        ];
        assert_eq!(may_apply(&files, &manifests), [true, false, true]);
    }

    #[test]
    fn the_exact_check_finds_tuples_inside_a_box_of_ranges() {
        // Tuples (1, 1.0) and (3, 3.0) span a box that holds (3, 1.0), which no file has.
        let files = [
            data(Some(PrimitiveLiteral::Long(1)), Some(1.0), 1),
            data(Some(PrimitiveLiteral::Long(3)), Some(3.0), 1),
        ];
        let at = |x: i64, f: f64| {
            manifest(
                vec![
                    summary(Some((long(x), long(x))), false, None),
                    summary(Some((double(f), double(f))), false, Some(false)),
                ],
                2,
            )
        };
        assert_eq!(
            may_apply(&files, &[at(3, 1.0), at(3, 3.0), at(4, 3.0)]),
            [false, true, false]
        );
    }

    /// Bounds that Iceberg Java wrote in another order than this one's: UUIDs compared as signed
    /// halves, and strings by UTF-16 code units.
    #[test]
    fn bounds_in_another_order_bound_nothing() {
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "u",
                    Type::Primitive(PrimitiveType::Uuid),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "s",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .unwrap();
        let specs = vec![
            PartitionSpec::builder()
                .with_spec_id(1)
                .add_field_with_id(1, 1000, "u", Transform::Identity)
                .add_field_with_id(2, 1001, "s", Transform::Identity)
                .build(),
        ];
        let uuid = |high: u64, low: u64| (u128::from(high) << 64) | u128::from(low);
        let data = |u: u128, s: &str| {
            let (file, seq) = data(None, None, 1);
            let mut file = DataFile::clone(&file);
            file.partition = vec![
                Some(Literal::Primitive(PrimitiveLiteral::UInt128(u))),
                Some(Literal::Primitive(PrimitiveLiteral::String(s.into()))),
            ];
            (Arc::new(file), seq)
        };
        let u_bytes = |u: u128| u.to_be_bytes().to_vec();
        let range = |lower: Vec<u8>, upper: Vec<u8>| summary(Some((lower, upper)), false, None);
        let at = |u: FieldSummary, s: FieldSummary| manifest(vec![u, s], 2);
        let s_is = |s: &str| range(s.as_bytes().to_vec(), s.as_bytes().to_vec());
        let u_is = |u: u128| range(u_bytes(u), u_bytes(u));
        let cases = [
            // UUIDs 00… and 80… in signed order: the lower bound is greater than the upper.
            (
                data(uuid(1, 0), "a"),
                at(
                    range(u_bytes(uuid(1 << 63, 0)), u_bytes(uuid(1, 0))),
                    s_is("a"),
                ),
                true,
            ),
            // UUIDs (0, 00…), (0, 80…) and (7F…, 0), whose low halves compare as signed: bounds in
            // order that leave out (0, 00…).
            (
                data(uuid(0, 0), "a"),
                at(
                    range(u_bytes(uuid(0, 1 << 63)), u_bytes(uuid(0x7F << 56, 0))),
                    s_is("a"),
                ),
                true,
            ),
            // One UUID bounds any order.
            (
                data(uuid(0, 0), "a"),
                at(u_is(uuid(0, 1)), s_is("a")),
                false,
            ),
            // Strings with inverted bounds.
            (
                data(uuid(0, 0), "a"),
                at(u_is(uuid(0, 0)), range(b"b".to_vec(), b"a".to_vec())),
                true,
            ),
            // "a", U+E000 and U+10000 by UTF-16 code units: U+10000 is between the bounds.
            (
                data(uuid(0, 0), "\u{10000}"),
                at(
                    u_is(uuid(0, 0)),
                    range(b"a".to_vec(), "\u{E000}".as_bytes().to_vec()),
                ),
                true,
            ),
            // Strings below U+E000 have one order.
            (
                data(uuid(0, 0), "d"),
                at(u_is(uuid(0, 0)), range(b"a".to_vec(), b"c".to_vec())),
                false,
            ),
        ];
        for (index, (file, manifest, expected)) in cases.into_iter().enumerate() {
            let files = [file];
            let keys = PartitionKeys::default();
            let selected = SelectedPartitions::new(&files, &specs, &schema, &[], &keys);
            assert_eq!(selected.may_apply(&[&manifest]), [expected], "case {index}");
        }
    }

    #[test]
    fn point_summaries_are_decided_by_one_lookup() {
        // A file of the INT era, against summaries of LONG bounds.
        let files = [data(Some(PrimitiveLiteral::Int(5)), Some(0.0), 1)];
        let at = |x: i64, lower: f64, upper: f64| {
            manifest(
                vec![
                    summary(Some((long(x), long(x))), false, None),
                    summary(Some((double(lower), double(upper))), false, Some(false)),
                ],
                2,
            )
        };
        let manifests = [
            at(5, 0.0, 0.0),
            at(6, 0.0, 0.0),
            // Deletes of -0.0, a partition of its own.
            at(5, -0.0, -0.0),
            // Deletes of -0.0 and 0.0, which compare equal but are two partitions.
            at(5, -0.0, 0.0),
        ];
        let (schema, specs) = table();
        let keys = PartitionKeys::default();
        let selected = SelectedPartitions::new(&files, &specs, &schema, &[], &keys);
        let manifests = manifests.iter().collect::<Vec<_>>();
        assert_eq!(
            selected.may_apply_within(&manifests, 0),
            [true, false, false, true]
        );
        // Ints and longs have keys of one kind.
        let files = [
            data(Some(PrimitiveLiteral::Int(5)), Some(0.0), 1),
            data(Some(PrimitiveLiteral::Long(7)), Some(0.0), 1),
        ];
        let keys = PartitionKeys::default();
        let selected = SelectedPartitions::new(&files, &specs, &schema, &[], &keys);
        assert_eq!(
            selected.may_apply_within(&manifests, 0),
            [true, false, false, true]
        );
        // A value of another kind than the bounds' is left to comparison, which keeps it.
        let files = [
            data(Some(PrimitiveLiteral::String("6".into())), Some(0.0), 1),
            data(Some(PrimitiveLiteral::Long(5)), Some(0.0), 1),
        ];
        let keys = PartitionKeys::default();
        let selected = SelectedPartitions::new(&files, &specs, &schema, &[], &keys);
        assert_eq!(
            selected.may_apply_within(&manifests, 0),
            [true, true, true, true]
        );
        assert_eq!(selected.may_apply(&manifests), [true, true, true, true]);
    }

    #[test]
    fn past_the_comparison_budget_manifests_are_kept() {
        // Even values of `x` with `f` 1.0 and odd ones with 2.0: a manifest of an even `x` and
        // `f` about 2.0 is inside the box of the files, but holds none of their tuples.
        let files = (0..100)
            .map(|x| {
                data(
                    Some(PrimitiveLiteral::Long(x)),
                    Some(1.0 + (x % 2) as f64),
                    1,
                )
            })
            .collect::<Vec<_>>();
        let even = |x: i64| {
            manifest(
                vec![
                    summary(Some((long(x), long(x))), false, None),
                    summary(Some((double(1.5), double(2.5))), false, Some(false)),
                ],
                2,
            )
        };
        let manifests = [even(10), even(20), even(21)];
        let (schema, specs) = table();
        let keys = PartitionKeys::default();
        let selected = SelectedPartitions::new(&files, &specs, &schema, &[], &keys);
        let manifests = manifests.iter().collect::<Vec<_>>();
        assert_eq!(selected.may_apply(&manifests), [false, false, true]);
        // Each exact check compares two fields of 100 tuples; the second is past the budget.
        assert_eq!(
            selected.may_apply_within(&manifests, 300),
            [false, true, true]
        );
    }

    /// The time of the exact check per comparison, and of the whole budget.
    #[test]
    #[ignore = "a benchmark"]
    #[expect(clippy::print_stdout)]
    fn exact_check_cost() {
        // 10,000 tuples, each of an `x` with `f` 1.0 or 2.0, and manifests of ranges inside
        // their box that hold none of them.
        let files = (0..10_000)
            .map(|x| {
                data(
                    Some(PrimitiveLiteral::Long(x)),
                    Some(1.0 + (x % 2) as f64),
                    1,
                )
            })
            .collect::<Vec<_>>();
        let manifests = (0..2_000)
            .map(|m| {
                manifest(
                    vec![
                        summary(Some((long(m * 4), long(m * 4 + 1))), false, None),
                        summary(Some((double(1.2), double(1.8))), false, Some(false)),
                    ],
                    2,
                )
            })
            .collect::<Vec<_>>();
        let manifests = manifests.iter().collect::<Vec<_>>();
        let (schema, specs) = table();
        let keys = PartitionKeys::default();
        let selected = SelectedPartitions::new(&files, &specs, &schema, &[], &keys);
        for budget in [1 << 20, 1 << 22, 1 << 24, usize::MAX] {
            let start = std::time::Instant::now();
            let kept = selected
                .may_apply_within(&manifests, budget)
                .iter()
                .filter(|kept| **kept)
                .count();
            let elapsed = start.elapsed();
            println!(
                "budget {budget}: {:.2} ms, kept {kept} of {}",
                elapsed.as_secs_f64() * 1000.0,
                manifests.len()
            );
        }
    }
}
