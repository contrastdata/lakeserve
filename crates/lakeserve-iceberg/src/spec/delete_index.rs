use std::collections::HashMap;
use std::sync::Arc;

use ordered_float::OrderedFloat;
use serde::{Deserialize, Serialize};

use crate::spec::manifest::{DataContentType, DataFile, DataFileFormat};
use crate::spec::types::values::{Datum, Literal, PrimitiveLiteral};
use crate::spec::types::{PrimitiveType, Type};
use crate::spec::{PartitionSpec, Schema, Transform};

/// A single delete file, augmented with the sequence number inherited from its
/// parent manifest entry and the partition-spec-unpartitioned flag resolved from
/// table metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteFileRef {
    /// The underlying delete file (content is `PositionDeletes` or `EqualityDeletes`).
    pub data_file: DataFile,
    /// Data sequence number. Per spec v2, manifest entries inherit this from the
    /// owning `manifest_file.sequence_number` when the entry-level value is null.
    pub data_sequence_number: i64,
    /// The partition spec id that wrote this delete file.
    pub partition_spec_id: i32,
    /// Whether the owning partition spec is unpartitioned (used for global equality
    /// delete routing).
    pub is_unpartitioned_spec: bool,
}

impl DeleteFileRef {
    /// Whether this ref describes a v3 deletion vector (Puffin blob).
    pub fn is_deletion_vector(&self) -> bool {
        self.data_file.is_deletion_vector()
    }
}

/// The read descriptor after snapshot, sequence, and partition matching.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum PositionDeleteFile {
    Parquet {
        path: String,
        size: u64,
    },
    DeletionVector {
        path: String,
        range: std::ops::Range<u64>,
        cardinality: u64,
    },
}

impl TryFrom<&DataFile> for PositionDeleteFile {
    type Error = datafusion_common::DataFusionError;

    fn try_from(file: &DataFile) -> Result<Self, Self::Error> {
        if file.is_deletion_vector() {
            file.validate_deletion_vector()
                .map_err(Self::Error::Execution)?;
            let (Some(offset), Some(size)) = (file.content_offset, file.content_size_in_bytes)
            else {
                return datafusion_common::exec_err!("Missing Iceberg deletion vector range");
            };
            Ok(Self::DeletionVector {
                path: file.file_path.clone(),
                range: offset as u64..(offset + size) as u64,
                cardinality: file.record_count,
            })
        } else if file.content == DataContentType::PositionDeletes
            && file.file_format == DataFileFormat::Parquet
        {
            Ok(Self::Parquet {
                path: file.file_path.clone(),
                size: file.file_size_in_bytes,
            })
        } else {
            datafusion_common::exec_err!(
                "Unsupported Iceberg position delete file: {}",
                file.file_path
            )
        }
    }
}

/// Canonical binary encoding of a partition tuple for equality-keyed lookups.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PartitionKey {
    pub spec_id: i32,
    pub bytes: Vec<u8>,
}

impl PartitionKey {
    /// Build a key with the same encoding before and after numeric type promotion. Keys that
    /// must also hold across the promotion of a date to a timestamp come from [`PartitionKeys`].
    pub fn new(spec_id: i32, values: &[Option<Literal>]) -> Self {
        Self::encode(spec_id, values, &[], &[])
    }

    /// `units_per_day` are those of the values that are timestamps, by position. Of the values
    /// that `any_bucket` holds for, the key tells only whether they are NULL.
    fn encode(
        spec_id: i32,
        values: &[Option<Literal>],
        units_per_day: &[Option<i64>],
        any_bucket: &[BucketedTimestamp],
    ) -> Self {
        let mut bytes: Vec<u8> = Vec::with_capacity(values.len() * 8);
        for (index, v) in values.iter().enumerate() {
            if v.is_some() && any_bucket.iter().any(|bucketed| bucketed.index == index) {
                bytes.push(2);
                continue;
            }
            match (v, units_per_day.get(index).copied().flatten()) {
                (None, _) => bytes.push(0),
                (Some(Literal::Primitive(PrimitiveLiteral::Long(value))), Some(per_day)) => {
                    bytes.push(1);
                    if value.rem_euclid(per_day) == 0 {
                        // Midnight is the day that a date holds.
                        let day = PrimitiveLiteral::Long(value.div_euclid(per_day));
                        encode_primitive(&day, &mut bytes);
                    } else {
                        bytes.push(0x0a);
                        bytes.extend_from_slice(&value.to_le_bytes());
                    }
                }
                (Some(lit), _) => {
                    bytes.push(1);
                    encode_literal(lit, &mut bytes);
                }
            }
        }
        Self { spec_id, bytes }
    }
}

/// Builds the partition keys of a table's files, the same for a file whose manifest predates the
/// promotion of a date to a timestamp (Iceberg v3) as for one written after it.
///
/// An identity partition of such a column holds days in the older manifests and timestamps in the
/// newer. A key holds a timestamp at midnight as its day, so that neither the key of a day nor an
/// index of such keys depends on the schema it is read with, and every day has a key, including
/// those that nanoseconds cannot represent.
///
/// A bucket cannot be converted so: a day and its midnight fall in different ones. Equality
/// deletes whose keys include the column are matched by the values they delete instead, across the
/// buckets of the column: see [`Self::same_scope`].
#[derive(Debug, Clone, Default)]
pub struct PartitionKeys {
    /// The units per day of the partition values that are timestamps, by spec and position.
    /// Specs without one are left out.
    units_per_day: HashMap<i32, Vec<Option<i64>>>,
    /// The partition values that are buckets of a timestamp, by spec. Specs without one are left
    /// out.
    bucketed: HashMap<i32, Vec<BucketedTimestamp>>,
}

/// A partition value that is the bucket of a timestamp that a date can be promoted to.
#[derive(Debug, Clone)]
struct BucketedTimestamp {
    /// The position of the value in the partition.
    index: usize,
    /// The field ID of the timestamp.
    source_id: i32,
    /// Whether a schema of the table has the column as a date.
    was_date: bool,
}

impl PartitionKeys {
    /// The keys of a table with these partition specs and `schemas`, all those that the files'
    /// manifests may be written with.
    pub fn new<'a>(
        specs: &[PartitionSpec],
        schemas: impl IntoIterator<Item = &'a Schema> + Clone,
    ) -> Self {
        // A date is promoted to one timestamp type, which no promotion leaves: any schema that
        // has the column as a timestamp gives its unit.
        let units_per_day_of = |source_id: i32| {
            schemas.clone().into_iter().find_map(|schema| {
                match schema.field_by_id(source_id)?.field_type.as_ref() {
                    Type::Primitive(primitive) => primitive.units_per_day(),
                    _ => None,
                }
            })
        };
        let units_per_day = specs
            .iter()
            .filter_map(|spec| {
                let units = spec
                    .fields()
                    .iter()
                    .map(|field| {
                        (field.transform == Transform::Identity)
                            .then(|| units_per_day_of(field.source_id().ok()?))
                            .flatten()
                    })
                    .collect::<Vec<_>>();
                units
                    .iter()
                    .any(Option::is_some)
                    .then(|| (spec.spec_id(), units))
            })
            .collect();
        let was_date = |source_id: i32| {
            schemas.clone().into_iter().any(|schema| {
                schema.field_by_id(source_id).is_some_and(|field| {
                    matches!(
                        field.field_type.as_ref(),
                        Type::Primitive(PrimitiveType::Date)
                    )
                })
            })
        };
        let bucketed = specs
            .iter()
            .filter_map(|spec| {
                let buckets = (spec.fields().iter().enumerate())
                    .filter(|(_, field)| matches!(field.transform, Transform::Bucket(_)))
                    .filter_map(|(index, field)| {
                        let source_id = field.source_id().ok()?;
                        units_per_day_of(source_id)?;
                        Some(BucketedTimestamp {
                            index,
                            source_id,
                            was_date: was_date(source_id),
                        })
                    })
                    .collect::<Vec<_>>();
                (!buckets.is_empty()).then(|| (spec.spec_id(), buckets))
            })
            .collect();
        Self {
            units_per_day,
            bucketed,
        }
    }

    /// The key of the partition `values` of the spec `spec_id`.
    pub fn key(&self, spec_id: i32, values: &[Option<Literal>]) -> PartitionKey {
        PartitionKey::encode(spec_id, values, self.units_per_day(spec_id), &[])
    }

    fn units_per_day(&self, spec_id: i32) -> &[Option<i64>] {
        (self.units_per_day.get(&spec_id)).map_or(&[][..], Vec::as_slice)
    }

    fn bucketed(&self, spec_id: i32) -> &[BucketedTimestamp] {
        (self.bucketed.get(&spec_id)).map_or(&[][..], Vec::as_slice)
    }

    /// The key of the partition of `file`.
    pub fn of(&self, file: &DataFile) -> PartitionKey {
        self.key(file.partition_spec_id, &file.partition)
    }

    /// Whether the partition value at `index` of the spec `spec_id` is the bucket of a timestamp.
    pub(crate) fn is_bucketed_timestamp(&self, spec_id: i32, index: usize) -> bool {
        (self.bucketed(spec_id).iter()).any(|bucketed| bucketed.index == index)
    }

    /// The key of the partitions that hold the rows of `file`'s partition in any bucket of its
    /// timestamps, or `None` if it has no such bucket.
    fn any_bucket(&self, file: &DataFile) -> Option<PartitionKey> {
        let spec_id = file.partition_spec_id;
        let bucketed = self.bucketed(spec_id);
        bucketed
            .iter()
            .any(|bucketed| matches!(file.partition.get(bucketed.index), Some(Some(_))))
            .then(|| {
                let units_per_day = self.units_per_day(spec_id);
                PartitionKey::encode(spec_id, &file.partition, units_per_day, bucketed)
            })
    }

    /// [`Self::any_bucket`] of a data file that may hold the days of a date since promoted to a
    /// timestamp, by the table's schemas or, once those of the date are removed, by its bounds.
    /// Its rows may be in other buckets than equal rows of newer files.
    pub(crate) fn data_in_any_bucket(&self, data: &DataFile) -> Option<PartitionKey> {
        (self.bucketed(data.partition_spec_id).iter())
            .any(|bucketed| {
                bucketed.was_date
                    || (data.lower_bounds.get(&bucketed.source_id))
                        .is_some_and(|bound| bound.r#type == PrimitiveType::Date)
            })
            .then(|| self.any_bucket(data))
            .flatten()
    }

    /// [`Self::any_bucket`] of an equality delete file whose keys include every timestamp that
    /// its partition buckets: the rows it deletes are those of its values, whatever their bucket.
    /// The bucket of another delete file says which rows it is for, so it applies to no other.
    pub(crate) fn deletes_in_any_bucket(&self, delete: &DataFile) -> Option<PartitionKey> {
        (delete.content == DataContentType::EqualityDeletes
            && (self.bucketed(delete.partition_spec_id).iter())
                .all(|bucketed| delete.equality_ids.contains(&bucketed.source_id)))
        .then(|| self.any_bucket(delete))
        .flatten()
    }

    /// Whether the partition-scoped delete file `delete` is for the partition of `data`, or for
    /// its rows in the buckets that a promotion of a date moved them to.
    pub(crate) fn same_scope(&self, delete: &DataFile, data: &DataFile) -> bool {
        self.of(delete) == self.of(data)
            || (self.data_in_any_bucket(data))
                .is_some_and(|key| self.deletes_in_any_bucket(delete) == Some(key))
    }
}

fn encode_literal(lit: &Literal, out: &mut Vec<u8>) {
    match lit {
        Literal::Null => out.push(0),
        Literal::Primitive(p) => encode_primitive(p, out),
        Literal::Struct(fields) => {
            out.extend_from_slice(&(fields.len() as u32).to_le_bytes());
            for (name, inner) in fields {
                out.extend_from_slice(&(name.len() as u32).to_le_bytes());
                out.extend_from_slice(name.as_bytes());
                match inner {
                    None => out.push(0),
                    Some(l) => {
                        out.push(1);
                        encode_literal(l, out);
                    }
                }
            }
        }
        Literal::List(items) => {
            out.extend_from_slice(&(items.len() as u32).to_le_bytes());
            for item in items {
                match item {
                    None => out.push(0),
                    Some(l) => {
                        out.push(1);
                        encode_literal(l, out);
                    }
                }
            }
        }
        Literal::Map(entries) => {
            out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            for (k, v) in entries {
                encode_literal(k, out);
                match v {
                    None => out.push(0),
                    Some(l) => {
                        out.push(1);
                        encode_literal(l, out);
                    }
                }
            }
        }
    }
}

fn encode_primitive(p: &PrimitiveLiteral, out: &mut Vec<u8>) {
    match p {
        PrimitiveLiteral::Boolean(b) => {
            out.push(0x01);
            out.push(u8::from(*b));
        }
        PrimitiveLiteral::Int(i) => {
            encode_primitive(&PrimitiveLiteral::Long(i64::from(*i)), out);
        }
        PrimitiveLiteral::Long(l) => {
            out.push(0x03);
            out.extend_from_slice(&l.to_le_bytes());
        }
        PrimitiveLiteral::Float(OrderedFloat(f)) => {
            encode_primitive(&PrimitiveLiteral::Double(OrderedFloat(f64::from(*f))), out);
        }
        PrimitiveLiteral::Double(OrderedFloat(f)) => {
            out.push(0x05);
            let bits = if f.is_nan() {
                f64::NAN.to_bits()
            } else {
                f.to_bits()
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        PrimitiveLiteral::Int128(i) => {
            out.push(0x06);
            out.extend_from_slice(&i.to_le_bytes());
        }
        PrimitiveLiteral::UInt128(i) => {
            out.push(0x07);
            out.extend_from_slice(&i.to_le_bytes());
        }
        PrimitiveLiteral::String(s) => {
            out.push(0x08);
            out.extend_from_slice(&(s.len() as u32).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        PrimitiveLiteral::Binary(b) => {
            out.push(0x09);
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        }
    }
}

/// A scoped index of delete files, keyed to support the lookup rules. Its entries are shared, so
/// that indexes merge without copying delete files.
#[derive(Debug, Default)]
pub struct DeleteFileIndex {
    /// The keys of the table's partitions.
    keys: Arc<PartitionKeys>,
    /// Unpartitioned equality delete files apply to every data file.
    global_eq: Vec<Arc<DeleteFileRef>>,
    /// Partitioned equality delete files keyed by the writer's partition tuple.
    eq_by_partition: HashMap<PartitionKey, Vec<Arc<DeleteFileRef>>>,
    /// Those of them that apply in any bucket of a timestamp, by
    /// [`PartitionKeys::deletes_in_any_bucket`].
    eq_in_any_bucket: HashMap<PartitionKey, Vec<Arc<DeleteFileRef>>>,
    /// Partition-scoped position delete files (applied to every data file in the same
    /// partition whose sequence number is ≤ the delete's).
    pos_by_partition: HashMap<PartitionKey, Vec<Arc<DeleteFileRef>>>,
    /// Position delete files targeting a specific data file path (`referenced_data_file`).
    pos_by_path: HashMap<String, Vec<Arc<DeleteFileRef>>>,
}

/// Result of looking up applicable deletes for a data file.
#[derive(Debug, Default, Clone)]
pub struct MatchedDeletes {
    pub positional: Vec<DeleteFileRef>,
    pub equality: Vec<DeleteFileRef>,
}

impl MatchedDeletes {
    pub fn is_empty(&self) -> bool {
        self.positional.is_empty() && self.equality.is_empty()
    }
}

impl DeleteFileIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty index of the delete files of a table whose partitions have the keys `keys`.
    pub fn with_keys(keys: Arc<PartitionKeys>) -> Self {
        Self {
            keys,
            ..Self::default()
        }
    }

    /// Whether the index contains no delete files.
    pub fn is_empty(&self) -> bool {
        self.global_eq.is_empty()
            && self.eq_by_partition.is_empty()
            && self.pos_by_partition.is_empty()
            && self.pos_by_path.is_empty()
    }

    /// Register a delete file, rejecting malformed or duplicate deletion vectors.
    pub fn insert(&mut self, file_ref: DeleteFileRef) -> Result<(), DeleteIndexError> {
        self.insert_shared(Arc::new(file_ref))
    }

    fn insert_shared(&mut self, file_ref: Arc<DeleteFileRef>) -> Result<(), DeleteIndexError> {
        if file_ref.is_deletion_vector() {
            file_ref
                .data_file
                .validate_deletion_vector()
                .map_err(DeleteIndexError::InvalidDeletionVector)?;
            if let Some(path) = &file_ref.data_file.referenced_data_file
                && self
                    .pos_by_path
                    .get(path)
                    .is_some_and(|files| files.iter().any(|f| f.is_deletion_vector()))
            {
                return Err(duplicate_deletion_vectors(path));
            }
        }
        match file_ref.data_file.content {
            DataContentType::Data => Err(DeleteIndexError::NotADeleteFile(
                file_ref.data_file.file_path.clone(),
            )),
            DataContentType::EqualityDeletes => {
                if file_ref.is_unpartitioned_spec {
                    self.global_eq.push(file_ref);
                } else {
                    let key =
                        (self.keys).key(file_ref.partition_spec_id, &file_ref.data_file.partition);
                    if let Some(key) = self.keys.deletes_in_any_bucket(&file_ref.data_file) {
                        let files = self.eq_in_any_bucket.entry(key).or_default();
                        files.push(Arc::clone(&file_ref));
                    }
                    self.eq_by_partition.entry(key).or_default().push(file_ref);
                }
                Ok(())
            }
            DataContentType::PositionDeletes => {
                let path = referenced_path(&file_ref.data_file);
                if let Some(path) = path {
                    self.pos_by_path.entry(path).or_default().push(file_ref);
                } else {
                    let key =
                        (self.keys).key(file_ref.partition_spec_id, &file_ref.data_file.partition);
                    self.pos_by_partition.entry(key).or_default().push(file_ref);
                }
                Ok(())
            }
        }
    }

    /// One index of the delete files of `indexes`, in their order, as inserting the files of
    /// each in turn builds it. They are of one table, as those of [`Self::for_data_file_in`].
    pub fn merged<'a>(
        indexes: impl IntoIterator<Item = &'a DeleteFileIndex>,
    ) -> Result<Self, DeleteIndexError> {
        let mut indexes = indexes.into_iter().peekable();
        let mut merged = indexes
            .peek()
            .map_or_else(Self::new, |index| Self::with_keys(Arc::clone(&index.keys)));
        for index in indexes {
            // Equality deletes and partition-scoped position deletes need no checks.
            merged.global_eq.extend(index.global_eq.iter().cloned());
            for (target, source) in [
                (&mut merged.eq_by_partition, &index.eq_by_partition),
                (&mut merged.eq_in_any_bucket, &index.eq_in_any_bucket),
                (&mut merged.pos_by_partition, &index.pos_by_partition),
            ] {
                for (key, files) in source {
                    target
                        .entry(key.clone())
                        .or_default()
                        .extend(files.iter().cloned());
                }
            }
            for (path, files) in &index.pos_by_path {
                let target = merged.pos_by_path.entry(path.clone()).or_default();
                if files.iter().any(|f| f.is_deletion_vector())
                    && target.iter().any(|f| f.is_deletion_vector())
                {
                    return Err(duplicate_deletion_vectors(path));
                }
                target.extend(files.iter().cloned());
            }
        }
        Ok(merged)
    }

    /// Return all delete files applicable to `data_file` at `data_sequence_number`.
    pub fn for_data_file(&self, data_file: &DataFile, data_sequence_number: i64) -> MatchedDeletes {
        // One index holds at most one deletion vector of a data file.
        Self::for_data_file_in(&[self], data_file, data_sequence_number).unwrap_or_default()
    }

    /// The delete files of `indexes` applicable to `data_file` at `data_sequence_number`: those
    /// that [`Self::merged`] of `indexes` returns, in the same order, without merging them.
    pub fn for_data_file_in<I: std::borrow::Borrow<DeleteFileIndex>>(
        indexes: &[I],
        data_file: &DataFile,
        data_sequence_number: i64,
    ) -> Result<MatchedDeletes, DeleteIndexError> {
        let mut matched = MatchedDeletes::default();
        let Some(keys) = indexes.first().map(|index| &index.borrow().keys) else {
            return Ok(matched);
        };
        let key = keys.of(data_file);

        // Positional deletes that reference this path.
        let mut vectors = 0;
        for refs in indexes
            .iter()
            .filter_map(|index| index.borrow().pos_by_path.get(&data_file.file_path))
        {
            for r in refs {
                vectors += usize::from(r.is_deletion_vector());
                if data_sequence_number <= r.data_sequence_number
                    && key == keys.key(r.partition_spec_id, &r.data_file.partition)
                {
                    matched.positional.push(DeleteFileRef::clone(r));
                }
            }
        }
        if vectors > 1 {
            return Err(duplicate_deletion_vectors(&data_file.file_path));
        }

        // Positional deletes scoped to the same partition.
        for refs in indexes
            .iter()
            .filter_map(|index| index.borrow().pos_by_partition.get(&key))
        {
            for r in refs {
                if data_sequence_number <= r.data_sequence_number {
                    matched.positional.push(DeleteFileRef::clone(r));
                }
            }
        }

        if matched
            .positional
            .iter()
            .any(DeleteFileRef::is_deletion_vector)
        {
            matched.positional.retain(DeleteFileRef::is_deletion_vector);
        }

        // Equality deletes scoped to the same partition.
        for refs in indexes
            .iter()
            .filter_map(|index| index.borrow().eq_by_partition.get(&key))
        {
            for r in refs {
                if data_sequence_number < r.data_sequence_number
                    && equality_may_match(data_file, &r.data_file)
                {
                    matched.equality.push(DeleteFileRef::clone(r));
                }
            }
        }

        // Equality deletes of the values that the promotion of a date moved to another bucket.
        if let Some(any_bucket) = keys.data_in_any_bucket(data_file) {
            for refs in indexes
                .iter()
                .filter_map(|index| index.borrow().eq_in_any_bucket.get(&any_bucket))
            {
                for r in refs {
                    if data_sequence_number < r.data_sequence_number
                        && key != keys.key(r.partition_spec_id, &r.data_file.partition)
                        && equality_may_match(data_file, &r.data_file)
                    {
                        matched.equality.push(DeleteFileRef::clone(r));
                    }
                }
            }
        }

        // Global (unpartitioned) equality deletes.
        for r in indexes.iter().flat_map(|index| &index.borrow().global_eq) {
            if data_sequence_number < r.data_sequence_number
                && equality_may_match(data_file, &r.data_file)
            {
                matched.equality.push(DeleteFileRef::clone(r));
            }
        }

        Ok(matched)
    }
}

fn duplicate_deletion_vectors(path: &str) -> DeleteIndexError {
    DeleteIndexError::InvalidDeletionVector(format!(
        "Multiple Iceberg deletion vectors reference {path}"
    ))
}

/// Errors surfaced when building a [`DeleteFileIndex`].
#[derive(Debug)]
pub enum DeleteIndexError {
    InvalidDeletionVector(String),
    NotADeleteFile(String),
}

impl std::fmt::Display for DeleteIndexError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidDeletionVector(message) => write!(f, "{message}"),
            Self::NotADeleteFile(path) => {
                write!(f, "attempted to index a non-delete file: {path}")
            }
        }
    }
}

impl std::error::Error for DeleteIndexError {}

/// The reserved field id of a position delete's data file path.
pub(crate) const DELETE_FILE_PATH_FIELD_ID: i32 = 2_147_483_546;
/// The reserved field id of a position delete's row position.
pub(crate) const DELETE_POS_FIELD_ID: i32 = 2_147_483_545;

/// The one data file a delete file applies to, if it names one or the bounds of its paths are
/// equal, as Iceberg Java's `ContentFileUtil.referencedDataFile` decides.
pub(crate) fn referenced_path(file: &DataFile) -> Option<String> {
    if let Some(path) = &file.referenced_data_file {
        return Some(path.clone());
    }
    let lower = file.lower_bounds.get(&DELETE_FILE_PATH_FIELD_ID)?;
    let upper = file.upper_bounds.get(&DELETE_FILE_PATH_FIELD_ID)?;
    if lower != upper {
        return None;
    }
    if let PrimitiveLiteral::String(path) = &lower.literal {
        Some(path.clone())
    } else {
        None
    }
}

fn equality_may_match(data: &DataFile, delete: &DataFile) -> bool {
    if data.record_count == 0 || delete.record_count == 0 {
        return false;
    }
    delete.equality_ids.iter().all(|id| {
        let data_nulls = data.null_value_counts.get(id).copied();
        let delete_nulls = delete.null_value_counts.get(id).copied();
        if (data_nulls == Some(data.record_count) && delete_nulls == Some(0))
            || (delete_nulls == Some(delete.record_count) && data_nulls == Some(0))
        {
            return false;
        }
        // Equality deletes match NULL and NaN keys as well as ordinary values.
        if data_nulls != Some(0) && delete_nulls != Some(0) {
            return true;
        }
        let bounds = [
            data.lower_bounds.get(id),
            data.upper_bounds.get(id),
            delete.lower_bounds.get(id),
            delete.upper_bounds.get(id),
        ];
        if bounds.iter().flatten().any(|bound| {
            matches!(
                bound.literal,
                PrimitiveLiteral::Float(_) | PrimitiveLiteral::Double(_)
            )
        }) && data.nan_value_counts.get(id) != Some(&0)
            && delete.nan_value_counts.get(id) != Some(&0)
        {
            return true;
        }
        let less = |left: Option<&Datum>, right: Option<&Datum>| {
            left.zip(right).is_some_and(|(left, right)| {
                // One of the files may predate the promotion of a date to a timestamp.
                (right.r#type.in_units(&left.literal))
                    .zip(left.r#type.in_units(&right.literal))
                    .and_then(|(left, right)| crate::datasource::predicate::compare(&left, &right))
                    .is_some_and(|order| order.is_lt())
            })
        };
        !less(bounds[1], bounds[2]) && !less(bounds[3], bounds[0])
    })
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]
    use super::*;
    use crate::spec::manifest::DataFileFormat;
    use crate::spec::types::{NestedField, PrimitiveType};

    const MICROS_PER_DAY: i64 = 86_400_000_000;

    /// The keys of a table with `d`, a DATE promoted to `primitive`, and spec 1 partitioned by it
    /// and by its day.
    fn promoted_keys(primitive: PrimitiveType) -> Arc<PartitionKeys> {
        let schema = |id, primitive| {
            Schema::builder()
                .with_schema_id(id)
                .with_fields([Arc::new(NestedField::optional(
                    1,
                    "d",
                    Type::Primitive(primitive),
                ))])
                .build()
                .unwrap()
        };
        let spec = PartitionSpec::builder()
            .with_spec_id(1)
            .add_field_with_id(1, 1000, "d", Transform::Identity)
            .add_field_with_id(1, 1001, "d_day", Transform::Day)
            .build();
        let schemas = [schema(0, PrimitiveType::Date), schema(1, primitive)];
        Arc::new(PartitionKeys::new(&[spec], &schemas))
    }

    fn values(values: [PrimitiveLiteral; 2]) -> Vec<Option<Literal>> {
        values.map(|value| Some(Literal::Primitive(value))).to_vec()
    }

    #[test]
    fn a_date_partition_keeps_its_key_when_promoted() {
        use PrimitiveLiteral::{Int, Long};
        for (primitive, per_day) in [
            (PrimitiveType::Timestamp, MICROS_PER_DAY),
            (PrimitiveType::TimestampNs, MICROS_PER_DAY * 1_000),
        ] {
            let keys = promoted_keys(primitive);
            let key = |d, day| keys.key(1, &values([d, Int(day)]));
            for day in [-1, 0, 1, 19723] {
                let midnight = i64::from(day) * per_day;
                assert_eq!(key(Int(day), day), key(Long(midnight), day));
                assert_ne!(key(Int(day), day), key(Long(midnight + 1), day));
                // A timestamp of as many units is not the day.
                if day != 0 {
                    assert_ne!(key(Int(day), day), key(Long(i64::from(day)), day));
                }
                // Neither is an index of the keys that a scan built before the promotion.
                assert_eq!(
                    key(Int(day), day),
                    PartitionKeys::default().key(1, &values([Int(day), Int(day)]))
                );
            }
            // A day that nanoseconds cannot represent has a key too.
            assert_ne!(key(Int(2_932_896), 0), key(Int(2_932_895), 0));
            assert_ne!(key(Int(2_932_896), 0), key(Long(2_932_896), 0));
        }
        // The keys of other partitions are as without a promotion.
        let keys = promoted_keys(PrimitiveType::Timestamp);
        let long = [Some(Literal::Primitive(Long(MICROS_PER_DAY)))];
        assert_eq!(keys.key(0, &long), PartitionKey::new(0, &long));
    }

    #[test]
    fn deletes_apply_across_the_promotion_of_a_date() {
        use PrimitiveLiteral::{Int, Long};
        let midnight = 19723 * MICROS_PER_DAY;
        let mut index = DeleteFileIndex::with_keys(promoted_keys(PrimitiveType::Timestamp));
        for (path, content, d) in [
            ("pos", DataContentType::PositionDeletes, midnight),
            ("eq", DataContentType::EqualityDeletes, midnight),
            ("eq-19723", DataContentType::EqualityDeletes, 19723),
        ] {
            let partition = values([Long(d), Int(19723)]);
            index
                .insert(make_delete(content, path, partition, 1, None, 5, false))
                .unwrap();
        }
        let (mut data, _) = unpartitioned_data("data.parquet", 1);
        data.partition_spec_id = 1;
        data.partition = values([Int(19723), Int(19723)]);
        let paths = |refs: &[DeleteFileRef]| {
            (refs.iter())
                .map(|r| r.data_file.file_path.clone())
                .collect::<Vec<_>>()
        };
        let merged = DeleteFileIndex::merged([&index]).unwrap();
        for matched in [
            index.for_data_file(&data, 1),
            merged.for_data_file(&data, 1),
        ] {
            assert_eq!(paths(&matched.positional), ["pos"]);
            assert_eq!(paths(&matched.equality), ["eq"]);
        }
    }

    /// The keys of a table `id BIGINT, d TIMESTAMP` partitioned by `bucket(d), id` in spec 1, with
    /// the schema of when `d` was a DATE if `dated`.
    fn bucketed_keys(dated: bool) -> Arc<PartitionKeys> {
        let schema = |id, primitive| {
            Schema::builder()
                .with_schema_id(id)
                .with_fields([
                    Arc::new(NestedField::optional(1, "d", Type::Primitive(primitive))),
                    Arc::new(NestedField::optional(
                        2,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                ])
                .build()
                .unwrap()
        };
        let spec = PartitionSpec::builder()
            .with_spec_id(1)
            .add_field_with_id(1, 1000, "d_bucket", Transform::Bucket(16))
            .add_field_with_id(2, 1001, "id", Transform::Identity)
            .build();
        let mut schemas = vec![schema(1, PrimitiveType::Timestamp)];
        if dated {
            schemas.insert(0, schema(0, PrimitiveType::Date));
        }
        Arc::new(PartitionKeys::new(&[spec], &schemas))
    }

    #[test]
    fn equality_deletes_apply_across_the_buckets_of_a_promoted_date() {
        let partition = |bucket: Option<i32>, id: i64| {
            vec![
                bucket.map(|bucket| Literal::Primitive(PrimitiveLiteral::Int(bucket))),
                Some(Literal::Primitive(PrimitiveLiteral::Long(id))),
            ]
        };
        let bounds = |file: &mut DataFile, datum: Datum| {
            file.null_value_counts.insert(1, 0);
            file.lower_bounds.insert(1, datum.clone());
            file.upper_bounds.insert(1, datum);
        };
        let midnight = |day: i64| {
            Datum::new(
                PrimitiveType::Timestamp,
                PrimitiveLiteral::Long(day * MICROS_PER_DAY),
            )
        };
        let equality = DataContentType::EqualityDeletes;
        let position = DataContentType::PositionDeletes;
        let deletes = |keys: &Arc<PartitionKeys>| {
            let mut index = DeleteFileIndex::with_keys(Arc::clone(keys));
            for (path, content, bucket, id, equality_ids, day, sequence) in [
                ("same", equality, Some(3), 7, vec![1, 2], 19723, 5),
                ("moved", equality, Some(9), 7, vec![2, 1], 19723, 5),
                // Its rows may equal others of their bucket only in `id`.
                ("by-id", equality, Some(9), 7, vec![2], 19723, 5),
                ("other-id", equality, Some(9), 8, vec![1, 2], 19723, 5),
                ("other-day", equality, Some(9), 7, vec![1, 2], 19724, 5),
                ("null", equality, None, 7, vec![1, 2], 19723, 5),
                ("older", equality, Some(9), 7, vec![1, 2], 19723, 1),
                ("position", position, Some(9), 7, vec![], 19723, 5),
            ] {
                let mut delete = make_delete(
                    content,
                    path,
                    partition(bucket, id),
                    1,
                    None,
                    sequence,
                    false,
                );
                delete.data_file.equality_ids = equality_ids;
                if content == equality {
                    bounds(&mut delete.data_file, midnight(day));
                }
                index.insert(delete).unwrap();
            }
            index
        };
        let day = Datum::new(PrimitiveType::Date, PrimitiveLiteral::Int(19723));
        for (dated, bound, bucket, expected) in [
            // By a schema of the table, whatever the bounds of the file are.
            (true, day.clone(), Some(3), vec!["same", "moved"]),
            (true, midnight(19723), Some(3), vec!["same", "moved"]),
            // By the bounds, once the table dropped that schema.
            (false, day, Some(3), vec!["same", "moved"]),
            // A timestamp that never was a date is in the bucket of its deletes.
            (false, midnight(19723), Some(3), vec!["same"]),
            // The NULL of a date is the NULL of a timestamp.
            (true, midnight(19723), None, vec!["null"]),
        ] {
            let keys = bucketed_keys(dated);
            let index = deletes(&keys);
            let (mut data, _) = unpartitioned_data("data.parquet", 1);
            data.partition_spec_id = 1;
            data.partition = partition(bucket, 7);
            bounds(&mut data, bound);
            let merged = DeleteFileIndex::merged([&index]).unwrap();
            for index in [&index, &merged] {
                let matched = index.for_data_file(&data, 1);
                let paths = (matched.equality.iter())
                    .map(|delete| delete.data_file.file_path.as_str())
                    .collect::<Vec<_>>();
                assert_eq!(paths, expected, "{dated} {bucket:?}");
                assert!(matched.positional.is_empty());
            }
        }
    }

    #[test]
    fn equality_bounds_compare_across_the_promotion_of_a_date() {
        let datum = |primitive: &PrimitiveType, day: i32| match primitive {
            PrimitiveType::Date => Datum::new(PrimitiveType::Date, PrimitiveLiteral::Int(day)),
            _ => Datum::new(
                primitive.clone(),
                PrimitiveLiteral::Long(i64::from(day) * MICROS_PER_DAY),
            ),
        };
        let (date, timestamp) = (PrimitiveType::Date, PrimitiveType::Timestamp);
        for (data_type, delete_type) in [(&date, &timestamp), (&timestamp, &date), (&date, &date)] {
            for (delete_day, matches) in [(19722, false), (19723, true), (19724, false)] {
                let bounded = |mut file: DataFile, primitive, day| {
                    file.null_value_counts.insert(1, 0);
                    file.lower_bounds.insert(1, datum(primitive, day));
                    file.upper_bounds.insert(1, datum(primitive, day));
                    file
                };
                let (data, _) = unpartitioned_data("data.parquet", 1);
                let equality = DataContentType::EqualityDeletes;
                let delete = make_delete(equality, "eq", vec![], 0, None, 5, true).data_file;
                assert_eq!(
                    equality_may_match(
                        &bounded(data, data_type, 19723),
                        &bounded(delete, delete_type, delete_day),
                    ),
                    matches,
                    "{data_type} {delete_type} {delete_day}"
                );
            }
        }
        // A day that nanoseconds cannot represent rules out nothing.
        let far = Datum::new(PrimitiveType::Date, PrimitiveLiteral::Int(2_932_896));
        let (mut data, _) = unpartitioned_data("data.parquet", 1);
        data.null_value_counts.insert(1, 0);
        data.lower_bounds.insert(1, far.clone());
        data.upper_bounds.insert(1, far);
        let equality = DataContentType::EqualityDeletes;
        let mut delete = make_delete(equality, "eq", vec![], 0, None, 5, true).data_file;
        delete.null_value_counts.insert(1, 0);
        let one = Datum::new(PrimitiveType::TimestampNs, PrimitiveLiteral::Long(1));
        delete.lower_bounds.insert(1, one.clone());
        delete.upper_bounds.insert(1, one);
        assert!(equality_may_match(&data, &delete));
    }

    fn unpartitioned_data(path: &str, seq: i64) -> (DataFile, i64) {
        (
            DataFile {
                content: DataContentType::Data,
                file_path: path.to_string(),
                file_format: DataFileFormat::Parquet,
                partition: vec![],
                record_count: 100,
                file_size_in_bytes: 1024,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                block_size_in_bytes: None,
                key_metadata: None,
                split_offsets: vec![],
                equality_ids: vec![],
                sort_order_id: None,
                first_row_id: None,
                partition_spec_id: 0,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
                text_index: None,
            },
            seq,
        )
    }

    fn make_delete(
        content: DataContentType,
        path: &str,
        partition: Vec<Option<Literal>>,
        partition_spec_id: i32,
        referenced_data_file: Option<String>,
        seq: i64,
        is_unpartitioned_spec: bool,
    ) -> DeleteFileRef {
        DeleteFileRef {
            data_file: DataFile {
                content,
                file_path: path.to_string(),
                file_format: DataFileFormat::Parquet,
                partition,
                record_count: 10,
                file_size_in_bytes: 256,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                block_size_in_bytes: None,
                key_metadata: None,
                split_offsets: vec![],
                equality_ids: if matches!(content, DataContentType::EqualityDeletes) {
                    vec![1]
                } else {
                    vec![]
                },
                sort_order_id: None,
                first_row_id: None,
                partition_spec_id,
                referenced_data_file,
                content_offset: None,
                content_size_in_bytes: None,
                text_index: None,
            },
            data_sequence_number: seq,
            partition_spec_id,
            is_unpartitioned_spec,
        }
    }

    #[test]
    fn position_delete_scoped_to_path_applies_when_seq_le() {
        let mut idx = DeleteFileIndex::new();
        idx.insert(make_delete(
            DataContentType::PositionDeletes,
            "s3://t/pd1.parquet",
            vec![],
            0,
            Some("s3://t/data1.parquet".to_string()),
            5,
            true,
        ))
        .unwrap();

        let (mut df, _) = unpartitioned_data("s3://t/data1.parquet", 5);
        df.partition_spec_id = 0;

        // data_seq <= delete_seq: applies
        let m = idx.for_data_file(&df, 5);
        assert_eq!(m.positional.len(), 1);
        assert!(m.equality.is_empty());

        // data_seq > delete_seq: does not apply
        let m = idx.for_data_file(&df, 6);
        assert!(m.positional.is_empty());
    }

    #[test]
    fn position_delete_scoped_to_partition_requires_matching_partition() {
        let mut idx = DeleteFileIndex::new();
        idx.insert(make_delete(
            DataContentType::PositionDeletes,
            "s3://t/pd1.parquet",
            vec![Some(Literal::Primitive(PrimitiveLiteral::Int(10)))],
            1,
            None,
            7,
            false,
        ))
        .unwrap();

        // Matching partition, data_seq <= delete_seq: applies
        let (mut df, _) = unpartitioned_data("s3://t/data2.parquet", 3);
        df.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(10)))];
        df.partition_spec_id = 1;
        let m = idx.for_data_file(&df, 3);
        assert_eq!(m.positional.len(), 1);

        // Different partition value: does not apply
        df.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(20)))];
        let m = idx.for_data_file(&df, 3);
        assert!(m.positional.is_empty());
    }

    #[test]
    fn equality_delete_requires_strict_less_than() {
        let mut idx = DeleteFileIndex::new();
        idx.insert(make_delete(
            DataContentType::EqualityDeletes,
            "s3://t/eq1.parquet",
            vec![Some(Literal::Primitive(PrimitiveLiteral::Int(42)))],
            1,
            None,
            10,
            false,
        ))
        .unwrap();

        let (mut df, _) = unpartitioned_data("s3://t/d.parquet", 0);
        df.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(42)))];
        df.partition_spec_id = 1;

        // data_seq < delete_seq: applies
        let m = idx.for_data_file(&df, 9);
        assert_eq!(m.equality.len(), 1);

        // data_seq == delete_seq: does not apply (spec: strictly less than)
        let m = idx.for_data_file(&df, 10);
        assert!(m.equality.is_empty());

        // data_seq > delete_seq: does not apply
        let m = idx.for_data_file(&df, 11);
        assert!(m.equality.is_empty());
    }

    #[test]
    fn equality_bounds_keep_possible_null_and_nan_matches() {
        use crate::spec::{Datum, PrimitiveType};
        for (nulls, nans, expected) in [
            (Some(0), Some(0), false),
            (Some(1), Some(0), true),
            (None, Some(0), true),
            (Some(0), Some(1), true),
            (Some(0), None, true),
        ] {
            let (mut data, _) = unpartitioned_data("data", 1);
            let mut delete = make_delete(
                DataContentType::EqualityDeletes,
                "delete",
                vec![],
                0,
                None,
                2,
                true,
            );
            for (file, value) in [(&mut data, 1.0), (&mut delete.data_file, 2.0)] {
                file.lower_bounds.insert(
                    1,
                    Datum::new(
                        PrimitiveType::Double,
                        PrimitiveLiteral::Double(value.into()),
                    ),
                );
                file.upper_bounds = file.lower_bounds.clone();
                file.null_value_counts = nulls.map(|count| (1, count)).into_iter().collect();
                file.nan_value_counts = nans.map(|count| (1, count)).into_iter().collect();
            }
            let mut index = DeleteFileIndex::new();
            index.insert(delete).unwrap();
            assert_eq!(!index.for_data_file(&data, 1).equality.is_empty(), expected);
            assert!(index.for_data_file(&data, 2).equality.is_empty());
        }
    }

    #[test]
    fn position_path_bounds_only_infer_a_single_target() {
        use crate::spec::{Datum, PrimitiveType};
        for upper in ["target", "z-other"] {
            let mut delete = make_delete(
                DataContentType::PositionDeletes,
                "delete",
                vec![],
                0,
                None,
                2,
                true,
            );
            delete.data_file.lower_bounds.insert(
                2_147_483_546,
                Datum::new(
                    PrimitiveType::String,
                    PrimitiveLiteral::String("target".into()),
                ),
            );
            delete.data_file.upper_bounds.insert(
                2_147_483_546,
                Datum::new(
                    PrimitiveType::String,
                    PrimitiveLiteral::String(upper.into()),
                ),
            );
            let mut index = DeleteFileIndex::new();
            index.insert(delete).unwrap();
            let (target, _) = unpartitioned_data("target", 2);
            let (other, _) = unpartitioned_data("other", 2);
            assert_eq!(index.for_data_file(&target, 2).positional.len(), 1);
            assert_eq!(
                index.for_data_file(&other, 2).positional.len(),
                usize::from(upper != "target")
            );
            assert!(index.for_data_file(&target, 3).positional.is_empty());
        }
    }

    #[test]
    fn global_equality_applies_across_partitions() {
        let mut idx = DeleteFileIndex::new();
        idx.insert(make_delete(
            DataContentType::EqualityDeletes,
            "s3://t/eq-global.parquet",
            vec![],
            0,
            None,
            20,
            true, // unpartitioned spec, so global
        ))
        .unwrap();

        let (mut df, _) = unpartitioned_data("s3://t/d.parquet", 5);
        df.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(99)))];
        df.partition_spec_id = 2;
        let m = idx.for_data_file(&df, 5);
        assert_eq!(m.equality.len(), 1);

        // Different partition, still applies (global)
        df.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(777)))];
        df.partition_spec_id = 3;
        let m = idx.for_data_file(&df, 5);
        assert_eq!(m.equality.len(), 1);
    }

    #[test]
    fn partition_keys_preserve_numeric_promotions() {
        let key = |value| PartitionKey::new(0, &[Some(Literal::Primitive(value))]);
        for value in [i32::MIN, -1, 0, 1, i32::MAX] {
            assert_eq!(
                key(PrimitiveLiteral::Int(value)),
                key(PrimitiveLiteral::Long(i64::from(value)))
            );
        }
        for value in [
            f32::NEG_INFINITY,
            -0.0,
            0.0,
            0.1,
            f32::MAX,
            f32::INFINITY,
            f32::NAN,
        ] {
            assert_eq!(
                key(PrimitiveLiteral::Float(OrderedFloat(value))),
                key(PrimitiveLiteral::Double(OrderedFloat(f64::from(value))))
            );
        }
        assert_ne!(
            key(PrimitiveLiteral::Int(-1)),
            key(PrimitiveLiteral::Long(i64::MAX))
        );
        assert_ne!(
            key(PrimitiveLiteral::Float(OrderedFloat(0.1))),
            key(PrimitiveLiteral::Double(OrderedFloat(0.1)))
        );
        assert_ne!(
            key(PrimitiveLiteral::Int(1)),
            key(PrimitiveLiteral::Double(OrderedFloat(1.0)))
        );
    }

    #[test]
    fn floating_point_partition_key_matches_iceberg_equality() {
        let pos_zero = vec![Some(Literal::Primitive(PrimitiveLiteral::Float(
            OrderedFloat(0.0f32),
        )))];
        let neg_zero = vec![Some(Literal::Primitive(PrimitiveLiteral::Float(
            OrderedFloat(-0.0f32),
        )))];
        let k_pos = PartitionKey::new(0, &pos_zero);
        let k_neg = PartitionKey::new(0, &neg_zero);
        // Per spec: +0.0 and -0.0 have distinct bit patterns, so distinct keys.
        assert_ne!(k_pos, k_neg);

        // Same float re-encoded produces identical keys.
        let pos_zero_dup = vec![Some(Literal::Primitive(PrimitiveLiteral::Float(
            OrderedFloat(0.0f32),
        )))];
        let k_dup = PartitionKey::new(0, &pos_zero_dup);
        assert_eq!(k_pos, k_dup);

        let float_nan = vec![Some(Literal::Primitive(PrimitiveLiteral::Float(
            OrderedFloat(f32::from_bits(0x7fc0_0001)),
        )))];
        let other_float_nan = vec![Some(Literal::Primitive(PrimitiveLiteral::Float(
            OrderedFloat(f32::from_bits(0xffc0_0042)),
        )))];
        assert_eq!(
            PartitionKey::new(0, &float_nan),
            PartitionKey::new(0, &other_float_nan)
        );

        let double_nan = vec![Some(Literal::Primitive(PrimitiveLiteral::Double(
            OrderedFloat(f64::from_bits(0x7ff8_0000_0000_0001)),
        )))];
        let other_double_nan = vec![Some(Literal::Primitive(PrimitiveLiteral::Double(
            OrderedFloat(f64::from_bits(0xfff8_0000_0000_0042)),
        )))];
        assert_eq!(
            PartitionKey::new(0, &double_nan),
            PartitionKey::new(0, &other_double_nan)
        );
    }

    #[test]
    fn deletion_vector_supersedes_position_deletes_and_rejects_duplicates() {
        let mut dv = make_delete(
            DataContentType::PositionDeletes,
            "s3://t/dv.puffin",
            vec![],
            0,
            Some("s3://t/d.parquet".to_string()),
            5,
            true,
        );
        dv.data_file.file_format = DataFileFormat::Puffin;
        dv.data_file.content_offset = Some(64);
        dv.data_file.content_size_in_bytes = Some(128);
        assert!(dv.is_deletion_vector());

        dv.data_file.file_size_in_bytes = 256;
        let mut idx = DeleteFileIndex::new();
        idx.insert(dv.clone()).unwrap();
        let mut older = dv.clone();
        older.data_file.file_format = DataFileFormat::Parquet;
        older.data_file.content_offset = None;
        older.data_file.content_size_in_bytes = None;
        idx.insert(older).unwrap();
        let mut data = dv.data_file.clone();
        data.content = DataContentType::Data;
        data.file_path = "s3://t/d.parquet".to_string();
        assert_eq!(idx.for_data_file(&data, 5).positional, vec![dv.clone()]);
        assert!(idx.for_data_file(&data, 6).is_empty());
        data.partition_spec_id = 1;
        assert!(idx.for_data_file(&data, 5).is_empty());
        assert!(idx.insert(dv).is_err());
    }

    #[test]
    fn indexes_of_several_manifests_find_what_their_merge_finds() {
        let dv = |path: &str, target: &str| {
            let mut dv = make_delete(
                DataContentType::PositionDeletes,
                path,
                vec![],
                0,
                Some(target.to_string()),
                5,
                true,
            );
            dv.data_file.file_format = DataFileFormat::Puffin;
            dv.data_file.content_offset = Some(64);
            dv.data_file.content_size_in_bytes = Some(128);
            dv.data_file.file_size_in_bytes = 256;
            dv
        };
        let index = |files: Vec<DeleteFileRef>| {
            let mut index = DeleteFileIndex::new();
            for file in files {
                index.insert(file).unwrap();
            }
            index
        };
        let partition_pos = make_delete(
            DataContentType::PositionDeletes,
            "s3://t/pos.parquet",
            vec![],
            0,
            None,
            5,
            true,
        );
        let global = make_delete(
            DataContentType::EqualityDeletes,
            "s3://t/eq.parquet",
            vec![],
            0,
            None,
            6,
            true,
        );
        let first = index(vec![
            partition_pos.clone(),
            dv("s3://t/a.puffin", "s3://t/a.parquet"),
        ]);
        let second = index(vec![global.clone(), partition_pos.clone()]);
        let merged = DeleteFileIndex::merged([&first, &second]).unwrap();
        for path in ["s3://t/a.parquet", "s3://t/b.parquet"] {
            let (mut data, seq) = unpartitioned_data(path, 4);
            data.partition_spec_id = 0;
            let apart = DeleteFileIndex::for_data_file_in(&[&first, &second], &data, seq).unwrap();
            let together = merged.for_data_file(&data, seq);
            assert_eq!(apart.positional, together.positional, "{path}");
            assert_eq!(apart.equality, together.equality, "{path}");
            assert_eq!(together.equality, vec![global.clone()]);
        }
        // Deletion vectors of one data file in two manifests.
        let third = index(vec![dv("s3://t/a2.puffin", "s3://t/a.parquet")]);
        assert!(DeleteFileIndex::merged([&first, &third]).is_err());
        let (data, seq) = unpartitioned_data("s3://t/a.parquet", 4);
        assert!(DeleteFileIndex::for_data_file_in(&[&first, &third], &data, seq).is_err());
        let (data, seq) = unpartitioned_data("s3://t/b.parquet", 4);
        assert!(DeleteFileIndex::for_data_file_in(&[&first, &third], &data, seq).is_ok());
    }

    #[test]
    fn parquet_pos_delete_with_content_offset_is_not_dv() {
        let mut pos = make_delete(
            DataContentType::PositionDeletes,
            "s3://t/pos-deletes.parquet",
            vec![],
            0,
            Some("s3://t/d.parquet".to_string()),
            5,
            true,
        );
        assert_eq!(pos.data_file.file_format, DataFileFormat::Parquet);
        pos.data_file.content_offset = Some(64);
        pos.data_file.content_size_in_bytes = Some(128);
        assert!(!pos.is_deletion_vector());

        let mut idx = DeleteFileIndex::new();
        assert!(idx.insert(pos).is_ok());
    }

    #[test]
    fn non_delete_file_rejected_at_insert() {
        let mut data_like = make_delete(
            DataContentType::PositionDeletes,
            "s3://t/x.parquet",
            vec![],
            0,
            None,
            5,
            true,
        );
        data_like.data_file.content = DataContentType::Data;
        let mut idx = DeleteFileIndex::new();
        let err = idx.insert(data_like).unwrap_err();
        assert!(matches!(err, DeleteIndexError::NotADeleteFile(_)));
    }
}
