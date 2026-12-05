//! From an Iceberg table's current snapshot to the [`TableState`] that the maintenance policy
//! reads.

use std::collections::{BTreeMap, HashMap};

use lakeserve_iceberg::live_files::LiveTable;
use lakeserve_iceberg::spec::types::{PrimitiveType, Type};
use lakeserve_iceberg::spec::{
    Literal, PartitionSpec as IcebergSpec, PrimitiveLiteral, Schema, TableMetadata,
    Transform as IcebergTransform,
};
use lakeserve_maintenance::{
    DataFile, ManifestStats, MaintenanceError, PartitionField, PartitionKey, PartitionSpec,
    PartitionValue, SnapshotInfo, TableProperties, TableState, Transform,
};

/// The table property that takes a table out of automatic maintenance (`false`), or puts a
/// table of a catalog whose tables are not maintained by default under it (`true`).
pub const ENABLED_PROPERTY: &str = "lakeserve.maintenance.enabled";

/// What the property says, if the table sets it to `true` or `false`.
pub(crate) fn enabled_property(properties: &HashMap<String, String>) -> Option<bool> {
    let value = properties.get(ENABLED_PROPERTY)?.trim();
    if value.eq_ignore_ascii_case("true") {
        Some(true)
    } else if value.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

/// How a column that a partition is derived from is compared with a value in SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnKind {
    Date,
    /// A timestamp without a time zone.
    Timestamp,
    /// A timestamp with a time zone.
    TimestampTz,
    /// A type whose values are spelled as they are: a boolean, an integer, a string.
    Plain,
}

/// The kinds of the columns that the partition fields of a table's state name, by the column
/// as the fields name it.
pub(crate) type ColumnKinds = HashMap<String, ColumnKind>;

/// A column name as SQL takes it.
pub(crate) fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// The source column of a partition field, if a filter can name it and its values can be
/// spelled: a top-level column of one of the types below.
fn source_column(schema: &Schema, source_id: i32) -> Option<(String, PrimitiveType, ColumnKind)> {
    let field = schema
        .as_struct()
        .fields()
        .iter()
        .find(|field| field.id == source_id)?;
    let Type::Primitive(primitive) = field.field_type.as_ref() else {
        return None;
    };
    let kind = match primitive {
        PrimitiveType::Date => ColumnKind::Date,
        PrimitiveType::Timestamp => ColumnKind::Timestamp,
        PrimitiveType::Timestamptz => ColumnKind::TimestampTz,
        PrimitiveType::Boolean
        | PrimitiveType::Int
        | PrimitiveType::Long
        | PrimitiveType::String => ColumnKind::Plain,
        _ => return None,
    };
    Some((quoted(&field.name), primitive.clone(), kind))
}

/// The fields of a spec as the policy reads them. A field whose partition a filter over its
/// column cannot select keeps its place with a transform the policy does not know, so that
/// the policy covers it with a wider call.
fn spec_fields(spec: &IcebergSpec, schema: Option<&Schema>, kinds: &mut ColumnKinds) -> PartitionSpec {
    let fields = spec
        .fields()
        .iter()
        .map(|field| {
            let unnamed = |why: &str| PartitionField {
                name: field.name.clone(),
                source_column: String::new(),
                transform: Transform::Other(format!("{} ({why})", field.transform)),
            };
            if field.transform == IcebergTransform::Void {
                return PartitionField {
                    name: field.name.clone(),
                    source_column: String::new(),
                    transform: Transform::Void,
                };
            }
            let Some((column, primitive, kind)) =
                schema.and_then(|schema| source_column(schema, field.source_id))
            else {
                return unnamed("no column a filter can name");
            };
            let time = matches!(
                kind,
                ColumnKind::Date | ColumnKind::Timestamp | ColumnKind::TimestampTz
            );
            let transform = match field.transform {
                IcebergTransform::Identity => Transform::Identity,
                IcebergTransform::Year if time => Transform::Year,
                IcebergTransform::Month if time => Transform::Month,
                IcebergTransform::Day if time => Transform::Day,
                IcebergTransform::Hour if kind != ColumnKind::Date && time => Transform::Hour,
                IcebergTransform::Bucket(buckets) => Transform::Bucket(buckets),
                IcebergTransform::Truncate(width)
                    if matches!(primitive, PrimitiveType::Int | PrimitiveType::Long) =>
                {
                    Transform::Truncate(width)
                }
                _ => return unnamed("not a range of its column"),
            };
            kinds.insert(column.clone(), kind);
            PartitionField {
                name: field.name.clone(),
                source_column: column,
                transform,
            }
        })
        .collect();
    PartitionSpec { fields }
}

/// One value of a file's partition tuple, under the field the policy was given for it.
fn partition_value(
    field: Option<&PartitionField>,
    kinds: &ColumnKinds,
    value: Option<&Literal>,
) -> PartitionValue {
    let other = |literal: &Literal| PartitionValue::Other {
        type_name: field.map_or_else(String::new, |field| field.name.clone()),
        text: format!("{literal:?}"),
    };
    let literal = match value {
        None | Some(Literal::Null) => return PartitionValue::Null,
        Some(literal) => literal,
    };
    let Literal::Primitive(primitive) = literal else {
        return other(literal);
    };
    let Some(field) = field else {
        return other(literal);
    };
    let kind = kinds.get(&field.source_column).copied();
    match (&field.transform, primitive) {
        (Transform::Identity, PrimitiveLiteral::Boolean(value)) => PartitionValue::Boolean(*value),
        (Transform::Identity, PrimitiveLiteral::Int(days)) if kind == Some(ColumnKind::Date) => {
            PartitionValue::Date(*days)
        }
        (Transform::Identity, PrimitiveLiteral::Long(micros))
            if matches!(
                kind,
                Some(ColumnKind::Timestamp | ColumnKind::TimestampTz)
            ) =>
        {
            PartitionValue::Timestamp(*micros)
        }
        (Transform::Identity | Transform::Truncate(_), PrimitiveLiteral::String(text)) => {
            PartitionValue::String(text.clone())
        }
        (Transform::Day, PrimitiveLiteral::Int(days)) => PartitionValue::Date(*days),
        (
            Transform::Identity
            | Transform::Year
            | Transform::Month
            | Transform::Hour
            | Transform::Bucket(_)
            | Transform::Truncate(_),
            PrimitiveLiteral::Int(value),
        ) => PartitionValue::Int(i64::from(*value)),
        (
            Transform::Identity | Transform::Truncate(_) | Transform::Hour,
            PrimitiveLiteral::Long(value),
        ) => PartitionValue::Int(*value),
        _ => other(literal),
    }
}

/// When the snapshot that wrote rows at a data sequence number was committed: that snapshot's
/// time, or of the newest retained snapshot before it, or of the oldest retained one.
fn added_at(snapshots: &[(i64, i64)], sequence_number: i64) -> Option<i64> {
    let after = snapshots.partition_point(|(sequence, _)| *sequence <= sequence_number);
    match after.checked_sub(1) {
        Some(index) => snapshots.get(index),
        None => snapshots.first(),
    }
    .map(|(_, timestamp_ms)| *timestamp_ms)
}

fn snapshots(metadata: &TableMetadata) -> Vec<SnapshotInfo> {
    metadata
        .snapshots
        .iter()
        .map(|snapshot| {
            let id = snapshot.snapshot_id();
            SnapshotInfo {
                snapshot_id: id,
                timestamp_ms: snapshot.timestamp_ms(),
                referenced: metadata.current_snapshot_id == Some(id)
                    || metadata
                        .refs
                        .values()
                        .any(|reference| reference.snapshot_id == id),
            }
        })
        .collect()
}

/// The state of `table`, and the kinds of the columns its partition fields name.
pub(crate) fn table_state(table: &LiveTable) -> Result<(TableState, ColumnKinds), MaintenanceError> {
    let metadata = table.metadata.as_ref();
    let properties = TableProperties::from_properties(
        metadata
            .properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )?;
    let schema = metadata.current_schema();
    let mut kinds = ColumnKinds::new();
    let mut specs = BTreeMap::new();
    for spec in &metadata.partition_specs {
        specs.insert(spec.spec_id(), spec_fields(spec, schema, &mut kinds));
    }
    let mut times: Vec<(i64, i64)> = metadata
        .snapshots
        .iter()
        .map(|snapshot| (snapshot.sequence_number(), snapshot.timestamp_ms()))
        .collect();
    times.sort_unstable();
    let data_files = table
        .data_files
        .iter()
        .map(|live| {
            let file = live.file.as_ref();
            let spec = specs.get(&file.partition_spec_id);
            let values = file
                .partition
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    let field = spec.and_then(|spec: &PartitionSpec| spec.fields.get(index));
                    partition_value(field, &kinds, value.as_ref())
                })
                .collect();
            DataFile {
                partition: PartitionKey {
                    spec_id: file.partition_spec_id,
                    values,
                },
                size_bytes: file.file_size_in_bytes,
                record_count: file.record_count,
                deleted_rows: live.deleted_records,
                delete_files: u32::try_from(live.delete_files).unwrap_or(u32::MAX),
                added_at_ms: added_at(&times, live.data_sequence_number),
            }
        })
        .collect();
    let sorted = metadata.default_sort_order_id.is_some_and(|id| {
        metadata
            .sort_orders
            .iter()
            .any(|order| order.order_id == i64::from(id) && !order.is_unsorted())
    });
    let state = TableState {
        specs,
        data_files,
        delete_file_count: table.delete_files,
        snapshots: snapshots(metadata),
        manifests: ManifestStats {
            count: table.manifests,
            bytes: table.manifest_bytes,
        },
        properties,
        sorted,
    };
    Ok((state, kinds))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_as_old_as_the_snapshot_of_its_sequence_number() {
        let snapshots = [(3, 300), (5, 500), (8, 800)];
        assert_eq!(added_at(&snapshots, 5), Some(500));
        assert_eq!(added_at(&snapshots, 6), Some(500));
        assert_eq!(added_at(&snapshots, 9), Some(800));
        assert_eq!(added_at(&snapshots, 1), Some(300));
        assert_eq!(added_at(&[], 1), None);
    }

    #[test]
    fn the_property_opts_a_table_in_or_out() {
        let properties = |value: &str| {
            HashMap::from([(ENABLED_PROPERTY.to_string(), value.to_string())])
        };
        assert_eq!(enabled_property(&properties("false")), Some(false));
        assert_eq!(enabled_property(&properties(" TRUE ")), Some(true));
        assert_eq!(enabled_property(&properties("maybe")), None);
        assert_eq!(enabled_property(&HashMap::new()), None);
    }

    #[test]
    fn names_are_quoted_for_sql() {
        assert_eq!(quoted("ts"), "`ts`");
        assert_eq!(quoted("a`b"), "`a``b`");
    }
}
