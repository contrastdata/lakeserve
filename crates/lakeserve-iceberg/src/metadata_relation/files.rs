use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray, new_empty_array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};

use crate::datasource::type_converter::iceberg_type_to_arrow;
use crate::spec::schema::visit_fields_bfs;
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::types::{ListType, MapType, NestedField, PrimitiveType, StructType, Type};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, PartitionSpec, Schema, TableMetadata,
};
use crate::utils::conversions::to_scalar;

#[derive(Clone)]
struct ReadableField {
    id: i32,
    name: String,
    primitive: PrimitiveType,
}

pub(super) fn schema(metadata: &TableMetadata) -> Result<SchemaRef> {
    let partition_type = unified_partition_type(metadata)?;
    let readable_fields = readable_fields(metadata)?;
    let mut fields = vec![
        Field::new("content", DataType::Int32, true),
        Field::new("file_path", DataType::Utf8, false),
        Field::new("file_format", DataType::Utf8, false),
        Field::new("spec_id", DataType::Int32, true),
    ];
    fields.extend(partition_field(partition_type)?);
    fields.extend([
        Field::new("record_count", DataType::Int64, false),
        Field::new("file_size_in_bytes", DataType::Int64, false),
        Field::new(
            "column_sizes",
            iceberg_type_to_arrow(&count_map_type())?,
            true,
        ),
        Field::new(
            "value_counts",
            iceberg_type_to_arrow(&count_map_type())?,
            true,
        ),
        Field::new(
            "null_value_counts",
            iceberg_type_to_arrow(&count_map_type())?,
            true,
        ),
        Field::new(
            "nan_value_counts",
            iceberg_type_to_arrow(&count_map_type())?,
            true,
        ),
        Field::new(
            "lower_bounds",
            iceberg_type_to_arrow(&bound_map_type())?,
            true,
        ),
        Field::new(
            "upper_bounds",
            iceberg_type_to_arrow(&bound_map_type())?,
            true,
        ),
        Field::new("key_metadata", DataType::Binary, true),
        Field::new(
            "split_offsets",
            iceberg_type_to_arrow(&i64_list_type())?,
            true,
        ),
        Field::new(
            "equality_ids",
            iceberg_type_to_arrow(&i32_list_type())?,
            true,
        ),
        Field::new("sort_order_id", DataType::Int32, true),
        Field::new("first_row_id", DataType::Int64, true),
        Field::new("referenced_data_file", DataType::Utf8, true),
        Field::new("content_offset", DataType::Int64, true),
        Field::new("content_size_in_bytes", DataType::Int64, true),
        Field::new(
            "readable_metrics",
            readable_metrics_type(&readable_fields)?,
            true,
        ),
    ]);
    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// The `partition` column of a table with partitions of `partition_type`, if it has any.
pub(super) fn partition_field(partition_type: StructType) -> Result<Option<Field>> {
    if partition_type.fields().is_empty() {
        return Ok(None);
    }
    let data_type = iceberg_type_to_arrow(&Type::Struct(partition_type))?;
    Ok(Some(Field::new("partition", data_type, false)))
}

/// The columns of a schema that [`schema`] has, for the content files of manifests.
pub(crate) struct FilesProjection<'a> {
    metadata: &'a TableMetadata,
    schema: SchemaRef,
    partition_type: StructType,
    readable_fields: Vec<ReadableField>,
}

impl<'a> FilesProjection<'a> {
    pub(super) fn try_new(metadata: &'a TableMetadata, schema: SchemaRef) -> Result<Self> {
        let partition_type = unified_partition_type(metadata)?;
        let readable_fields = if schema
            .fields()
            .iter()
            .any(|field| field.name() == "readable_metrics")
        {
            readable_fields(metadata)?
        } else {
            vec![]
        };
        Ok(Self {
            metadata,
            schema,
            partition_type,
            readable_fields,
        })
    }

    pub(super) fn batch<F: Borrow<DataFile>>(&self, files: &[F]) -> Result<RecordBatch> {
        if files.is_empty() {
            let columns = self
                .schema
                .fields()
                .iter()
                .map(|field| new_empty_array(field.data_type()))
                .collect();
            return RecordBatch::try_new(self.schema.clone(), columns).map_err(Into::into);
        }
        let columns = self
            .schema
            .fields()
            .iter()
            .map(|field| {
                let name = field.name();
                if let Some(column) = flat_column(files, name)? {
                    return Ok(column);
                }
                let values = files
                    .iter()
                    .map(|file| {
                        nested_value(
                            self.metadata,
                            file.borrow(),
                            &self.partition_type,
                            &self.readable_fields,
                            name,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;
                ScalarValue::iter_to_array(values)
            })
            .collect::<Result<Vec<ArrayRef>>>()?;
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(files.len())),
        )
        .map_err(Into::into)
    }
}

/// The column `name` of `files`, built directly, if it holds one primitive value per file.
fn flat_column<F: Borrow<DataFile>>(files: &[F], name: &str) -> Result<Option<ArrayRef>> {
    let files = || files.iter().map(Borrow::borrow);
    let counts = |count: fn(&DataFile) -> u64| -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from(
            files()
                .map(|file| u64_to_i64(count(file), name))
                .collect::<Result<Vec<_>>>()?,
        )))
    };
    Ok(Some(match name {
        "content" => Arc::new(Int32Array::from_iter_values(files().map(
            |file| match file.content {
                DataContentType::Data => 0,
                DataContentType::PositionDeletes => 1,
                DataContentType::EqualityDeletes => 2,
            },
        ))),
        "file_path" => Arc::new(StringArray::from_iter_values(
            files().map(|file| file.file_path.as_str()),
        )),
        "file_format" => Arc::new(StringArray::from_iter_values(
            files().map(|file| file_format_name(file.file_format)),
        )),
        "spec_id" => Arc::new(Int32Array::from_iter_values(
            files().map(|file| file.partition_spec_id),
        )),
        "record_count" => counts(|file| file.record_count)?,
        "file_size_in_bytes" => counts(|file| file.file_size_in_bytes)?,
        "key_metadata" => Arc::new(BinaryArray::from_iter(
            files().map(|file| file.key_metadata.as_deref()),
        )),
        "sort_order_id" => Arc::new(Int32Array::from_iter(
            files().map(|file| file.sort_order_id),
        )),
        "first_row_id" => Arc::new(Int64Array::from_iter(files().map(|file| file.first_row_id))),
        "referenced_data_file" => Arc::new(StringArray::from_iter(
            files().map(|file| file.referenced_data_file.as_deref()),
        )),
        "content_offset" => Arc::new(Int64Array::from_iter(
            files().map(|file| file.content_offset),
        )),
        "content_size_in_bytes" => Arc::new(Int64Array::from_iter(
            files().map(|file| file.content_size_in_bytes),
        )),
        _ => return Ok(None),
    }))
}

/// The value of the nested column `name` for `file`.
fn nested_value(
    metadata: &TableMetadata,
    file: &DataFile,
    partition_type: &StructType,
    readable_fields: &[ReadableField],
    name: &str,
) -> Result<ScalarValue> {
    Ok(match name {
        "partition" => partition_value(&metadata.partition_specs, file, partition_type)?,
        "column_sizes" => count_map_scalar(&file.column_sizes)?,
        "value_counts" => count_map_scalar(&file.value_counts)?,
        "null_value_counts" => count_map_scalar(&file.null_value_counts)?,
        "nan_value_counts" => count_map_scalar(&file.nan_value_counts)?,
        "lower_bounds" => bound_map_scalar(&file.lower_bounds)?,
        "upper_bounds" => bound_map_scalar(&file.upper_bounds)?,
        "split_offsets" => i64_list_scalar(&file.split_offsets)?,
        "equality_ids" => i32_list_scalar(&file.equality_ids)?,
        "readable_metrics" => readable_metrics_scalar(file, readable_fields)?,
        _ => {
            return Err(DataFusionError::Internal(format!(
                "Unknown Iceberg file metadata column: {name}"
            )));
        }
    })
}

fn count_map_type() -> Type {
    Type::Map(MapType::new(
        Arc::new(NestedField::map_key_element(
            1,
            Type::Primitive(PrimitiveType::Int),
        )),
        Arc::new(NestedField::map_value_element(
            2,
            Type::Primitive(PrimitiveType::Long),
            true,
        )),
    ))
}

fn bound_map_type() -> Type {
    Type::Map(MapType::new(
        Arc::new(NestedField::map_key_element(
            1,
            Type::Primitive(PrimitiveType::Int),
        )),
        Arc::new(NestedField::map_value_element(
            2,
            Type::Primitive(PrimitiveType::Binary),
            true,
        )),
    ))
}

fn count_map_scalar(values: &std::collections::HashMap<i32, u64>) -> Result<ScalarValue> {
    let map_type = count_map_type();
    if values.is_empty() {
        return null_scalar(&iceberg_type_to_arrow(&map_type)?);
    }
    let mut entries = values.iter().collect::<Vec<_>>();
    entries.sort_by_key(|(key, _)| **key);
    let literal = Literal::Map(
        entries
            .into_iter()
            .map(|(key, value)| {
                Ok((
                    Literal::Primitive(PrimitiveLiteral::Int(*key)),
                    Some(Literal::Primitive(PrimitiveLiteral::Long(u64_to_i64(
                        *value,
                        "file metric",
                    )?))),
                ))
            })
            .collect::<Result<Vec<_>>>()?,
    );
    to_scalar(&literal, &map_type)
}

fn bound_map_scalar(
    values: &std::collections::HashMap<i32, crate::spec::Datum>,
) -> Result<ScalarValue> {
    let map_type = bound_map_type();
    if values.is_empty() {
        return null_scalar(&iceberg_type_to_arrow(&map_type)?);
    }
    let mut entries = values.iter().collect::<Vec<_>>();
    entries.sort_by_key(|(key, _)| **key);
    let literal = Literal::Map(
        entries
            .into_iter()
            .map(|(key, datum)| {
                let bytes = datum.to_bytes().map_err(DataFusionError::Plan)?;
                Ok((
                    Literal::Primitive(PrimitiveLiteral::Int(*key)),
                    Some(Literal::Primitive(PrimitiveLiteral::Binary(bytes))),
                ))
            })
            .collect::<Result<Vec<_>>>()?,
    );
    to_scalar(&literal, &map_type)
}

fn i64_list_type() -> Type {
    Type::List(ListType::new(Arc::new(NestedField::list_element(
        1,
        Type::Primitive(PrimitiveType::Long),
        true,
    ))))
}

fn i32_list_type() -> Type {
    Type::List(ListType::new(Arc::new(NestedField::list_element(
        1,
        Type::Primitive(PrimitiveType::Int),
        true,
    ))))
}

fn i64_list_scalar(values: &[i64]) -> Result<ScalarValue> {
    let list_type = i64_list_type();
    if values.is_empty() {
        return null_scalar(&iceberg_type_to_arrow(&list_type)?);
    }
    to_scalar(
        &Literal::List(
            values
                .iter()
                .map(|value| Some(Literal::Primitive(PrimitiveLiteral::Long(*value))))
                .collect(),
        ),
        &list_type,
    )
}

fn i32_list_scalar(values: &[i32]) -> Result<ScalarValue> {
    let list_type = i32_list_type();
    if values.is_empty() {
        return null_scalar(&iceberg_type_to_arrow(&list_type)?);
    }
    to_scalar(
        &Literal::List(
            values
                .iter()
                .map(|value| Some(Literal::Primitive(PrimitiveLiteral::Int(*value))))
                .collect(),
        ),
        &list_type,
    )
}

/// The `partition` column of `file`: its partition values as fields of `partition_type`, the
/// type that [`partition_type_of`] makes.
pub(crate) fn partition_value(
    specs: &[PartitionSpec],
    file: &DataFile,
    partition_type: &StructType,
) -> Result<ScalarValue> {
    to_scalar(
        &unified_partition(specs, file, partition_type)?,
        &Type::Struct(partition_type.clone()),
    )
}

/// The partition values of `file` as fields of `partition_type`, by their field ids: null for a
/// field that the file's own partition spec does not have.
pub(super) fn unified_partition(
    specs: &[PartitionSpec],
    file: &DataFile,
    partition_type: &StructType,
) -> Result<Literal> {
    let spec = specs
        .iter()
        .find(|spec| spec.spec_id() == file.partition_spec_id)
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Unknown Iceberg partition spec {} for file '{}'",
                file.partition_spec_id, file.file_path
            ))
        })?;
    let values = partition_type
        .fields()
        .iter()
        .map(|field| {
            let value = spec
                .fields()
                .iter()
                .position(|partition_field| partition_field.field_id == field.id)
                .and_then(|index| file.partition.get(index))
                .cloned()
                .flatten();
            (field.name.clone(), value)
        })
        .collect();
    Ok(Literal::Struct(values))
}

fn readable_metrics_type(fields: &[ReadableField]) -> Result<DataType> {
    iceberg_type_to_arrow(&readable_metrics_iceberg_type(fields))
}

fn readable_metrics_scalar(file: &DataFile, fields: &[ReadableField]) -> Result<ScalarValue> {
    let mut metric_fields = Vec::with_capacity(fields.len());
    let mut metric_values = Vec::with_capacity(fields.len());
    for field in fields {
        let metric_type = readable_metric_iceberg_type(&field.primitive);
        metric_fields.push(Arc::new(NestedField::optional(
            field.id,
            &field.name,
            metric_type.clone(),
        )));
        let count = |values: &std::collections::HashMap<i32, u64>| {
            values
                .get(&field.id)
                .map(|value| {
                    u64_to_i64(*value, "readable metric")
                        .map(|value| Literal::Primitive(PrimitiveLiteral::Long(value)))
                })
                .transpose()
        };
        let bound = |values: &std::collections::HashMap<i32, crate::spec::Datum>| {
            values
                .get(&field.id)
                .and_then(|datum| field.primitive.in_units(&datum.literal))
                .map(|literal| Literal::Primitive(literal.into_owned()))
        };
        metric_values.push((
            field.name.clone(),
            Some(Literal::Struct(vec![
                ("column_size".to_string(), count(&file.column_sizes)?),
                ("value_count".to_string(), count(&file.value_counts)?),
                (
                    "null_value_count".to_string(),
                    count(&file.null_value_counts)?,
                ),
                (
                    "nan_value_count".to_string(),
                    count(&file.nan_value_counts)?,
                ),
                ("lower_bound".to_string(), bound(&file.lower_bounds)),
                ("upper_bound".to_string(), bound(&file.upper_bounds)),
            ])),
        ));
    }
    to_scalar(
        &Literal::Struct(metric_values),
        &Type::Struct(StructType::new(metric_fields)),
    )
}

fn readable_metrics_iceberg_type(fields: &[ReadableField]) -> Type {
    Type::Struct(StructType::new(
        fields
            .iter()
            .map(|field| {
                Arc::new(NestedField::optional(
                    field.id,
                    &field.name,
                    readable_metric_iceberg_type(&field.primitive),
                ))
            })
            .collect(),
    ))
}

fn readable_metric_iceberg_type(primitive: &PrimitiveType) -> Type {
    Type::Struct(StructType::new(vec![
        Arc::new(NestedField::optional(
            1,
            "column_size",
            Type::Primitive(PrimitiveType::Long),
        )),
        Arc::new(NestedField::optional(
            2,
            "value_count",
            Type::Primitive(PrimitiveType::Long),
        )),
        Arc::new(NestedField::optional(
            3,
            "null_value_count",
            Type::Primitive(PrimitiveType::Long),
        )),
        Arc::new(NestedField::optional(
            4,
            "nan_value_count",
            Type::Primitive(PrimitiveType::Long),
        )),
        Arc::new(NestedField::optional(
            5,
            "lower_bound",
            Type::Primitive(primitive.clone()),
        )),
        Arc::new(NestedField::optional(
            6,
            "upper_bound",
            Type::Primitive(primitive.clone()),
        )),
    ]))
}

fn readable_fields(metadata: &TableMetadata) -> Result<Vec<ReadableField>> {
    let schema = metadata.current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata is missing the current schema".to_string())
    })?;
    let mut fields = Vec::new();
    visit_fields_bfs(schema, |id, field| {
        if let Type::Primitive(primitive) = field.field_type.as_ref()
            && let Some(name) = schema.name_by_field_id(id)
        {
            fields.push(ReadableField {
                id,
                name: name.to_string(),
                primitive: primitive.clone(),
            });
        }
    });
    fields.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(fields)
}

/// The partition fields of every spec of the table: what a `partition` column holds, and no such
/// column if there are none.
pub(super) fn unified_partition_type(metadata: &TableMetadata) -> Result<StructType> {
    let schema = metadata.current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata is missing the current schema".to_string())
    })?;
    partition_type_of(&metadata.partition_specs, schema)
}

/// The partition fields of all of `specs`, which partition by columns of `schema`.
pub(crate) fn partition_type_of(specs: &[PartitionSpec], schema: &Schema) -> Result<StructType> {
    let mut fields: BTreeMap<i32, (Arc<NestedField>, bool)> = BTreeMap::new();
    let mut specs = specs.iter().collect::<Vec<_>>();
    specs.sort_by_key(|spec| std::cmp::Reverse(spec.spec_id()));
    for spec in specs {
        for partition_field in spec.fields() {
            let is_void = matches!(partition_field.transform, crate::spec::Transform::Void);
            // v1 replaces a dropped transform with void: keep the latest name,
            // but recover the result type from the last non-void transform.
            let previous = fields.get(&partition_field.field_id);
            if previous.is_some_and(|(_, was_void)| !was_void || is_void) {
                continue;
            }
            let Ok(source_id) = partition_field.source_id() else {
                continue;
            };
            let Some(source) = schema.field_by_id(source_id) else {
                continue;
            };
            let field_type = if matches!(partition_field.transform, crate::spec::Transform::Day) {
                Type::Primitive(PrimitiveType::Date)
            } else {
                partition_field
                    .transform
                    .result_type(source.field_type.as_ref())
                    .map_err(DataFusionError::Plan)?
            };
            fields.insert(
                partition_field.field_id,
                (
                    Arc::new(NestedField::optional(
                        partition_field.field_id,
                        previous.map_or(partition_field.name.as_str(), |(field, _)| {
                            field.name.as_str()
                        }),
                        field_type,
                    )),
                    is_void,
                ),
            );
        }
    }
    Ok(StructType::new(
        fields.into_values().map(|(field, _)| field).collect(),
    ))
}

fn null_scalar(data_type: &DataType) -> Result<ScalarValue> {
    ScalarValue::try_new_null(data_type)
}

pub(super) fn u64_to_i64(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value).map_err(|error| {
        DataFusionError::Plan(format!("Iceberg {field} value does not fit int64: {error}"))
    })
}

fn file_format_name(format: DataFileFormat) -> &'static str {
    match format {
        DataFileFormat::Avro => "AVRO",
        DataFileFormat::Orc => "ORC",
        DataFileFormat::Parquet => "PARQUET",
        DataFileFormat::Puffin => "PUFFIN",
    }
}
