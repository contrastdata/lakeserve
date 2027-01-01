// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::{HashMap, HashSet};

use ordered_float::OrderedFloat;
use parquet::file::statistics::{Statistics, ValueStatistics};

use super::imported::{has_field_ids, mapped_field_id, statistics_bounds};
use crate::operations::write::WriteOutcome;
use crate::operations::write::arrow_parquet::ParquetFileMeta;
use crate::operations::write::metrics::{MetricsConfig, MetricsMode};
use crate::row_lineage::LINEAGE_FIELD_IDS;
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::types::{PrimitiveType, Type};
use crate::spec::{DataContentType, DataFile, DataFileFormat, Datum, NameMapping, Schema};

pub struct DataFileWriter {
    pub partition_spec_id: i32,
    pub file_path: String,
    pub partition_values: Vec<Option<Literal>>,
    /// For a file of another program, the columns that its names stand for.
    imported: Option<NameMapping>,
}

impl DataFileWriter {
    pub fn new(
        partition_spec_id: i32,
        file_path: String,
        partition_values: Vec<Option<Literal>>,
    ) -> Self {
        Self {
            partition_spec_id,
            file_path,
            partition_values,
            imported: None,
        }
    }

    /// The file was written by another program. Its columns may be without field IDs, and are
    /// then those of `mapping`; its statistics count only where they are of the column's type.
    pub(crate) fn imported(mut self, mapping: NameMapping) -> Self {
        self.imported = Some(mapping);
        self
    }

    /// Finish a delete-file write without collecting column bounds.
    pub fn finish_without_bounds(self, meta: ParquetFileMeta) -> Result<WriteOutcome, String> {
        let empty_schema = Schema::builder().with_schema_id(0).build()?;
        self.finish_with_schema(meta, &empty_schema, &MetricsConfig::counts())
    }

    pub fn finish_with_schema(
        self,
        meta: ParquetFileMeta,
        iceberg_schema: &Schema,
        metrics: &MetricsConfig,
    ) -> Result<WriteOutcome, String> {
        let (
            column_sizes,
            value_counts,
            null_value_counts,
            lower_bounds,
            upper_bounds,
            split_offsets,
        ) = aggregate_from_parquet_metadata(
            &meta.parquet_metadata,
            iceberg_schema,
            metrics,
            self.imported.as_ref(),
        )?;

        let data_file = DataFile {
            content: DataContentType::Data,
            file_path: self.file_path,
            file_format: DataFileFormat::Parquet,
            partition: self.partition_values,
            record_count: meta.num_rows,
            file_size_in_bytes: meta.file_size,
            column_sizes,
            value_counts,
            null_value_counts,
            nan_value_counts: meta
                .nan_value_counts
                .into_iter()
                .filter(|(id, _)| metrics.mode(*id) != MetricsMode::None)
                .collect(),
            lower_bounds,
            upper_bounds,
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets,
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: self.partition_spec_id,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            text_index: None,
        };
        Ok(WriteOutcome { data_file })
    }
}

type AggregatedMetadata = (
    HashMap<i32, u64>,
    HashMap<i32, u64>,
    HashMap<i32, u64>,
    HashMap<i32, Datum>,
    HashMap<i32, Datum>,
    Vec<i64>,
);

fn typed_statistics_bounds<T>(
    statistics: &ValueStatistics<T>,
    iceberg_type: &PrimitiveType,
    to_literal: impl Fn(&T) -> Option<PrimitiveLiteral>,
) -> (Option<Datum>, Option<Datum>) {
    let lower = if statistics.min_is_exact() {
        statistics
            .min_opt()
            .and_then(&to_literal)
            .map(|literal| Datum::new(iceberg_type.clone(), literal))
    } else {
        None
    };
    let upper = if statistics.max_is_exact() {
        statistics
            .max_opt()
            .and_then(to_literal)
            .map(|literal| Datum::new(iceberg_type.clone(), literal))
    } else {
        None
    };
    (lower, upper)
}

fn signed_bytes_to_i128(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > size_of::<i128>() {
        return None;
    }
    let fill = if bytes[0] & 0x80 == 0 { 0 } else { u8::MAX };
    let mut value = [fill; size_of::<i128>()];
    let offset = value.len() - bytes.len();
    value[offset..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(value))
}

fn bytes_to_literal(bytes: &[u8], iceberg_type: &PrimitiveType) -> Option<PrimitiveLiteral> {
    match iceberg_type {
        PrimitiveType::String => std::str::from_utf8(bytes)
            .ok()
            .map(|value| PrimitiveLiteral::String(value.to_string())),
        PrimitiveType::Uuid => bytes
            .try_into()
            .ok()
            .map(u128::from_be_bytes)
            .map(PrimitiveLiteral::UInt128),
        PrimitiveType::Fixed(length) if bytes.len() == *length as usize => {
            Some(PrimitiveLiteral::Binary(bytes.to_vec()))
        }
        PrimitiveType::Binary => Some(PrimitiveLiteral::Binary(bytes.to_vec())),
        PrimitiveType::Decimal { .. } => signed_bytes_to_i128(bytes).map(PrimitiveLiteral::Int128),
        _ => None,
    }
}

pub(super) fn parquet_statistics_bounds(
    statistics: &Statistics,
    iceberg_type: &PrimitiveType,
) -> (Option<Datum>, Option<Datum>) {
    match (statistics, iceberg_type) {
        (Statistics::Boolean(statistics), PrimitiveType::Boolean) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Boolean(*value))
            })
        }
        (Statistics::Int32(statistics), PrimitiveType::Int | PrimitiveType::Date) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Int(*value))
            })
        }
        (Statistics::Int32(statistics), PrimitiveType::Decimal { .. }) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Int128(i128::from(*value)))
            })
        }
        (
            Statistics::Int64(statistics),
            PrimitiveType::Long
            | PrimitiveType::Time
            | PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestampNs
            | PrimitiveType::TimestamptzNs,
        ) => typed_statistics_bounds(statistics, iceberg_type, |value| {
            Some(PrimitiveLiteral::Long(*value))
        }),
        (Statistics::Int64(statistics), PrimitiveType::Decimal { .. }) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Int128(i128::from(*value)))
            })
        }
        (Statistics::Float(statistics), PrimitiveType::Float) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Float(OrderedFloat(*value)))
            })
        }
        (Statistics::Double(statistics), PrimitiveType::Double) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Double(OrderedFloat(*value)))
            })
        }
        (Statistics::ByteArray(statistics), _) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                bytes_to_literal(value.data(), iceberg_type)
            })
        }
        (Statistics::FixedLenByteArray(statistics), _) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                bytes_to_literal(value.data(), iceberg_type)
            })
        }
        _ => (None, None),
    }
}

fn update_bound(
    bounds: &mut HashMap<i32, Datum>,
    unknown: &mut HashSet<i32>,
    field_id: i32,
    value: Option<Datum>,
    lower: bool,
) {
    if unknown.contains(&field_id) {
        return;
    }
    let Some(value) = value else {
        bounds.remove(&field_id);
        unknown.insert(field_id);
        return;
    };
    bounds
        .entry(field_id)
        .and_modify(|current| {
            if (lower && value.literal < current.literal)
                || (!lower && value.literal > current.literal)
            {
                *current = value.clone();
            }
        })
        .or_insert(value);
}

fn aggregate_from_parquet_metadata(
    parquet_meta: &parquet::file::metadata::ParquetMetaData,
    iceberg_schema: &Schema,
    metrics: &MetricsConfig,
    imported: Option<&NameMapping>,
) -> Result<AggregatedMetadata, String> {
    let row_groups = parquet_meta.row_groups();
    let schema_descr = parquet_meta.file_metadata().schema_descr();
    let by_name = imported.filter(|_| !has_field_ids(schema_descr));
    let metric_fields = schema_descr
        .columns()
        .iter()
        .map(|column| {
            // Iceberg Java keeps only the sizes of the columns inside lists and maps.
            let repeated = column.max_rep_level() > 0;
            if let Some(mapping) = by_name {
                return mapped_field_id(schema_descr, column.path().parts(), mapping)
                    .map(|id| (id, !repeated));
            }
            let mut node = schema_descr.root_schema();
            let mut field_id = None;
            let mut variant_depth = None;
            for (depth, name) in column.path().parts().iter().enumerate() {
                node = node
                    .get_fields()
                    .iter()
                    .find(|field| field.name() == name)?
                    .as_ref();
                let info = node.get_basic_info();
                if info.has_id() {
                    field_id = Some(info.id());
                    if iceberg_schema.field_by_id(info.id()).is_some_and(|field| {
                        matches!(
                            field.field_type.as_ref(),
                            Type::Primitive(PrimitiveType::Variant)
                        )
                    }) {
                        variant_depth = Some(depth);
                    }
                }
            }
            let count_values = variant_depth.is_none_or(|depth| {
                column.path().parts().len() == depth + 2
                    && column.path().parts()[depth + 1] == "metadata"
            });
            field_id.map(|id| (id, count_values && !repeated))
        })
        .collect::<Vec<_>>();

    let mut col_sizes: HashMap<i32, u64> = HashMap::new();
    let mut val_counts: HashMap<i32, u64> = HashMap::new();
    let mut null_counts: HashMap<i32, u64> = HashMap::new();
    let mut null_counts_unknown: HashSet<i32> = HashSet::new();
    let mut lower_bounds: HashMap<i32, Datum> = HashMap::new();
    let mut lower_bounds_unknown: HashSet<i32> = HashSet::new();
    let mut upper_bounds: HashMap<i32, Datum> = HashMap::new();
    let mut upper_bounds_unknown: HashSet<i32> = HashSet::new();
    let mut split_offsets: Vec<i64> = Vec::new();

    for rg in row_groups {
        if let Some(off) = rg.file_offset() {
            split_offsets.push(off);
        }
        for (column_index, column) in rg.columns().iter().enumerate() {
            let Some((field_id, count_values)) = metric_fields[column_index] else {
                continue;
            };
            let mode = metrics.mode(field_id);
            if mode == MetricsMode::None {
                continue;
            }
            *col_sizes.entry(field_id).or_insert(0) += column.compressed_size() as u64;
            if !count_values {
                continue;
            }
            *val_counts.entry(field_id).or_insert(0) += column.num_values() as u64;

            let statistics = column.statistics();
            let null_count = statistics.and_then(Statistics::null_count_opt);
            if !null_counts_unknown.contains(&field_id) {
                if let Some(null_count) = null_count {
                    *null_counts.entry(field_id).or_insert(0) += null_count;
                } else {
                    // A missing row-group statistic makes the file-level count unknown.
                    null_counts.remove(&field_id);
                    null_counts_unknown.insert(field_id);
                }
            }

            if !mode.has_bounds() {
                continue;
            }
            let primitive_type = match iceberg_schema.field_by_id(field_id) {
                Some(field) => match field.field_type.as_ref() {
                    Type::Primitive(primitive_type) => primitive_type,
                    Type::Struct(_) | Type::List(_) | Type::Map(_) => continue,
                },
                None if LINEAGE_FIELD_IDS.contains(&field_id) => &PrimitiveType::Long,
                None => continue,
            };
            // A row group of nulls bounds nothing, as in Iceberg Java.
            if null_count == Some(column.num_values() as u64) {
                continue;
            }
            let (lower, upper) = statistics
                .map(|statistics| match imported {
                    Some(_) => statistics_bounds(column.column_descr(), statistics, primitive_type),
                    None => parquet_statistics_bounds(statistics, primitive_type),
                })
                .unwrap_or((None, None));
            update_bound(
                &mut lower_bounds,
                &mut lower_bounds_unknown,
                field_id,
                lower,
                true,
            );
            update_bound(
                &mut upper_bounds,
                &mut upper_bounds_unknown,
                field_id,
                upper,
                false,
            );
        }
    }

    let truncate = |bounds: HashMap<i32, Datum>, upper| {
        bounds
            .into_iter()
            .filter_map(|(id, bound)| {
                metrics
                    .mode(id)
                    .truncate_bound(bound, upper)
                    .map(|bound| (id, bound))
            })
            .collect()
    };
    Ok((
        col_sizes,
        val_counts,
        null_counts,
        truncate(lower_bounds, false),
        truncate(upper_bounds, true),
        split_offsets,
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::prelude::{col, lit};
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::WriterProperties;
    use parquet::file::statistics::Statistics;

    use super::*;
    use crate::operations::write::arrow_parquet::ArrowParquetWriter;
    use crate::spec::types::values::PrimitiveLiteral;
    use crate::spec::types::{NestedField, PrimitiveType};

    #[test]
    fn parquet_integer_statistics_produce_iceberg_bounds() {
        let statistics = Statistics::int32(Some(1), Some(3), None, Some(0), false);

        let (lower, upper) = parquet_statistics_bounds(&statistics, &PrimitiveType::Int);

        assert_eq!(
            lower,
            Some(Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1)))
        );
        assert_eq!(
            upper,
            Some(Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(3)))
        );
    }

    #[test]
    fn data_file_writer_preserves_parquet_integer_bounds() -> Result<(), String> {
        futures::executor::block_on(async {
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "1".to_string(),
                )])),
            ]));
            let batch = RecordBatch::try_new(
                arrow_schema.clone(),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .map_err(|error| error.to_string())?;
            let mut parquet_writer = ArrowParquetWriter::try_new(
                arrow_schema.as_ref(),
                WriterProperties::builder().build(),
                Vec::new(),
            )?;
            parquet_writer.write_batch(&batch).await?;
            let (_, metadata) = parquet_writer.close().await?;
            let iceberg_schema = Schema::builder()
                .with_schema_id(0)
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()?;

            let outcome = DataFileWriter::new(0, "data.parquet".to_string(), vec![])
                .finish_with_schema(
                    metadata,
                    &iceberg_schema,
                    &MetricsConfig::from_properties(
                        &iceberg_schema,
                        &crate::spec::SortOrder::unsorted_order(),
                        &HashMap::new(),
                    )?,
                )?;

            assert_eq!(
                outcome.data_file.lower_bounds.get(&1),
                Some(&Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1)))
            );
            assert_eq!(
                outcome.data_file.upper_bounds.get(&1),
                Some(&Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(3)))
            );

            let predicate = crate::datasource::predicate::Predicate::conjunction(
                &iceberg_schema,
                &[col("id").gt(lit(10i32))],
            );
            assert!(!predicate.file(&outcome.data_file, None).may_match());
            Ok(())
        })
    }

    #[test]
    fn variant_metrics_and_unknown_fields_follow_logical_storage() -> Result<(), String> {
        use datafusion::arrow::array::{BinaryArray, NullArray, StructArray};
        use datafusion::arrow::buffer::NullBuffer;
        use parquet::basic::LogicalType;

        futures::executor::block_on(async {
            let children = vec![
                Arc::new(Field::new("metadata", DataType::Binary, false)),
                Arc::new(Field::new("value", DataType::Binary, false)),
            ];
            let variant = StructArray::try_new(
                children.clone().into(),
                vec![
                    Arc::new(BinaryArray::from(vec![Some(&[1, 0, 0][..]), None])),
                    Arc::new(BinaryArray::from(vec![Some(&[0][..]), None])),
                ],
                Some(NullBuffer::from(vec![true, false])),
            )
            .map_err(|error| error.to_string())?;
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("v", DataType::Struct(children.into()), true).with_metadata(
                    HashMap::from([
                        (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
                        (
                            "ARROW:extension:name".to_string(),
                            "arrow.parquet.variant".to_string(),
                        ),
                    ]),
                ),
                Field::new("unknown", DataType::Null, true).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "2".to_string(),
                )])),
            ]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(variant), Arc::new(NullArray::new(2))],
            )
            .map_err(|error| error.to_string())?;
            let mut writer = ArrowParquetWriter::try_new(
                &schema,
                WriterProperties::builder().build(),
                Vec::new(),
            )?;
            writer.write_batch(&batch).await?;
            let (_, metadata) = writer.close().await?;
            let fields = metadata
                .parquet_metadata
                .file_metadata()
                .schema_descr()
                .root_schema()
                .get_fields();
            assert_eq!(fields.len(), 1);
            assert!(matches!(
                fields[0].get_basic_info().logical_type_ref(),
                Some(LogicalType::Variant(_))
            ));
            let iceberg_schema = Schema::builder()
                .with_fields(vec![
                    Arc::new(NestedField::optional(
                        1,
                        "v",
                        Type::Primitive(PrimitiveType::Variant),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "unknown",
                        Type::Primitive(PrimitiveType::Unknown),
                    )),
                ])
                .build()?;
            let outcome = DataFileWriter::new(0, "data.parquet".to_string(), vec![])
                .finish_with_schema(
                    metadata,
                    &iceberg_schema,
                    &MetricsConfig::from_properties(
                        &iceberg_schema,
                        &crate::spec::SortOrder::unsorted_order(),
                        &HashMap::new(),
                    )?,
                )?;
            assert_eq!(outcome.data_file.record_count, 2);
            assert_eq!(outcome.data_file.value_counts, HashMap::from([(1, 2)]));
            assert_eq!(outcome.data_file.null_value_counts, HashMap::from([(1, 1)]));
            Ok(())
        })
    }

    #[test]
    fn aggregate_statistics_are_absent_when_any_file_metric_is_missing() {
        let mut bounds = HashMap::new();
        let mut unknown = HashSet::new();
        update_bound(
            &mut bounds,
            &mut unknown,
            1,
            Some(Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1))),
            true,
        );
        update_bound(&mut bounds, &mut unknown, 1, None, true);
        update_bound(
            &mut bounds,
            &mut unknown,
            1,
            Some(Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(0))),
            true,
        );
        assert!(!bounds.contains_key(&1));
        assert!(unknown.contains(&1));
    }

    #[test]
    fn statistics_drop_bounds_that_do_not_match_current_arrow_type() {
        let statistics = Statistics::int32(Some(1), Some(3), None, Some(0), false);

        let (lower, upper) = parquet_statistics_bounds(&statistics, &PrimitiveType::String);

        assert_eq!(lower, None);
        assert_eq!(upper, None);
    }

    #[test]
    fn parquet_string_statistics_produce_iceberg_bounds() {
        let statistics = Statistics::byte_array(
            Some(ByteArray::from("alpha")),
            Some(ByteArray::from("omega")),
            None,
            Some(0),
            false,
        );

        let (lower, upper) = parquet_statistics_bounds(&statistics, &PrimitiveType::String);

        assert_eq!(
            lower,
            Some(Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("alpha".to_string())
            ))
        );
        assert_eq!(
            upper,
            Some(Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("omega".to_string())
            ))
        );
    }

    /// Metrics as Iceberg Java keeps them: NaN counts of floating-point columns outside lists,
    /// only sizes for the columns inside lists, bounds for row lineage, and bounds that a row
    /// group of nulls leaves alone.
    #[test]
    fn metrics_follow_iceberg_java() -> Result<(), String> {
        use datafusion::arrow::array::{
            ArrayRef, Float32Array, Float64Array, Int64Array, ListArray, StructArray,
        };
        use datafusion::arrow::buffer::NullBuffer;
        use datafusion::arrow::datatypes::Int32Type;

        let with_id = |field: Field, id: i32| {
            field.with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        let inner = Arc::new(with_id(Field::new("f", DataType::Float32, true), 3));
        let element = Arc::new(with_id(Field::new("element", DataType::Int32, true), 5));
        let row_id = 2147483540;
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            with_id(Field::new("x", DataType::Float64, true), 1),
            with_id(
                Field::new("s", DataType::Struct(vec![Arc::clone(&inner)].into()), true),
                2,
            ),
            with_id(
                Field::new("l", DataType::List(Arc::clone(&element)), true),
                4,
            ),
            with_id(Field::new("n", DataType::Int32, true), 6),
            with_id(Field::new("_row_id", DataType::Int64, true), row_id),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Float64Array::from(vec![
                Some(f64::NAN),
                Some(1.0),
                None,
                Some(f64::NAN),
            ])),
            Arc::new(StructArray::new(
                vec![inner].into(),
                vec![Arc::new(Float32Array::from(vec![f32::NAN, f32::NAN, 2.0, 3.0])) as _],
                Some(NullBuffer::from(vec![true, false, true, true])),
            )),
            {
                let (_, offsets, values, nulls) =
                    ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                        Some(vec![Some(1), Some(2)]),
                        Some(vec![Some(3)]),
                        Some(vec![]),
                        Some(vec![Some(4)]),
                    ])
                    .into_parts();
                Arc::new(ListArray::new(element, offsets, values, nulls))
            },
            Arc::new(Int32Array::from(vec![None, None, Some(5), Some(7)])),
            Arc::new(Int64Array::from(vec![10, 11, 12, 13])),
        ];
        let batch =
            RecordBatch::try_new(arrow_schema.clone(), columns).map_err(|e| e.to_string())?;
        let iceberg_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "x",
                    Type::Primitive(PrimitiveType::Double),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "s",
                    Type::Struct(crate::spec::StructType::new(vec![Arc::new(
                        NestedField::optional(3, "f", Type::Primitive(PrimitiveType::Float)),
                    )])),
                )),
                Arc::new(NestedField::optional(
                    4,
                    "l",
                    Type::List(crate::spec::ListType::new(Arc::new(NestedField::optional(
                        5,
                        "element",
                        Type::Primitive(PrimitiveType::Int),
                    )))),
                )),
                Arc::new(NestedField::optional(
                    6,
                    "n",
                    Type::Primitive(PrimitiveType::Int),
                )),
            ])
            .build()?;
        let metadata = futures::executor::block_on(async {
            let mut writer = ArrowParquetWriter::try_new(
                arrow_schema.as_ref(),
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(2))
                    .build(),
                Vec::new(),
            )?;
            writer.write_batch(&batch).await?;
            writer.close().await.map(|(_, metadata)| metadata)
        })?;
        let metrics = MetricsConfig::from_properties(
            &iceberg_schema,
            &crate::spec::SortOrder::unsorted_order(),
            &HashMap::new(),
        )?;
        let file = DataFileWriter::new(0, "data.parquet".to_string(), vec![])
            .finish_with_schema(metadata, &iceberg_schema, &metrics)?
            .data_file;

        assert_eq!(file.nan_value_counts, HashMap::from([(1, 2), (3, 1)]));
        assert!(file.column_sizes.contains_key(&5));
        for counted in [
            &file.value_counts,
            &file.null_value_counts,
            &file.nan_value_counts,
        ] {
            assert!(!counted.contains_key(&5));
        }
        assert!(!file.lower_bounds.contains_key(&5) && !file.upper_bounds.contains_key(&5));
        let long = |value| Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(value));
        let int = |value| Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(value));
        assert_eq!(
            (
                file.lower_bounds.get(&row_id),
                file.upper_bounds.get(&row_id)
            ),
            (Some(&long(10)), Some(&long(13)))
        );
        assert_eq!(
            (file.lower_bounds.get(&6), file.upper_bounds.get(&6)),
            (Some(&int(5)), Some(&int(7)))
        );
        Ok(())
    }
}
