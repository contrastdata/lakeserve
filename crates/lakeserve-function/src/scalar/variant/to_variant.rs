//! The conversion of columns to VARIANT, which `CAST` and `to_variant_object` share.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, GenericListArray, OffsetSizeTrait, StringArray, StructArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::ArrowNativeType;
use arrow_schema::{DataType, Field, FieldRef, Fields};
use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;
use datafusion_common::{Result, exec_err};
use lakeserve_common::error_condition::condition_message;
use lakeserve_common_datafusion::variant::{
    VARIANT_VALUE_FIELD_NAME, is_variant_storage_field, variant_metadata_field,
};
use parquet_variant::{ObjectFieldBuilder, Variant, VariantBuilderExt};
use parquet_variant_compute::{VariantArray, VariantArrayBuilder, VariantType, cast_to_variant};

use super::spark_parse_json::convert_variant_binaryview_to_binary;

/// The field of the variants that [`to_variant`] returns.
pub(super) fn variant_field(name: &str) -> FieldRef {
    let fields = Fields::from(vec![
        Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, false),
        variant_metadata_field(DataType::Binary, false),
    ]);
    Arc::new(Field::new(name, DataType::Struct(fields), true).with_extension_type(VariantType))
}

/// The values of a column, which `field` describes, as variants. A struct and a map become an
/// object, and a NULL in them, as in an array, becomes the variant null. A VARIANT in any of them
/// stays what it is.
pub(super) fn to_variant(values: &ColumnarValue, field: &Field) -> Result<ColumnarValue> {
    Ok(match values {
        ColumnarValue::Array(array) => ColumnarValue::Array(variants(field, array)?),
        ColumnarValue::Scalar(scalar) => {
            let row = variants(field, &scalar.to_array()?)?;
            ColumnarValue::Scalar(ScalarValue::try_from_array(&row, 0)?)
        }
    })
}

/// [`to_variant`] for an array.
pub(in crate::scalar) fn variants(field: &Field, array: &ArrayRef) -> Result<ArrayRef> {
    let variants = match Source::of(field, array)? {
        Source::Variants(variants) => variants,
        source => {
            let mut builder = VariantArrayBuilder::new(array.len());
            for row in 0..array.len() {
                if array.is_null(row) {
                    builder.append_null();
                } else {
                    source.append(row, &mut builder)?;
                }
            }
            builder.build()
        }
    };
    let variants = convert_variant_binaryview_to_binary(StructArray::from(variants))?;
    Ok(Arc::new(variants))
}

/// A column to convert, row by row, to variants.
enum Source {
    /// Values that are variants.
    Variants(VariantArray),
    Array {
        bounds: Vec<usize>,
        nulls: Option<NullBuffer>,
        items: Box<Source>,
    },
    Struct {
        nulls: Option<NullBuffer>,
        fields: Vec<(String, Source)>,
    },
    Map {
        bounds: Vec<usize>,
        nulls: Option<NullBuffer>,
        keys: StringArray,
        values: Box<Source>,
    },
}

impl Source {
    fn of(field: &Field, array: &ArrayRef) -> Result<Self> {
        if is_variant_storage_field(field) {
            return Ok(Self::Variants(VariantArray::try_new(array.as_ref())?));
        }
        Ok(match array.data_type() {
            // Arrow's conversion leaves the NULL fields of an object out, and takes a variant for
            // a struct.
            DataType::List(item) if has_fields(item) => Self::array(array.as_list::<i32>(), item)?,
            DataType::LargeList(item) if has_fields(item) => {
                Self::array(array.as_list::<i64>(), item)?
            }
            DataType::Struct(fields) => {
                let mut names = HashSet::new();
                if let Some(field) = fields.iter().find(|field| !names.insert(field.name()))
                    && array.null_count() < array.len()
                {
                    let key = [("key", field.name().as_str())];
                    return exec_err!("{}", condition_message("VARIANT_DUPLICATE_KEY", &key));
                }
                let array = array.as_struct();
                let fields = fields.iter().zip(array.columns());
                Self::Struct {
                    nulls: array.nulls().cloned(),
                    fields: fields
                        .map(|(field, column)| Ok((field.name().clone(), Self::of(field, column)?)))
                        .collect::<Result<_>>()?,
                }
            }
            DataType::Map(_, _) => {
                let map = array.as_map();
                let (_, value) = map.entries_fields();
                Self::Map {
                    bounds: map
                        .offsets()
                        .iter()
                        .map(|offset| offset.as_usize())
                        .collect(),
                    nulls: map.nulls().cloned(),
                    keys: cast(map.keys(), &DataType::Utf8)?.as_string().clone(),
                    values: Box::new(Self::of(value, map.values())?),
                }
            }
            _ => Self::Variants(cast_to_variant(array.as_ref())?),
        })
    }

    fn array<O: OffsetSizeTrait>(array: &GenericListArray<O>, item: &Field) -> Result<Self> {
        Ok(Self::Array {
            bounds: array
                .offsets()
                .iter()
                .map(|offset| offset.as_usize())
                .collect(),
            nulls: array.nulls().cloned(),
            items: Box::new(Self::of(item, array.values())?),
        })
    }

    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Variants(variants) => variants.is_null(row),
            Self::Array { nulls, .. } | Self::Struct { nulls, .. } | Self::Map { nulls, .. } => {
                nulls.as_ref().is_some_and(|nulls| nulls.is_null(row))
            }
        }
    }

    fn append(&self, row: usize, builder: &mut impl VariantBuilderExt) -> Result<()> {
        if self.is_null(row) {
            builder.append_value(Variant::Null);
            return Ok(());
        }
        match self {
            Self::Variants(variants) => builder.append_value(variants.value(row)),
            Self::Array { bounds, items, .. } => {
                let mut list = builder.try_new_list()?;
                for item in bounds[row]..bounds[row + 1] {
                    items.append(item, &mut list)?;
                }
                list.finish();
            }
            Self::Struct { fields, .. } => {
                let mut object = builder.try_new_object()?;
                for (name, values) in fields {
                    values.append(row, &mut ObjectFieldBuilder::new(name, &mut object))?;
                }
                object.finish();
            }
            Self::Map {
                bounds,
                keys,
                values,
                ..
            } => {
                let mut object = builder.try_new_object()?;
                for entry in bounds[row]..bounds[row + 1] {
                    let key = keys.value(entry);
                    values.append(entry, &mut ObjectFieldBuilder::new(key, &mut object))?;
                }
                object.finish();
            }
        }
        Ok(())
    }
}

/// Whether `field` has a struct or a map in it, which a variant is too.
fn has_fields(field: &FieldRef) -> bool {
    match field.data_type() {
        DataType::Struct(_) | DataType::Map(_, _) => true,
        DataType::List(item) | DataType::LargeList(item) => has_fields(item),
        _ => false,
    }
}
