use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, FixedSizeBinaryBuilder, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::{Result, exec_datafusion_err};

pub const ICEBERG_TYPE_KEY: &str = "iceberg.type";

pub fn is_uuid_field(field: &Field) -> bool {
    field
        .metadata()
        .get(ICEBERG_TYPE_KEY)
        .is_some_and(|value| value == "uuid")
}

pub fn cast_uuid_array(source: &ArrayRef, target: &Field) -> Result<Option<ArrayRef>> {
    if !is_uuid_field(target) {
        return Ok(None);
    }
    match (source.data_type(), target.data_type()) {
        (
            DataType::FixedSizeBinary(16),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => {
            let strings = source
                .as_fixed_size_binary()
                .iter()
                .map(|bytes| {
                    bytes
                        .map(|bytes| uuid::Uuid::from_slice(bytes).map(|value| value.to_string()))
                        .transpose()
                        .map_err(|error| exec_datafusion_err!("invalid UUID: {error}"))
                })
                .collect::<Result<Vec<_>>>()?;
            let array: ArrayRef = Arc::new(StringArray::from(strings));
            Ok(Some(cast(&array, target.data_type())?))
        }
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::FixedSizeBinary(16),
        ) => {
            let strings = cast(source, &DataType::Utf8)?;
            let mut builder = FixedSizeBinaryBuilder::with_capacity(source.len(), 16);
            for value in strings.as_string::<i32>() {
                match value {
                    Some(value) => {
                        let value = parse_uuid(value)?;
                        builder.append_value(value.as_bytes())?;
                    }
                    None => builder.append_null(),
                }
            }
            Ok(Some(Arc::new(builder.finish())))
        }
        _ => Ok(None),
    }
}

fn parse_uuid(value: &str) -> Result<uuid::Uuid> {
    let invalid = || {
        datafusion::arrow::error::ArrowError::InvalidArgumentError(format!(
            "Invalid UUID string: {value}"
        ))
    };
    if value.encode_utf16().count() > 36 {
        return Err(datafusion::arrow::error::ArrowError::InvalidArgumentError(
            "UUID string too large".to_string(),
        )
        .into());
    }
    let parts = value.split('-').collect::<Vec<_>>();
    let [a, b, c, d, e] = parts.as_slice() else {
        return Err(invalid().into());
    };
    let component = |part: &str| -> Result<u64> {
        let digits = part.strip_prefix('+').unwrap_or(part);
        if digits.is_empty() {
            return Err(invalid().into());
        }
        digits.chars().try_fold(0_u64, |value, digit| {
            value
                .checked_mul(16)
                .and_then(|value| value.checked_add(u64::from(java_hex_digit(digit)?)))
                .filter(|value| *value <= i64::MAX as u64)
                .ok_or_else(|| invalid().into())
        })
    };
    let high = ((component(a)? & 0xffff_ffff) << 32)
        | ((component(b)? & 0xffff) << 16)
        | (component(c)? & 0xffff);
    let low = ((component(d)? & 0xffff) << 48) | (component(e)? & 0xffff_ffff_ffff);
    Ok(uuid::Uuid::from_u64_pair(high, low))
}

fn java_hex_digit(c: char) -> Option<u32> {
    if let Some(digit) = c.to_digit(16) {
        return Some(digit);
    }
    match c {
        '\u{ff21}'..='\u{ff26}' => Some(c as u32 - 0xff21 + 10),
        '\u{ff41}'..='\u{ff46}' => Some(c as u32 - 0xff41 + 10),
        _ => [
            0x660, 0x6f0, 0x7c0, 0x966, 0x9e6, 0xa66, 0xae6, 0xb66, 0xbe6, 0xc66, 0xce6, 0xd66,
            0xde6, 0xe50, 0xed0, 0xf20, 0x1040, 0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0, 0x1a80,
            0x1a90, 0x1b50, 0x1bb0, 0x1c40, 0x1c50, 0xa620, 0xa8d0, 0xa900, 0xa9d0, 0xa9f0, 0xaa50,
            0xabf0, 0xff10,
        ]
        .into_iter()
        .find_map(|zero| (c as u32).checked_sub(zero).filter(|digit| *digit < 10)),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::FixedSizeBinaryArray;

    use super::*;

    #[test]
    fn uuid_input_forms_match_java() -> Result<()> {
        for value in [
            "1-1-1-1-1",
            "+1-1-1-1-1",
            "1-1-1-1-+1",
            "１-１-１-１-１",
            "١-١-١-١-١",
        ] {
            assert_eq!(
                parse_uuid(value)?.to_string(),
                "00000001-0001-0001-0001-000000000001"
            );
        }
        assert_eq!(
            parse_uuid("1f79c3e09-1-1-1-1")?.to_string(),
            "f79c3e09-0001-0001-0001-000000000001"
        );
        for value in [
            "f79c3e09677c4bbda4793f349cb785e7",
            "{f79c3e09-677c-4bbd-a479-3f349cb785e7}",
            "urn:uuid:f79c3e09-677c-4bbd-a479-3f349cb785e7",
            "ffffffffffffffff-1-1-1-1",
            "g-1-1-1-1",
            "-1-1-1-1-1",
            "",
        ] {
            assert!(parse_uuid(value).is_err(), "{value}");
        }
        Ok(())
    }

    #[test]
    fn uuid_casts_preserve_identity_and_nulls() -> Result<()> {
        let text = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
        let metadata = HashMap::from([(ICEBERG_TYPE_KEY.to_string(), "uuid".to_string())]);
        let binary_field =
            Field::new("u", DataType::FixedSizeBinary(16), true).with_metadata(metadata.clone());
        let string_field = Field::new("u", DataType::Utf8, true).with_metadata(metadata);
        let source: ArrayRef = Arc::new(StringArray::from(vec![Some(text.to_uppercase()), None]));
        let binary = cast_uuid_array(&source, &binary_field)?
            .ok_or_else(|| exec_datafusion_err!("missing UUID cast"))?;
        let strings = cast_uuid_array(&binary, &string_field)?
            .ok_or_else(|| exec_datafusion_err!("missing UUID cast"))?;
        assert_eq!(
            strings.as_string::<i32>(),
            &StringArray::from(vec![Some(text), None])
        );
        assert_eq!(
            binary
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .map(|array| array.value(0)),
            Some(
                uuid::Uuid::parse_str(text)
                    .map_err(|e| exec_datafusion_err!("{e}"))?
                    .as_bytes()
                    .as_slice()
            )
        );
        assert!(cast_uuid_array(&binary, &Field::new("fixed", DataType::Utf8, true))?.is_none());
        let invalid: ArrayRef = Arc::new(StringArray::from(vec!["invalid"]));
        assert!(cast_uuid_array(&invalid, &binary_field).is_err());
        Ok(())
    }
}
