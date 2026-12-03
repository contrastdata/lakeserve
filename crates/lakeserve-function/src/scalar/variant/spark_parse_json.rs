use std::cell::Cell;
use std::collections::HashSet;
use std::sync::Arc;

/// [Credit]: <https://github.com/datafusion-contrib/datafusion-variant/blob/51e0d4be62d7675e9b7b56ed1c0b0a10ae4a28d7/src/json_to_variant.rs>
use arrow::array::{Array, ArrayRef, StringViewArray, StructArray, new_null_array};
use arrow::compute::cast;
use arrow_schema::{ArrowError, DataType, Field, Fields};
use datafusion::common::exec_datafusion_err;
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use lakeserve_common_datafusion::variant::{
    VARIANT_METADATA_FIELD_NAME, VARIANT_VALUE_FIELD_NAME, variant_metadata_field,
};
use parquet_variant::{
    ObjectFieldBuilder, Variant, VariantBuilderExt, VariantDecimal4, VariantDecimal8,
    VariantDecimal16,
};
use parquet_variant_compute::{VariantArrayBuilder, VariantType};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::functions_utils::make_scalar_function;

/// Returns a Variant from a JSON string.
///
/// Drives both `parse_json` (strict, errors on invalid JSON) and
/// `try_parse_json` (safe, returns NULL on invalid JSON; also tolerates
/// trailing garbage by parsing the first valid JSON value).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkParseJson {
    signature: Signature,
    safe: bool,
}

impl SparkParseJson {
    pub fn new(safe: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            safe,
        }
    }

    pub fn safe(&self) -> bool {
        self.safe
    }
}

impl Default for SparkParseJson {
    fn default() -> Self {
        Self::new(false)
    }
}

/// A JSON value as Spark's `parse_json` reads it into a variant.
#[derive(Debug, PartialEq)]
enum Json {
    Null,
    Bool(bool),
    Number(Variant<'static, 'static>),
    String(String),
    Array(Vec<Json>),
    Object(Vec<(String, Json)>),
}

impl Json {
    fn append(&self, builder: &mut impl VariantBuilderExt) -> std::result::Result<(), ArrowError> {
        match self {
            Json::Null => builder.append_value(Variant::Null),
            Json::Bool(value) => builder.append_value(*value),
            Json::Number(value) => builder.append_value(value.clone()),
            Json::String(value) => builder.append_value(value.as_str()),
            Json::Array(values) => {
                let mut list = builder.try_new_list()?;
                for value in values {
                    value.append(&mut list)?;
                }
                list.finish();
            }
            Json::Object(fields) => {
                let mut object = builder.try_new_object()?;
                for (key, value) in fields {
                    value.append(&mut ObjectFieldBuilder::new(key, &mut object))?;
                }
                object.finish();
            }
        }
        Ok(())
    }
}

/// Reads a JSON value, taking each number's text from `numbers`, the number literals of the
/// JSON text in order. Spark's `parse_json` treats duplicate keys in any nested object as a
/// parse failure (MALFORMED_RECORD_IN_PARSING).
#[derive(Clone, Copy)]
struct JsonSeed<'a> {
    numbers: &'a [&'a str],
    next: &'a Cell<usize>,
}

impl JsonSeed<'_> {
    fn number<E: serde::de::Error>(self) -> std::result::Result<Json, E> {
        let index = self.next.get();
        self.next.set(index + 1);
        let literal = self
            .numbers
            .get(index)
            .ok_or_else(|| E::custom("unexpected number"))?;
        variant_number(literal).map(Json::Number).map_err(E::custom)
    }
}

impl<'de> serde::de::DeserializeSeed<'de> for JsonSeed<'_> {
    type Value = Json;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Json, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for JsonSeed<'_> {
    type Value = Json;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("any valid JSON value without duplicate object keys")
    }

    fn visit_bool<E>(self, v: bool) -> std::result::Result<Json, E> {
        Ok(Json::Bool(v))
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> std::result::Result<Json, E> {
        self.number()
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> std::result::Result<Json, E> {
        self.number()
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> std::result::Result<Json, E> {
        self.number()
    }
    fn visit_str<E>(self, v: &str) -> std::result::Result<Json, E> {
        Ok(Json::String(v.to_owned()))
    }
    fn visit_string<E>(self, v: String) -> std::result::Result<Json, E> {
        Ok(Json::String(v))
    }
    fn visit_none<E>(self) -> std::result::Result<Json, E> {
        Ok(Json::Null)
    }
    fn visit_unit<E>(self) -> std::result::Result<Json, E> {
        Ok(Json::Null)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<Json, A::Error> {
        let mut values = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(value) = seq.next_element_seed(self)? {
            values.push(value);
        }
        Ok(Json::Array(values))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Json, A::Error> {
        let mut fields: Vec<(String, Json)> = Vec::new();
        let mut keys = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            let value = map.next_value_seed(self)?;
            if !keys.insert(key.clone()) {
                return Err(serde::de::Error::custom(format!("duplicate key '{key}'")));
            }
            fields.push((key, value));
        }
        Ok(Json::Object(fields))
    }
}

/// The number literals of a JSON text, in the order they appear.
fn number_ranges(json: &str) -> Vec<std::ops::Range<usize>> {
    let bytes = json.as_bytes();
    let mut literals = vec![];
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < bytes.len()
                    && matches!(bytes[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                literals.push(start..i);
            }
            _ => i += 1,
        }
    }
    literals
}

/// The variant value Spark stores for a JSON number: the narrowest integer for an integer that
/// fits a long, a decimal for a literal without exponent of at most 38 digits, and a double
/// otherwise.
fn variant_number(literal: &str) -> std::result::Result<Variant<'static, 'static>, String> {
    if !literal.contains(['.', 'e', 'E'])
        && let Ok(value) = literal.parse::<i64>()
    {
        return Ok(if let Ok(value) = i8::try_from(value) {
            value.into()
        } else if let Ok(value) = i16::try_from(value) {
            value.into()
        } else if let Ok(value) = i32::try_from(value) {
            value.into()
        } else {
            value.into()
        });
    }
    if !literal.contains(['e', 'E'])
        && let Some(value) = variant_decimal(literal)
    {
        return Ok(value);
    }
    literal
        .parse::<f64>()
        .map(Variant::from)
        .map_err(|e| format!("invalid number {literal}: {e}"))
}

/// The decimal of a literal of digits with an optional sign and point, if its precision and
/// scale are at most 38.
fn variant_decimal(literal: &str) -> Option<Variant<'static, 'static>> {
    let (negative, digits) = match literal.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, literal),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let unscaled = format!("{whole}{fraction}");
    let significant = unscaled.trim_start_matches('0');
    let (precision, scale) = (significant.len().max(1), fraction.len());
    if precision > 38 || scale > 38 {
        return None;
    }
    let mut value = if significant.is_empty() {
        0
    } else {
        significant.parse::<i128>().ok()?
    };
    if negative {
        value = -value;
    }
    let scale = u8::try_from(scale).ok()?;
    if precision <= 9 && scale <= 9 {
        VariantDecimal4::try_new(i32::try_from(value).ok()?, scale)
            .ok()
            .map(Variant::from)
    } else if precision <= 18 && scale <= 18 {
        VariantDecimal8::try_new(i64::try_from(value).ok()?, scale)
            .ok()
            .map(Variant::from)
    } else {
        VariantDecimal16::try_new(value, scale)
            .ok()
            .map(Variant::from)
    }
}

/// Parses a JSON string leniently, rejecting objects with duplicate keys. If the text has
/// trailing content after a complete JSON value, the value is read alone (matching Spark's
/// `parse_json` / `try_parse_json`, which both accept trailing content after a valid prefix).
fn try_parse_json_lenient(json_str: &str) -> Option<Json> {
    let ranges = number_ranges(json_str);
    let numbers = ranges
        .iter()
        .map(|range| &json_str[range.clone()])
        .collect::<Vec<_>>();
    let mut normalized = String::with_capacity(json_str.len());
    let mut end = 0;
    for range in &ranges {
        normalized.push_str(&json_str[end..range.start]);
        let literal = &json_str[range.clone()];
        normalized.push_str(if valid_json_number(literal) {
            "0"
        } else {
            literal
        });
        end = range.end;
    }
    normalized.push_str(&json_str[end..]);
    let next = Cell::new(0);
    let seed = JsonSeed {
        numbers: &numbers,
        next: &next,
    };
    let mut deserializer = serde_json::Deserializer::from_str(&normalized);
    serde::de::DeserializeSeed::deserialize(seed, &mut deserializer).ok()
}

fn valid_json_number(literal: &str) -> bool {
    let mut bytes = literal.as_bytes().iter().copied().peekable();
    if bytes.peek() == Some(&b'-') {
        bytes.next();
    }
    match bytes.next() {
        Some(b'0') => {}
        Some(b'1'..=b'9') => {
            while bytes.peek().is_some_and(u8::is_ascii_digit) {
                bytes.next();
            }
        }
        _ => return false,
    }
    if bytes.peek() == Some(&b'.') {
        bytes.next();
        if !bytes.next().is_some_and(|byte| byte.is_ascii_digit()) {
            return false;
        }
        while bytes.peek().is_some_and(u8::is_ascii_digit) {
            bytes.next();
        }
    }
    if matches!(bytes.peek(), Some(b'e' | b'E')) {
        bytes.next();
        if matches!(bytes.peek(), Some(b'+' | b'-')) {
            bytes.next();
        }
        if !bytes.next().is_some_and(|byte| byte.is_ascii_digit()) {
            return false;
        }
        while bytes.peek().is_some_and(u8::is_ascii_digit) {
            bytes.next();
        }
    }
    bytes.next().is_none()
}

/// Try to append a JSON string to the builder leniently. Returns true if successful.
fn try_append_json(builder: &mut VariantArrayBuilder, json_str: &str) -> bool {
    match try_parse_json_lenient(json_str) {
        Some(value) => value.append(builder).is_ok(),
        None => false,
    }
}

/// Wrap a JSON-parse failure with Spark's canonical error code so feature
/// tests and user-facing errors match `[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION]`.
fn malformed_record_err(record: &str) -> datafusion_common::DataFusionError {
    exec_datafusion_err!(
        "[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: {record}."
    )
}

/// Strict-path append: accept trailing garbage (first valid prefix), error
/// with `MALFORMED_RECORD_IN_PARSING` on unparseable input.
fn append_json_strict(builder: &mut VariantArrayBuilder, json_str: &str) -> Result<()> {
    match try_parse_json_lenient(json_str) {
        Some(value) => value
            .append(builder)
            .map_err(|_| malformed_record_err(json_str)),
        None => Err(malformed_record_err(json_str)),
    }
}

impl ScalarUDFImpl for SparkParseJson {
    fn name(&self) -> &str {
        if self.safe {
            "try_parse_json"
        } else {
            "parse_json"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        // Use Binary instead of BinaryView for PySpark compatibility.
        // parquet-variant uses BinaryView internally (zero-copy, more efficient),
        // but PySpark doesn't support BinaryView in Arrow-to-Python conversion,
        // failing at gRPC serialization. The ideal approach would be BinaryView
        // internally and convert to Binary only at the Spark Connect serialization
        // layer, but that requires a broader refactor of the serialization path.
        Ok(DataType::Struct(Fields::from(vec![
            Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, false),
            variant_metadata_field(DataType::Binary, false),
        ])))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let data_type = self.return_type(
            args.arg_fields
                .iter()
                .map(|f| f.data_type().clone())
                .collect::<Vec<_>>()
                .as_slice(),
        )?;
        Ok(Arc::new(
            Field::new(self.name(), data_type, true).with_extension_type(VariantType),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // Fast path: all-null input column propagates to all-null Variant output
        // without parsing any rows. Placed after coerce_types has validated the
        // string arg type; the JSON parse itself is per-row, so there is no
        // batch-level validation that this short-circuit could silence.
        if let Some(ColumnarValue::Array(arr)) = args.args.first()
            && !arr.is_empty()
            && arr.null_count() == arr.len()
        {
            return Ok(ColumnarValue::Array(new_null_array(
                args.return_field.data_type(),
                arr.len(),
            )));
        }

        let safe = self.safe;
        let name = self.name().to_string();
        make_scalar_function(
            move |arrays: &[ArrayRef]| parse_json_kernel(arrays, safe, &name),
            vec![],
        )(&args.args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 1 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                arg_types.len(),
            ));
        }

        // Coerce all string types to Utf8View for consistency
        let coerced_type = match &arg_types[0] {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8View,
            DataType::Null => DataType::Null,
            other => {
                return datafusion_common::plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The first parameter requires the \"STRING\" type, however the input has the type \"{}\".",
                    self.name(),
                    other
                );
            }
        };

        Ok(vec![coerced_type])
    }
}

fn parse_json_kernel(args: &[ArrayRef], safe: bool, name: &str) -> Result<ArrayRef> {
    let arr = &args[0];
    match arr.data_type() {
        DataType::Utf8View => from_utf8view_arr(arr, safe),
        DataType::Utf8 | DataType::LargeUtf8 => {
            let view = cast(arr, &DataType::Utf8View)
                .map_err(|e| exec_datafusion_err!("cast to Utf8View failed: {e}"))?;
            from_utf8view_arr(&view, safe)
        }
        DataType::Null => {
            let mut builder = VariantArrayBuilder::new(arr.len());
            for _ in 0..arr.len() {
                builder.append_null();
            }
            let struct_array: StructArray = builder.build().into();
            let struct_array = convert_variant_binaryview_to_binary(struct_array)?;
            Ok(Arc::new(struct_array) as ArrayRef)
        }
        other => Err(unsupported_data_type_exec_err(name, "string", other)),
    }
}

pub(crate) fn from_utf8view_arr(arr: &ArrayRef, safe: bool) -> Result<ArrayRef> {
    let typed_arr = arr
        .as_any()
        .downcast_ref::<StringViewArray>()
        .ok_or_else(|| {
            exec_datafusion_err!(
                "Unable to downcast array of type {} to StringViewArray",
                arr.data_type()
            )
        })?;

    let mut builder = VariantArrayBuilder::new(typed_arr.len());

    for v in typed_arr {
        match v {
            Some(json_str) => {
                if safe {
                    if !try_append_json(&mut builder, json_str) {
                        builder.append_null();
                    }
                } else {
                    append_json_strict(&mut builder, json_str)?;
                }
            }
            None => builder.append_null(),
        }
    }

    let variant_array: StructArray = builder.build().into();
    let variant_array = convert_variant_binaryview_to_binary(variant_array)?;
    Ok(Arc::new(variant_array) as ArrayRef)
}

/// Converts a StructArray with BinaryView fields to Binary fields for PySpark compatibility
pub(crate) fn convert_binaryview_to_binary(struct_array: StructArray) -> Result<StructArray> {
    let fields: Vec<Arc<Field>> = struct_array
        .fields()
        .iter()
        .map(|f| {
            if matches!(f.data_type(), DataType::Binary) {
                return f.clone();
            }
            Arc::new(
                Field::new(f.name(), DataType::Binary, f.is_nullable())
                    .with_metadata(f.metadata().clone()),
            )
        })
        .collect();

    let columns: Result<Vec<ArrayRef>> = struct_array
        .columns()
        .iter()
        .map(|col| {
            if matches!(col.data_type(), DataType::Binary) {
                return Ok(col.clone());
            }
            cast(col, &DataType::Binary)
                .map_err(|e| exec_datafusion_err!("Failed to cast BinaryView to Binary: {e}"))
        })
        .collect();

    Ok(StructArray::new(
        Fields::from(fields),
        columns?,
        struct_array.nulls().cloned(),
    ))
}

pub(crate) fn convert_variant_binaryview_to_binary(
    struct_array: StructArray,
) -> Result<StructArray> {
    let struct_array = convert_binaryview_to_binary(struct_array)?;
    let (value_index, value_field) = struct_array
        .fields()
        .find(VARIANT_VALUE_FIELD_NAME)
        .ok_or_else(|| exec_datafusion_err!("missing variant field: {VARIANT_VALUE_FIELD_NAME}"))?;
    let (metadata_index, metadata_field) = struct_array
        .fields()
        .find(VARIANT_METADATA_FIELD_NAME)
        .ok_or_else(|| {
            exec_datafusion_err!("missing variant field: {VARIANT_METADATA_FIELD_NAME}")
        })?;
    let value_column = struct_array.column(value_index);
    let metadata_column = struct_array.column(metadata_index);

    let field = variant_metadata_field(DataType::Binary, metadata_field.is_nullable());
    let mut metadata = metadata_field.metadata().clone();
    metadata.extend(field.metadata().clone());

    Ok(StructArray::new(
        Fields::from(vec![
            value_field.clone(),
            Arc::new(field.with_metadata(metadata)),
        ]),
        vec![value_column.clone(), metadata_column.clone()],
        struct_array.nulls().cloned(),
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::logical_expr::{ReturnFieldArgs, ScalarFunctionArgs};
    use datafusion_common::{ScalarValue, exec_err};
    use lakeserve_common_datafusion::variant::is_variant_metadata_field;
    use parquet_variant::{Variant, VariantBuilder};
    use parquet_variant_compute::VariantArray;

    use super::*;

    #[test]
    fn test_variant_builder_output_is_marked_by_variant_binary_conversion() -> Result<()> {
        let mut builder = VariantArrayBuilder::new(1);
        builder.append_variant(Variant::from("x"));
        let struct_array: StructArray = builder.build().into();

        let names = struct_array
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![VARIANT_METADATA_FIELD_NAME, VARIANT_VALUE_FIELD_NAME]
        );
        assert!(!is_variant_metadata_field(
            struct_array.fields()[0].as_ref()
        ));

        let generic_array = convert_binaryview_to_binary(struct_array.clone())?;
        let names = generic_array
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![VARIANT_METADATA_FIELD_NAME, VARIANT_VALUE_FIELD_NAME]
        );
        assert!(!is_variant_metadata_field(
            generic_array.fields()[0].as_ref()
        ));

        let struct_array = convert_variant_binaryview_to_binary(struct_array)?;
        let names = struct_array
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![VARIANT_VALUE_FIELD_NAME, VARIANT_METADATA_FIELD_NAME]
        );
        assert!(is_variant_metadata_field(struct_array.fields()[1].as_ref()));

        Ok(())
    }

    #[test]
    fn test_json_to_variant_udf_scalar_none() -> Result<()> {
        let json_input = ScalarValue::Utf8(None);

        let udf = SparkParseJson::default();
        let arg_field = Arc::new(Field::new("input", DataType::Utf8, true));

        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(&arg_field),
            scalar_arguments: &[],
        })?;

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(json_input)],
            return_field,
            arg_fields: vec![arg_field],
            number_rows: Default::default(),
            config_options: Default::default(),
        };

        let result = udf.invoke_with_args(args)?;

        match result {
            ColumnarValue::Scalar(ScalarValue::Struct(sv)) => {
                // parse_json(null) should return SQL NULL
                assert!(sv.is_null(0), "expected SQL NULL for parse_json(null)");
            }
            _ => return exec_err!("Expected Variant struct result"),
        }
        Ok(())
    }

    #[test]
    fn test_json_to_variant_udf_scalar_null() -> Result<()> {
        let json_input = ScalarValue::Utf8(Some("null".into()));

        let udf = SparkParseJson::default();
        let arg_field = Arc::new(Field::new("input", DataType::Utf8, true));
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(&arg_field),
            scalar_arguments: &[],
        })?;

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(json_input)],
            return_field,
            arg_fields: vec![arg_field],
            number_rows: Default::default(),
            config_options: Default::default(),
        };

        let result = udf.invoke_with_args(args)?;
        match result {
            ColumnarValue::Scalar(ScalarValue::Struct(v)) => {
                let variant_array = VariantArray::try_new(v.as_ref())?;
                let variant = variant_array.value(0);
                assert_eq!(variant, Variant::from(()));
            }
            _ => return exec_err!("Expected scalar BinaryView result"),
        }
        Ok(())
    }

    #[test]
    fn test_json_to_variant_udf_scalar_complex() -> Result<()> {
        let json_input =
            ScalarValue::Utf8(Some(r#"{"key": 123, "data": [4, 5, "str"]}"#.to_string()));

        let udf = SparkParseJson::default();

        let (expected_m, expected_v) = {
            let mut variant_builder = VariantBuilder::new();
            let mut object_builder = variant_builder.new_object();

            object_builder.insert("key", 123_u8);

            let mut inner_array_builder = object_builder.new_list("data");

            inner_array_builder.append_value(4u8);
            inner_array_builder.append_value(5u8);
            inner_array_builder.append_value("str");

            inner_array_builder.finish();

            object_builder.finish();

            variant_builder.finish()
        };

        let expected_variant = Variant::try_new(&expected_m, &expected_v)?;

        let arg_field = Arc::new(Field::new("input", DataType::Utf8, true));
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(&arg_field),
            scalar_arguments: &[],
        })?;

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(json_input)],
            return_field,
            arg_fields: vec![arg_field],
            number_rows: Default::default(),
            config_options: Default::default(),
        };

        let result = udf.invoke_with_args(args)?;

        match result {
            ColumnarValue::Scalar(ScalarValue::Struct(v)) => {
                let variant_array = VariantArray::try_new(v.as_ref())?;
                let variant = variant_array.value(0);
                assert_eq!(variant, expected_variant);
            }
            _ => return exec_err!("Expected scalar BinaryView result"),
        }
        Ok(())
    }

    #[test]
    fn test_json_to_variant_udf_scalar_primitive() -> Result<()> {
        let json_input = ScalarValue::Utf8(Some("123".to_string()));

        let udf = SparkParseJson::default();
        let arg_field = Arc::new(Field::new("input", DataType::Utf8, true));
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(&arg_field),
            scalar_arguments: &[],
        })?;

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(json_input)],
            return_field,
            arg_fields: vec![arg_field],
            number_rows: Default::default(),
            config_options: Default::default(),
        };

        let result = udf.invoke_with_args(args)?;

        match result {
            ColumnarValue::Scalar(ScalarValue::Struct(v)) => {
                let variant_array = VariantArray::try_new(v.as_ref())?;
                let variant = variant_array.value(0);
                assert_eq!(variant, Variant::from(123_u8));
            }
            _ => return exec_err!("Expected scalar BinaryView result"),
        }
        Ok(())
    }

    #[test]
    fn test_parse_json_numbers_take_spark_variant_types() -> Result<()> {
        let number = |json| match try_parse_json_lenient(json) {
            Some(Json::Number(value)) => Ok(value),
            other => exec_err!("expected a JSON number, got {other:?}"),
        };
        assert_eq!(number("1.5e-1")?, Variant::from(0.15));
        assert_eq!(number("1e400")?, Variant::from(f64::INFINITY));
        assert_eq!(number("-1e400")?, Variant::from(f64::NEG_INFINITY));
        assert_eq!(number("1e-400")?, Variant::from(0.0));
        assert_eq!(number("1 01")?, Variant::from(1_i8));
        for invalid in [
            "01",
            "1e",
            "1e+",
            "1.",
            "--1",
            "[1e400, 01]",
            "{\"a\": 1e400, \"b\": 1.}",
        ] {
            assert_eq!(try_parse_json_lenient(invalid), None, "{invalid}");
        }
        assert_eq!(number("-7")?, Variant::from(-7_i8));
        assert_eq!(number("3000000000")?, Variant::from(3_000_000_000_i64));
        assert_eq!(
            number("1.50")?,
            Variant::from(VariantDecimal4::try_new(150, 2)?)
        );
        assert_eq!(
            number("12345678901234567890")?,
            Variant::from(VariantDecimal16::try_new(12_345_678_901_234_567_890, 0)?)
        );
        assert_eq!(
            number("-0.00012")?,
            Variant::from(VariantDecimal4::try_new(-12, 5)?)
        );
        assert_eq!(
            number("1234567890123456789012345678901234567890")?,
            Variant::from(1.2345678901234568e39)
        );
        assert_eq!(
            try_parse_json_lenient(r#"{"a": "1.5", "b": [2.0, -1e3]} trailing"#),
            Some(Json::Object(vec![
                ("a".to_string(), Json::String("1.5".to_string())),
                (
                    "b".to_string(),
                    Json::Array(vec![
                        Json::Number(Variant::from(VariantDecimal4::try_new(20, 1)?)),
                        Json::Number(Variant::from(-1000.0)),
                    ])
                ),
            ]))
        );
        assert_eq!(try_parse_json_lenient(r#"{"a": 1, "a": 2}"#), None);
        Ok(())
    }
}
