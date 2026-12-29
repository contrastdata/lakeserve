use std::collections::HashSet;
use std::sync::Arc;

/// [Credit]: <https://github.com/datafusion-contrib/datafusion-variant/blob/51e0d4be62d7675e9b7b56ed1c0b0a10ae4a28d7/src/json_to_variant.rs>
use arrow::array::{Array, ArrayRef, StringViewArray, StructArray, new_null_array};
use arrow::compute::cast;
use arrow_schema::{DataType, Field, Fields};
use datafusion::common::exec_datafusion_err;
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use jiter::{Jiter, Peek};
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

/// Deeper values are malformed.
const MAX_DEPTH: usize = 127;

/// Objects with more keys than this look for a repeated one in a set.
const FEW_KEYS: usize = 16;

/// Appends the JSON value that starts with `peek` as Spark's `parse_json` reads it into a variant,
/// or returns `None` if it is malformed, which a repeated key in an object is too. The builders
/// take back what they have of a value that is not finished.
fn append_value(
    json: &mut Jiter,
    peek: Peek,
    builder: &mut impl VariantBuilderExt,
    depth: usize,
) -> Option<()> {
    match peek {
        Peek::Null => {
            json.known_null().ok()?;
            builder.append_value(Variant::Null);
        }
        Peek::True | Peek::False => builder.append_value(json.known_bool(peek).ok()?),
        Peek::String => builder.append_value(json.known_str().ok()?),
        Peek::Array | Peek::Object if depth == MAX_DEPTH => return None,
        Peek::Array => {
            let mut list = builder.try_new_list().ok()?;
            let mut next = json.known_array().ok()?;
            while let Some(peek) = next {
                append_value(json, peek, &mut list, depth + 1)?;
                next = json.array_step().ok()?;
            }
            list.finish();
        }
        Peek::Object => {
            let mut object = builder.try_new_object().ok()?;
            let mut keys = Vec::<String>::new();
            let mut many = HashSet::new();
            let mut next = json.known_object().ok()?.map(str::to_string);
            while let Some(key) = next {
                if keys.len() < FEW_KEYS {
                    if keys.contains(&key) {
                        return None;
                    }
                } else {
                    if many.is_empty() {
                        many.extend(keys.iter().cloned());
                    }
                    if !many.insert(key.clone()) {
                        return None;
                    }
                }
                let peek = json.peek().ok()?;
                let mut field = ObjectFieldBuilder::new(&key, &mut object);
                append_value(json, peek, &mut field, depth + 1)?;
                keys.push(key);
                next = json.next_key().ok()?.map(str::to_string);
            }
            object.finish();
        }
        _ if peek.is_num() => {
            let literal = std::str::from_utf8(json.known_number_bytes(peek).ok()?).ok()?;
            if !valid_json_number(literal) {
                return None;
            }
            builder.append_value(variant_number(literal)?);
        }
        _ => return None,
    }
    Some(())
}

/// Appends the first JSON value of a text. Spark's `parse_json` and `try_parse_json` accept any
/// text after it that does not run into it.
fn append_json(text: &str, builder: &mut impl VariantBuilderExt) -> Option<()> {
    let mut json = Jiter::new(text.as_bytes());
    let peek = json.peek().ok()?;
    if !matches!(peek, Peek::String | Peek::Array | Peek::Object) {
        const BLANKS: [char; 4] = [' ', '\t', '\r', '\n'];
        let token = text.trim_start_matches(BLANKS);
        let ends = if matches!(peek, Peek::Null | Peek::True | Peek::False) {
            let name = if peek == Peek::False { "false" } else { "true" };
            let rest = token.get(name.len()..)?;
            !rest.starts_with(|c: char| c.is_alphanumeric() || matches!(c, '_' | '$'))
        } else {
            valid_json_number(token.split(BLANKS).next()?)
        };
        if !ends {
            return None;
        }
    }
    append_value(&mut json, peek, builder, 0)
}

/// The variant value Spark stores for a JSON number: the narrowest integer for an integer that
/// fits a long, a decimal for a literal without exponent of at most 38 digits, and a double
/// otherwise.
fn variant_number(literal: &str) -> Option<Variant<'static, 'static>> {
    if !literal.contains(['.', 'e', 'E'])
        && let Ok(value) = literal.parse::<i64>()
    {
        return Some(if let Ok(value) = i8::try_from(value) {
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
        return Some(value);
    }
    literal.parse::<f64>().ok().map(Variant::from)
}

/// The decimal of a literal of digits with an optional sign and point, if its precision and
/// scale are at most 38.
fn variant_decimal(literal: &str) -> Option<Variant<'static, 'static>> {
    let (negative, digits) = match literal.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, literal),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let digits = || whole.bytes().chain(fraction.bytes());
    let zeros = digits().take_while(|digit| *digit == b'0').count();
    let (precision, scale) = ((digits().count() - zeros).max(1), fraction.len());
    if precision > 38 || scale > 38 {
        return None;
    }
    let mut value = digits().fold(0_i128, |value, digit| {
        value * 10 + i128::from(digit.wrapping_sub(b'0'))
    });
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

/// Wrap a JSON-parse failure with Spark's canonical error code so feature
/// tests and user-facing errors match `[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION]`.
fn malformed_record_err(record: &str) -> datafusion_common::DataFusionError {
    exec_datafusion_err!(
        "[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: {record}."
    )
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
            Some(json) => match append_json(json, &mut builder) {
                Some(()) => {}
                None if safe => builder.append_null(),
                None => return Err(malformed_record_err(json)),
            },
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
    use datafusion_common::{DataFusionError, ScalarValue, exec_err};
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
        let parse = |json: &str| {
            let mut builder = VariantBuilder::new();
            append_json(json, &mut builder).map(|()| builder.finish())
        };
        let number = |json| {
            let (metadata, value) = parse(json)
                .ok_or_else(|| exec_datafusion_err!("expected a JSON number: {json}"))?;
            let value = Variant::try_new(&metadata, &value)?;
            // The numbers hold no reference to the value.
            Ok::<_, DataFusionError>(format!("{value:?}"))
        };
        let shown = |value: Variant| format!("{value:?}");
        assert_eq!(number("1.5e-1")?, shown(Variant::from(0.15)));
        assert_eq!(number("1e400")?, shown(Variant::from(f64::INFINITY)));
        assert_eq!(number("-1e400")?, shown(Variant::from(f64::NEG_INFINITY)));
        assert_eq!(number("1e-400")?, shown(Variant::from(0.0)));
        assert_eq!(number("1 01")?, shown(Variant::from(1_i8)));
        for text in [
            "1.2.3", "1-2", "1.5-3", "1e5.5", "1,", "1]", "1a", "truex", "null1", "false_",
        ] {
            assert!(number(text).is_err(), "{text}");
        }
        assert!(number(" true,").is_ok() && number("null]").is_ok());
        for invalid in [
            "01",
            "1e",
            "1e+",
            "1.",
            "--1",
            "[1e400, 01]",
            "{\"a\": 1e400, \"b\": 1.}",
        ] {
            assert!(parse(invalid).is_none(), "{invalid}");
        }
        assert_eq!(number("-7")?, shown(Variant::from(-7_i8)));
        assert_eq!(
            number("3000000000")?,
            shown(Variant::from(3_000_000_000_i64))
        );
        assert_eq!(
            number("1.50")?,
            shown(Variant::from(VariantDecimal4::try_new(150, 2)?))
        );
        assert_eq!(
            number("12345678901234567890")?,
            shown(Variant::from(VariantDecimal16::try_new(
                12_345_678_901_234_567_890,
                0
            )?))
        );
        assert_eq!(
            number("-0.00012")?,
            shown(Variant::from(VariantDecimal4::try_new(-12, 5)?))
        );
        assert_eq!(
            number("1234567890123456789012345678901234567890")?,
            shown(Variant::from(1.2345678901234568e39))
        );
        let mut expected = VariantBuilder::new();
        let mut object = expected.new_object();
        object.insert("a", "1.5");
        let mut list = object.new_list("b");
        list.append_value(VariantDecimal4::try_new(20, 1)?);
        list.append_value(-1000.0);
        list.finish();
        object.finish();
        assert_eq!(
            parse(r#"{"a": "1.5", "b": [2.0, -1e3]} trailing"#),
            Some(expected.finish())
        );
        assert!(parse(r#"{"a": 1, "a": 2}"#).is_none());
        let nested = |depth| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        assert!(parse(&nested(MAX_DEPTH)).is_some());
        assert!(parse(&nested(MAX_DEPTH + 1)).is_none());
        Ok(())
    }
}
