use std::cmp::Ordering;
use std::sync::Arc;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, MapArray, PrimitiveArray, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, DurationMicrosecondType, Field, Float32Type,
    Float64Type, IntervalUnit, IntervalYearMonthType, TimeUnit, TimestampMicrosecondType,
};
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use lakeserve_common_datafusion::display::{write_spark_f32, write_spark_f64};
use parquet_variant_compute::VariantArray;

use crate::functions_nested_utils::opt_downcast_arg;
use crate::scalar::text_format::TextOptions;
use crate::scalar::value_text::{
    ColumnWriter, DateTimeFormats, WriteValue, decoded, list_elements, map_elements,
    required_plain_writer,
};
use crate::scalar::variant::spark_variant_to_json::write_spark_variant_json;
use crate::scalar::variant::utils::helper::try_field_as_variant_array;

/// The options of `to_json` and of writes of JSON files.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ToJsonOptions {
    formats: DateTimeFormats,
    /// The time zone of timestamps, if it is not that of their type.
    timezone: Option<String>,
    sort_keys: bool,
    ignore_null_fields: bool,
    pretty: bool,
    /// Writes characters outside ASCII as `\uXXXX`.
    ascii: bool,
}

impl ToJsonOptions {
    pub const SORT_KEYS_OPTION: &'static str = "sortKeys";
    const IGNORE_NULL_FIELDS_OPTION: &'static str = "ignoreNullFields";
    const PRETTY_OPTION: &'static str = "pretty";
    const ASCII_OPTION: &'static str = "writeNonAsciiCharacterAsCodePoint";

    pub(crate) fn try_new(options: &TextOptions) -> Result<Self> {
        let flag = |name, default| match options.get(name) {
            Some(value) => parse_boolean_option(value),
            None => Ok(default),
        };
        Ok(Self {
            formats: DateTimeFormats::try_new(|name| options.get(name).map(str::to_string))?,
            timezone: options.get("timeZone").map(str::to_string),
            sort_keys: flag(Self::SORT_KEYS_OPTION, false)?,
            // TODO: Honor spark.sql.jsonGenerator.ignoreNullFields.
            ignore_null_fields: flag(Self::IGNORE_NULL_FIELDS_OPTION, true)?,
            pretty: flag(Self::PRETTY_OPTION, false)?,
            ascii: flag(Self::ASCII_OPTION, false)?,
        })
    }

    /// Sets the time zone of timestamps when no option does.
    pub(crate) fn or_timezone(mut self, timezone: &str) -> Self {
        self.timezone.get_or_insert_with(|| timezone.to_string());
        self
    }

    /// Starts a line for a member of an object at `depth`, or for its end.
    fn start_line(&self, depth: usize, json: &mut String) {
        if self.pretty {
            json.push('\n');
            json.extend(std::iter::repeat_n("  ", depth));
        }
    }
}

impl Default for ToJsonOptions {
    fn default() -> Self {
        Self {
            formats: DateTimeFormats::default(),
            timezone: None,
            sort_keys: false,
            ignore_null_fields: true,
            pretty: false,
            ascii: false,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkToJson {
    session_timezone: Arc<str>,
    signature: Signature,
    aliases: [String; 1],
}

impl SparkToJson {
    /// The function of a session, in whose time zone a timestamp is unless an option says another.
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::new(
                TypeSignature::OneOf(vec![TypeSignature::Any(1), TypeSignature::Any(2)]),
                Volatility::Immutable,
            ),
            aliases: ["to_json".to_string()],
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for SparkToJson {
    fn name(&self) -> &str {
        self.aliases[0].as_str()
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types.first() {
            Some(
                DataType::Null
                | DataType::Struct(_)
                | DataType::Map(_, _)
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _),
            )
            | None => {}
            Some(other) => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.INVALID_JSON_SCHEMA] Input schema {other} must be a \
                     struct, an array, a map or a variant."
                );
            }
        }
        if let Some(DataType::Map(entries, _)) = arg_types.get(1)
            && let DataType::Struct(fields) = entries.data_type()
            && fields.iter().any(|field| {
                !matches!(
                    field.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
                )
            })
        {
            return plan_err!(
                "[INVALID_OPTIONS.NON_STRING_TYPE] Invalid options: A type of keys and values \
                 in `map()` must be string."
            );
        }
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (value, options) = match args.args.as_slice() {
            [value] => (value, None),
            [value, options] => (value, Some(options)),
            _ => return plan_err!("to_json requires 1 or 2 arguments"),
        };
        let options = match options {
            // The options are those of the first row, and one row of a constant has them all.
            Some(options) => {
                let options = options.to_array(1)?;
                let Some(options) = opt_downcast_arg!(options, MapArray) else {
                    return plan_err!(
                        "[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options: Must use the \
                         `map()` function for options."
                    );
                };
                ToJsonOptions::try_new(&TextOptions::from_map(Some(options)))?
            }
            None => ToJsonOptions::default(),
        };
        let options = options.or_timezone(&self.session_timezone);
        let field = &args.arg_fields[0];
        match value {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(Arc::new(column_to_json(
                array, field, &options,
            )?))),
            ColumnarValue::Scalar(scalar) => {
                let json = column_to_json(&scalar.to_array()?, field, &options)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &json, 0,
                )?))
            }
        }
    }
}

/// The JSON of each value, which is NULL for a NULL.
fn column_to_json(array: &ArrayRef, field: &Field, options: &ToJsonOptions) -> Result<StringArray> {
    let writer = json_writer(array, field, options, 0)?;
    let mut builder = StringBuilder::with_capacity(array.len(), 0);
    let mut json = String::new();
    for index in 0..array.len() {
        if writer.is_null(index) {
            builder.append_null();
        } else {
            json.clear();
            writer.write(index, &mut json)?;
            builder.append_value(&json);
        }
    }
    Ok(builder.finish())
}

/// Writes the values of a column as Spark's `JacksonGenerator` does. `depth` counts the objects
/// around them.
pub(crate) fn json_writer<'a>(
    array: &ArrayRef,
    field: &Field,
    options: &'a ToJsonOptions,
    depth: usize,
) -> Result<ColumnWriter<'a>> {
    let array = &decoded(array)?;
    let ascii = options.ascii;
    let write: WriteValue<'a> = match array.data_type() {
        DataType::Null => Box::new(|_, json| {
            json.push_str("null");
            Ok(())
        }),
        DataType::Struct(_) if try_field_as_variant_array(field).is_ok() => {
            let variants = VariantArray::try_new(array.as_ref())?;
            let timezone = options.timezone.as_deref().unwrap_or("UTC");
            let timezone = timezone.parse::<Tz>()?;
            Box::new(move |index, json| {
                write_spark_variant_json(&variants.value(index), &timezone, json)
            })
        }
        DataType::Struct(_) => struct_writer(array, options, depth)?,
        DataType::Map(_, _) => map_writer(array.as_map(), options, depth)?,
        DataType::Float32 => {
            let values = array.as_primitive::<Float32Type>().clone();
            Box::new(move |index, json| {
                let value = values.value(index);
                push_float(value.is_finite(), json, |json| write_spark_f32(value, json))
            })
        }
        DataType::Float64 => {
            let values = array.as_primitive::<Float64Type>().clone();
            Box::new(move |index, json| {
                let value = values.value(index);
                push_float(value.is_finite(), json, |json| write_spark_f64(value, json))
            })
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let values = cast(array, &DataType::Utf8View)?.as_string_view().clone();
            Box::new(move |index, json| {
                push_json_string(values.value(index), ascii, json);
                Ok(())
            })
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            let values = cast(array, &DataType::BinaryView)?.as_binary_view().clone();
            Box::new(move |index, json| {
                json.push('"');
                BASE64_STANDARD.encode_string(values.value(index), json);
                json.push('"');
                Ok(())
            })
        }
        _ => match list_elements(array) {
            Some(elements) => {
                let (values, field) = elements.values;
                let values = json_writer(&values, &field, options, depth)?;
                let (start, comma, end) = match options.pretty {
                    true => ("[ ", ", ", " ]"),
                    false => ("[", ",", "]"),
                };
                Box::new(move |index, json| {
                    let range = (elements.range)(index);
                    if range.is_empty() && options.pretty {
                        json.push_str("[ ]");
                        return Ok(());
                    }
                    json.push_str(start);
                    for (position, element) in range.enumerate() {
                        if position > 0 {
                            json.push_str(comma);
                        }
                        values.write_or(element, "null", json)?;
                    }
                    json.push_str(end);
                    Ok(())
                })
            }
            None => {
                let write = required_plain_writer(
                    "to_json",
                    array,
                    field,
                    &options.formats,
                    options.timezone.as_deref(),
                )?;
                if array.data_type() == &DataType::Boolean || array.data_type().is_numeric() {
                    write
                } else {
                    Box::new(move |index, json| {
                        json.push('"');
                        let start = json.len();
                        write(index, json)?;
                        if has_escapes(&json[start..], ascii) {
                            let text = json.split_off(start);
                            json.pop();
                            push_json_string(&text, ascii, json);
                        } else {
                            json.push('"');
                        }
                        Ok(())
                    })
                }
            }
        },
    };
    Ok(ColumnWriter::new(array, write))
}

fn struct_writer<'a>(
    array: &ArrayRef,
    options: &'a ToJsonOptions,
    depth: usize,
) -> Result<WriteValue<'a>> {
    let mut members = array
        .as_struct()
        .fields()
        .iter()
        .zip(array.as_struct().columns())
        .map(|(field, column)| {
            Ok((
                field.name(),
                json_writer(column, field, options, depth + 1)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    if options.sort_keys {
        members.sort_by(|(left, _), (right, _)| compare_spark_json_keys(left, right));
    }
    let members = members
        .into_iter()
        .map(|(name, column)| {
            let mut key = String::new();
            push_key(name, options, &mut key);
            (key, column)
        })
        .collect::<Vec<_>>();
    Ok(Box::new(move |index, json| {
        let members = members
            .iter()
            .filter(|(_, column)| !options.ignore_null_fields || !column.is_null(index));
        push_object(members, options, depth, json, |(key, column), json| {
            json.push_str(key);
            column.write_or(index, "null", json)
        })
    }))
}

fn map_writer<'a>(
    map: &MapArray,
    options: &'a ToJsonOptions,
    depth: usize,
) -> Result<WriteValue<'a>> {
    let elements = map_elements(map);
    let [(keys, key_field), (values, value_field)] = elements.values;
    let keys = key_writer(&keys, &key_field, options)?;
    let values = json_writer(&values, &value_field, options, depth + 1)?;
    Ok(Box::new(move |index, json| {
        let mut entries = (elements.range)(index)
            .map(|entry| {
                let mut key = String::new();
                keys.write_or(entry, "null", &mut key)?;
                Ok((key, entry))
            })
            .collect::<Result<Vec<_>>>()?;
        if options.sort_keys {
            entries.sort_by(|(left, _), (right, _)| compare_spark_json_keys(left, right));
        }
        push_object(
            entries.iter(),
            options,
            depth,
            json,
            |(key, entry), json| {
                push_key(key, options, json);
                values.write_or(*entry, "null", json)
            },
        )
    }))
}

fn push_object<T>(
    members: impl Iterator<Item = T>,
    options: &ToJsonOptions,
    depth: usize,
    json: &mut String,
    push_member: impl Fn(T, &mut String) -> Result<()>,
) -> Result<()> {
    json.push('{');
    let mut empty = true;
    for member in members {
        if !empty {
            json.push(',');
        }
        empty = false;
        options.start_line(depth + 1, json);
        push_member(member, json)?;
    }
    if !empty {
        options.start_line(depth, json);
    } else if options.pretty {
        json.push(' ');
    }
    json.push('}');
    Ok(())
}

/// Writes the keys of a map as Spark does, which is with `toString` of the values it keeps: a
/// date is the number of its day, and a struct has its values without their names.
fn key_writer<'a>(
    array: &ArrayRef,
    field: &Field,
    options: &'a ToJsonOptions,
) -> Result<ColumnWriter<'a>> {
    fn number<'a, T>(array: &ArrayRef, data_type: DataType) -> Result<WriteValue<'a>>
    where
        T: ArrowPrimitiveType<Native: std::fmt::Display>,
    {
        let values: PrimitiveArray<T> = cast(array, &data_type)?.as_primitive::<T>().clone();
        Ok(Box::new(move |index, text| {
            text.push_str(&values.value(index).to_string());
            Ok(())
        }))
    }

    let array = &decoded(array)?;
    let write: WriteValue<'a> = match array.data_type() {
        DataType::Null => Box::new(|_, text| {
            text.push_str("null");
            Ok(())
        }),
        DataType::Date32 => number::<Date32Type>(array, DataType::Date32)?,
        DataType::Timestamp(_, zone) => number::<TimestampMicrosecondType>(
            array,
            DataType::Timestamp(TimeUnit::Microsecond, zone.clone()),
        )?,
        DataType::Duration(TimeUnit::Microsecond) => {
            number::<DurationMicrosecondType>(array, array.data_type().clone())?
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            number::<IntervalYearMonthType>(array, array.data_type().clone())?
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            let values = cast(array, &DataType::BinaryView)?.as_binary_view().clone();
            Box::new(move |index, text| {
                BASE64_STANDARD.encode_string(values.value(index), text);
                Ok(())
            })
        }
        DataType::Struct(fields) => {
            let columns = fields
                .iter()
                .zip(array.as_struct().columns())
                .map(|(field, column)| key_writer(column, field, options))
                .collect::<Result<Vec<_>>>()?;
            Box::new(move |index, text| {
                push_values(columns.iter().map(|column| (column, index)), text)
            })
        }
        _ => match list_elements(array) {
            Some(elements) => {
                let (values, field) = elements.values;
                let values = key_writer(&values, &field, options)?;
                Box::new(move |index, text| {
                    push_values((elements.range)(index).map(|index| (&values, index)), text)
                })
            }
            None => required_plain_writer(
                "to_json",
                array,
                field,
                &options.formats,
                options.timezone.as_deref(),
            )?,
        },
    };
    Ok(ColumnWriter::new(array, write))
}

fn push_values<'w, 'a: 'w>(
    values: impl Iterator<Item = (&'w ColumnWriter<'a>, usize)>,
    text: &mut String,
) -> Result<()> {
    text.push('[');
    for (position, (column, index)) in values.enumerate() {
        if position > 0 {
            text.push(',');
        }
        column.write_or(index, "null", text)?;
    }
    text.push(']');
    Ok(())
}

// Spark orders JSON keys with Java String ordering, which compares UTF-16 code units.
fn compare_spark_json_keys(left: &str, right: &str) -> Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

fn push_key(key: &str, options: &ToJsonOptions, json: &mut String) {
    push_json_string(key, options.ascii, json);
    json.push_str(if options.pretty { " : " } else { ":" });
}

/// JSON has no numbers for NaN and the infinities, which are strings.
fn push_float(
    finite: bool,
    json: &mut String,
    write: impl Fn(&mut String) -> std::fmt::Result,
) -> Result<()> {
    let quote = if finite { "" } else { "\"" };
    json.push_str(quote);
    write(json)?;
    json.push_str(quote);
    Ok(())
}

/// Whether a string has characters that are not written as they are.
fn has_escapes(value: &str, ascii: bool) -> bool {
    // Without an early end, many bytes are compared at once.
    value.bytes().fold(false, |found, byte| {
        found | (byte < b' ') | (byte == b'"') | (byte == b'\\') | (ascii & !byte.is_ascii())
    })
}

fn push_json_string(value: &str, ascii: bool, json: &mut String) {
    if !has_escapes(value, ascii) {
        json.push('"');
        json.push_str(value);
        json.push('"');
        return;
    }
    let push_unit = |unit: u16, json: &mut String| {
        json.push_str("\\u");
        for shift in [12, 8, 4, 0] {
            let digit = u32::from(unit >> shift & 0xF);
            json.extend(char::from_digit(digit, 16).map(|digit| digit.to_ascii_uppercase()));
        }
    };
    json.push('"');
    // The start of the characters that are written as they are.
    let mut start = 0;
    for (index, c) in value.char_indices() {
        if !(c < ' ' || c == '"' || c == '\\' || ascii && !c.is_ascii()) {
            continue;
        }
        json.push_str(&value[start..index]);
        start = index + c.len_utf8();
        match c {
            '"' => json.push_str("\\\""),
            '\\' => json.push_str("\\\\"),
            '\u{8}' => json.push_str("\\b"),
            '\t' => json.push_str("\\t"),
            '\n' => json.push_str("\\n"),
            '\u{c}' => json.push_str("\\f"),
            '\r' => json.push_str("\\r"),
            c => c
                .encode_utf16(&mut [0; 2])
                .iter()
                .for_each(|unit| push_unit(*unit, json)),
        }
    }
    json.push_str(&value[start..]);
    json.push('"');
}

fn parse_boolean_option(value: &str) -> Result<bool> {
    match value.to_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => exec_err!("For input string: \"{value}\""),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ListArray, StructArray};
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::Fields;
    use lakeserve_common::spec::{
        ARROW_MAP_FIELD_NAME, ARROW_MAP_KEY_FIELD_NAME, ARROW_MAP_VALUE_FIELD_NAME,
    };

    use super::*;

    fn make_map_array(keys: ArrayRef, values: ArrayRef, offsets: Vec<i32>) -> Result<MapArray> {
        let fields = Fields::from(vec![
            Field::new(ARROW_MAP_KEY_FIELD_NAME, keys.data_type().clone(), false),
            Field::new(ARROW_MAP_VALUE_FIELD_NAME, values.data_type().clone(), true),
        ]);
        let entries = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
        let entries_field = Arc::new(Field::new(
            ARROW_MAP_FIELD_NAME,
            DataType::Struct(fields),
            false,
        ));
        Ok(MapArray::try_new(
            entries_field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            entries,
            None,
            false,
        )?)
    }

    /// The JSON of the first value.
    fn json(array: impl Array + 'static, options: &ToJsonOptions) -> Result<String> {
        let field = Field::new("value", array.data_type().clone(), true);
        let array: ArrayRef = Arc::new(array);
        Ok(column_to_json(&array, &field, options)?
            .value(0)
            .to_string())
    }

    #[test]
    fn sort_keys_recursively_orders_structs_inside_arrays() -> Result<()> {
        let nested_fields = Fields::from(vec![
            Field::new("zeta_inner", DataType::Utf8, false),
            Field::new("alpha_inner", DataType::Utf8, false),
        ]);
        let nested = StructArray::try_new(
            nested_fields,
            vec![
                Arc::new(StringArray::from(vec!["z"])),
                Arc::new(StringArray::from(vec!["a"])),
            ],
            None,
        )?;
        let list = ListArray::new(
            Arc::new(Field::new("element", nested.data_type().clone(), false)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 1])),
            Arc::new(nested),
            None,
        );
        let outer_fields = Fields::from(vec![
            Field::new("zeta", list.data_type().clone(), false),
            Field::new("alpha", DataType::Utf8, false),
            Field::new("mid", DataType::Utf8, false),
        ]);
        let outer = StructArray::try_new(
            outer_fields,
            vec![
                Arc::new(list),
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(StringArray::from(vec!["m"])),
            ],
            None,
        )?;

        let default_json = json(outer.clone(), &ToJsonOptions::default())?;
        assert_eq!(
            default_json,
            r#"{"zeta":[{"zeta_inner":"z","alpha_inner":"a"}],"alpha":"a","mid":"m"}"#
        );

        let sorted_json = json(
            outer,
            &ToJsonOptions {
                sort_keys: true,
                ..ToJsonOptions::default()
            },
        )?;
        assert_eq!(
            sorted_json,
            r#"{"alpha":"a","mid":"m","zeta":[{"alpha_inner":"a","zeta_inner":"z"}]}"#
        );
        Ok(())
    }

    #[test]
    fn sort_keys_recursively_orders_maps() -> Result<()> {
        let nested = make_map_array(
            Arc::new(StringArray::from(vec![
                "zeta_inner",
                "alpha_inner",
                "zeta_inner",
                "alpha_inner",
            ])),
            Arc::new(StringArray::from(vec!["z", "a", "Z", "A"])),
            vec![0, 2, 4],
        )?;
        let outer = make_map_array(
            Arc::new(StringArray::from(vec!["zeta", "alpha"])),
            Arc::new(nested),
            vec![0, 2],
        )?;

        let default_json = json(outer.clone(), &ToJsonOptions::default())?;
        assert_eq!(
            default_json,
            r#"{"zeta":{"zeta_inner":"z","alpha_inner":"a"},"alpha":{"zeta_inner":"Z","alpha_inner":"A"}}"#
        );

        let option_map = make_map_array(
            Arc::new(StringArray::from(vec![ToJsonOptions::SORT_KEYS_OPTION])),
            Arc::new(StringArray::from(vec!["TRUE"])),
            vec![0, 1],
        )?;
        let sorted_json = json(
            outer,
            &ToJsonOptions::try_new(&TextOptions::from_map(Some(&option_map)))?,
        )?;
        assert_eq!(
            sorted_json,
            r#"{"alpha":{"alpha_inner":"A","zeta_inner":"Z"},"zeta":{"alpha_inner":"a","zeta_inner":"z"}}"#
        );
        Ok(())
    }

    #[test]
    fn sort_keys_uses_java_utf16_order() {
        assert_eq!(
            compare_spark_json_keys("\u{10000}", "\u{e000}"),
            Ordering::Less
        );
    }

    #[test]
    fn strings_are_escaped_like_jackson() {
        for (value, ascii, expected) in [
            ("plain é", false, r#""plain é""#),
            (
                "a\"\\/\u{1}\u{1f}\n\u{7f}",
                false,
                "\"a\\\"\\\\/\\u0001\\u001F\\n\u{7f}\"",
            ),
            ("é😀", true, r#""\u00E9\uD83D\uDE00""#),
        ] {
            let mut json = String::new();
            push_json_string(value, ascii, &mut json);
            assert_eq!(json, expected);
        }
    }

    #[test]
    fn escapes_are_found_among_other_characters() {
        for c in (0..0x300).chain(0xffff..0x10001).filter_map(char::from_u32) {
            let text = format!("{c}{}", "x".repeat(20));
            let special = c < ' ' || c == '"' || c == '\\';
            assert_eq!(has_escapes(&text, false), special, "{c:?}");
            assert_eq!(has_escapes(&text, true), special || !c.is_ascii(), "{c:?}");
        }
    }
}
