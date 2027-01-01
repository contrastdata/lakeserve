use datafusion::arrow::array::{
    BooleanArray, Date32Array, Decimal128Array, FixedSizeListArray, Float32Array, Float64Array,
    Int32Array, Int64Array, ListArray, StringArray, StructArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Fields};

use super::*;

fn make_struct_array(fields: Fields, columns: Vec<ArrayRef>, nulls: Option<Vec<bool>>) -> ArrayRef {
    Arc::new(StructArray::new(fields, columns, nulls.map(Into::into))) as ArrayRef
}

/// The text of the first value of a column, before any quoting.
fn first_value(array: ArrayRef, options: &SparkToCsvOptions) -> Result<String> {
    let field = Field::new("value", array.data_type().clone(), true);
    let mut output = String::new();
    csv_writer(&array, &field, options, DEFAULT_SESSION_TIMEZONE)?.write(0, &mut output)?;
    Ok(output)
}

// Basic correctness

/// named_struct('a', 1, 'b', 2) → "1,2"  (matches the Spark docs example exactly)
fn written(value: &str, options: &SparkToCsvOptions) -> String {
    let mut text = String::new();
    options.push_field(value, &mut text);
    text
}

fn written_null(options: &SparkToCsvOptions) -> String {
    let mut text = String::new();
    options.push_replacement(&options.null_value, &mut text);
    text
}

#[test]
fn test_to_csv_spark_docs_example() -> Result<()> {
    let fields = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Int32, true)),
        Arc::new(Field::new("b", DataType::Int32, true)),
    ]);
    let col_a = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;
    let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "1,2");
    Ok(())
}

/// Basic struct with INT and STRING fields, including a null field value.
#[test]
fn test_to_csv_simple_struct() -> Result<()> {
    let fields = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Int32, true)),
        Arc::new(Field::new("b", DataType::Utf8, true)),
    ]);
    let col_a = Arc::new(Int32Array::from(vec![Some(1), Some(2), None])) as ArrayRef;
    let col_b = Arc::new(StringArray::from(vec![
        Some("hello"),
        Some("world"),
        Some("x"),
    ])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "1,hello");
    assert_eq!(output.value(1), "2,world");
    assert_eq!(output.value(2), ",x"); // null int → empty string
    Ok(())
}

/// Null struct rows produce null CSV output (not an empty string).
#[test]
fn test_to_csv_null_row() -> Result<()> {
    let fields = Fields::from(vec![Arc::new(Field::new("x", DataType::Int32, true))]);
    let col_x = Arc::new(Int32Array::from(vec![Some(42), Some(99)])) as ArrayRef;

    // row 0 valid, row 1 null at the struct level
    let struct_array = make_struct_array(fields, vec![col_x], Some(vec![true, false]));
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "42");
    assert!(output.is_null(1)); // struct-level null → CSV null, not ""
    Ok(())
}

// Numeric types

/// Boolean values serialize as "true" / "false", null boolean → empty string.
#[test]
fn test_to_csv_boolean_values() -> Result<()> {
    let fields = Fields::from(vec![Arc::new(Field::new("flag", DataType::Boolean, true))]);
    let col = Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "true");
    assert_eq!(output.value(1), "false");
    assert_eq!(output.value(2), ""); // null → empty string
    Ok(())
}

/// Float64 and Int64 values.
#[test]
fn test_to_csv_float_and_long() -> Result<()> {
    let fields = Fields::from(vec![
        Arc::new(Field::new("score", DataType::Float64, true)),
        Arc::new(Field::new("count", DataType::Int64, true)),
    ]);
    let col_score = Arc::new(Float64Array::from(vec![Some(1.5), Some(0.0), None])) as ArrayRef;
    let col_count =
        Arc::new(Int64Array::from(vec![Some(1_000_000), Some(0), Some(-7)])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_score, col_count], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "1.5,1000000");
    assert_eq!(output.value(1), "0.0,0");
    assert_eq!(output.value(2), ",-7"); // null float → empty string
    Ok(())
}

#[test]
fn test_to_csv_float32_uses_float_display() -> Result<()> {
    let fields = Fields::from(vec![Arc::new(Field::new("value", DataType::Float32, true))]);
    let col = Arc::new(Float32Array::from(vec![
        Some(1.2_f32),
        Some(f32::NAN),
        Some(f32::INFINITY),
        Some(f32::NEG_INFINITY),
    ])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "1.2");
    assert_eq!(output.value(1), "NaN");
    assert_eq!(output.value(2), "Infinity");
    assert_eq!(output.value(3), "-Infinity");
    Ok(())
}

#[test]
fn test_to_csv_binary_display_string() -> Result<()> {
    for (value, expected) in [
        (b"abc".as_slice(), "[61 62 63]"),
        (&[0x1a, 0xc0], "[1A C0]"),
    ] {
        let array = Arc::new(BinaryArray::from(vec![value]));
        assert_eq!(first_value(array, &SparkToCsvOptions::default())?, expected);
    }
    Ok(())
}

/// DECIMAL(5,2) values are formatted as fixed-point strings (e.g. 999 → "9.99").
#[test]
fn test_to_csv_decimal_field() -> Result<()> {
    let fields = Fields::from(vec![Arc::new(Field::new(
        "price",
        DataType::Decimal128(5, 2),
        true,
    ))]);
    // Decimal128 stores the unscaled integer: 9.99 → 999, 12.34 → 1234
    let col = Arc::new(
        Decimal128Array::from(vec![Some(999i128), Some(1234i128), None])
            .with_precision_and_scale(5, 2)
            .unwrap(),
    ) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "9.99");
    assert_eq!(output.value(1), "12.34");
    assert_eq!(output.value(2), ""); // null decimal → empty string
    Ok(())
}

// Timestamp handling

/// DECIMAL and TIMESTAMP together; mirrors test_from_csv_decimal_and_timestamp.
#[test]
fn test_to_csv_decimal_and_timestamp() -> Result<()> {
    let fields = Fields::from(vec![
        Arc::new(Field::new("price", DataType::Decimal128(5, 2), true)),
        Arc::new(Field::new(
            "created",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        )),
    ]);

    // 9.99 → 999 unscaled; 2023-01-01 00:00:00 UTC in micros
    let col_price = Arc::new(
        Decimal128Array::from(vec![Some(999i128), None])
            .with_precision_and_scale(5, 2)
            .unwrap(),
    ) as ArrayRef;
    let micros_2023: i64 = 1672531200 * 1_000_000; // 2023-01-01 00:00:00 UTC
    let col_ts = Arc::new(
        TimestampMicrosecondArray::from(vec![Some(micros_2023), Some(micros_2023)])
            .with_timezone("UTC"),
    ) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_price, col_ts], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "9.99,2023-01-01T00:00:00.000Z");
    assert_eq!(output.value(1), ",2023-01-01T00:00:00.000Z"); // null price → ""
    Ok(())
}

/// Timestamp default format: %Y-%m-%dT%H:%M:%S%.3f with UTC offset (ISO 8601),
/// matching Spark's default `to_csv` timestamp serialization behaviour
#[test]
fn test_to_csv_timestamp_default_format() -> Result<()> {
    // 2015-08-26 00:00:00 UTC in microseconds
    let micros: i64 = 1440547200 * 1_000_000;
    let fields = Fields::from(vec![Arc::new(Field::new(
        "time",
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        true,
    ))]);
    let col_ts = Arc::new(TimestampMicrosecondArray::from(vec![Some(micros)]).with_timezone("UTC"))
        as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_ts], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "2015-08-26T00:00:00.000Z");
    Ok(())
}

/// Session timezone shifts the formatted timestamp; mirrors
/// test_from_csv_timestamp_uses_session_timezone.
///
/// 1970-01-01 00:00:00 UTC = 1970-01-01 08:00:00 Asia/Shanghai (UTC+8).
#[test]
fn test_to_csv_timestamp_uses_session_timezone() -> Result<()> {
    let micros: i64 = 0; // Unix epoch in microseconds
    let fields = Fields::from(vec![Arc::new(Field::new(
        "created",
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("Asia/Shanghai"))),
        true,
    ))]);
    let col_ts = Arc::new(
        TimestampMicrosecondArray::from(vec![Some(micros)]).with_timezone("Asia/Shanghai"),
    ) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_ts], None);
    let result = spark_to_csv_inner(&[struct_array], "Asia/Shanghai")?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    // UTC epoch localised to Asia/Shanghai is 08:00:00
    assert_eq!(output.value(0), "1970-01-01T08:00:00.000+08:00");
    Ok(())
}

// Date handling

/// Date32 values are formatted with the default dateFormat (%Y-%m-%d).
#[test]
fn test_to_csv_date32_field() -> Result<()> {
    let fields = Fields::from(vec![Arc::new(Field::new("d", DataType::Date32, true))]);
    // Arrow Date32: days since 1970-01-01
    // 2015-08-26 = 16673 days after epoch
    let col = Arc::new(Date32Array::from(vec![Some(16673i32), None])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "2015-08-26");
    assert_eq!(output.value(1), ""); // null date → empty string
    Ok(())
}

// Options

/// Custom separator via the options map changes the CSV delimiter.
/// This mirrors the `sep` / `delimiter` option from Spark.
///
/// Tests the separator option by constructing `SparkToCsvOptions` directly.
#[test]
fn test_to_csv_custom_separator() -> Result<()> {
    let fields = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Int32, true)),
        Arc::new(Field::new("b", DataType::Int32, true)),
    ]);
    let col_a = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;
    let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

    let struct_array = Arc::new(StructArray::new(fields, vec![col_a, col_b], None)) as ArrayRef;

    // Use the options struct directly with a pipe separator
    let options = SparkToCsvOptions {
        sep: "|".to_string(),
        ..SparkToCsvOptions::default()
    };

    let struct_arr = struct_array.as_any().downcast_ref::<StructArray>().unwrap();
    let parts: Vec<String> = struct_arr
        .columns()
        .iter()
        .map(|column| first_value(Arc::clone(column), &options))
        .collect::<Result<_>>()?;

    assert_eq!(parts.join(&options.sep), "1|2");
    Ok(())
}

// Complex types (ARRAY, MAP, nested STRUCT)

/// ARRAY and MAP fields that are null serialize as empty strings;
/// mirrors test_from_csv_schema_with_list_and_map.
#[test]
fn test_to_csv_null_array_and_map_fields() -> Result<()> {
    // Build a ListArray with one null entry
    let list_field = Arc::new(Field::new("item", DataType::Int32, true));
    let offsets = OffsetBuffer::new(vec![0i32, 0].into()); // one empty/null list
    let values = Arc::new(Int32Array::from(Vec::<Option<i32>>::new())) as ArrayRef;
    let list_array = Arc::new(ListArray::new(
        list_field.clone(),
        offsets,
        values,
        Some(vec![false].into()), // null bitmap: the single entry is null
    )) as ArrayRef;

    let fields = Fields::from(vec![
        Arc::new(Field::new("id", DataType::Int32, true)),
        Arc::new(Field::new("tags", DataType::List(list_field), true)),
    ]);
    let col_id = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_id, list_array], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    // id=1, tags=null → "1,"
    assert_eq!(output.value(0), "1,");
    Ok(())
}

#[test]
fn test_to_csv_fixed_size_list_slice_uses_row_offset() -> Result<()> {
    let item_field = Arc::new(Field::new("item", DataType::Int32, true));
    let values = Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3), Some(4)])) as ArrayRef;
    let fixed_array = Arc::new(FixedSizeListArray::try_new(
        item_field.clone(),
        2,
        values,
        None,
    )?);
    let sliced = Arc::new(fixed_array.slice(1, 1)) as ArrayRef;

    let fields = Fields::from(vec![Arc::new(Field::new(
        "items",
        DataType::FixedSizeList(item_field, 2),
        true,
    ))]);
    let struct_array = make_struct_array(fields, vec![sliced], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "\"[3, 4]\"");
    Ok(())
}

#[test]
fn test_to_csv_nested_null_value_matches_spark_spacing() -> Result<()> {
    let options = SparkToCsvOptions {
        null_value: "-".to_string(),
        null_value_set: true,
        ..SparkToCsvOptions::default()
    };

    let list = ListArray::from_iter_primitive::<Int32Type, _, _>([Some([None, Some(1)])]);
    assert_eq!(first_value(Arc::new(list), &options)?, "[ -, 1]");

    let fields = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Int32, true)),
        Arc::new(Field::new("b", DataType::Int32, true)),
    ]);
    let col_a = Arc::new(Int32Array::from(vec![None])) as ArrayRef;
    let col_b = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;
    let struct_array = StructArray::new(fields, vec![col_a, col_b], None);
    assert_eq!(first_value(Arc::new(struct_array), &options)?, "{ -, 1}");
    Ok(())
}

/// Nested STRUCT fields that are null serialize as empty strings;
/// mirrors test_from_csv_schema_nested_struct.
#[test]
fn test_to_csv_nested_struct_null() -> Result<()> {
    let inner_fields = Fields::from(vec![
        Arc::new(Field::new("city", DataType::Utf8, true)),
        Arc::new(Field::new("zip", DataType::Int32, true)),
    ]);
    let inner_city = Arc::new(StringArray::from(vec![Option::<&str>::None])) as ArrayRef;
    let inner_zip = Arc::new(Int32Array::from(vec![Option::<i32>::None])) as ArrayRef;

    // The inner struct itself is null
    let inner_struct = Arc::new(StructArray::new(
        inner_fields.clone(),
        vec![inner_city, inner_zip],
        Some(vec![false].into()), // null bitmap: the single row is null
    )) as ArrayRef;

    let outer_fields = Fields::from(vec![
        Arc::new(Field::new("id", DataType::Int32, true)),
        Arc::new(Field::new("addr", DataType::Struct(inner_fields), true)),
    ]);
    let col_id = Arc::new(Int32Array::from(vec![Some(42)])) as ArrayRef;

    let struct_array = make_struct_array(outer_fields, vec![col_id, inner_struct], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    // id=42, addr=null struct → "42,"
    assert_eq!(output.value(0), "42,");
    Ok(())
}

/// Date64 values are formatted with dateFormat (similar to Date32).
#[test]
fn test_to_csv_date64_field() -> Result<()> {
    let fields = Fields::from(vec![Arc::new(Field::new("d", DataType::Date64, true))]);
    // Arrow Date64: milliseconds since epoch
    let millis: i64 = 1440547200 * 1_000; // 2015-08-26 in millis
    let col = Arc::new(Date64Array::from(vec![Some(millis), None])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "2015-08-26");
    assert_eq!(output.value(1), "");
    Ok(())
}

/// All timestamp time_unit variants (Second, Millisecond, Microsecond, Nanosecond)
/// are normalised to microseconds and formatted identically
#[test]
fn test_to_csv_timestamp_all_time_units() -> Result<()> {
    let secs: i64 = 1440547200; // 2015-08-26 00:00:00 UTC

    // Second
    let fields = Fields::from(vec![Arc::new(Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Second, Some(Arc::from("UTC"))),
        true,
    ))]);
    let col =
        Arc::new(TimestampSecondArray::from(vec![Some(secs)]).with_timezone("UTC")) as ArrayRef;
    let result = spark_to_csv_inner(
        &[make_struct_array(fields, vec![col], None)],
        DEFAULT_SESSION_TIMEZONE,
    )?;
    assert_eq!(
        result
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "2015-08-26T00:00:00.000Z"
    );

    // Millisecond
    let fields = Fields::from(vec![Arc::new(Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
        true,
    ))]);
    let col =
        Arc::new(TimestampMillisecondArray::from(vec![Some(secs * 1_000)]).with_timezone("UTC"))
            as ArrayRef;
    let result = spark_to_csv_inner(
        &[make_struct_array(fields, vec![col], None)],
        DEFAULT_SESSION_TIMEZONE,
    )?;
    assert_eq!(
        result
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "2015-08-26T00:00:00.000Z"
    );

    // Microsecond
    let fields = Fields::from(vec![Arc::new(Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        true,
    ))]);
    let col = Arc::new(
        TimestampMicrosecondArray::from(vec![Some(secs * 1_000_000)]).with_timezone("UTC"),
    ) as ArrayRef;
    let result = spark_to_csv_inner(
        &[make_struct_array(fields, vec![col], None)],
        DEFAULT_SESSION_TIMEZONE,
    )?;
    assert_eq!(
        result
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "2015-08-26T00:00:00.000Z"
    );

    // Nanosecond
    let fields = Fields::from(vec![Arc::new(Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
        true,
    ))]);
    let col = Arc::new(
        TimestampNanosecondArray::from(vec![Some(secs * 1_000_000_000)]).with_timezone("UTC"),
    ) as ArrayRef;
    let result = spark_to_csv_inner(
        &[make_struct_array(fields, vec![col], None)],
        DEFAULT_SESSION_TIMEZONE,
    )?;
    assert_eq!(
        result
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "2015-08-26T00:00:00.000Z"
    );

    Ok(())
}

/// Custom timestampFormat option changes the output format.
#[test]
fn test_to_csv_custom_timestamp_format() -> Result<()> {
    let micros: i64 = 1440547200 * 1_000_000; // 2015-08-26 00:00:00 UTC

    // Manually construct options with custom format
    let options = SparkToCsvOptions {
        formats: DateTimeFormats::try_new(|name| {
            (name == DateTimeFormats::TIMESTAMP_OPTION).then(|| "dd/MM/yyyy".to_string())
        })?,
        ..SparkToCsvOptions::default()
    };

    let fields = Fields::from(vec![Arc::new(Field::new(
        "time",
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        true,
    ))]);
    let col_ts = Arc::new(TimestampMicrosecondArray::from(vec![Some(micros)]).with_timezone("UTC"))
        as ArrayRef;

    let binding = make_struct_array(fields, vec![col_ts], None);
    let struct_arr = binding.as_any().downcast_ref::<StructArray>().unwrap();

    let result = first_value(Arc::clone(struct_arr.column(0)), &options)?;

    assert_eq!(result, "26/08/2015");
    Ok(())
}

/// Fields containing the separator are quoted per RFC4180, matches Spark behaviour
#[test]
fn test_to_csv_quoting_separator_in_field() -> Result<()> {
    let fields = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Utf8, true)),
        Arc::new(Field::new("b", DataType::Int32, true)),
    ]);
    let col_a = Arc::new(StringArray::from(vec![Some("hello,world")])) as ArrayRef;
    let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "\"hello,world\",2");
    Ok(())
}

/// Fields containing double quotes are quoted and inner quotes escaped with backslash
#[test]
fn test_to_csv_quoting_double_quote_in_field() -> Result<()> {
    let fields = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Utf8, true)),
        Arc::new(Field::new("b", DataType::Int32, true)),
    ]);
    let col_a = Arc::new(StringArray::from(vec![Some("say \"hello\"")])) as ArrayRef;
    let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "\"say \\\"hello\\\"\",2");
    Ok(())
}

#[test]
fn test_to_csv_escape_quotes_false_still_escapes_when_quoted() {
    let options = SparkToCsvOptions {
        escape_quotes: false,
        ..SparkToCsvOptions::default()
    };
    assert_eq!(written("say \"hello\"", &options), "say \"hello\"");
    assert_eq!(
        written("hello, \"world\"", &options),
        "\"hello, \\\"world\\\"\""
    );

    let quote_all_options = SparkToCsvOptions {
        escape_quotes: false,
        quote_all: true,
        ..SparkToCsvOptions::default()
    };
    assert_eq!(
        written("say \"hello\"", &quote_all_options),
        "\"say \\\"hello\\\"\""
    );
}

#[test]
fn test_to_csv_null_value_uses_writer_quoting() {
    let quote_all_options = SparkToCsvOptions {
        quote_all: true,
        ..SparkToCsvOptions::default()
    };
    assert_eq!(written_null(&quote_all_options), "\"\"");

    let comma_null_options = SparkToCsvOptions {
        null_value: ",".to_string(),
        null_value_set: true,
        ..SparkToCsvOptions::default()
    };
    assert_eq!(written_null(&comma_null_options), "\",\"");

    let trimmed_null_options = SparkToCsvOptions {
        null_value: " , ".to_string(),
        null_value_set: true,
        ..SparkToCsvOptions::default()
    };
    assert_eq!(written_null(&trimmed_null_options), "\",\"");
}

#[test]
fn test_to_csv_empty_value_uses_writer_quoting() {
    assert_eq!(written("", &SparkToCsvOptions::default()), "\"\"");

    let comma_empty_options = SparkToCsvOptions {
        empty_value: ",".to_string(),
        ..SparkToCsvOptions::default()
    };
    assert_eq!(written("", &comma_empty_options), "\",\"");

    let quote_all_empty_options = SparkToCsvOptions {
        quote_all: true,
        empty_value: "_".to_string(),
        ..SparkToCsvOptions::default()
    };
    assert_eq!(written("", &quote_all_empty_options), "\"_\"");

    let trimmed_empty_options = SparkToCsvOptions {
        empty_value: " _ ".to_string(),
        ..SparkToCsvOptions::default()
    };
    assert_eq!(written("", &trimmed_empty_options), "_");
}

#[test]
fn test_to_csv_escapes_literal_escape_character_when_quoted() {
    let options = SparkToCsvOptions {
        escape: '#',
        escape_escape: '#',
        ..SparkToCsvOptions::default()
    };
    assert_eq!(written("a#b", &options), "a#b");
    assert_eq!(written("a#b,c", &options), "\"a##b,c\"");

    let quote_all_options = SparkToCsvOptions {
        escape: '#',
        escape_escape: '#',
        quote_all: true,
        ..SparkToCsvOptions::default()
    };
    assert_eq!(written("a#b", &quote_all_options), "\"a##b\"");
}

/// Empty string fields (not null) are always quoted, matches Spark behaviour
#[test]
fn test_to_csv_quoting_empty_string_field() -> Result<()> {
    let fields = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Utf8, true)),
        Arc::new(Field::new("b", DataType::Int32, true)),
    ]);
    let col_a = Arc::new(StringArray::from(vec![Some("")])) as ArrayRef;
    let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

    let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
    let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

    let output = result.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(output.value(0), "\"\",2");
    Ok(())
}

/// Writes every value of up to four of these characters as a row, and as any other value.
#[test]
fn values_are_written_as_with_all_checks() -> Result<()> {
    const CHARACTERS: [char; 7] = ['a', ',', '"', '\n', ' ', 'é', '\u{a0}'];
    let mut values = vec![String::new()];
    let mut start = 0;
    for _ in 0..4 {
        let end = values.len();
        for index in start..end {
            let value = values[index].clone();
            values.extend(CHARACTERS.map(|character| format!("{value}{character}")));
        }
        start = end;
    }
    let rows = StructArray::from(vec![(
        Arc::new(Field::new("a", DataType::Utf8, true)),
        Arc::new(StringArray::from(values.clone())) as ArrayRef,
    )]);
    for options in [
        &[][..],
        &[("sep", "a,")],
        &[("sep", "é"), ("quote", ",")],
        &[("quote", "é"), ("escape", "a")],
        &[("quoteAll", "true")],
        &[("escapeQuotes", "false")],
        &[("ignoreLeadingWhiteSpace", "false"), ("emptyValue", "-")],
        &[("ignoreTrailingWhiteSpace", "false"), ("quote", "")],
    ] {
        let pairs = options.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        let pairs = TextOptions::new(pairs.collect());
        let csv = SparkToCsvOptions::try_new(&pairs, CsvFunction::To)?;
        let mut writer = CsvWriter::try_new(&rows, &csv, DEFAULT_SESSION_TIMEZONE)?;
        for (row, value) in values.iter().enumerate() {
            let (mut actual, mut expected) = (String::new(), String::new());
            writer.write(row, &mut actual)?;
            csv.push_field(value, &mut expected);
            assert_eq!(actual, expected, "{value:?} {options:?}");
        }
    }
    Ok(())
}
