use std::fmt::Write;

use arrow::array::timezone::Tz;
use chrono::{DateTime, NaiveDateTime, Utc};
use datafusion::common::exec_datafusion_err;
use datafusion::error::Result;
use lakeserve_common_datafusion::display::{spark_f32_to_string, spark_f64_to_string};
use parquet_variant::Variant;
use parquet_variant_json::VariantToJson;

use crate::scalar::variant::utils::helper::strip_trailing_zeros;

/// Formats a variant as JSON the way Spark does: floating-point numbers as Java prints them,
/// decimals without the fraction's trailing zeros, and a TIMESTAMP in `timezone`.
pub(super) fn spark_variant_json(variant: &Variant, timezone: &Tz) -> Result<String> {
    let mut json = String::new();
    write_spark_variant_json(variant, timezone, &mut json)?;
    Ok(json)
}

/// Writes what [`spark_variant_json`] returns.
pub(crate) fn write_spark_variant_json(
    variant: &Variant,
    timezone: &Tz,
    json: &mut String,
) -> Result<()> {
    match variant {
        Variant::Null => json.push_str("null"),
        Variant::BooleanTrue => json.push_str("true"),
        Variant::BooleanFalse => json.push_str("false"),
        Variant::Int8(value) => write_integer(i64::from(*value), json),
        Variant::Int16(value) => write_integer(i64::from(*value), json),
        Variant::Int32(value) => write_integer(i64::from(*value), json),
        Variant::Int64(value) => write_integer(*value, json),
        Variant::String(value) => write_json_string(value, json)?,
        Variant::ShortString(value) => write_json_string(value, json)?,
        Variant::Float(value) => {
            let value_string = spark_f32_to_string(*value);
            if value.is_finite() {
                json.push_str(&value_string);
            } else {
                json.push('"');
                json.push_str(&value_string);
                json.push('"');
            }
        }
        Variant::Double(value) => {
            let value_string = spark_f64_to_string(*value);
            if value.is_finite() {
                json.push_str(&value_string);
            } else {
                json.push('"');
                json.push_str(&value_string);
                json.push('"');
            }
        }
        Variant::Decimal4(value) => write_decimal(value.integer().into(), value.scale(), json),
        Variant::Decimal8(value) => write_decimal(value.integer().into(), value.scale(), json),
        Variant::Decimal16(value) => write_decimal(value.integer(), value.scale(), json),
        Variant::Object(object) => {
            json.push('{');
            for (i, (key, value)) in object.iter().enumerate() {
                if i > 0 {
                    json.push(',');
                }
                write_json_string(key, json)?;
                json.push(':');
                write_spark_variant_json(&value, timezone, json)?;
            }
            json.push('}');
        }
        Variant::List(list) => {
            json.push('[');
            for (i, value) in list.iter().enumerate() {
                if i > 0 {
                    json.push(',');
                }
                write_spark_variant_json(&value, timezone, json)?;
            }
            json.push(']');
        }
        Variant::TimestampMicros(time) | Variant::TimestampNanos(time) => {
            write_timestamp(time, timezone, json);
        }
        Variant::TimestampNtzMicros(time) | Variant::TimestampNtzNanos(time) => {
            json.push('"');
            write_local_time(time, json);
            json.push('"');
        }
        other => json.push_str(&other.to_json_string()?),
    }
    Ok(())
}

fn write_timestamp(time: &DateTime<Utc>, timezone: &Tz, json: &mut String) {
    let time = time.with_timezone(timezone);
    json.push('"');
    write_local_time(&time.naive_local(), json);
    let _ = write!(json, "{}\"", time.format("%:z"));
}

/// Writes a time with as many digits of its second as it needs, and at most those of a microsecond.
fn write_local_time(time: &NaiveDateTime, json: &mut String) {
    let _ = write!(json, "{}", time.format("%Y-%m-%d %H:%M:%S"));
    let micros = time.and_utc().timestamp_subsec_micros();
    if micros > 0 {
        let digits = format!("{micros:06}");
        json.push('.');
        json.push_str(digits.trim_end_matches('0'));
    }
}

fn write_integer(value: i64, json: &mut String) {
    // Writing to a string does not fail.
    let _ = write!(json, "{value}");
}

fn write_json_string(value: &str, json: &mut String) -> Result<()> {
    if value
        .bytes()
        .any(|byte| byte < b' ' || matches!(byte, b'"' | b'\\'))
    {
        let escaped = serde_json::to_string(value)
            .map_err(|e| exec_datafusion_err!("JSON string encoding error: {e}"))?;
        json.push_str(&escaped);
    } else {
        json.push('"');
        json.push_str(value);
        json.push('"');
    }
    Ok(())
}

fn write_decimal(integer: i128, scale: u8, json: &mut String) {
    let (integer, scale) = strip_trailing_zeros(integer, scale);
    if integer < 0 {
        json.push('-');
    }
    let digits = integer.unsigned_abs().to_string();
    let scale = usize::from(scale);
    if scale == 0 {
        json.push_str(&digits);
    } else if digits.len() > scale {
        let (whole, fraction) = digits.split_at(digits.len() - scale);
        json.push_str(whole);
        json.push('.');
        json.push_str(fraction);
    } else {
        json.push_str("0.");
        json.push_str(&"0".repeat(scale - digits.len()));
        json.push_str(&digits);
    }
}

#[cfg(test)]
mod tests {
    use parquet_variant_compute::{VariantArray, VariantArrayBuilder};
    use serde_json::Value;

    use super::*;
    fn utc() -> Result<Tz> {
        Ok("UTC".parse::<Tz>()?)
    }

    fn build_variant_array_from_json(value: &Value) -> Result<VariantArray> {
        use parquet_variant_json::JsonToVariant;

        let json_str = value.to_string();
        let mut builder = VariantArrayBuilder::new(1);
        builder.append_json(json_str.as_str())?;

        Ok(builder.build())
    }

    #[test]
    fn escapes_strings_and_keys() -> Result<()> {
        let expected = serde_json::json!({
            "a\"b": ["\\", "\n", "\u{1}", "é/\u{7f}", "", -7, 300, 70_000, i64::MIN],
        });
        let variants = build_variant_array_from_json(&expected)?;
        assert_eq!(
            spark_variant_json(&variants.value(0), &utc()?)?,
            expected.to_string()
        );
        Ok(())
    }

    #[test]
    fn times_are_in_the_time_zone() -> Result<()> {
        let parse = |text: &str| {
            text.parse::<DateTime<Utc>>()
                .map_err(|e| exec_datafusion_err!("{text}: {e}"))
        };
        for (time, zone, expected) in [
            ("2024-01-01T00:00:00Z", "UTC", "2024-01-01 00:00:00+00:00"),
            (
                "2024-01-01T00:00:00.12Z",
                "America/New_York",
                "2023-12-31 19:00:00.12-05:00",
            ),
            (
                "2024-07-01T00:00:00.000001Z",
                "+05:30",
                "2024-07-01 05:30:00.000001+05:30",
            ),
        ] {
            let time = parse(time)?;
            let zone = zone.parse::<Tz>()?;
            let json = spark_variant_json(&Variant::TimestampMicros(time), &zone)?;
            assert_eq!(json, format!("\"{expected}\""));
        }
        let local = Variant::TimestampNtzMicros(parse("2024-01-01T01:02:03.5Z")?.naive_utc());
        let json = spark_variant_json(&local, &"+05:30".parse::<Tz>()?)?;
        assert_eq!(json, "\"2024-01-01 01:02:03.5\"");
        Ok(())
    }

    #[test]
    fn nonfinite_numbers_are_quoted_json_strings() -> Result<()> {
        for (value, expected) in [
            (Variant::from(f64::INFINITY), "\"Infinity\""),
            (Variant::from(f64::NEG_INFINITY), "\"-Infinity\""),
            (Variant::from(f64::NAN), "\"NaN\""),
            (Variant::from(f32::INFINITY), "\"Infinity\""),
        ] {
            assert_eq!(spark_variant_json(&value, &utc()?)?, expected);
        }
        Ok(())
    }

    #[test]
    fn test_variant_numbers_print_as_spark_prints_them() -> Result<()> {
        use parquet_variant::{VariantBuilder, VariantDecimal4, VariantDecimal16};

        let mut builder = VariantBuilder::new();
        let mut list = builder.new_list();
        list.append_value(VariantDecimal4::try_new(150, 2)?);
        list.append_value(1.0e10);
        list.append_value(VariantDecimal16::try_new(12_345_678_901_234_567_890, 0)?);
        list.append_value(-0.0);
        list.append_value(VariantDecimal4::try_new(0, 1)?);
        list.append_value(VariantDecimal4::try_new(-12, 5)?);
        list.append_value(2.5_f32);
        list.finish();
        let (metadata, value) = builder.finish();
        let variant = Variant::try_new(&metadata, &value)?;
        assert_eq!(
            spark_variant_json(&variant, &utc()?)?,
            "[1.5,1.0E10,12345678901234567890,-0.0,0,-0.00012,2.5]"
        );
        Ok(())
    }
}
