//! Infers the types of CSV values as Spark's `CSVInferSchema`.
//! <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/csv/CSVInferSchema.scala>

use datafusion_common::Result;

use crate::scalar::csv::csv_reader::CsvFormat;
use crate::scalar::text_format::{
    MAX_DECIMAL_PRECISION, TextFormats, TextOptions, decimal_digits, java_double,
};

/// The type of the values of a column so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CsvType {
    Null,
    Int,
    Long,
    /// A whole number with this many digits.
    Decimal(u8),
    Double,
    Date,
    Timestamp,
    Boolean,
    String,
}

impl CsvType {
    pub(super) fn ddl(self) -> String {
        match self {
            Self::Null | Self::String => "STRING",
            Self::Int => "INT",
            Self::Long => "BIGINT",
            Self::Decimal(precision) => return format!("DECIMAL({precision},0)"),
            Self::Double => "DOUBLE",
            Self::Date => "DATE",
            Self::Timestamp => "TIMESTAMP",
            Self::Boolean => "BOOLEAN",
        }
        .to_string()
    }

    /// The type that has the values of both.
    pub(super) fn merge(self, other: Self) -> Self {
        use CsvType::*;
        match (self, other) {
            (Null, other) | (other, Null) => other,
            (a, b) if a == b => a,
            (Int, Long) | (Long, Int) => Long,
            (Int | Long | Decimal(_), Double) | (Double, Int | Long | Decimal(_)) => Double,
            (Decimal(a), Decimal(b)) => Decimal(a.max(b)),
            (Decimal(a), Int) | (Int, Decimal(a)) => Decimal(a.max(10)),
            (Decimal(a), Long) | (Long, Decimal(a)) => Decimal(a.max(20)),
            (Date, Timestamp) | (Timestamp, Date) => Timestamp,
            _ => String,
        }
    }
}

/// The options that say which type a value has.
pub(super) struct InferOptions {
    formats: TextFormats,
    prefer_date: bool,
}

impl InferOptions {
    pub(super) fn try_new(options: &TextOptions, session_timezone: &str) -> Result<Self> {
        Ok(Self {
            formats: TextFormats::try_new(options, session_timezone)?.or_date_format("yyyy-MM-dd"),
            prefer_date: options.flag("preferDate", true)?,
        })
    }

    /// The type of a column after another value. Types are tried in the order of Spark, from the
    /// one that the column has, so that `2024` is a timestamp after another one.
    pub(super) fn add(&self, so_far: CsvType, text: &str, format: &CsvFormat) -> CsvType {
        if text.is_empty() || format.is_null(text) {
            return so_far;
        }
        so_far.merge(self.infer(so_far, text, format))
    }

    fn infer(&self, so_far: CsvType, text: &str, format: &CsvFormat) -> CsvType {
        let mut next = so_far;
        loop {
            next = match next {
                CsvType::Null => CsvType::Int,
                CsvType::Int if text.parse::<i32>().is_ok() => return next,
                CsvType::Int => CsvType::Long,
                CsvType::Long if text.parse::<i64>().is_ok() => return next,
                CsvType::Long => CsvType::Decimal(0),
                CsvType::Decimal(_) => match decimal_digits(text) {
                    Some((precision, 0)) if precision <= MAX_DECIMAL_PRECISION => {
                        return CsvType::Decimal(precision as u8);
                    }
                    _ => CsvType::Double,
                },
                CsvType::Double
                    if java_double(text).is_some() || format.non_finite(text).is_some() =>
                {
                    return next;
                }
                CsvType::Double if self.prefer_date => CsvType::Date,
                CsvType::Double => CsvType::Timestamp,
                CsvType::Date if self.formats.date(text).is_some() => return next,
                CsvType::Date => CsvType::Timestamp,
                CsvType::Timestamp if self.formats.is_timestamp(text) => return next,
                CsvType::Timestamp => CsvType::Boolean,
                CsvType::Boolean
                    if ["true", "false"]
                        .iter()
                        .any(|b| text.eq_ignore_ascii_case(b)) =>
                {
                    return next;
                }
                CsvType::Boolean | CsvType::String => return CsvType::String,
            };
        }
    }
}
