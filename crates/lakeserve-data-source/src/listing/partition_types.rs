//! The types of partition columns that only the names of directories have, such as `day` in
//! `day=2024-01-02`.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::catalog::Session;
use datafusion::datasource::listing::helpers::parse_partitions_for_path;
use datafusion_common::{Result, ScalarValue};
use datafusion_datasource::ListingTableUrl;
use futures::TryStreamExt;
use lakeserve_source::datasource::ReadSettings;
use object_store::path::Path;

use crate::listing::source::ListingFileSample;
use crate::listing::utils::list_all_files;
use crate::url::PathGlobFilter;

/// The type that all values found so far have in common, for each partition column.
pub(super) struct PartitionTypes<'a> {
    columns: Vec<Column<'a>>,
    timestamp: DataType,
    null: &'a str,
}

struct Column<'a> {
    name: &'a str,
    /// None while all values are NULL.
    data_type: Option<DataType>,
    /// The value looked at last: that of the next file as well, most of the time.
    last: Option<String>,
}

impl<'a> PartitionTypes<'a> {
    pub(super) fn new(ctx: &'a dyn Session, names: &'a [String], settings: ReadSettings) -> Self {
        let execution = &ctx.config_options().execution;
        let time_zone = match settings.infer_timestamp_ntz {
            true => None,
            false => {
                let zone = execution.time_zone.as_ref();
                Some(Arc::from(zone.map_or("UTC", |zone| zone.as_str())))
            }
        };
        Self {
            columns: names
                .iter()
                .map(|name| Column {
                    name,
                    data_type: None,
                    last: None,
                })
                .collect(),
            timestamp: DataType::Timestamp(TimeUnit::Microsecond, time_zone),
            null: &execution.listing_table_hive_default_partition_name,
        }
    }

    /// The types of the columns. The values of some files show most columns to be strings. Only if
    /// one is not, all files are listed, as a single other value makes it a string.
    pub(super) async fn infer(
        mut self,
        ctx: &dyn Session,
        samples: &[ListingFileSample<'_>],
        path_glob_filter: Option<&PathGlobFilter>,
    ) -> Result<Vec<DataType>> {
        for sample in samples {
            for object in &sample.objects {
                self.add(sample.url, &object.location);
            }
        }
        'all: for sample in samples {
            let mut files =
                list_all_files(sample.url, ctx, sample.store.as_ref(), path_glob_filter).await?;
            while !self.are_strings() {
                match files.try_next().await? {
                    Some(file) => self.add(sample.url, &file.location),
                    None => continue 'all,
                }
            }
            break;
        }
        Ok(self
            .columns
            .into_iter()
            .map(|column| column.data_type.unwrap_or(DataType::Utf8))
            .collect())
    }

    fn are_strings(&self) -> bool {
        self.columns
            .iter()
            .all(|column| column.data_type == Some(DataType::Utf8))
    }

    fn add(&mut self, table: &ListingTableUrl, file: &Path) {
        let names = self.columns.iter().map(|column| column.name);
        let Some(values) = parse_partitions_for_path(table, file, names) else {
            return;
        };
        for (column, value) in self.columns.iter_mut().zip(values) {
            if column.last.as_deref() == Some(value.as_ref()) {
                continue;
            }
            if value != self.null {
                let found = type_of(&value, &self.timestamp);
                column.data_type = Some(match column.data_type.take() {
                    Some(data_type) => common_type(data_type, found),
                    None => found,
                });
            }
            column.last = Some(value.into_owned());
        }
    }
}

/// The type of a value by its text, as Spark has it: the first of INT, BIGINT, DECIMAL for greater
/// integers, DOUBLE, DATE and TIMESTAMP that the whole text is a value of, or STRING.
fn type_of(text: &str, timestamp: &DataType) -> DataType {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let is_integer = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
    let found = if is_integer {
        if text.parse::<i32>().is_ok() {
            DataType::Int32
        } else if text.parse::<i64>().is_ok() {
            DataType::Int64
        } else {
            match u8::try_from(digits.trim_start_matches('0').len()) {
                Ok(precision @ ..=38) => DataType::Decimal128(precision, 0),
                _ => DataType::Float64,
            }
        }
    } else if is_number(digits) {
        DataType::Float64
    } else if has_form(text, "0000-00-00") {
        DataType::Date32
    } else if let Some((seconds, fraction)) = text.split_at_checked(19)
        && has_form(seconds, "0000-00-00 00:00:00")
        && (fraction.is_empty()
            || fraction.strip_prefix('.').is_some_and(|fraction| {
                (1..=6).contains(&fraction.len()) && fraction.bytes().all(|b| b.is_ascii_digit())
            }))
    {
        timestamp.clone()
    } else {
        return DataType::Utf8;
    };
    // The scan reads the values in this way. A text may look like a date without being one.
    match ScalarValue::try_from_string(text.to_string(), &found) {
        Ok(_) => found,
        Err(_) => DataType::Utf8,
    }
}

fn is_number(text: &str) -> bool {
    matches!(text, "NaN" | "Infinity")
        || (text.starts_with(|c: char| c.is_ascii_digit() || c == '.')
            && text
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
            && text.parse::<f64>().is_ok())
}

/// Whether `text` is `form` with any digit for each `0`.
fn has_form(text: &str, form: &str) -> bool {
    text.len() == form.len()
        && text.bytes().zip(form.bytes()).all(|(b, form)| match form {
            b'0' => b.is_ascii_digit(),
            _ => b == form,
        })
}

fn common_type(a: DataType, b: DataType) -> DataType {
    use DataType::*;
    match (a, b) {
        (a, b) if a == b => a,
        (Int32, Int64) | (Int64, Int32) => Int64,
        (Int32 | Int64, Decimal128(precision, 0)) | (Decimal128(precision, 0), Int32 | Int64) => {
            Decimal128(precision.max(20), 0)
        }
        (Decimal128(a, 0), Decimal128(b, 0)) => Decimal128(a.max(b), 0),
        // Spark has no common type of DOUBLE with the numbers that lose digits as one.
        (Int32, Float64) | (Float64, Int32) => Float64,
        (Date32, timestamp @ Timestamp(..)) | (timestamp @ Timestamp(..), Date32) => timestamp,
        _ => Utf8,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timestamp() -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    }

    #[test]
    fn types_of_single_values() {
        for (data_type, texts) in [
            (DataType::Int32, &["1", "007", "-5", "+3", "-0"][..]),
            (DataType::Int64, &["3000000000", "-3000000000"]),
            (DataType::Decimal128(20, 0), &["30000000000000000000"]),
            (
                DataType::Float64,
                &[
                    "1.5",
                    ".5",
                    "NaN",
                    "Infinity",
                    "-Infinity",
                    "1.5e-3",
                    "123456789012345678901234567890123456789012",
                ],
            ),
            (DataType::Date32, &["2024-01-02"]),
            (
                timestamp(),
                &["2024-01-02 03:04:05", "2024-01-02 03:04:05.5"],
            ),
            (
                DataType::Utf8,
                &[
                    "",
                    "a",
                    "true",
                    "2024-13-02",
                    "2024-1-2",
                    "2024-01",
                    "0x10",
                    "1_000",
                    "now",
                    "epoch",
                    "inf",
                    "nan",
                    "-",
                    "1.5.1",
                    "2024-01-02-03",
                    "2024-01-02T03:04:05",
                    "2024-01-02 25:04:05",
                    "2024-01-02 é",
                    "1 ",
                ],
            ),
        ] {
            for text in texts {
                assert_eq!(type_of(text, &timestamp()), data_type, "{text}");
            }
        }
    }

    #[test]
    fn types_of_several_values() {
        let common = |texts: &[&str]| {
            let types = texts.iter().map(|text| type_of(text, &timestamp()));
            types.reduce(common_type)
        };
        for (texts, expected) in [
            (["1", "3000000000"], DataType::Int64),
            (["1", "30000000000000000000"], DataType::Decimal128(20, 0)),
            (["1", "1.5"], DataType::Float64),
            (["3000000000", "1.5"], DataType::Utf8),
            (["30000000000000000000", "1.5"], DataType::Utf8),
            (["2024-01-02", "2024-01-02 03:04:05"], timestamp()),
            (["1", "a"], DataType::Utf8),
            (["1", "2024-01-02"], DataType::Utf8),
        ] {
            let [a, b] = texts;
            assert_eq!(common(&[a, b]), Some(expected.clone()), "{texts:?}");
            assert_eq!(common(&[b, a]), Some(expected), "{texts:?}");
        }
    }
}
