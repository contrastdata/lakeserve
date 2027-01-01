use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result, plan_err};
use lakeserve_common_datafusion::type_name::is_calendar_interval;
use lakeserve_function::scalar::csv::CsvFileReader;
use lakeserve_function::scalar::text_files::TextFileReader;
use lakeserve_source::datasource::OptionLayer;

use crate::formats::text::{TextFileWriteFormat, write_compression};
use crate::listing::source::{FormatFactory, ListingDataSource};
use crate::options::ResolveOptions;
use crate::options::r#gen::{CsvReadOptions, CsvWriteOptions};

// Some of the CSV implementation is adapted from DataFusion's `CsvFormat` and `CsvSource`.
// [CREDIT]: https://github.com/apache/datafusion/blob/54.1.0/datafusion/datasource-csv/src/file_format.rs
// [CREDIT]: https://github.com/apache/datafusion/blob/54.1.0/datafusion/datasource-csv/src/source.rs

mod decoder;
mod options;
mod projected;
mod read;
mod source;

pub(crate) use decoder::repaired_utf8;
pub use read::CsvReadFormat;
pub use source::CsvSource;

pub type CsvDataSource = ListingDataSource<CsvFormatFactory>;

#[derive(Debug, Default)]
pub struct CsvFormatFactory;

impl FormatFactory for CsvFormatFactory {
    type Read = CsvReadFormat;
    type Write = TextFileWriteFormat;

    fn name() -> &'static str {
        "csv"
    }

    fn title() -> &'static str {
        "CSV"
    }

    fn stores(field: &Field) -> bool {
        !field.data_type().is_nested()
            && !field.data_type().is_null()
            && !is_calendar_interval(field)
    }

    /// The files have texts, which are read as the type of the column.
    fn can_read_as(_from: &DataType, _to: &DataType) -> bool {
        true
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = CsvReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        let execution = &ctx.config_options().execution;
        let time_zone = execution.time_zone.as_ref().map_or("UTC", |tz| tz.as_str());
        let reader = CsvFileReader::try_new(options.text_options()?, Arc::from(time_zone))?;
        Ok(CsvReadFormat {
            options,
            reader: Arc::new(TextFileReader::Csv(reader)),
        })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = CsvWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        let compression = write_compression(&options.compression).map_err(DataFusionError::from)?;
        let text_options = options.text_options();
        if options.extension.is_empty() || !options.extension.chars().all(char::is_alphabetic) {
            return plan_err!(
                "the extension {:?} of CSV files is not a word",
                options.extension
            );
        }
        let extension = options.extension;
        TextFileWriteFormat::try_new(ctx, Self::name(), text_options, extension, compression)
    }
}
