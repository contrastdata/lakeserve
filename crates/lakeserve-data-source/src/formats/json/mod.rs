use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use lakeserve_common_datafusion::type_name::is_calendar_interval;
use lakeserve_function::scalar::json::JsonFileReader;
use lakeserve_function::scalar::text_files::TextFileReader;
use lakeserve_source::datasource::OptionLayer;

use crate::formats::text::rows_read::TextRowsReadFormat;
use crate::formats::text::{TextFileWriteFormat, write_compression};
use crate::listing::source::{FormatFactory, ListingDataSource, each_type};
use crate::options::ResolveOptions;
use crate::options::r#gen::{JsonReadOptions, JsonWriteOptions};

// Some of the code in the `read` and `write` modules is adapted from the DataFusion `JsonFormat` implementation.
// [CREDIT]: https://github.com/apache/datafusion/blob/53.1.0/datafusion/datasource-json/src/file_format.rs

mod options;

pub type JsonDataSource = ListingDataSource<JsonFormatFactory>;

#[derive(Debug, Default)]
pub struct JsonFormatFactory;

impl FormatFactory for JsonFormatFactory {
    type Read = TextRowsReadFormat;
    type Write = TextFileWriteFormat;

    fn name() -> &'static str {
        "json"
    }

    fn title() -> &'static str {
        "JSON"
    }

    fn stores(field: &Field) -> bool {
        each_type(field, |field| !is_calendar_interval(field))
    }

    /// The files have texts, which are read as the type of the column.
    fn can_read_as(_from: &DataType, _to: &DataType) -> bool {
        true
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = JsonReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        let execution = &ctx.config_options().execution;
        let time_zone = execution.time_zone.as_ref().map_or("UTC", |tz| tz.as_str());
        let reader = JsonFileReader::try_new(options.text_options(), Arc::from(time_zone))?;
        Ok(TextRowsReadFormat {
            reader: Arc::new(TextFileReader::Json(reader)),
            path_glob_filter: options.path_glob_filter,
            schema_infer_max_records: options.schema_infer_max_records,
        })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = JsonWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        let compression = write_compression(&options.compression).map_err(DataFusionError::from)?;
        let text_options = options.text_options();
        let extension = "json".to_string();
        TextFileWriteFormat::try_new(ctx, Self::name(), text_options, extension, compression)
    }
}
