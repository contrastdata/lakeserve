use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use lakeserve_function::scalar::json::JsonFileReader;
use lakeserve_function::scalar::text_files::TextFileReader;
use lakeserve_source::datasource::OptionLayer;

use crate::listing::source::{FormatFactory, ListingDataSource};
use crate::options::ResolveOptions;
use crate::options::r#gen::{JsonReadOptions, JsonWriteOptions};

// Some of the code in the `read` and `write` modules is adapted from the DataFusion `JsonFormat` implementation.
// [CREDIT]: https://github.com/apache/datafusion/blob/53.1.0/datafusion/datasource-json/src/file_format.rs

mod options;
mod read;
mod write;

pub use read::JsonReadFormat;
pub use write::JsonWriteFormat;

pub type JsonDataSource = ListingDataSource<JsonFormatFactory>;

#[derive(Debug, Default)]
pub struct JsonFormatFactory;

impl FormatFactory for JsonFormatFactory {
    type Read = JsonReadFormat;
    type Write = JsonWriteFormat;

    fn name() -> &'static str {
        "json"
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = JsonReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        let execution = &ctx.config_options().execution;
        let time_zone = execution.time_zone.as_ref().map_or("UTC", |tz| tz.as_str());
        let reader = JsonFileReader::try_new(options.text_options(), Arc::from(time_zone))?;
        Ok(JsonReadFormat {
            options,
            reader: Arc::new(TextFileReader::Json(reader)),
        })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = JsonWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        Ok(JsonWriteFormat { options })
    }
}
