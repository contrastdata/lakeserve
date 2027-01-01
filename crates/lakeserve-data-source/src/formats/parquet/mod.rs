use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use lakeserve_common_datafusion::type_name::is_calendar_interval;
use lakeserve_source::datasource::OptionLayer;

use crate::formats::parquet::read::parquet_primitive_type_compatible;
use crate::listing::source::{FormatFactory, ListingDataSource, each_type};
use crate::options::ResolveOptions;
use crate::options::r#gen::{ParquetReadOptions, ParquetWriteOptions};

// Some of the code in the `read` and `write` modules is adapted from the DataFusion `ParquetFormat` implementation.
// [CREDIT]: https://github.com/apache/datafusion/blob/53.1.0/datafusion/datasource-parquet/src/file_format.rs

mod options;
mod read;
mod write;

pub use read::ParquetReadFormat;
pub use write::ParquetWriteFormat;

pub type ParquetDataSource = ListingDataSource<ParquetFormatFactory>;

#[derive(Debug, Default)]
pub struct ParquetFormatFactory;

impl FormatFactory for ParquetFormatFactory {
    type Read = ParquetReadFormat;
    type Write = ParquetWriteFormat;

    fn name() -> &'static str {
        "parquet"
    }

    fn title() -> &'static str {
        "Parquet"
    }

    fn stores(field: &Field) -> bool {
        each_type(field, |field| !is_calendar_interval(field))
    }

    fn can_read_as(from: &DataType, to: &DataType) -> bool {
        parquet_primitive_type_compatible(from, to)
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = ParquetReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        Ok(ParquetReadFormat { options })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = ParquetWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        Ok(ParquetWriteFormat { options })
    }
}
