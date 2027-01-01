use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use lakeserve_source::datasource::OptionLayer;

use crate::listing::source::{FormatFactory, ListingDataSource};
use crate::options::ResolveOptions;
use crate::options::r#gen::{AvroReadOptions, AvroWriteOptions};

mod container;
mod convert;
pub mod options;
mod read;
pub mod schema;
pub mod source;
mod write;
pub mod writer;

pub use convert::Matching;
pub use read::AvroReadFormat;
pub use write::{AvroWriteFormat, codec};

pub type AvroDataSource = ListingDataSource<AvroFormatFactory>;

#[derive(Debug, Default)]
pub struct AvroFormatFactory;

impl FormatFactory for AvroFormatFactory {
    type Read = AvroReadFormat;
    type Write = AvroWriteFormat;

    fn name() -> &'static str {
        "avro"
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = AvroReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        AvroReadFormat::try_new(options)
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = AvroWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        AvroWriteFormat::try_new(options)
    }
}
