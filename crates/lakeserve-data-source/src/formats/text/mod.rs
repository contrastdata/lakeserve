use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use lakeserve_source::datasource::OptionLayer;

use crate::listing::source::{FormatFactory, ListingDataSource};
use crate::options::ResolveOptions;
use crate::options::r#gen::{TextReadOptions, TextWriteOptions};

pub mod options;
mod read;
pub mod reader;
pub mod rows;
pub mod source;
mod write;
pub mod writer;

pub use read::TextReadFormat;
pub use write::TextFileWriteFormat;
pub(crate) use write::write_compression;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableTextOptions {
    pub whole_text: bool,
    pub line_sep: Option<char>,
}

pub type TextDataSource = ListingDataSource<TextFormatFactory>;

#[derive(Debug, Default)]
pub struct TextFormatFactory;

impl FormatFactory for TextFormatFactory {
    type Read = TextReadFormat;
    type Write = TextFileWriteFormat;

    fn name() -> &'static str {
        "text"
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = TextReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        Ok(TextReadFormat { options })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = TextWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        let compression = write_compression(&options.compression).map_err(DataFusionError::from)?;
        let line_separator = ("lineSep".to_string(), options.line_sep.to_string());
        let extension = "txt".to_string();
        TextFileWriteFormat::try_new(
            ctx,
            Self::name(),
            vec![line_separator],
            extension,
            compression,
        )
    }
}
