use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::Field;
use datafusion::catalog::Session;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{DataFusionError, Result, not_impl_err};
use lakeserve_common_datafusion::type_name::is_calendar_interval;
use lakeserve_function::scalar::text_files::TextFileReader;
use lakeserve_function::scalar::xml::XmlFileReader;
use lakeserve_source::datasource::OptionLayer;

use crate::formats::text::rows_read::TextRowsReadFormat;
use crate::listing::source::{
    FormatFactory, ListingDataSource, ListingSinkInput, WriteFormat, each_type,
};
use crate::options::ResolveOptions;
use crate::options::r#gen::XmlReadOptions;

mod options;

pub type XmlDataSource = ListingDataSource<XmlFormatFactory>;

#[derive(Debug, Default)]
pub struct XmlFormatFactory;

impl FormatFactory for XmlFormatFactory {
    type Read = TextRowsReadFormat;
    type Write = XmlWriteFormat;

    fn name() -> &'static str {
        "xml"
    }

    fn title() -> &'static str {
        "XML"
    }

    fn stores(field: &Field) -> bool {
        each_type(field, |field| !is_calendar_interval(field))
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = XmlReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        let execution = &ctx.config_options().execution;
        let time_zone = execution.time_zone.as_ref().map_or("UTC", |tz| tz.as_str());
        let reader = XmlFileReader::try_new(options.text_options(), Arc::from(time_zone))?;
        Ok(TextRowsReadFormat {
            reader: Arc::new(TextFileReader::Xml(reader)),
            path_glob_filter: options.path_glob_filter,
            schema_infer_max_records: None,
        })
    }

    fn write(_ctx: &dyn Session, _options: Vec<OptionLayer>) -> Result<Self::Write> {
        Ok(XmlWriteFormat)
    }
}

#[derive(Debug, Default, Clone)]
pub struct XmlWriteFormat;

#[async_trait]
impl WriteFormat for XmlWriteFormat {
    async fn sink(
        &self,
        _ctx: &dyn Session,
        _input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("writing XML files")
    }
}
