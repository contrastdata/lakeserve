use datafusion::catalog::Session;
use lakeserve_source::datasource::OptionLayer;

use crate::error::DataSourceResult;
use crate::options::r#gen::{XmlReadOptions, XmlReadPartialOptions};
use crate::options::{BuildPartialOptions, PartialOptions, ResolveOptions};

impl XmlReadOptions {
    /// The options that are set for how the text is read, by their names in Spark.
    pub(super) fn text_options(&self) -> Vec<(String, String)> {
        let Self {
            path_glob_filter: _,
            row_tag,
            exclude_attribute,
            mode,
            infer_schema,
            column_name_of_corrupt_record,
            attribute_prefix,
            value_tag,
            encoding,
            ignore_surrounding_spaces,
            ignore_namespace,
            time_zone,
            timestamp_format,
            timestamp_ntz_format,
            date_format,
            prefer_date,
            prefers_decimal,
            null_value,
            multi_line,
        } = self;
        [
            ("rowTag", row_tag),
            ("excludeAttribute", exclude_attribute),
            ("mode", mode),
            ("inferSchema", infer_schema),
            ("columnNameOfCorruptRecord", column_name_of_corrupt_record),
            ("attributePrefix", attribute_prefix),
            ("valueTag", value_tag),
            ("encoding", encoding),
            ("ignoreSurroundingSpaces", ignore_surrounding_spaces),
            ("ignoreNamespace", ignore_namespace),
            ("timeZone", time_zone),
            ("timestampFormat", timestamp_format),
            ("timestampNTZFormat", timestamp_ntz_format),
            ("dateFormat", date_format),
            ("preferDate", prefer_date),
            ("prefersDecimal", prefers_decimal),
            ("nullValue", null_value),
            ("multiLine", multi_line),
        ]
        .into_iter()
        .filter_map(|(name, value)| Some((name.to_string(), value.clone()?)))
        .collect()
    }
}

impl ResolveOptions for XmlReadOptions {
    fn resolve(_ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = XmlReadPartialOptions::initialize();
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}
