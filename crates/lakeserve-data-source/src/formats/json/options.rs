use datafusion::catalog::Session;
use datafusion_common::config::JsonOptions;
use lakeserve_source::datasource::OptionLayer;

use crate::error::DataSourceResult;
use crate::options::r#gen::{
    JsonReadOptions, JsonReadPartialOptions, JsonWriteOptions, JsonWritePartialOptions,
};
use crate::options::{BuildPartialOptions, PartialOptions, ResolveOptions};

impl BuildPartialOptions<JsonReadPartialOptions> for JsonOptions {
    fn build_partial_options(self) -> DataSourceResult<JsonReadPartialOptions> {
        Ok(JsonReadPartialOptions {
            schema_infer_max_records: self.schema_infer_max_rec,
            ..JsonReadPartialOptions::default()
        })
    }
}

impl BuildPartialOptions<JsonWritePartialOptions> for JsonOptions {
    fn build_partial_options(self) -> DataSourceResult<JsonWritePartialOptions> {
        Ok(JsonWritePartialOptions {
            compression: Some(self.compression.to_string()),
            ..JsonWritePartialOptions::default()
        })
    }
}

impl JsonReadOptions {
    pub fn into_table_options(self) -> DataSourceResult<JsonOptions> {
        Ok(JsonOptions {
            schema_infer_max_rec: Some(self.schema_infer_max_records),
            ..JsonOptions::default()
        })
    }

    /// The options that are set for how the text is read, by their names in Spark.
    pub(super) fn text_options(&self) -> Vec<(String, String)> {
        let JsonReadOptions {
            schema_infer_max_records: _,
            path_glob_filter: _,
            drop_field_if_all_null,
            time_zone,
            primitives_as_string,
            prefers_decimal,
            infer_timestamp,
            allow_comments,
            allow_unquoted_field_names,
            allow_single_quotes,
            allow_numeric_leading_zeros,
            allow_backslash_escaping_any_character,
            allow_unquoted_control_chars,
            allow_non_numeric_numbers,
            mode,
            column_name_of_corrupt_record,
            date_format,
            timestamp_format,
            timestamp_ntz_format,
            multi_line,
            encoding,
            line_sep,
        } = self;
        let mut options: Vec<_> = [
            ("timeZone", time_zone),
            ("primitivesAsString", primitives_as_string),
            ("prefersDecimal", prefers_decimal),
            ("inferTimestamp", infer_timestamp),
            ("allowComments", allow_comments),
            ("allowUnquotedFieldNames", allow_unquoted_field_names),
            ("allowSingleQuotes", allow_single_quotes),
            ("allowNumericLeadingZeros", allow_numeric_leading_zeros),
            (
                "allowBackslashEscapingAnyCharacter",
                allow_backslash_escaping_any_character,
            ),
            ("allowUnquotedControlChars", allow_unquoted_control_chars),
            ("allowNonNumericNumbers", allow_non_numeric_numbers),
            ("mode", mode),
            ("columnNameOfCorruptRecord", column_name_of_corrupt_record),
            ("dateFormat", date_format),
            ("timestampFormat", timestamp_format),
            ("timestampNTZFormat", timestamp_ntz_format),
            ("multiLine", multi_line),
            ("encoding", encoding),
            ("lineSep", line_sep),
        ]
        .into_iter()
        .filter_map(|(name, value)| Some((name.to_string(), value.clone()?)))
        .collect();
        // Without any of these, the schema does not need them for this one.
        if *drop_field_if_all_null && !options.is_empty() {
            options.push(("dropFieldIfAllNull".to_string(), "true".to_string()));
        }
        options
    }
}

impl JsonWriteOptions {
    /// The options that say how the text is written, by their names in Spark.
    pub(super) fn text_options(&self) -> Vec<(String, String)> {
        let JsonWriteOptions {
            compression: _,
            date_format,
            timestamp_format,
            timestamp_ntz_format,
            time_zone,
            encoding,
            line_sep,
            ignore_null_fields,
        } = self;
        [
            ("dateFormat", date_format.clone()),
            ("timestampFormat", timestamp_format.clone()),
            ("timestampNTZFormat", timestamp_ntz_format.clone()),
            ("timeZone", time_zone.clone()),
            ("encoding", encoding.clone()),
            ("lineSep", line_sep.clone()),
            ("ignoreNullFields", Some(ignore_null_fields.to_string())),
        ]
        .into_iter()
        .filter_map(|(name, value)| Some((name.to_string(), value?)))
        .collect()
    }
}

impl ResolveOptions for JsonReadOptions {
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = JsonReadPartialOptions::initialize();
        partial.merge(ctx.default_table_options().json.build_partial_options()?);
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

impl ResolveOptions for JsonWriteOptions {
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = JsonWritePartialOptions::initialize();
        partial.merge(ctx.default_table_options().json.build_partial_options()?);
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;
    use datafusion_common::parsers::CompressionTypeVariant;

    use crate::options::r#gen::{JsonReadOptions, JsonWriteOptions};
    use crate::options::{ResolveOptions, option_list};

    #[test]
    fn test_resolve_json_read_options() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        let kv = option_list(&[
            ("schema_infer_max_records", "100"),
            ("compression", "bzip2"),
            ("dropFieldIfAllNull", "true"),
        ]);
        let options = JsonReadOptions::resolve(&state, vec![kv])?;
        assert!(options.drop_field_if_all_null);
        let options = options
            .into_table_options()
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.schema_infer_max_rec, Some(100));
        // As in Spark, the compression of a file read is that of its extension.
        assert_eq!(options.compression, CompressionTypeVariant::UNCOMPRESSED);

        Ok(())
    }

    #[test]
    fn test_resolve_json_write_options() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        let kv = option_list(&[("compression", "bzip2")]);
        let options = JsonWriteOptions::resolve(&state, vec![kv])
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.compression, "bzip2");
        assert!(options.ignore_null_fields);

        Ok(())
    }
}
