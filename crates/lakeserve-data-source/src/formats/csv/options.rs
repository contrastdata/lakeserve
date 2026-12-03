use std::str::FromStr;

use datafusion::catalog::Session;
use datafusion_common::config::CsvOptions;
use datafusion_datasource::file_compression_type::FileCompressionType;
use lakeserve_source::datasource::OptionLayer;

use crate::error::{DataSourceError, DataSourceResult};
use crate::options::r#gen::{
    CsvReadOptions, CsvReadPartialOptions, CsvWriteOptions, CsvWritePartialOptions,
};
use crate::options::{BuildPartialOptions, ParseMode, PartialOptions, ResolveOptions};
use crate::utils::char_to_u8;

impl BuildPartialOptions<CsvReadPartialOptions> for CsvOptions {
    fn build_partial_options(self) -> DataSourceResult<CsvReadPartialOptions> {
        Ok(CsvReadPartialOptions {
            delimiter: Some(self.delimiter as char),
            quote: Some(Some(self.quote as char)),
            // DataFusion's default is no escape character. It is not taken as a setting, so that
            // Spark's default `\` applies unless an option says otherwise.
            escape: self.escape.map(|b| Some(b as char)),
            comment: Some(self.comment.map(|b| b as char)),
            header: self.has_header,
            null_value: self.null_value,
            null_regex: self.null_regex,
            line_sep: Some(self.terminator.map(|b| b as char)),
            infer_schema: None,
            schema_infer_max_records: self.schema_infer_max_rec,
            multi_line: self.newlines_in_values,
            allow_truncated_rows: self.truncated_rows,
            mode: None,
            path_glob_filter: None,
        })
    }
}

impl BuildPartialOptions<CsvWritePartialOptions> for CsvOptions {
    fn build_partial_options(self) -> DataSourceResult<CsvWritePartialOptions> {
        Ok(CsvWritePartialOptions {
            delimiter: Some(self.delimiter as char),
            quote: Some(Some(self.quote as char)),
            // As for reading, DataFusion's lack of an escape character is not a setting.
            escape: self.escape.map(|b| Some(b as char)),
            header: self.has_header,
            null_value: self.null_value,
            compression: Some(self.compression.to_string()),
        })
    }
}

impl CsvReadOptions {
    pub fn into_table_options(self) -> DataSourceResult<CsvOptions> {
        let CsvReadOptions {
            delimiter,
            quote,
            escape,
            comment,
            header,
            null_value,
            null_regex,
            line_sep,
            infer_schema,
            schema_infer_max_records,
            multi_line,
            allow_truncated_rows,
            mode,
            path_glob_filter: _,
        } = self;
        // The reader treats a value as null when the pattern matches it anywhere, and treats only
        // empty values as null without a pattern. Empty values stay null with either option, as
        // Spark reads an empty unquoted value as null whatever `nullValue` is.
        let null_regex = match (null_value.as_str(), null_regex.as_str()) {
            (nv, nr) if !nv.is_empty() && !nr.is_empty() => {
                return Err(DataSourceError::InvalidOption {
                    key: "null_value/null_regex".to_string(),
                    value: "CSV `null_value` and `null_regex` cannot be both set".to_string(),
                    cause: None,
                });
            }
            (nv, _) if !nv.is_empty() => Some(format!("^(?:{})?$", regex::escape(nv))),
            (_, nr) if !nr.is_empty() => {
                // The pattern is checked as it is used: one that is valid alone may not be
                // within the group, as when it ends in a comment of extended mode.
                let pattern = format!("^$|(?:{nr})");
                for checked in [nr, pattern.as_str()] {
                    regex::Regex::new(checked).map_err(|e| DataSourceError::InvalidOption {
                        key: "null_regex".to_string(),
                        value: nr.to_string(),
                        cause: Some(e.to_string()),
                    })?;
                }
                Some(pattern)
            }
            _ => None,
        };
        let delimiter =
            char_to_u8(delimiter, "delimiter").map_err(|e| DataSourceError::InvalidOption {
                key: "delimiter".to_string(),
                value: delimiter.to_string(),
                cause: Some(e.to_string()),
            })?;
        let quote = quote
            .map(|c| {
                char_to_u8(c, "quote").map_err(|e| DataSourceError::InvalidOption {
                    key: "quote".to_string(),
                    value: c.to_string(),
                    cause: Some(e.to_string()),
                })
            })
            .transpose()?
            // An empty `quote` is the NUL character, as in Spark, which turns quoting off for
            // files without NUL characters.
            .unwrap_or(b'\0');
        let escape = escape
            .map(|c| {
                char_to_u8(c, "escape").map_err(|e| DataSourceError::InvalidOption {
                    key: "escape".to_string(),
                    value: c.to_string(),
                    cause: Some(e.to_string()),
                })
            })
            .transpose()?;
        let comment = comment
            .map(|c| {
                char_to_u8(c, "comment").map_err(|e| DataSourceError::InvalidOption {
                    key: "comment".to_string(),
                    value: c.to_string(),
                    cause: Some(e.to_string()),
                })
            })
            .transpose()?;
        let terminator = line_sep
            .map(|c| {
                char_to_u8(c, "line_sep").map_err(|e| DataSourceError::InvalidOption {
                    key: "line_sep".to_string(),
                    value: c.to_string(),
                    cause: Some(e.to_string()),
                })
            })
            .transpose()?;
        // The reader cannot drop rows, so a mode that would drop them is rejected rather than
        // read as another mode.
        if mode == ParseMode::DropMalformed {
            return Err(DataSourceError::InvalidOption {
                key: "mode".to_string(),
                value: "DROPMALFORMED".to_string(),
                cause: Some(
                    "the CSV reader does not support this mode; use PERMISSIVE or FAILFAST"
                        .to_string(),
                ),
            });
        }
        let schema_infer_max_rec = if infer_schema {
            Some(schema_infer_max_records)
        } else {
            Some(0)
        };
        Ok(CsvOptions {
            has_header: Some(header),
            delimiter,
            quote,
            terminator,
            escape,
            comment,
            null_regex,
            schema_infer_max_rec,
            newlines_in_values: Some(multi_line),
            truncated_rows: Some(allow_truncated_rows && mode == ParseMode::Permissive),
            ..CsvOptions::default()
        })
    }
}

impl CsvWriteOptions {
    pub fn into_table_options(self) -> DataSourceResult<CsvOptions> {
        let CsvWriteOptions {
            delimiter,
            quote,
            escape,
            header,
            null_value,
            compression,
        } = self;
        let delimiter =
            char_to_u8(delimiter, "delimiter").map_err(|e| DataSourceError::InvalidOption {
                key: "delimiter".to_string(),
                value: delimiter.to_string(),
                cause: Some(e.to_string()),
            })?;
        let quote = quote
            .map(|c| {
                char_to_u8(c, "quote").map_err(|e| DataSourceError::InvalidOption {
                    key: "quote".to_string(),
                    value: c.to_string(),
                    cause: Some(e.to_string()),
                })
            })
            .transpose()?
            // An empty `quote` writes the NUL character as the quote, as in Spark.
            .unwrap_or(b'\0');
        let escape = escape
            .map(|c| {
                char_to_u8(c, "escape").map_err(|e| DataSourceError::InvalidOption {
                    key: "escape".to_string(),
                    value: c.to_string(),
                    cause: Some(e.to_string()),
                })
            })
            .transpose()?;
        // As in Spark, a quote inside a quoted value is written with the escape character before
        // it, and the quote is doubled only when it is its own escape character or there is none.
        // The writer then quotes every value with the escape character in it, and the plan doubles
        // that character in string values (`super::write`).
        let double_quote = escape.is_none_or(|escape| escape == quote);
        let null_value = if null_value.is_empty() {
            None
        } else {
            Some(null_value)
        };
        let compression = FileCompressionType::from_str(&compression)
            .map_err(|e| DataSourceError::InvalidOption {
                key: "compression".to_string(),
                value: compression.to_string(),
                cause: Some(e.to_string()),
            })?
            .into();
        Ok(CsvOptions {
            has_header: Some(header),
            delimiter,
            quote,
            escape,
            null_value,
            double_quote: Some(double_quote),
            compression,
            ..CsvOptions::default()
        })
    }
}

impl ResolveOptions for CsvReadOptions {
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = CsvReadPartialOptions::initialize();
        partial.merge(ctx.default_table_options().csv.build_partial_options()?);
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

impl ResolveOptions for CsvWriteOptions {
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = CsvWritePartialOptions::initialize();
        partial.merge(ctx.default_table_options().csv.build_partial_options()?);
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

    use crate::options::r#gen::{CsvReadOptions, CsvWriteOptions};
    use crate::options::{ResolveOptions, option_list};

    #[test]
    fn test_resolve_csv_read_options() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        let kv = option_list(&[
            ("delimiter", "!"),
            ("quote", "("),
            ("escape", "*"),
            ("comment", "^"),
            ("header", "true"),
            ("null_value", "MEOW"),
            ("line_sep", "@"),
            ("schema_infer_max_records", "100"),
            ("multi_line", "true"),
            ("compression", "bzip2"),
        ]);
        let options = CsvReadOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.delimiter, b'!');
        assert_eq!(options.quote, b'(');
        assert_eq!(options.escape, Some(b'*'));
        assert_eq!(options.comment, Some(b'^'));
        assert_eq!(options.has_header, Some(true));
        assert_eq!(options.null_value, None);
        assert_eq!(options.null_regex, Some("^(?:MEOW)?$".to_string()));
        assert_eq!(options.terminator, Some(b'@'));
        // `inferSchema` defaults to `false` (Spark parity), which collapses
        // `schema_infer_max_rec` to `Some(0)` regardless of the user-supplied
        // `schema_infer_max_records` value above.
        assert_eq!(options.schema_infer_max_rec, Some(0));
        assert_eq!(options.newlines_in_values, Some(true));
        // As in Spark, the compression of a file read is that of its extension.
        assert_eq!(options.compression, CompressionTypeVariant::UNCOMPRESSED);

        let kv = option_list(&[("inferSchema", "false")]);
        let options = CsvReadOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.schema_infer_max_rec, Some(0));

        let kv = option_list(&[("inferSchema", "true")]);
        let options = CsvReadOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.schema_infer_max_rec, Some(1000));

        let kv = option_list(&[("infer_schema", "false")]);
        let options = CsvReadOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.schema_infer_max_rec, Some(0));

        let kv = option_list(&[
            ("inferSchema", "false"),
            ("schema_infer_max_records", "500"),
        ]);
        let options = CsvReadOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.schema_infer_max_rec, Some(0));

        let kv = option_list(&[("null_value", "MEOW"), ("null_regex", "MEOW")]);
        let result = CsvReadOptions::resolve(&state, vec![kv]).and_then(|o| o.into_table_options());
        assert!(result.is_err());

        let kv = option_list(&[("null_regex", "MEOW")]);
        let options = CsvReadOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.null_value, None);
        assert_eq!(options.null_regex, Some("^$|(?:MEOW)".to_string()));

        let kv = option_list(&[("nullValue", "1.5*")]);
        let options = CsvReadOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.null_regex, Some(r"^(?:1\.5\*)?$".to_string()));

        let options = CsvReadOptions::resolve(&state, vec![])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.null_regex, None);
        assert_eq!(options.quote, b'"');

        let kv = option_list(&[("nullRegex", "(")]);
        let result = CsvReadOptions::resolve(&state, vec![kv]).and_then(|o| o.into_table_options());
        assert!(result.is_err());

        let kv = option_list(&[("quote", "")]);
        let options = CsvReadOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.quote, b'\0');

        Ok(())
    }

    #[test]
    fn test_resolve_csv_read_options_truncated_rows() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        // Short rows are padded with nulls only in Spark's `PERMISSIVE` mode,
        // and only while `allowTruncatedRows` is not turned off.
        let cases: &[(&[(&str, &str)], bool)] = &[
            (&[], true),
            (&[("mode", "PERMISSIVE")], true),
            (&[("mode", "permissive")], true),
            (&[("mode", "unknown")], true),
            (&[("mode", "FAILFAST")], false),
            (&[("mode", "failFast")], false),
            (&[("allowTruncatedRows", "false")], false),
            (
                &[("allowTruncatedRows", "false"), ("mode", "PERMISSIVE")],
                false,
            ),
            (
                &[("allowTruncatedRows", "true"), ("mode", "FAILFAST")],
                false,
            ),
        ];
        for (kv, expected) in cases {
            let options = CsvReadOptions::resolve(&state, vec![option_list(kv)])
                .and_then(|o| o.into_table_options())
                .map_err(datafusion_common::DataFusionError::from)?;
            assert_eq!(options.truncated_rows, Some(*expected), "{kv:?}");
        }

        // The reader cannot drop malformed rows, so `DROPMALFORMED` is rejected.
        for mode in ["DROPMALFORMED", "dropMalformed"] {
            let kv = option_list(&[("mode", mode)]);
            let result =
                CsvReadOptions::resolve(&state, vec![kv]).and_then(|o| o.into_table_options());
            assert!(result.is_err(), "{mode}");
        }

        Ok(())
    }

    #[test]
    fn test_resolve_csv_write_options() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        let kv = option_list(&[
            ("delimiter", "!"),
            ("quote", "("),
            ("escape", "*"),
            ("escape_quotes", "true"),
            ("header", "true"),
            ("null_value", "MEOW"),
            ("compression", "bzip2"),
        ]);
        let options = CsvWriteOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.delimiter, b'!');
        assert_eq!(options.quote, b'(');
        assert_eq!(options.escape, Some(b'*'));
        // `escape_quotes` is ignored: a quote is escaped with the escape character.
        assert_eq!(options.double_quote, Some(false));
        assert_eq!(options.has_header, Some(true));
        assert_eq!(options.null_value, Some("MEOW".to_string()));
        assert_eq!(options.compression, CompressionTypeVariant::BZIP2);

        let kv = option_list(&[("quote", "")]);
        let options = CsvWriteOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.quote, b'\0');

        Ok(())
    }

    /// The session's CSV defaults are DataFusion's, which have no escape character: Spark's `\`
    /// must still be the default, for reading and writing.
    #[test]
    fn test_resolve_csv_escape_defaults_to_backslash() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();
        assert_eq!(state.default_table_options().csv.escape, None);

        let read = |kv: &[(&str, &str)]| {
            CsvReadOptions::resolve(&state, vec![option_list(kv)])
                .and_then(|o| o.into_table_options())
                .map_err(datafusion_common::DataFusionError::from)
        };
        let write = |kv: &[(&str, &str)]| {
            CsvWriteOptions::resolve(&state, vec![option_list(kv)])
                .and_then(|o| o.into_table_options())
                .map_err(datafusion_common::DataFusionError::from)
        };

        assert_eq!(read(&[])?.escape, Some(b'\\'));
        assert_eq!(read(&[("escape", "\"")])?.escape, Some(b'"'));
        assert_eq!(read(&[("escape", "")])?.escape, None);

        // A quote is written as `\"` by default, and doubled when `escape` is the quote or empty.
        for (kv, escape, double_quote) in [
            (&[][..], Some(b'\\'), false),
            (&[("escape", "\"")][..], Some(b'"'), true),
            (&[("escape", "")][..], None, true),
            (&[("escape", "'"), ("quote", "'")][..], Some(b'\''), true),
            (&[("escapeQuotes", "true")][..], Some(b'\\'), false),
            (&[("escapeQuotes", "false")][..], Some(b'\\'), false),
        ] {
            let options = write(kv)?;
            assert_eq!(options.escape, escape, "{kv:?}");
            assert_eq!(options.double_quote, Some(double_quote), "{kv:?}");
        }

        // A session that sets an escape character keeps it.
        let mut state = state;
        state.table_options_mut().csv.escape = Some(b'~');
        let options = CsvReadOptions::resolve(&state, vec![])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.escape, Some(b'~'));
        Ok(())
    }
}
