use datafusion::catalog::Session;
use lakeserve_source::datasource::OptionLayer;

use crate::error::DataSourceResult;
use crate::options::r#gen::{
    TextReadOptions, TextReadPartialOptions, TextWriteOptions, TextWritePartialOptions,
};
use crate::options::{BuildPartialOptions, PartialOptions, ResolveOptions};

impl ResolveOptions for TextReadOptions {
    fn resolve(_ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = TextReadPartialOptions::initialize();
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

impl ResolveOptions for TextWriteOptions {
    fn resolve(_ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = TextWritePartialOptions::initialize();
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

    use crate::formats::text::write_compression;
    use crate::options::r#gen::{TextReadOptions, TextWriteOptions};
    use crate::options::{ResolveOptions, option_list};

    #[test]
    fn test_resolve_text_read_options() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        let kv = option_list(&[]);
        let options = TextReadOptions::resolve(&state, vec![kv])
            .map_err(datafusion_common::DataFusionError::from)?;
        assert!(!options.whole_text);
        assert_eq!(options.line_sep, None);

        let kv = option_list(&[("whole_text", "true"), ("line_sep", "\r")]);
        let options = TextReadOptions::resolve(&state, vec![kv])
            .map_err(datafusion_common::DataFusionError::from)?;
        assert!(options.whole_text);
        assert_eq!(options.line_sep.as_deref(), Some("\r"));

        Ok(())
    }

    #[test]
    fn test_resolve_text_write_options() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        let kv = option_list(&[]);
        let options = TextWriteOptions::resolve(&state, vec![kv])
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.line_sep, "\n");
        assert_eq!(
            write_compression(&options.compression)?,
            CompressionTypeVariant::UNCOMPRESSED
        );

        let kv = option_list(&[("line_sep", "\r"), ("compression", "bzip2")]);
        let options = TextWriteOptions::resolve(&state, vec![kv])
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.line_sep, "\r");
        assert_eq!(
            write_compression(&options.compression)?,
            CompressionTypeVariant::BZIP2
        );

        Ok(())
    }
}
