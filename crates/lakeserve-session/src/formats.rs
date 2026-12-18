use std::sync::Arc;

use datafusion::common::{Result, plan_err};
use lakeserve_data_source::formats::arrow::ArrowDataSource;
use lakeserve_data_source::formats::binary::BinaryDataSource;
use lakeserve_data_source::formats::csv::CsvDataSource;
use lakeserve_data_source::formats::json::JsonDataSource;
use lakeserve_data_source::formats::noop::NoopDataSource;
use lakeserve_data_source::formats::parquet::ParquetDataSource;
use lakeserve_data_source::formats::text::TextDataSource;
use lakeserve_iceberg::IcebergLakeSource;
use lakeserve_source::datasource::{DataSource, DataSourceRegistry};

pub(crate) fn create_data_source_registry() -> Result<Arc<DataSourceRegistry>> {
    let registry = Arc::new(DataSourceRegistry::new());
    register_builtin_data_sources(&registry)?;
    Ok(registry)
}

pub(crate) fn registry_with_sources(
    sources: &[Arc<dyn DataSource>],
) -> Result<Arc<DataSourceRegistry>> {
    let registry = create_data_source_registry()?;
    for source in sources {
        let name = source.name();
        if name.trim().is_empty() || registry.get_data_source(name).is_ok() {
            return plan_err!("invalid or duplicate data source name: '{name}'");
        }
        registry.register_data_source(Arc::clone(source))?;
    }
    Ok(registry)
}

fn register_builtin_data_sources(registry: &DataSourceRegistry) -> Result<()> {
    registry.register_data_source(Arc::new(ArrowDataSource::default()))?;
    registry.register_data_source(Arc::new(BinaryDataSource::default()))?;
    registry.register_data_source(Arc::new(CsvDataSource::default()))?;
    registry.register_data_source(Arc::new(JsonDataSource::default()))?;
    registry.register_data_source(Arc::new(ParquetDataSource::default()))?;
    registry.register_data_source(Arc::new(TextDataSource::default()))?;
    registry.register_data_source(Arc::new(NoopDataSource))?;
    registry.register_data_source(Arc::new(IcebergLakeSource))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extensions_cannot_shadow_built_in_formats() {
        assert!(registry_with_sources(&[Arc::new(IcebergLakeSource)]).is_err());
    }

    #[test]
    fn separates_data_sources_from_lake_sources() -> Result<()> {
        let registry = DataSourceRegistry::new();
        register_builtin_data_sources(&registry)?;

        for name in ["parquet", "noop"] {
            assert!(registry.get_data_source(name).is_ok());
            assert!(registry.get_lake_source(name).is_err());
        }
        assert!(registry.get_data_source("iceberg").is_ok());
        assert!(registry.get_lake_source("iceberg").is_ok());
        Ok(())
    }

    #[test]
    fn does_not_register_streaming_demonstration_sources() -> Result<()> {
        let registry = DataSourceRegistry::new();
        register_builtin_data_sources(&registry)?;

        for name in ["socket", "rate", "console"] {
            let error = registry.get_data_source(name).err().map(|e| e.to_string());
            assert_eq!(
                error,
                Some(format!(
                    "Error during planning: No data source found for: {name}"
                ))
            );
        }
        for name in ["noop", "text"] {
            assert!(registry.get_data_source(name).is_ok());
        }
        Ok(())
    }

    #[test]
    fn rejects_avro_files_as_not_supported() -> Result<()> {
        let registry = DataSourceRegistry::new();
        register_builtin_data_sources(&registry)?;

        let error = registry
            .get_data_source("avro")
            .err()
            .map(|e| e.to_string());
        assert_eq!(
            error.as_deref(),
            Some("Error during planning: Avro files are not supported as a data source: avro")
        );
        Ok(())
    }
}
