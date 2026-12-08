//! Samples of the rows that the filters of scans of small tables keep (see [`FilterSample`]).

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::{Result, ToDFSchema};
use datafusion::datasource::physical_plan::FileScanConfigBuilder;
use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::utils::conjunction;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use futures::TryStreamExt;
use lakeserve_common_datafusion::scan::{FilterSample, FilterSampler, is_sampled_type};

use super::planned_files::PlannedFiles;
use super::{IcebergScan, iceberg_schema_evolution_adapter};
use crate::datasource::expressions::simplify_expr;
use crate::datasource::partition_defaults::create_data_scan_with_partition_defaults;

/// The setting of the most rows of a table whose filters planning runs (see
/// `lakeserve.optimizer.filter_sample_max_rows`).
const MAX_ROWS_OPTION: &str = "optimizer.filter_sample_max_rows";

/// What the setting defaults to.
const DEFAULT_MAX_ROWS: usize = 1 << 18;

/// The most rows of a table whose filters planning runs, by `options`.
fn max_rows(options: &ConfigOptions) -> usize {
    options
        .extensions
        .iter()
        .filter(|(prefix, _)| *prefix == "lakeserve")
        .flat_map(|(_, extension)| extension.entries())
        .find(|entry| entry.key.strip_prefix("lakeserve.").unwrap_or(&entry.key) == MAX_ROWS_OPTION)
        .and_then(|entry| entry.value.as_deref()?.parse().ok())
        .unwrap_or(DEFAULT_MAX_ROWS)
}

impl IcebergScan {
    /// The rows of the scan's table that its `pushdown` filters keep, of the columns of its
    /// `projection` that a sample holds (see [`is_sampled_type`]), when the planned files hold no
    /// more rows than the session's `filter_sample_max_rows` and have no deletes: planning runs
    /// the filtered scan, of those columns and the filters', on a copy of the scan, which reads
    /// through `readers`, the scan's own, so that the query finds in their cache what planning
    /// read. The metadata cache holds the sample for later scans of the snapshot with the same
    /// filters and columns.
    pub(super) async fn filter_sample(
        &self,
        session: &dyn Session,
        planned: &PlannedFiles,
        url: ObjectStoreUrl,
        readers: Arc<dyn ParquetFileReaderFactory>,
        projection: Option<Vec<usize>>,
    ) -> Result<Option<Arc<FilterSample>>> {
        let Some(filter) = conjunction(planned.pushdown_filters.iter().cloned()) else {
            return Ok(None);
        };
        let Some(&table_rows) = planned.statistics.num_rows.get_value() else {
            return Ok(None);
        };
        if table_rows > max_rows(session.config().options()) || !planned.deletes.is_empty() {
            return Ok(None);
        }
        let filter_columns = filter.column_refs();
        let mut projection = projection
            .unwrap_or_else(|| (0..self.arrow_schema.fields().len()).collect())
            .into_iter()
            .filter(|&index| {
                let field = self.arrow_schema.field(index);
                is_sampled_type(field.data_type())
                    || filter_columns
                        .iter()
                        .any(|column| column.name == *field.name())
            })
            .collect::<Vec<_>>();
        // The scan's projection can list the columns in any order; the sample finds them by name.
        projection.sort_unstable();
        // A snapshot's files never change: a filter that planning ran on them keeps the same rows.
        let cache = self.metadata_cache(session).ok();
        let key = self.snapshot.as_ref().map(|snapshot| {
            let columns = projection
                .iter()
                .map(|&index| self.arrow_schema.field(index).name().as_str())
                .collect::<Vec<_>>();
            format!(
                "{}@{}:{:?}:{:?}:{columns:?}",
                self.table_uri,
                snapshot.snapshot_id(),
                planned.filters,
                planned.pushdown_filters,
            )
        });
        if let (Some(cache), Some(key)) = (&cache, &key)
            && let Some(sample) = cache.filter_sample(key)
        {
            return Ok(Some(sample));
        }
        let source = self.build_parquet_source(session, planned.nan_free, readers);
        let config = FileScanConfigBuilder::new(url, source)
            .with_file_groups(Self::create_file_groups(
                planned.files.clone(),
                session.config().target_partitions(),
            ))
            .with_projection_indices(Some(projection))?
            .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
            .build();
        let scan = create_data_scan_with_partition_defaults(config)?;
        let predicate = simplify_expr(session, &scan.schema().to_dfschema()?, filter)?;
        let filtered: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(Arc::clone(&predicate), scan)?);
        let mut sampler = FilterSampler::new(filtered.schema());
        let mut batches = execute_stream(filtered, session.task_ctx())?;
        while let Some(batch) = batches.try_next().await? {
            sampler.push(&batch)?;
        }
        let sample = Arc::new(sampler.finish(&predicate, table_rows)?);
        if let (Some(cache), Some(key)) = (cache, key) {
            cache.insert_filter_sample(key, Arc::clone(&sample));
        }
        Ok(Some(sample))
    }
}
