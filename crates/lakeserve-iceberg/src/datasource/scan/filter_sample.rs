//! Samples of the rows that the filters of scans of small tables keep (see [`FilterSample`]).

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, ToDFSchema};
use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::utils::conjunction;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::fingerprint::Fingerprinter;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use futures::TryStreamExt;
use lakeserve_common_datafusion::fingerprint::fingerprint_salt;
use lakeserve_common_datafusion::options::lakeserve_option_or;
use lakeserve_common_datafusion::scan::{
    FilterSample, FilterSampler, is_sampled_type, scan_filter_sample,
};

use super::planned_files::PlannedFiles;
use super::{IcebergScan, iceberg_schema_evolution_adapter};
use crate::datasource::expressions::simplify_expr;
use crate::datasource::partition_defaults::create_data_scan_with_partition_defaults;

/// The setting of the most rows of a table whose filters planning runs (see
/// `lakeserve.optimizer.filter_sample_max_rows`).
const MAX_ROWS_OPTION: &str = "lakeserve.optimizer.filter_sample_max_rows";

/// What the setting defaults to.
const DEFAULT_MAX_ROWS: usize = 1 << 18;

/// The most rows of a table whose filters planning runs, by `options`.
fn max_rows(options: &ConfigOptions) -> usize {
    lakeserve_option_or(options, MAX_ROWS_OPTION, DEFAULT_MAX_ROWS)
}

/// The bounds of columns in the rows that a planned scan reads.
pub(crate) struct ReadBounds(Arc<dyn ExecutionPlan>);

impl ReadBounds {
    /// The least and greatest value of column `name` in the rows that the scan's filters keep, if
    /// planning ran them and saw every row they keep: no row that the scan reads holds a value
    /// outside these.
    pub(crate) fn kept(&self, name: &str) -> Result<Option<(ScalarValue, ScalarValue)>> {
        let mut bounds = None;
        self.0.apply(|node| {
            let Some(sample) = node
                .downcast_ref::<DataSourceExec>()
                .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
                .and_then(scan_filter_sample)
                .filter(|sample| sample.is_complete())
            else {
                return Ok(TreeNodeRecursion::Continue);
            };
            bounds = sample.column(name).and_then(|column| column.bounds.clone());
            Ok(TreeNodeRecursion::Stop)
        })?;
        Ok(bounds)
    }

    /// The least and greatest value of column `name` by the statistics of the files that the scan
    /// reads.
    pub(crate) fn of_files(&self, name: &str) -> Result<Option<(ScalarValue, ScalarValue)>> {
        let statistics =
            StatisticsContext::new().compute(self.0.as_ref(), &StatisticsArgs::new())?;
        Ok(self
            .0
            .schema()
            .index_of(name)
            .ok()
            .and_then(|index| statistics.column_statistics.get(index))
            .and_then(|column| {
                column
                    .min_value
                    .get_value()
                    .cloned()
                    .zip(column.max_value.get_value().cloned())
            }))
    }
}

impl IcebergScan {
    /// Whether planning may run the filters of this scan on its table's rows (see
    /// [`Self::filter_sample`]): the snapshot's summary counts few enough of them, and the scan
    /// reads them for a query alone, not to rewrite their files.
    pub(crate) fn samples_filters(&self, session: &dyn Session) -> bool {
        self.metadata_aggregate_enabled()
            && self
                .summary_row_count()
                .is_some_and(|rows| rows > 0 && rows <= max_rows(session.config().options()))
    }

    /// The bounds of columns in the rows that the scan with `projection` and `filters` reads. The
    /// scan that the query then plans with the same takes the files, and the rows that the filters
    /// keep, that this found.
    pub(crate) async fn read_bounds(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
    ) -> Result<ReadBounds> {
        self.create_physical_plan(session, projection, filters, None, None)
            .await
            .map(ReadBounds)
    }

    /// The rows of the scan's table that its `pushdown` filters keep, of the columns of its
    /// `projection` that a sample holds (see [`is_sampled_type`]), when the planned files hold no
    /// more rows than the session's `filter_sample_max_rows` and have no deletes: planning runs
    /// the filtered scan, of those columns and the filters', on a copy of the scan, which reads
    /// through `readers`, the scan's own, so that the query finds in their cache what planning
    /// read. The metadata cache holds the sample for later scans of the same files with the same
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
        // Files that are kept by their layout alone (see `PlannedFiles::keep_layout_only`) are not
        // here to read.
        if table_rows > max_rows(session.config().options())
            || !planned.deletes.is_empty()
            || planned.files.is_empty()
        {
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
        // Data files never change: a filter that planning ran on them keeps the same rows. Other
        // tables are filtered by what a sample holds (see `JoinedRangesRewriter`), so its key names
        // all that its rows depend on: the files, of which a limit, a top-N or a sample of the
        // table leaves some out, and the schema, which can change without a snapshot, as when a
        // column takes the name that another had.
        let cache = self.metadata_cache(session).ok();
        let key = self.snapshot.as_ref().map(|snapshot| {
            let mut key = Fingerprinter::new(&fingerprint_salt(session.config_options()));
            key.write_str("iceberg filter sample");
            key.write_str(&self.table_uri);
            key.write_str(&self.table_id);
            key.write_hash(&snapshot.snapshot_id());
            key.write_hash(&self.schema.schema_id());
            key.write_schema(&self.arrow_schema);
            key.write_hash(&projection);
            key.write_hash(planned.filters.as_slice());
            key.write_hash(planned.pushdown_filters.as_slice());
            key.write_usize(planned.files.len());
            for file in &planned.files {
                key.write_str(file.object_meta.location.as_ref());
                key.write_hash(&file.range.as_ref().map(|range| (range.start, range.end)));
            }
            key.finish()
        });
        if let (Some(cache), Some(key)) = (&cache, &key)
            && let Some(sample) = cache.filter_sample(*key)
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
