// The listing table source is adapted from the DataFusion `ListingTable` implementation.
// [CREDIT]: https://github.com/apache/datafusion/blob/53.1.0/datafusion/catalog-listing/src/table.rs

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::logical_expr::expr::Sort;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableSource, TableType};
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{Constraints, Result};
use datafusion_datasource::{ListingTableUrl, TableSchema};
use lakeserve_source::datasource::FileSample;

use crate::listing::source::ReadFormat;
use crate::listing::utils::can_be_evaluated_for_partition_pruning;
use crate::url::PathGlobFilter;

#[derive(Clone, Debug)]
pub struct ListingTableSourceConfig {
    pub table_paths: Vec<ListingTableUrl>,
    pub schema: TableSchema,
    pub constraints: Constraints,
    pub file_sort_order: Vec<Vec<Sort>>,
    pub collect_stat: bool,
    pub target_partitions: usize,
    pub read_format: Arc<dyn ReadFormat>,
    pub path_glob_filter: Option<PathGlobFilter>,
    pub compression: CompressionTypeVariant,
}

/// A [`TableSource`] that represents reading one or more files via listing.
///
/// This is a logical representation of the listing files data source,
/// adapted from `ListingTable` in DataFusion.
#[derive(Clone, Debug)]
pub struct ListingTableSource {
    config: ListingTableSourceConfig,
    file_sample: Option<FileSample>,
}

impl ListingTableSource {
    pub fn try_new(config: ListingTableSourceConfig) -> Result<Self> {
        Ok(Self {
            config,
            file_sample: None,
        })
    }

    pub fn config(&self) -> &ListingTableSourceConfig {
        &self.config
    }

    /// The source reading only the files that `sample` keeps.
    pub fn with_file_sample(mut self, sample: FileSample) -> Self {
        self.file_sample = Some(sample);
        self
    }

    pub fn file_sample(&self) -> Option<&FileSample> {
        self.file_sample.as_ref()
    }

    /// Whether a plan made over `other` is one over this source: whether the two agree in all
    /// that planning can read of them. Each field is named here, so that one added later is
    /// compared too, or left out on purpose.
    pub fn plans_as(&self, other: &Self) -> bool {
        let Self {
            config:
                ListingTableSourceConfig {
                    table_paths,
                    schema,
                    constraints,
                    file_sort_order,
                    collect_stat,
                    target_partitions,
                    read_format,
                    path_glob_filter,
                    compression,
                },
            file_sample,
        } = self;
        let config = &other.config;
        *table_paths == config.table_paths
            && same_schema(schema, &config.schema)
            && *constraints == config.constraints
            && *file_sort_order == config.file_sort_order
            && *collect_stat == config.collect_stat
            && *target_partitions == config.target_partitions
            && read_format.reads_as(config.read_format.as_ref())
            && *path_glob_filter == config.path_glob_filter
            && *compression == config.compression
            && *file_sample == other.file_sample
    }
}

/// Whether the two table schemas have the same columns, of the same kinds and with the same
/// metadata. The type is DataFusion's, and its fields are private: these are all it has.
fn same_schema(a: &TableSchema, b: &TableSchema) -> bool {
    a.file_schema() == b.file_schema()
        && a.table_partition_cols() == b.table_partition_cols()
        && a.virtual_columns() == b.virtual_columns()
        && a.table_schema() == b.table_schema()
}

impl TableSource for ListingTableSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.config.schema.table_schema())
    }

    fn constraints(&self) -> Option<&Constraints> {
        Some(&self.config.constraints)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // Expressions can be used for partition pruning if they can be evaluated
        // using only the partition columns and there are partition columns.
        let partition_column_names = self
            .config
            .schema
            .table_partition_cols()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();

        filters
            .iter()
            .map(|filter| {
                if can_be_evaluated_for_partition_pruning(&partition_column_names, filter) {
                    return Ok(TableProviderFilterPushDown::Exact);
                }
                Ok(TableProviderFilterPushDown::Inexact)
            })
            .collect()
    }
}
