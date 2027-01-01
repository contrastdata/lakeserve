//! The partitions of a table of files, which has a directory for each.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions, new_empty_array};
use datafusion::arrow::datatypes::Schema;
use datafusion::catalog::Session;
use datafusion::datasource::listing::helpers::pruned_partition_list;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion_common::{Column, Result, ScalarValue};
use futures::TryStreamExt;
use lakeserve_common_datafusion::catalog::CatalogPartitionField;
use lakeserve_function::scalar::spark_to_string::SparkToUtf8;

use crate::listing::table::ListingTableSource;
use crate::listing::utils::{has_hidden_path_component, matches_path_glob_filter};

/// The rows of `input` with the texts that name their partitions in the columns of `partition_by`:
/// those of Spark's `CAST(... AS STRING)`.
pub(super) fn with_partition_texts(
    ctx: &dyn Session,
    input: LogicalPlan,
    partition_by: &[CatalogPartitionField],
) -> Result<LogicalPlan> {
    if partition_by.is_empty() {
        return Ok(input);
    }
    let execution = &ctx.config_options().execution;
    let timezone = execution
        .time_zone
        .as_ref()
        .map(|zone| Arc::from(zone.as_str()));
    let columns = input
        .schema()
        .iter()
        .map(|(qualifier, field)| {
            let value = Expr::Column(Column::new(qualifier.cloned(), field.name()));
            if !partition_by.iter().any(|by| by.column == *field.name()) {
                return value;
            }
            match field.data_type().is_string() {
                true => value,
                false => SparkToUtf8::udf(timezone.clone())
                    .call(vec![value])
                    .alias_qualified(qualifier.cloned(), field.name()),
            }
        })
        .collect::<Vec<_>>();
    LogicalPlanBuilder::from(input).project(columns)?.build()
}

/// The distinct partition values of the files of `source`, one row for each.
pub(super) async fn partitions(
    source: &ListingTableSource,
    ctx: &dyn Session,
) -> Result<RecordBatch> {
    let config = source.config();
    let fields = config.schema.table_partition_cols();
    let columns = fields
        .iter()
        .map(|field| (field.name().clone(), field.data_type().clone()))
        .collect::<Vec<_>>();
    let mut partitions = HashSet::new();
    if !columns.is_empty() {
        let path_glob_filter = config.path_glob_filter.as_ref();
        for table_path in &config.table_paths {
            let store = ctx.runtime_env().object_store(table_path)?;
            let mut files =
                pruned_partition_list(ctx, store.as_ref(), table_path, &[], "", &columns).await?;
            while let Some(file) = files.try_next().await? {
                let location = &file.object_meta.location;
                if !has_hidden_path_component(table_path, location)
                    && matches_path_glob_filter(path_glob_filter, location)
                    && !partitions.contains(&file.partition_values)
                {
                    partitions.insert(file.partition_values);
                }
            }
        }
    }
    let partitions = partitions.into_iter().collect::<Vec<_>>();
    let arrays = columns
        .iter()
        .enumerate()
        .map(|(index, (_, data_type))| match partitions.is_empty() {
            true => Ok(new_empty_array(data_type)),
            false => ScalarValue::iter_to_array(partitions.iter().map(|row| row[index].clone())),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields.to_vec())),
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(partitions.len())),
    )?)
}
