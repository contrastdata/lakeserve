//! `df.transpose`: a row for each column, and a column for each row.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::compute::{cast, concat_batches, interleave};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
use datafusion::catalog::MemTable;
use datafusion_common::cast::as_string_array;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, UNNAMED_TABLE};
use lakeserve_common::spec;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_function::scalar::spark_cast::SparkCastMode;

use crate::collect_logical_plan;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::{Widening, common_type};
use crate::resolver::state::PlanResolverState;

fn invalid_index(reason: impl std::fmt::Display) -> PlanError {
    PlanError::analysis(format!(
        "[TRANSPOSE_INVALID_INDEX_COLUMN] Invalid index column for TRANSPOSE because: {reason}"
    ))
}

impl PlanResolver<'_> {
    /// The rows of the input run here, as the result has a column for each of them.
    pub(super) async fn resolve_query_transpose(
        &self,
        transpose: spec::Transpose,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Transpose { input, index } = transpose;
        let input = self.resolve_query_plan(*input, state).await?;
        let schema = Arc::clone(input.schema());
        let mut columns: Vec<_> = schema.columns().into_iter().map(Expr::Column).collect();
        let index = match index {
            Some(index) => self.resolve_expression(index, &schema, state).await?,
            None => match columns.first() {
                Some(first) => first.clone(),
                None => return Ok(input),
            },
        };
        let Some(position) = columns.iter().position(|column| *column == index) else {
            return Err(invalid_index("Index column must be an atomic attribute"));
        };
        let index_type = index.get_type(&schema)?;
        if index_type.is_nested() {
            return Err(invalid_index(format!(
                "Index column must be of atomic type, but found: {}",
                self.sql_type(&index_type)?
            )));
        }
        columns.remove(position);
        let mut names = Self::get_field_names(&schema, state)?;
        names.remove(position);

        let fields = columns.iter().map(|column| Ok(column.to_field(&schema)?.1));
        let fields = fields.collect::<PlanResult<Vec<_>>>()?;
        let session_timezone = self.config.session_timezone_label();
        let common_type = common_type(Widening::Tightest, &session_timezone, &self.config);
        let value = common_type.of(fields.iter().map(AsRef::as_ref));
        let value = match value {
            Some(value) => value.with_nullable(true),
            None if fields.is_empty() => Field::new("", DataType::Utf8, true),
            None => {
                // Spark names the first two types that have none in common.
                let other = (1..fields.len()).find(|count| {
                    common_type
                        .of(fields[..=*count].iter().map(AsRef::as_ref))
                        .is_none()
                });
                let types = [&fields[0], &fields[other.unwrap_or(0)]].map(|f| spark_sql_type(f));
                return Err(PlanError::analysis(format!(
                    "[TRANSPOSE_NO_LEAST_COMMON_TYPE] Transpose requires non-index columns to share a least common type, but \"{}\" and \"{}\" do not.",
                    types[0], types[1]
                )));
            }
        };

        let string = Field::new("value", DataType::Utf8, true);
        let mode = SparkCastMode::new(self.config.ansi_mode);
        let limit = self.config.transpose_max_values;
        let index_text = self.cast_explicitly(index.clone(), &string, mode, &schema)?;
        let rows = LogicalPlanBuilder::from(input)
            .filter(index.clone().is_not_null())?
            .sort_with_limit([index.sort(true, true)], Some(limit.saturating_add(1)))?
            .project(std::iter::once(index_text).chain(columns))?
            .build()?;
        let row_schema = Arc::clone(rows.schema().inner());
        let rows = collect_logical_plan(self.ctx, rows).await?;
        let rows = concat_batches(&row_schema, &rows)?;
        if rows.num_rows() > limit {
            return Err(PlanError::analysis(format!(
                "[TRANSPOSE_EXCEED_ROW_LIMIT] Number of rows exceeds the allowed limit of {limit} for TRANSPOSE. If this was intended, set spark.sql.transposeMaxValues to at least the current row count."
            )));
        }

        let transposed = transposed(&rows, names, &value)?;
        let table = MemTable::try_new(transposed.schema(), vec![vec![transposed]])?;
        self.resolve_table_provider_with_rename(
            Arc::new(table),
            UNNAMED_TABLE,
            None,
            vec![],
            None,
            state,
        )
    }
}

/// A row for each column of `rows` after the first, which has the names of the new columns. Their
/// type is that of `value`.
fn transposed(rows: &RecordBatch, names: Vec<String>, value: &Field) -> PlanResult<RecordBatch> {
    let [index, columns @ ..] = rows.columns() else {
        return Err(PlanError::internal("rows to transpose without an index"));
    };
    let index = cast(index, &DataType::Utf8)?;
    let index = as_string_array(&index)?;
    let columns = columns.iter().map(|column| cast(column, value.data_type()));
    let columns = columns.collect::<Result<Vec<ArrayRef>, _>>()?;
    let columns = columns
        .iter()
        .map(AsRef::as_ref)
        .collect::<Vec<&dyn Array>>();

    let mut fields = vec![Field::new("key", DataType::Utf8, false)];
    let mut arrays: Vec<ArrayRef> = vec![Arc::new(StringArray::from(names))];
    for (row, name) in index.iter().enumerate() {
        fields.push(value.clone().with_name(name.unwrap_or_default()));
        let places = (0..columns.len()).map(|column| (column, row));
        arrays.push(match columns.is_empty() {
            true => datafusion::arrow::array::new_empty_array(value.data_type()),
            false => interleave(&columns, &places.collect::<Vec<_>>())?,
        });
    }
    let schema = Schema::new(Fields::from(fields));
    Ok(RecordBatch::try_new(Arc::new(schema), arrays)?)
}
