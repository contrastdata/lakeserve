use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::Field;
use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection};
use lakeserve_common::spec;
use lakeserve_common_datafusion::type_name::spark_sql_type;

use crate::error::{PlanError, PlanResult};
use crate::function::datetime_utils::interval_units;
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::coercion::{Widening, cast_implicitly, common_type};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_values(
        &self,
        values: Vec<Vec<spec::Expr>>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let empty = Arc::new(DFSchema::empty());
        let mut rows = Vec::with_capacity(values.len());
        for row in values {
            rows.push(self.resolve_named_expressions(row, &empty, state).await?);
        }
        let (rows, columns) = self.unify_columns(rows, &empty)?;
        let schema = DFSchema::from_unqualified_fields(columns.into(), HashMap::new())?;
        let plan = LogicalPlanBuilder::values_with_schema(rows, &Arc::new(schema))?.build()?;
        let expr = (plan.schema().columns().into_iter().enumerate())
            .map(|(index, column)| {
                let name = state.register_field_name(format!("col{}", index + 1));
                Expr::Column(column).alias(name)
            })
            .collect::<Vec<_>>();
        Ok(LogicalPlan::Projection(Projection::try_new(
            expr,
            Arc::new(plan),
        )?))
    }

    /// Casts the values of each column of an inline table to their common type, and returns the
    /// columns. Unlike Spark, a string has a type in common with other values, as in `UNION`.
    fn unify_columns(
        &self,
        rows: Vec<Vec<NamedExpr>>,
        schema: &DFSchemaRef,
    ) -> PlanResult<(Vec<Vec<Expr>>, Vec<Field>)> {
        let count = rows.first().map_or(0, Vec::len);
        if let Some((index, row)) = (rows.iter().enumerate()).find(|(_, row)| row.len() != count) {
            return Err(PlanError::analysis(format!(
                "[INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH] Invalid inline table. Inline table expected {count} columns but found {} columns in row {index}.",
                row.len()
            )));
        }
        let fields = (rows.iter())
            .map(|row| row.iter().map(|value| value_field(value, schema)).collect())
            .collect::<PlanResult<Vec<Vec<Field>>>>()?;
        let timezone = self.config.session_timezone_label();
        let widening = common_type(Widening::WithStrings, &timezone, &self.config);
        let columns = (0..count)
            .map(|column| {
                // Most values of a column have the same type.
                let mut types = Vec::<&Field>::new();
                for field in fields.iter().map(|row| &row[column]) {
                    if !types.contains(&field) {
                        types.push(field);
                    }
                }
                let name = format!("column{}", column + 1);
                let common = widening.of(types.iter().copied()).ok_or_else(|| {
                    let types = types.iter().map(|field| spark_sql_type(field));
                    PlanError::analysis(format!(
                        "[INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE] Invalid inline table. Found incompatible types in the column `col{}` for inline table: {}.",
                        column + 1,
                        types.collect::<Vec<_>>().join(", ")
                    ))
                })?;
                Ok(common.with_name(name))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let cast = |(value, (from, to)): (NamedExpr, (Field, &Field))| match value.expr {
            Expr::Literal(value, _) if value.is_null() => {
                Ok(Expr::Literal(ScalarValue::try_from(to.data_type())?, None))
            }
            value => cast_implicitly(value, &from, to, schema, &self.config),
        };
        let rows = (rows.into_iter().zip(fields))
            .map(|(row, fields)| {
                let values = row.into_iter().zip(fields.into_iter().zip(&columns));
                Ok(values.map(cast).collect::<datafusion_common::Result<_>>()?)
            })
            .collect::<PlanResult<_>>()?;
        Ok((rows, columns))
    }
}

/// The type of a value, with the units of an interval. All values have the same name, so that
/// those of one type are the same field.
fn value_field(value: &NamedExpr, schema: &DFSchemaRef) -> PlanResult<Field> {
    let (_, field) = value.expr.to_field(schema.as_ref())?;
    let mut metadata = field.metadata().clone();
    metadata.extend(value.metadata.iter().cloned());
    if !metadata.contains_key(spec::SPARK_INTERVAL_METADATA_KEY)
        && let Some(units) = interval_units(&value.expr, schema.as_ref())?
    {
        metadata.insert(
            spec::SPARK_INTERVAL_METADATA_KEY.to_string(),
            units.to_json()?,
        );
    }
    let field = Field::new("value", field.data_type().clone(), field.is_nullable());
    Ok(field.with_metadata(metadata))
}
