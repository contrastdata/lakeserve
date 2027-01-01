use std::sync::Arc;

use arrow::array::AsArray;
use arrow::datatypes::{DataType, Int64Type};
use datafusion::functions_aggregate::count::count_udaf;
use datafusion_common::utils::expr::COUNT_STAR_EXPANSION;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::expr::AggregateFunctionParams;
use datafusion_expr::{Aggregate, Expr, ExprSchemable, Limit, LogicalPlan, expr, lit};
use lakeserve_common::spec;

use crate::collect_logical_plan;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_limit(
        &self,
        input: spec::QueryPlan,
        skip: Option<spec::Expr>,
        limit: Option<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let skip = if let Some(skip) = skip {
            Some(
                self.resolve_row_count("offset", skip, input.schema(), state)
                    .await?,
            )
        } else {
            None
        };
        let limit = if let Some(limit) = limit {
            Some(
                self.resolve_row_count("limit", limit, input.schema(), state)
                    .await?,
            )
        } else {
            None
        };
        Ok(LogicalPlan::Limit(Limit {
            skip: skip.map(Box::new),
            fetch: limit.map(Box::new),
            input: Arc::new(input),
        }))
    }

    /// The value of the `LIMIT` or `OFFSET` clause `name`, which is the same for all rows.
    async fn resolve_row_count(
        &self,
        name: &str,
        value: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        let named = self.resolve_named_expression(value, schema, state).await?;
        let written = format!("\"{}\"", named.name.join(", "));
        let invalid = |reason: &str, parameters: &[(&str, &str)]| {
            let mut all = vec![("name", name), ("expr", written.as_str())];
            all.extend_from_slice(parameters);
            PlanError::condition(&format!("INVALID_LIMIT_LIKE_EXPRESSION.{reason}"), &all)
        };
        let value = named.expr;
        if value.any_column_refs() {
            return Err(invalid("IS_UNFOLDABLE", &[]));
        }
        let data_type = value.get_type(schema)?;
        if !data_type.is_integer() && !data_type.is_null() {
            let data_type = format!("\"{}\"", self.sql_type(&data_type)?);
            return Err(invalid("DATA_TYPE", &[("dataType", &data_type)]));
        }
        if let Expr::Literal(count, _) = &value
            && let Ok(ScalarValue::Int64(Some(count))) = count.cast_to(&DataType::Int64)
            && count < 0
        {
            return Err(invalid("IS_NEGATIVE", &[("v", &count.to_string())]));
        }
        Ok(value)
    }

    pub(super) async fn resolve_query_tail(
        &self,
        input: spec::QueryPlan,
        limit: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let limit = self
            .resolve_expression(limit, input.schema(), state)
            .await?;
        let limit_num = match &limit {
            Expr::Literal(ScalarValue::Int8(Some(value)), _metadata) => Ok(*value as i64),
            Expr::Literal(ScalarValue::Int16(Some(value)), _metadata) => Ok(*value as i64),
            Expr::Literal(ScalarValue::Int32(Some(value)), _metadata) => Ok(*value as i64),
            Expr::Literal(ScalarValue::Int64(Some(value)), _metadata) => Ok(*value),
            Expr::Literal(ScalarValue::UInt8(Some(value)), _metadata) => Ok(*value as i64),
            Expr::Literal(ScalarValue::UInt16(Some(value)), _metadata) => Ok(*value as i64),
            Expr::Literal(ScalarValue::UInt32(Some(value)), _metadata) => Ok(*value as i64),
            Expr::Literal(ScalarValue::UInt64(Some(value)), _metadata) => Ok(*value as i64),
            _ => Err(PlanError::invalid("`tail` limit must be an integer")),
        }?;
        // TODO: This can be expensive for large input datasets
        //  According to Spark's docs:
        //    Running tail requires moving data into the application's driver process, and doing so
        //    with a very large `num` can crash the driver process with OutOfMemoryError.
        let count_alias = state.register_field_name("COUNT(*)");
        let count_expr = Expr::AggregateFunction(expr::AggregateFunction {
            func: count_udaf(),
            params: AggregateFunctionParams {
                args: vec![Expr::Literal(COUNT_STAR_EXPANSION, None)],
                distinct: false,
                filter: None,
                order_by: vec![],
                null_treatment: None,
            },
        })
        .alias(count_alias);
        let count_plan = LogicalPlan::Aggregate(Aggregate::try_new(
            Arc::new(input.clone()),
            vec![],
            vec![count_expr],
        )?);
        let count_batches = collect_logical_plan(self.ctx, count_plan).await?;
        let count = count_batches[0]
            .column(0)
            .as_primitive::<Int64Type>()
            .value(0);
        Ok(LogicalPlan::Limit(Limit {
            skip: Some(Box::new(lit(0i64.max(count - limit_num)))),
            fetch: Some(Box::new(limit)),
            input: Arc::new(input),
        }))
    }
}
