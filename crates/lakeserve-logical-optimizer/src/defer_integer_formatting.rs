use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::Result;
use datafusion_common::tree_node::Transformed;
use datafusion_expr::{Aggregate, Expr, ExprSchemable, LogicalPlan, Projection};

/// Integer formatting preserves equality and nulls. Hash the fixed-width key and
/// format each distinct value only once, after the final aggregation.
#[derive(Debug)]
pub struct DeferIntegerFormatting;

impl OptimizerRule for DeferIntegerFormatting {
    fn name(&self) -> &str {
        "defer_integer_formatting"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(mut agg) = plan else {
            return Ok(Transformed::no(plan));
        };
        if agg
            .group_expr
            .iter()
            .any(|e| matches!(e, Expr::GroupingSet(_)))
        {
            return Ok(Transformed::no(LogicalPlan::Aggregate(agg)));
        }
        let schema = Arc::clone(&agg.schema);
        let mut projection = None;
        for (index, key) in agg.group_expr.iter_mut().enumerate() {
            let inner = match &*key {
                Expr::Alias(alias) => &*alias.expr,
                expr => expr,
            };
            let Expr::Cast(cast) = inner else {
                continue;
            };
            if !matches!(
                cast.field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) || !matches!(*cast.expr, Expr::Column(_))
                || !cast.expr.get_type(agg.input.schema())?.is_integer()
            {
                continue;
            }
            let (qualifier, field) = schema.qualified_field(index);
            let raw_key = cast
                .expr
                .as_ref()
                .clone()
                .alias_qualified(qualifier.cloned(), field.name());
            let projection = projection.get_or_insert_with(|| {
                schema
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect::<Vec<_>>()
            });
            projection[index] = Expr::Cast(datafusion_expr::expr::Cast {
                expr: Box::new(projection[index].clone()),
                field: Arc::clone(&cast.field),
            })
            .alias_qualified_with_metadata(
                qualifier.cloned(),
                field.name(),
                Some(field.metadata().into()),
            );
            *key = raw_key;
        }
        let Some(projection) = projection else {
            return Ok(Transformed::no(LogicalPlan::Aggregate(agg)));
        };
        let input = LogicalPlan::Aggregate(Aggregate::try_new(
            agg.input,
            agg.group_expr,
            agg.aggr_expr,
        )?);
        Ok(Transformed::yes(LogicalPlan::Projection(
            Projection::try_new_with_schema(projection, Arc::new(input), schema)?,
        )))
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema};
    use datafusion::optimizer::OptimizerContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{EmptyRelation, LogicalPlanBuilder, cast, col};

    use super::*;

    #[test]
    fn defers_integer_formatting_and_preserves_group_fields() -> Result<()> {
        for (source, eligible) in [(DataType::Int64, true), (DataType::Float64, false)] {
            let input = LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(DFSchema::try_from(Schema::new(vec![Field::new(
                    "n",
                    source.clone(),
                    true,
                )]))?),
            });
            let plan = LogicalPlanBuilder::from(input)
                .aggregate(
                    vec![cast(col("n"), DataType::Utf8).alias("formatted"), col("n")],
                    Vec::<Expr>::new(),
                )?
                .build()?;
            let rewritten =
                DeferIntegerFormatting.rewrite(plan.clone(), &OptimizerContext::new())?;
            assert_eq!(rewritten.transformed, eligible);
            assert_eq!(plan.schema(), rewritten.data.schema());
            if eligible {
                let LogicalPlan::Projection(p) = rewritten.data else {
                    return datafusion_common::internal_err!("missing final formatting projection");
                };
                let LogicalPlan::Aggregate(a) = p.input.as_ref() else {
                    return datafusion_common::internal_err!("missing aggregate");
                };
                assert_eq!(a.schema.field(0).data_type(), &source);
            }
        }
        Ok(())
    }
}
