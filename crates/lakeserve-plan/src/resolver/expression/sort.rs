use datafusion_common::{Column, DFSchemaRef};
use datafusion_expr::{ExprSchemable, expr};
use lakeserve_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::expression::unresolved::position_out_of_range;
use crate::resolver::expression::{NamedExpr, check_order};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_sort_order(
        &self,
        sort: spec::SortOrder,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let sort = self.resolve_sort_order(sort, true, schema, state).await?;
        Ok(NamedExpr::new(vec![], sort.expr))
    }

    pub(in super::super) async fn resolve_sort_order(
        &self,
        sort: spec::SortOrder,
        resolve_literals: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<expr::Sort> {
        let (_, sort) = self
            .resolve_written_sort_order(sort, resolve_literals, schema, state)
            .await?;
        Ok(sort)
    }

    /// A sort key with the text of its value.
    async fn resolve_written_sort_order(
        &self,
        sort: spec::SortOrder,
        resolve_literals: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(String, expr::Sort)> {
        let spec::SortOrder {
            child,
            direction,
            null_ordering,
        } = sort;
        let NamedExpr {
            name,
            written,
            expr: expression,
            ..
        } = match child.as_ref() {
            spec::Expr::Literal(literal) if resolve_literals && self.config.order_by_ordinal => {
                // Ordinals refer only to the visible output, even when other sort
                // keys are resolved against a combined descendant schema.
                let schema = Self::local_schema(schema, state);
                let num_fields = schema.fields().len();
                let position = match literal {
                    spec::Literal::Int32 { value: Some(value) } => Some(i64::from(*value)),
                    spec::Literal::Int64 { value: Some(value) } => Some(*value),
                    _ => None,
                };
                match position {
                    Some(position) => {
                        let index = usize::try_from(position - 1).ok();
                        let Some(index) = index.filter(|index| *index < num_fields) else {
                            return Err(position_out_of_range("ORDER_BY", position, num_fields));
                        };
                        let column = Column::from(schema.qualified_field(index));
                        NamedExpr::new(vec![position.to_string()], expr::Expr::Column(column))
                    }
                    None => {
                        self.resolve_named_expression(*child, &schema, state)
                            .await?
                    }
                }
            }
            _ => self.resolve_named_expression(*child, schema, state).await?,
        };
        // The type of a parameter of a lambda function is not known yet.
        if let Ok(data_type) = expression.get_type(schema) {
            check_order("sortorder", &data_type)?;
        }
        let written = written.unwrap_or_else(|| name.join(", "));
        let sort = Self::sort_with_options(expression, direction, null_ordering);
        Ok((written, sort))
    }

    pub(in super::super) fn sort_with_options(
        expr: expr::Expr,
        direction: spec::SortDirection,
        null_ordering: spec::NullOrdering,
    ) -> expr::Sort {
        let asc = !matches!(direction, spec::SortDirection::Descending);
        let nulls_first = match null_ordering {
            spec::NullOrdering::NullsFirst => true,
            spec::NullOrdering::NullsLast => false,
            spec::NullOrdering::Unspecified => asc,
        };
        expr::Sort {
            expr,
            asc,
            nulls_first,
        }
    }

    pub(in super::super) async fn resolve_sort_orders(
        &self,
        sort: Vec<spec::SortOrder>,
        resolve_literals: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<expr::Sort>> {
        let sorts = self
            .resolve_written_sort_orders(sort, resolve_literals, schema, state)
            .await?;
        Ok(sorts.into_iter().map(|(_, sort)| sort).collect())
    }

    /// The sort keys, each with the text of its value.
    pub(super) async fn resolve_written_sort_orders(
        &self,
        sort: Vec<spec::SortOrder>,
        resolve_literals: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<(String, expr::Sort)>> {
        let mut results = Vec::with_capacity(sort.len());
        for s in sort {
            let sort = self
                .resolve_written_sort_order(s, resolve_literals, schema, state)
                .await?;
            results.push(sort);
        }
        Ok(results)
    }
}
