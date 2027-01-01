use std::sync::Arc;

use datafusion_common::DFSchemaRef;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_expr::logical_plan::{Filter, Projection, Sort, SubqueryAlias};
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{BinaryExpr, Expr, JoinType, LogicalPlan, Operator, expr_fn};
use lakeserve_common::spec;
use lakeserve_common_datafusion::nesting::make_room_to_resolve;
use lakeserve_common_datafusion::utils::items::ItemTaker;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::coercion::{Compared, ComparedBy, Comparison};
use crate::resolver::expression::naming::negated_name;
use crate::resolver::state::PlanResolverState;

/// The error of `name`, an `IN` of so many values and the columns of a subquery.
fn in_subquery_length(name: &str, values: usize, columns: usize) -> PlanError {
    PlanError::analysis(format!(
        "[DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH] Cannot resolve \"{name}\" due to data \
         type mismatch: The number of columns in the left hand side of an IN subquery does not match \
         the number of columns in the output of subquery. Left hand side columns(length: {values}), \
         right hand side columns(length: {columns})."
    ))
}

impl PlanResolver<'_> {
    /// Resolves a subquery of an expression over `schema`, once in an aggregate.
    async fn resolve_subquery_plan(
        &self,
        subquery: spec::QueryPlan,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if let Some(plan) = state.aggregate_subquery(&subquery) {
            return Ok(plan);
        }
        let key = state
            .resolves_aggregate_subqueries_once()
            .then(|| subquery.clone());
        let plan = {
            let mut scope = state.enter_query_scope(Arc::clone(schema));
            self.resolve_query_plan(subquery, scope.state()).await?
        };
        make_room_to_resolve(&plan).await?;
        if let Some(key) = key {
            state.add_aggregate_subquery(key, plan.clone());
        }
        Ok(plan)
    }

    pub(super) async fn resolve_expression_in_subquery(
        &self,
        expr: spec::Expr,
        subquery: spec::QueryPlan,
        negated: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let (written, expr) = self.resolve_written_expression(expr, schema, state).await?;
        let mut subquery = {
            let plan = self.resolve_subquery_plan(subquery, schema, state).await?;
            // Wrap in a Projection so that DataFusion's head_output_expr() works
            // for plans without a top-level Projection (e.g. bare Extension nodes
            // like RangeNode from Spark Connect). SQL subqueries already have a
            // Projection on top, so wrapping them again can cause duplicate column
            // names during decorrelation.
            if matches!(plan, LogicalPlan::Projection(_)) {
                plan
            } else {
                let exprs: Vec<Expr> = plan
                    .schema()
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect();
                LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(plan))?)
            }
        };
        let name = format!(
            "({written} IN ({}))",
            subquery_name("listquery", &subquery, state)?
        );
        // The RHS is not part of the parent expression tree, so timestamp coercion must update
        // both plans before DataFusion analyzes the IN-subquery comparison.
        if subquery.schema().fields().len() != 1 {
            return Err(in_subquery_length(
                &name,
                1,
                subquery.schema().fields().len(),
            ));
        }
        let column = subquery.schema().columns().one()?;
        let mut pair = [
            Compared::new(expr, schema)?,
            Compared::new(Expr::Column(column.clone()), subquery.schema())?,
        ];
        let right_type = pair[1].data_type.clone();
        Comparison::new(ComparedBy::List, &self.config)
            .coerce(&mut pair, &[schema, subquery.schema()])?;
        let [expr, right] = pair;
        if right.data_type != right_type {
            subquery = LogicalPlan::Projection(Projection::try_new(
                vec![right.value.alias(column.name)],
                Arc::new(subquery),
            )?);
        }
        let expr = expr.value;
        let in_subquery = if !negated {
            expr_fn::in_subquery(expr, Arc::new(subquery))
        } else {
            expr_fn::not_in_subquery(expr, Arc::new(subquery))
        };
        Ok(NamedExpr::new(
            vec![negated_name(name, negated)],
            in_subquery,
        ))
    }

    pub(super) async fn resolve_expression_scalar_subquery(
        &self,
        subquery: spec::QueryPlan,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let subquery = self.resolve_subquery_plan(subquery, schema, state).await?;
        let columns = subquery.schema().fields().len();
        if columns != 1 {
            return Err(PlanError::condition(
                "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
                &[("number", &columns.to_string())],
            ));
        }
        let name = subquery_name("scalarsubquery", &subquery, state)?;
        let expr = self.scalar_subquery(subquery, state)?;
        Ok(NamedExpr::new(vec![name], expr))
    }

    /// The value of `subquery`, which fails if that has more than one row.
    pub(in crate::resolver) fn scalar_subquery(
        &self,
        subquery: LogicalPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        let mut root = &subquery;
        while let LogicalPlan::Projection(projection) = root {
            root = &projection.input;
        }
        if !subquery.all_out_ref_exprs().is_empty()
            && let LogicalPlan::Aggregate(aggregate) = root
            && aggregate.group_expr.iter().any(|expr| {
                if let Expr::GroupingSet(datafusion_expr::expr::GroupingSet::GroupingSets(sets)) =
                    expr
                {
                    let mut seen = std::collections::HashSet::new();
                    sets.iter().any(|set| !seen.insert(set))
                } else {
                    false
                }
            })
        {
            return Err(PlanError::analysis(
                "Correlated scalar subquery has duplicate grouping sets and can return more than one row",
            ));
        }
        self.protect_scalar_cardinality(subquery, state)
    }

    /// Aggregate non-aggregate correlated scalar queries with a runtime cardinality
    /// check. A top-level LIMIT 1 instead selects its first ordered value per key.
    fn protect_scalar_cardinality(
        &self,
        mut query: LogicalPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        use datafusion::functions_aggregate::expr_fn::{count, first_value};
        use datafusion_common::Column;
        use datafusion_expr::logical_plan::check_subquery_expr;
        use datafusion_expr::{LogicalPlanBuilder, ScalarUDF, lit};
        use lakeserve_common_datafusion::literal::{LiteralEvaluator, LiteralValue};
        use lakeserve_function::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;
        use lakeserve_function::scalar::struct_function::StructFunction;
        if query.all_out_ref_exprs().is_empty() || query.schema().fields().len() != 1 {
            return Ok(expr_fn::scalar_subquery(Arc::new(query)));
        }
        if query.exists(|plan| Ok(matches!(plan, LogicalPlan::Aggregate(_))))? {
            // An aggregate has one row at most, unless it groups by a column that the outer row
            // does not determine.
            let outer = LogicalPlanBuilder::empty(true).project([lit(1)])?.build()?;
            let scalar = expr_fn::scalar_subquery(Arc::new(query.clone()));
            if check_subquery_expr(&outer, &query, &scalar).is_ok() && has_one_group(&query)? {
                return Ok(scalar);
            }
        }
        let mut limited = false;
        if let LogicalPlan::Limit(limit) = &query {
            let evaluator = LiteralEvaluator::new();
            let skip = limit
                .skip
                .as_ref()
                .map(|expr| {
                    evaluator
                        .evaluate(expr)
                        .and_then(|value| LiteralValue(&value).try_to_i64())
                })
                .transpose()?
                .unwrap_or(0);
            let fetch = limit
                .fetch
                .as_ref()
                .map(|expr| {
                    evaluator
                        .evaluate(expr)
                        .and_then(|value| LiteralValue(&value).try_to_i64())
                })
                .transpose()?;
            if skip == 0 && fetch == Some(0) {
                return Ok(expr_fn::scalar_subquery(Arc::new(
                    LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
                        produce_one_row: false,
                        schema: Arc::clone(query.schema()),
                    }),
                )));
            }
            if skip == 0 && fetch == Some(1) {
                limited = true;
                query = Arc::unwrap_or_clone(limit.input.clone());
            } else {
                return Ok(expr_fn::scalar_subquery(Arc::new(query)));
            }
        }
        let output = Column::from(query.schema().qualified_field(0));
        // ORDER BY can have hidden inputs removed by a projection above the sort.
        // Carry them to FIRST_VALUE before removing the original Sort nodes.
        query = query
            .transform_down_up(
                |plan| {
                    let recursion = if matches!(
                        plan,
                        LogicalPlan::Projection(_)
                            | LogicalPlan::SubqueryAlias(_)
                            | LogicalPlan::Filter(_)
                    ) {
                        TreeNodeRecursion::Continue
                    } else {
                        // Do not change the schema below DISTINCT or other operators
                        // whose semantics depend on the complete set of input columns.
                        TreeNodeRecursion::Jump
                    };
                    Ok(Transformed::new(plan, false, recursion))
                },
                |plan| {
                    // TreeNode traversal retains the alias's cached schema when
                    // its child projection gains hidden ordering columns.
                    if matches!(plan, LogicalPlan::SubqueryAlias(_)) {
                        return Ok(Transformed::yes(plan.recompute_schema()?));
                    }
                    let LogicalPlan::Projection(mut projection) = plan else {
                        return Ok(Transformed::no(plan));
                    };
                    let order =
                        Self::find_input_sort_ordering(&projection.input).unwrap_or_default();
                    let columns = order
                        .iter()
                        .flat_map(|sort| sort.expr.column_refs())
                        .filter(|column| !projection.schema.has_column(column))
                        .cloned()
                        .collect::<std::collections::BTreeSet<_>>();
                    if columns.is_empty() {
                        return Ok(Transformed::no(LogicalPlan::Projection(projection)));
                    }
                    projection
                        .expr
                        .extend(columns.into_iter().map(Expr::Column));
                    Ok(Transformed::yes(LogicalPlan::Projection(
                        Projection::try_new(projection.expr, projection.input)?,
                    )))
                },
            )?
            .data;
        let order = Self::find_input_sort_ordering(&query).unwrap_or_default();
        // Remove sorts only through operators that select rows independently of ordering.
        // a sort below a nested LIMIT/OFFSET determines which rows survive and
        // cannot be replaced by ordering the enclosing FIRST_VALUE.
        query = query
            .transform_down_up(
                |plan| {
                    let recursion = match plan {
                        LogicalPlan::Projection(_)
                        | LogicalPlan::SubqueryAlias(_)
                        | LogicalPlan::Filter(_)
                        | LogicalPlan::Distinct(datafusion_expr::Distinct::All(_))
                        | LogicalPlan::Sort(_) => TreeNodeRecursion::Continue,
                        _ => TreeNodeRecursion::Jump,
                    };
                    Ok(Transformed::new(plan, false, recursion))
                },
                |plan| match plan {
                    LogicalPlan::Sort(sort) => {
                        Ok(Transformed::yes(Arc::unwrap_or_clone(sort.input)))
                    }
                    _ => Ok(Transformed::no(plan)),
                },
            )?
            .data;
        let value_name = state.register_field_name("");
        let count_name = state.register_field_name("");
        let aggregate = LogicalPlanBuilder::from(query)
            .aggregate(
                Vec::<Expr>::new(),
                vec![
                    first_value(Expr::Column(output.clone()), order).alias(&value_name),
                    count(lit(1_i64)).alias(&count_name),
                ],
            )?
            .build()?;
        let value = Expr::Column(Column::new_unqualified(value_name));
        let value = if limited {
            value
        } else {
            // Carry both results through decorrelation without asserting here:
            // an inner group may have no matching outer row at all.
            ScalarUDF::from(StructFunction::new(vec!["value".into(), "count".into()])).call(vec![
                value,
                Expr::Column(Column::new_unqualified(count_name)),
            ])
        };
        let query = LogicalPlanBuilder::from(aggregate)
            .project(vec![value.alias_qualified(output.relation, output.name)])?
            .build()?;
        let value = expr_fn::scalar_subquery(Arc::new(query));
        Ok(if limited {
            value
        } else {
            ScalarUDF::from(ScalarSubqueryResult::new()).call(vec![value])
        })
    }

    pub(super) async fn resolve_expression_exists(
        &self,
        subquery: spec::QueryPlan,
        negated: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let subquery = self.resolve_subquery_plan(subquery, schema, state).await?;
        let name = subquery_name("exists", &subquery, state)?;
        let exists = if !negated {
            expr_fn::exists(Arc::new(subquery))
        } else {
            expr_fn::not_exists(Arc::new(subquery))
        };
        Ok(NamedExpr::new(vec![negated_name(name, negated)], exists))
    }

    /// Resolves a multi-column IN subquery by converting it to a correlated EXISTS.
    /// `(e1, e2, ...) IN (SELECT c1, c2, ... FROM sub)` becomes
    /// `[NOT] EXISTS (SELECT ... FROM sub WHERE c1 = e1 AND c2 = e2 AND ...)`
    pub(super) async fn resolve_multi_column_in_subquery(
        &self,
        in_subquery_values: Vec<spec::Expr>,
        subquery: spec::QueryPlan,
        negated: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let mut outer_refs = Vec::with_capacity(in_subquery_values.len());
        let mut fields = Vec::with_capacity(in_subquery_values.len());
        for (position, value) in in_subquery_values.into_iter().enumerate() {
            let value = self.resolve_named_expression(value, schema, state).await?;
            let field = match &value.expr {
                Expr::Column(_) | Expr::Alias(_) => value.name.clone().one()?,
                _ => format!("_{position}"),
            };
            let (written, expr) = value.into_written()?;
            fields.push(format!("'{field}', {written}"));
            // Recursively convert column references to OuterReferenceColumn so
            // DataFusion's decorrelation pass recognizes them as correlated
            // references. This handles both bare columns (e.g. `a`) and
            // expressions containing columns (e.g. `a + 1`).
            let outer_ref = expr
                .transform(|e| match e {
                    Expr::Column(ref col) => {
                        let (_, field) = schema.qualified_field_from_column(col)?;
                        Ok(Transformed::yes(Expr::OuterReferenceColumn(
                            field.clone(),
                            col.clone(),
                        )))
                    }
                    _ => Ok(Transformed::no(e)),
                })
                .data()?;
            outer_refs.push(outer_ref);
        }
        let subquery_plan = self.resolve_subquery_plan(subquery, schema, state).await?;
        let name = format!(
            "(named_struct({}) IN ({}))",
            fields.join(", "),
            subquery_name("listquery", &subquery_plan, state)?
        );
        let subquery_cols = subquery_plan.schema().columns();
        if subquery_cols.len() != outer_refs.len() {
            return Err(in_subquery_length(
                &name,
                outer_refs.len(),
                subquery_cols.len(),
            ));
        }
        let filter_expr = outer_refs
            .into_iter()
            .zip(subquery_cols)
            .map(|(outer, inner_col)| -> PlanResult<Expr> {
                let inner_schema = subquery_plan.schema();
                let mut pair = [
                    Compared::new(outer, schema)?,
                    Compared::new(Expr::Column(inner_col), inner_schema)?,
                ];
                Comparison::new(ComparedBy::List, &self.config)
                    .coerce(&mut pair, &[schema, inner_schema])?;
                let [outer, inner] = pair.map(|value| value.value);
                let equal = Expr::eq(inner, outer);
                Ok(if negated {
                    equal.clone().or(equal.is_null())
                } else {
                    equal
                })
            })
            .collect::<PlanResult<Vec<_>>>()?
            .into_iter()
            .reduce(Expr::and)
            .ok_or_else(|| PlanError::invalid("empty IN subquery values"))?;
        let filtered = LogicalPlan::Filter(Filter::try_new(filter_expr, Arc::new(subquery_plan))?);
        let exists_expr = if !negated {
            expr_fn::exists(Arc::new(filtered))
        } else {
            expr_fn::not_exists(Arc::new(filtered))
        };
        Ok(NamedExpr::new(
            vec![negated_name(name, negated)],
            exists_expr,
        ))
    }

    /// Resolves a Subquery by looking up the referenced plan from state and delegating to existing subquery resolvers.
    pub(super) async fn resolve_expression_subquery(
        &self,
        plan_id: i64,
        subquery_type: spec::SubqueryType,
        in_subquery_values: Vec<spec::Expr>,
        negated: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let subquery_plan = state.get_subquery_reference(plan_id).ok_or_else(|| {
            PlanError::invalid(format!(
                "subquery plan_id {plan_id} not found in WithRelations references"
            ))
        })?;

        match subquery_type {
            spec::SubqueryType::In => {
                if in_subquery_values.is_empty() {
                    return Err(PlanError::invalid("IN subquery missing value expression"));
                }
                if in_subquery_values.len() == 1 {
                    let expr = in_subquery_values.into_iter().next().ok_or_else(|| {
                        PlanError::invalid("IN subquery missing value expression")
                    })?;
                    self.resolve_expression_in_subquery(expr, subquery_plan, negated, schema, state)
                        .await
                } else {
                    self.resolve_multi_column_in_subquery(
                        in_subquery_values,
                        subquery_plan,
                        negated,
                        schema,
                        state,
                    )
                    .await
                }
            }
            spec::SubqueryType::Scalar => {
                self.resolve_expression_scalar_subquery(subquery_plan, schema, state)
                    .await
            }
            spec::SubqueryType::Exists => {
                self.resolve_expression_exists(subquery_plan, negated, schema, state)
                    .await
            }
        }
    }
}

/// The name that Spark gives a subquery: its kind and the columns of the outer query that it reads.
fn subquery_name(kind: &str, query: &LogicalPlan, state: &PlanResolverState) -> PlanResult<String> {
    let mut columns = vec![];
    for column in query.all_out_ref_exprs() {
        if let Expr::OuterReferenceColumn(_, column) = column {
            columns.push(state.get_field_info(&column.name)?.name().to_string());
        }
    }
    Ok(format!("{kind}({})", columns.join(", ")))
}

/// Whether the outer row determines all that the aggregate at the root of `query` groups by, if
/// there is one.
fn has_one_group(query: &LogicalPlan) -> PlanResult<bool> {
    let mut root = query;
    loop {
        root = match root {
            LogicalPlan::Projection(Projection { input, .. })
            | LogicalPlan::Filter(Filter { input, .. })
            | LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. })
            | LogicalPlan::Sort(Sort { input, .. }) => input,
            LogicalPlan::Aggregate(aggregate) => {
                for group in &aggregate.group_expr {
                    if !is_determined(group, &aggregate.input)? {
                        return Ok(false);
                    }
                }
                return Ok(true);
            }
            _ => return Ok(true),
        };
    }
}

/// Whether `expr` has one value in all rows of `plan` that an outer row selects, because it reads
/// no column of the rows or a condition compares it with such an expression.
fn is_determined(expr: &Expr, plan: &LogicalPlan) -> PlanResult<bool> {
    let expr = expr.clone().unalias();
    if matches!(expr, Expr::GroupingSet(_)) || expr.is_volatile() {
        return Ok(false);
    }
    let is_outer = |expr: &Expr| expr.column_refs().is_empty() && !expr.is_volatile();
    if is_outer(&expr) {
        return Ok(true);
    }
    let input = match plan {
        LogicalPlan::Filter(filter) => {
            let is_compared = split_conjunction(&filter.predicate)
                .into_iter()
                .any(|condition| match condition {
                    Expr::BinaryExpr(BinaryExpr {
                        left,
                        op: Operator::Eq | Operator::IsNotDistinctFrom,
                        right,
                    }) => {
                        (left.as_ref() == &expr && is_outer(right))
                            || (right.as_ref() == &expr && is_outer(left))
                    }
                    _ => false,
                });
            if is_compared {
                return Ok(true);
            }
            &filter.input
        }
        LogicalPlan::Sort(sort) => &sort.input,
        LogicalPlan::SubqueryAlias(alias) => &alias.input,
        LogicalPlan::Projection(projection) => &projection.input,
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => {
            let columns = expr.column_refs();
            let is_of = |input: &LogicalPlan| {
                columns
                    .iter()
                    .all(|column| input.schema().has_column(column))
            };
            return Ok(is_of(&join.left) && is_determined(&expr, &join.left)?
                || is_of(&join.right) && is_determined(&expr, &join.right)?);
        }
        _ => return Ok(false),
    };
    // The expression over the columns of the input.
    let expr = match plan {
        LogicalPlan::SubqueryAlias(_) | LogicalPlan::Projection(_) => {
            expr.transform(|expr| {
                let Expr::Column(column) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                let index = plan.schema().index_of_column(column)?;
                let expr = match plan {
                    LogicalPlan::Projection(projection) => projection.expr[index].clone().unalias(),
                    _ => Expr::Column(input.schema().qualified_field(index).into()),
                };
                Ok(Transformed::new(expr, true, TreeNodeRecursion::Jump))
            })?
            .data
        }
        _ => expr,
    };
    is_determined(&expr, input)
}
