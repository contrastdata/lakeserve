use std::sync::Arc;

use datafusion_common::{Column, JoinType, NullEquality};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, build_join_schema};
use datafusion_expr_common::operator::Operator;
use lakeserve_common::spec;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunctionInput};
use crate::function::get_built_in_function;
use crate::resolver::PlanResolver;
use crate::resolver::expression::unresolved::unresolved_using_column;
use crate::resolver::expression::{Compared, ComparedBy, Comparison};
use crate::resolver::query::filter::contains_window_function;
use crate::resolver::state::PlanResolverState;

const IMPLICIT_CARTESIAN_PRODUCT_MSG: &str = "Detected implicit cartesian product for INNER join between logical plans. \
    Join condition is missing or trivial. \
    Either: use the CROSS JOIN syntax to allow cartesian products between \
    these relations, or: enable implicit cartesian products by setting the \
    configuration variable spark.sql.crossJoin.enabled=true;";

impl PlanResolver<'_> {
    // Boxed, so that a deep tree of joins does not grow the frames of the recursive
    // dispatcher, including where it visits non-join nodes.
    #[async_recursion::async_recursion]
    pub(super) async fn resolve_query_join(
        &self,
        join: spec::Join,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Join {
            left,
            right,
            join_type,
            join_criteria,
            join_data_type,
        } = join;
        let plan_ids = [left.plan_id, right.plan_id];
        let left = self
            .resolve_query_plan_with_hidden_fields(*left, state)
            .await?;
        let right = self
            .resolve_query_plan_with_hidden_fields(*right, state)
            .await?;
        let join_type = match join_type {
            spec::JoinType::Inner => Some(JoinType::Inner),
            spec::JoinType::LeftOuter => Some(JoinType::Left),
            spec::JoinType::RightOuter => Some(JoinType::Right),
            spec::JoinType::FullOuter => Some(JoinType::Full),
            spec::JoinType::LeftSemi => Some(JoinType::LeftSemi),
            spec::JoinType::RightSemi => Some(JoinType::RightSemi),
            spec::JoinType::LeftAnti => Some(JoinType::LeftAnti),
            spec::JoinType::RightAnti => Some(JoinType::RightAnti),
            // Spark takes a cross join with a condition or with keys as an inner join.
            spec::JoinType::Cross if join_criteria.is_some() => Some(JoinType::Inner),
            spec::JoinType::Cross => None,
        };

        match (join_type, join_criteria) {
            (None, Some(_)) => Err(PlanError::internal("cross join with join criteria")),
            // An absent condition is TRUE, but still preserves the requested join type.
            (Some(_), None) | (None, None) => {
                if join_data_type.is_some() {
                    return Err(PlanError::invalid("cross join with join data type"));
                }
                // When the join type is not an explicit cross join and no join criteria are given,
                // we need to check whether implicit cartesian products are allowed.
                if join_type.is_some() && !self.config.cross_join_enabled {
                    return Err(PlanError::AnalysisError(
                        IMPLICIT_CARTESIAN_PRODUCT_MSG.to_string(),
                    ));
                }
                match join_type {
                    None | Some(JoinType::Inner) => {
                        Ok(LogicalPlanBuilder::from(left).cross_join(right)?.build()?)
                    }
                    Some(join_type) => Ok(LogicalPlanBuilder::from(left)
                        .join_on(right, join_type, Some(datafusion_expr::lit(true)))?
                        .build()?),
                }
            }
            (Some(join_type), Some(spec::JoinCriteria::On(condition))) => {
                // Use Inner to build the schema for resolving the ON condition,
                // because the condition may reference columns from both sides.
                // Semi/anti/mark joins restrict the output schema, but the ON
                // condition still needs access to both sides.
                let join_schema = Arc::new(build_join_schema(
                    left.schema(),
                    right.schema(),
                    &JoinType::Inner,
                )?);
                let [left_id, right_id] = plan_ids;
                let (from, to) = (left.schema().fields().len(), join_schema.fields().len());
                let inputs = [(left_id, 0..from), (right_id, from..to)];
                let mut scope = state.enter_join_condition_scope(Arc::clone(&join_schema), inputs);
                let condition = self
                    .resolve_expression(condition, &join_schema, scope.state())
                    .await?
                    .unalias_nested()
                    .data;
                drop(scope);
                let invalid = Self::not_of_one_row(std::slice::from_ref(&condition))?;
                if !invalid.is_empty() || contains_window_function(&condition) {
                    return Err(PlanError::analysis(
                        "[UNSUPPORTED_EXPR_FOR_OPERATOR] The condition of a join cannot have \
                         aggregate, window or generator functions.",
                    ));
                }

                let plan = LogicalPlanBuilder::from(left)
                    .join_on(right, join_type, Some(condition))?
                    .build()?;
                Ok(plan)
            }
            (Some(join_type), Some(spec::JoinCriteria::Natural)) => {
                let left_names = Self::get_field_names(left.schema(), state)?;
                let right_names = Self::get_field_names(right.schema(), state)?;
                let mut seen = std::collections::HashSet::new();
                let using = left_names
                    .iter()
                    .filter(|name| {
                        right_names
                            .iter()
                            .any(|right| self.merge_name_key(name) == self.merge_name_key(right))
                    })
                    .filter(|name| seen.insert(self.merge_name_key(name)))
                    .map(|x| x.clone().into())
                    .collect::<Vec<_>>();
                // We let the column resolver return errors when either plan contains
                // duplicated columns for the natural join key.
                let join_columns =
                    self.resolve_query_join_using_columns(&left, &right, using, state)?;
                self.resolve_query_join_using(left, right, join_type, join_columns, state)
            }
            (Some(join_type), Some(spec::JoinCriteria::Using(using))) => {
                let join_columns =
                    self.resolve_query_join_using_columns(&left, &right, using, state)?;
                self.resolve_query_join_using(left, right, join_type, join_columns, state)
            }
        }
    }

    pub(super) fn resolve_query_join_using_columns(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        using: Vec<spec::Identifier>,
        state: &PlanResolverState,
    ) -> PlanResult<Vec<(String, (Column, Column))>> {
        using
            .into_iter()
            .map(|name| {
                // USING chooses the first matching output, even for duplicate names.
                let resolve = |side: &str, plan: &LogicalPlan| {
                    self.resolve_column_candidates(plan.schema(), name.as_ref(), None, state)
                        .into_iter()
                        .next()
                        .ok_or_else(|| {
                            unresolved_using_column(name.as_ref(), side, plan.schema(), state)
                        })
                };
                let left_column = resolve("left", left)?;
                let right_column = resolve("right", right)?;
                Ok((name.into(), (left_column, right_column)))
            })
            .collect()
    }

    fn resolve_query_join_using(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        join_columns: Vec<(String, (Column, Column))>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let (left_columns, right_columns) = join_columns
            .iter()
            .map(|(_, (left, right))| (left.clone(), right.clone()))
            .unzip::<_, _, Vec<_>, Vec<_>>();

        let builder = LogicalPlanBuilder::from(left).join_detailed(
            right,
            join_type,
            (left_columns.clone(), right_columns.clone()),
            None,
            NullEquality::NullEqualsNothing,
        )?;
        let mut plan = builder.build()?;
        let comparison = Comparison::new(ComparedBy::Operator(Operator::Eq), &self.config);
        if let LogicalPlan::Join(join) = &mut plan {
            // USING and NATURAL keys bypass expression resolution, but compare as ON does.
            let schemas = [join.left.schema().as_ref(), join.right.schema().as_ref()];
            for (left, right) in &mut join.on {
                let mut pair = [
                    Compared::new(left.clone(), schemas[0])?,
                    Compared::new(right.clone(), schemas[1])?,
                ];
                if comparison.coerce(&mut pair, &schemas)? {
                    [*left, *right] = pair.map(|key| key.value);
                }
            }
        }
        let builder = LogicalPlanBuilder::from(plan);
        // Re-register join key columns as hidden fields so that subsequent
        // attribute resolution (by plan_id) can still find them.
        // TODO: Spark keeps the left key (the right key for right joins) as the visible
        //   key attribute, which DataFrame columns prefer over hidden keys, and it keeps
        //   hidden keys available to later joins.
        let hidden_columns = builder
            .schema()
            .columns()
            .into_iter()
            .map(|col| {
                if left_columns.iter().chain(&right_columns).any(|x| {
                    state
                        .get_field_info(&x.name)
                        .ok()
                        .zip(state.get_field_info(&col.name).ok())
                        .is_some_and(|(key, candidate)| key.origin() == candidate.origin())
                }) {
                    let info = state.get_field_info(col.name())?.clone();
                    let field_id = state.register_hidden_field_name(info.name());
                    state.add_plan_columns(&field_id, info.plan_columns().clone())?;
                    Ok(Expr::Column(col.clone()).alias_qualified(col.relation, field_id))
                } else {
                    Ok(Expr::Column(col))
                }
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let builder = match join_type {
            JoinType::Inner | JoinType::Left | JoinType::Right => {
                let uses_right = matches!(join_type, JoinType::Right);
                let projections = join_columns
                    .into_iter()
                    .map(|(name, (left, right))| {
                        let column = if uses_right { right } else { left };
                        Ok(Expr::Column(column.clone())
                            .alias(state.register_identity_field(name, column.name())?))
                    })
                    .collect::<PlanResult<Vec<_>>>()?
                    .into_iter()
                    .chain(hidden_columns);
                builder.project(projections)?
            }
            JoinType::Full => {
                let join_schema = builder.schema().clone();
                // The visible key has the type of the comparison. Without ANSI mode, a string and
                // another type have the type STRING in common, though they compare as the other.
                let common = if self.config.ansi_mode {
                    comparison
                } else {
                    Comparison::new(ComparedBy::List, &self.config)
                };
                let coalesce_function = get_built_in_function("coalesce")?;
                let projections = join_columns
                    .into_iter()
                    .map(|(name, (left, right))| {
                        let mut keys = [
                            Compared::new(Expr::Column(left), &join_schema)?,
                            Compared::new(Expr::Column(right), &join_schema)?,
                        ];
                        common.coerce(&mut keys, &[&join_schema])?;
                        let arguments = keys.map(|key| key.value).to_vec();
                        let expression = coalesce_function(ScalarFunctionInput {
                            arguments,
                            function_context: FunctionContextInput {
                                argument_display_names: &[],
                                plan_config: &self.config,
                                session_context: self.ctx,
                                schema: &join_schema,
                            },
                        })?;
                        Ok(expression.alias(state.register_field_name(name)))
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                builder.project(projections.into_iter().chain(hidden_columns))?
            }
            JoinType::LeftSemi
            | JoinType::RightSemi
            | JoinType::LeftAnti
            | JoinType::RightAnti
            | JoinType::LeftMark
            | JoinType::RightMark => {
                let uses_right = matches!(
                    join_type,
                    JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark
                );
                let projections = join_columns
                    .into_iter()
                    .map(|(name, (left, right))| {
                        let col = if uses_right { right } else { left };
                        Ok(Expr::Column(col.clone())
                            .alias(state.register_identity_field(name, col.name())?))
                    })
                    .collect::<PlanResult<Vec<_>>>()?
                    .into_iter()
                    .chain(hidden_columns);
                builder.project(projections)?
            }
        };
        Ok(builder.build()?)
    }
}
