//! Joins that give a row the nearest ones of the other side: Spark's as-of join, where the distance
//! is that between two columns, and its nearest-by join, where it is any expression.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion_common::{Column, JoinType, ScalarValue};
use datafusion_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion_expr::expr_fn::when;
use datafusion_expr::logical_plan::{AsOfJoin, AsOfMatch, JoinConstraint};
use datafusion_expr::utils::{find_valid_equijoin_key_pair, split_conjunction_owned};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Extension, LogicalPlan, LogicalPlanBuilder, Operator,
    WindowFrame, WindowFunctionDefinition, build_join_schema, lit,
};
use lakeserve_common::spec;
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_logical_plan::monotonic_id::MonotonicIdNode;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunctionInput};
use crate::function::get_built_in_function;
use crate::resolver::PlanResolver;
use crate::resolver::expression::{Compared, ComparedBy, Comparison, with_units_of};
use crate::resolver::state::PlanResolverState;

const MAX_RESULTS: i32 = 100_000;

/// The columns of a plan, as expressions.
fn columns(plan: &LogicalPlan) -> Vec<Expr> {
    let columns = plan.schema().columns().into_iter();
    columns.map(Expr::Column).collect()
}

/// The two inputs, and the column of each that an as-of join compares.
struct AsOfInputs {
    left: LogicalPlan,
    right: LogicalPlan,
    left_key: Expr,
    right_key: Expr,
}

/// A way to look for the nearest row of the right side.
#[derive(Clone, Copy)]
enum Search {
    /// Among those whose key is not greater.
    Backward,
    /// Among those whose key is not less.
    Forward,
}

/// Which row an as-of join takes.
struct Matching<'a> {
    searches: &'a [Search],
    allow_exact_matches: bool,
    /// The greatest distance.
    tolerance: Option<Expr>,
    /// Whether a row without a match has a row too.
    is_outer: bool,
}

/// Which rows a join takes of those that fulfil its conditions.
struct Ranking {
    rank: Expr,
    smallest_first: bool,
    count: u64,
    /// Whether a row without a match has a row too.
    is_outer: bool,
}

/// The nearest rows that one search finds for each row of the left side.
struct Found {
    plan: LogicalPlan,
    /// The columns of the right side, which are NULL without such a row.
    columns: Vec<Column>,
    /// Whether there is such a row.
    is_found: Expr,
    distance: Expr,
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_as_of_join(
        &self,
        join: spec::AsOfJoin,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::AsOfJoin {
            left,
            right,
            left_as_of,
            right_as_of,
            criteria,
            is_outer,
            tolerance,
            allow_exact_matches,
            direction,
        } = join;
        let left = self
            .resolve_query_plan_with_hidden_fields(*left, state)
            .await?;
        let right = self
            .resolve_query_plan_with_hidden_fields(*right, state)
            .await?;
        let left_key = self
            .resolve_expression(left_as_of, left.schema(), state)
            .await?;
        let right_key = self
            .resolve_expression(right_as_of, right.schema(), state)
            .await?;
        let conditions = match criteria {
            None | Some(spec::JoinCriteria::Natural) => vec![],
            Some(spec::JoinCriteria::On(condition)) => {
                let schema = build_join_schema(left.schema(), right.schema(), &JoinType::Inner)?;
                let condition = self
                    .resolve_expression(condition, &Arc::new(schema), state)
                    .await?;
                split_conjunction_owned(condition.unalias_nested().data)
            }
            Some(spec::JoinCriteria::Using(names)) => {
                let keys = self.resolve_query_join_using_columns(&left, &right, names, state)?;
                let keys = keys.into_iter().map(|(_, (left_key, right_key))| {
                    let schemas = [left.schema().as_ref(), right.schema().as_ref()];
                    let keys = [Expr::Column(left_key), Expr::Column(right_key)];
                    let [left_key, right_key] = self.as_compared(keys, schemas)?;
                    Ok(left_key.eq(right_key))
                });
                keys.collect::<PlanResult<_>>()?
            }
        };
        let inputs = self.as_of_inputs(left, right, left_key, right_key, state)?;
        let tolerance = match tolerance {
            Some(tolerance) => Some(self.as_of_tolerance(tolerance, state).await?),
            None => None,
        };

        let mut keys = vec![];
        let mut others = vec![];
        for condition in conditions {
            let pair = match &condition {
                Expr::BinaryExpr(BinaryExpr {
                    left,
                    op: Operator::Eq,
                    right,
                }) => find_valid_equijoin_key_pair(
                    left,
                    right,
                    inputs.left.schema(),
                    inputs.right.schema(),
                )?,
                _ => None,
            };
            match pair {
                Some(pair) => keys.push(pair),
                None => others.push(condition),
            }
        }
        let searches = match direction {
            spec::AsOfDirection::Backward => &[Search::Backward][..],
            spec::AsOfDirection::Forward => &[Search::Forward],
            spec::AsOfDirection::Nearest => &[Search::Backward, Search::Forward],
        };
        let matching = Matching {
            searches,
            allow_exact_matches,
            tolerance,
            is_outer,
        };
        let conditions = keys
            .iter()
            .map(|(left, right)| left.clone().eq(right.clone()));
        let conditions = conditions.chain(others.iter().cloned());
        let volatile = [&inputs.left_key, &inputs.right_key]
            .into_iter()
            .chain(&others)
            .any(Expr::is_volatile);
        if !others.is_empty() || volatile {
            // A row that the other conditions exclude can hide one that they do not, so that every
            // pair has to be looked at.
            let conditions = conditions.collect();
            return self.join_as_of_pairs(inputs, conditions, matching, state);
        }
        self.join_as_of_sorted(inputs, keys, matching, state)
    }

    /// Checks the columns that an as-of join compares, and gives them the same type.
    fn as_of_inputs(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        left_key: Expr,
        right_key: Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<AsOfInputs> {
        for (key, schema) in [(&left_key, left.schema()), (&right_key, right.schema())] {
            let field = key.to_field(schema)?.1;
            let data_type = field.data_type();
            let has_distance = data_type.is_numeric()
                || data_type.is_null()
                || matches!(
                    data_type,
                    DataType::Date32
                        | DataType::Timestamp(..)
                        | DataType::Duration(_)
                        | DataType::Interval(_)
                );
            if !has_distance {
                return Err(PlanError::analysis(format!(
                    "[DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE] Cannot resolve the distance of an as-of join due to data type mismatch: the binary operator requires the input type (\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL\"), not \"{}\".",
                    spark_sql_type(&field)
                )));
            }
        }
        let schemas = [left.schema().as_ref(), right.schema().as_ref()];
        let [left_key, right_key] = self.as_compared([left_key, right_key], schemas)?;
        // Whether the key of the right side is NULL tells whether there is a row, for which it must
        // be a column.
        let (right, right_key) = match right_key {
            Expr::Column(column) => (right, Expr::Column(column)),
            right_key => {
                let name = state.register_hidden_field_name("");
                let key = Expr::Column(Column::new_unqualified(&name));
                let columns = columns(&right).into_iter();
                let columns = columns.chain([right_key.alias(name)]);
                let right = LogicalPlanBuilder::from(right).project(columns)?.build()?;
                (right, key)
            }
        };
        Ok(AsOfInputs {
            left,
            right,
            left_key,
            right_key,
        })
    }

    /// The constant distance that a match may have.
    async fn as_of_tolerance(
        &self,
        tolerance: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        let schema = Arc::new(datafusion_common::DFSchema::empty());
        let tolerance = self
            .resolve_expression(tolerance, &schema, state)
            .await?
            .unalias_nested()
            .data;
        let field = tolerance.to_field(&schema)?.1;
        let value = LiteralEvaluator::new().evaluate(&tolerance)?;
        let zero = ScalarValue::new_zero(&value.data_type());
        if zero.is_ok_and(|zero| value < zero) {
            return Err(PlanError::analysis(
                "[AS_OF_JOIN.TOLERANCE_IS_NON_NEGATIVE] Invalid as-of join. The input argument `tolerance` must be non-negative.",
            ));
        }
        Ok(with_units_of(lit(value), field.as_ref().clone()))
    }

    /// Values with the types in which Spark compares them.
    fn as_compared(
        &self,
        values: [Expr; 2],
        schemas: [&datafusion_common::DFSchema; 2],
    ) -> PlanResult<[Expr; 2]> {
        let [left, right] = values;
        let mut values = [
            Compared::new(left, schemas[0])?,
            Compared::new(right, schemas[1])?,
        ];
        Comparison::new(ComparedBy::Operator(Operator::Eq), &self.config)
            .coerce(&mut values, &schemas)?;
        Ok(values.map(|value| value.value))
    }

    /// `left - right`, as Spark subtracts them.
    fn minus(&self, left: &Expr, right: &Expr, plan: &LogicalPlan) -> PlanResult<Expr> {
        get_built_in_function("-")?(ScalarFunctionInput {
            arguments: vec![left.clone(), right.clone()],
            function_context: FunctionContextInput {
                argument_display_names: &[],
                plan_config: &self.config,
                session_context: self.ctx,
                schema: plan.schema(),
            },
        })
    }

    /// How far the right key is from the left one, in the direction of `search`.
    fn distance(
        &self,
        search: Search,
        left_key: &Expr,
        right_key: &Expr,
        plan: &LogicalPlan,
    ) -> PlanResult<Expr> {
        match search {
            Search::Backward => self.minus(left_key, right_key, plan),
            Search::Forward => self.minus(right_key, left_key, plan),
        }
    }

    /// Looks at the rows of both sides in the order of their keys.
    fn join_as_of_sorted(
        &self,
        inputs: AsOfInputs,
        keys: Vec<(Expr, Expr)>,
        matching: Matching<'_>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let AsOfInputs {
            left,
            right,
            left_key,
            right_key,
        } = inputs;
        let Matching {
            searches,
            allow_exact_matches,
            tolerance,
            is_outer,
        } = matching;
        let left_columns = columns(&left);
        let right_columns = right.schema().columns();
        let mut found: Option<Found> = None;
        for search in searches {
            // The second search of the same rows gives its columns other names.
            let renamed: Vec<_> = right_columns
                .iter()
                .map(|column| match &found {
                    Some(_) => Column::new_unqualified(state.next_field_id()),
                    None => column.clone(),
                })
                .collect();
            let (input, side) = match &found {
                Some(found) => {
                    let names = right_columns.iter().zip(&renamed);
                    let names =
                        names.map(|(from, to)| Expr::Column(from.clone()).alias(to.name.clone()));
                    let side = LogicalPlanBuilder::from(right.clone()).project(names)?;
                    (found.plan.clone(), side.build()?)
                }
                None => (left.clone(), right.clone()),
            };
            let rename = |expr: &Expr| {
                let names = right_columns.iter().zip(&renamed).collect();
                datafusion_expr::expr_rewriter::replace_col(expr.clone(), &names)
            };
            let right_key = rename(&right_key)?;
            let on = keys.iter();
            let on = on.map(|(left, right)| Ok((left.clone(), rename(right)?)));
            let on = on.collect::<PlanResult<Vec<_>>>()?;
            let operator = match (search, allow_exact_matches) {
                (Search::Backward, true) => Operator::GtEq,
                (Search::Backward, false) => Operator::Gt,
                (Search::Forward, true) => Operator::LtEq,
                (Search::Forward, false) => Operator::Lt,
            };
            let matched = AsOfMatch::new(left_key.clone(), operator, right_key.clone());
            let (input, side) = (Arc::new(input), Arc::new(side));
            let join = AsOfJoin::try_new(input, side, on, matched, JoinConstraint::On)?;
            let plan = LogicalPlan::AsOfJoin(join);

            let distance = self.distance(*search, &left_key, &right_key, &plan)?;
            let mut is_found = right_key.is_not_null();
            if let Some(tolerance) = &tolerance {
                is_found = is_found.and(distance.clone().lt_eq(tolerance.clone()));
            }
            found = Some(match found {
                None => Found {
                    plan,
                    columns: renamed,
                    is_found,
                    distance,
                },
                Some(first) => {
                    // Of two rows that are as near, Spark takes the later one.
                    let is_nearer = first.is_found.clone().is_false();
                    let is_nearer = is_nearer.or(distance.clone().lt_eq(first.distance));
                    let takes_second = is_found.clone().and(is_nearer);
                    let schema = Arc::clone(plan.schema());
                    let both = first.columns.iter().zip(&renamed);
                    let chosen = both.map(|(first, second)| {
                        let chosen = when(takes_second.clone(), Expr::Column(second.clone()))
                            .otherwise(Expr::Column(first.clone()))?;
                        let field = Expr::Column(first.clone()).to_field(&schema)?.1;
                        let chosen = with_units_of(chosen, field.as_ref().clone());
                        Ok(chosen.alias_qualified(first.relation.clone(), &first.name))
                    });
                    let chosen = chosen.collect::<PlanResult<Vec<_>>>()?;
                    let name = state.next_field_id();
                    let is_found = first.is_found.or(is_found).alias(&name);
                    let all = left_columns.iter().cloned().chain(chosen).chain([is_found]);
                    Found {
                        plan: LogicalPlanBuilder::from(plan).project(all)?.build()?,
                        columns: first.columns,
                        is_found: Expr::Column(Column::new_unqualified(name)),
                        distance: lit(ScalarValue::Null),
                    }
                }
            });
        }
        let Some(found) = found else {
            return Err(PlanError::internal("an as-of join without a direction"));
        };

        let schema = Arc::clone(found.plan.schema());
        let plan = LogicalPlanBuilder::from(found.plan);
        // A match within any distance needs no check, as all other columns are NULL without it.
        let is_checked = tolerance.is_some() && searches.len() == 1;
        let (plan, right_columns) = match is_outer {
            true if is_checked => {
                let columns = found.columns.iter().map(|column| {
                    let field = Expr::Column(column.clone()).to_field(&schema)?.1;
                    let value = when(found.is_found.clone(), Expr::Column(column.clone())).end()?;
                    let value = with_units_of(value, field.as_ref().clone());
                    Ok(value.alias_qualified(column.relation.clone(), &column.name))
                });
                (plan, columns.collect::<PlanResult<Vec<_>>>()?)
            }
            true => (plan, found.columns.into_iter().map(Expr::Column).collect()),
            false => {
                let columns = found.columns.into_iter().map(Expr::Column).collect();
                (plan.filter(found.is_found)?, columns)
            }
        };
        let columns = left_columns.into_iter().chain(right_columns);
        Ok(plan.project(columns)?.build()?)
    }

    /// Looks at every pair of rows that fulfils the conditions.
    fn join_as_of_pairs(
        &self,
        inputs: AsOfInputs,
        mut conditions: Vec<Expr>,
        matching: Matching<'_>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let AsOfInputs {
            left,
            right,
            left_key,
            right_key,
        } = inputs;
        let Matching {
            searches,
            allow_exact_matches,
            tolerance,
            is_outer,
        } = matching;
        let pairs = LogicalPlanBuilder::from(left.clone())
            .cross_join(right.clone())?
            .build()?;
        let (after, before) = (left_key.clone(), right_key.clone());
        let distance = match searches {
            [search] => {
                conditions.push(match (search, allow_exact_matches) {
                    (Search::Backward, true) => after.gt_eq(before),
                    (Search::Backward, false) => after.gt(before),
                    (Search::Forward, true) => after.lt_eq(before),
                    (Search::Forward, false) => after.lt(before),
                });
                self.distance(*search, &left_key, &right_key, &pairs)?
            }
            _ => {
                if !allow_exact_matches {
                    conditions.push(after.clone().not_eq(before.clone()));
                }
                when(
                    after.gt_eq(before),
                    self.minus(&left_key, &right_key, &pairs)?,
                )
                .otherwise(self.minus(&right_key, &left_key, &pairs)?)?
            }
        };
        if let Some(tolerance) = tolerance {
            conditions.push(distance.clone().lt_eq(tolerance));
        }
        let ranking = Ranking {
            rank: distance,
            smallest_first: true,
            count: 1,
            is_outer,
        };
        self.join_first(left, right, conditions, ranking, state)
    }

    pub(super) async fn resolve_query_nearest_by_join(
        &self,
        join: spec::NearestByJoin,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::NearestByJoin {
            left,
            right,
            ranking,
            num_results,
            is_outer,
            smallest_first,
        } = join;
        let count = match u64::try_from(num_results) {
            Ok(count) if (1..=MAX_RESULTS).contains(&num_results) => count,
            _ => {
                return Err(PlanError::analysis(format!(
                    "[NEAREST_BY_JOIN.NUM_RESULTS_OUT_OF_RANGE] Invalid nearest-by join. The number of results {num_results} must be between 1 and {MAX_RESULTS}. Update the literal in `APPROX NEAREST {num_results} BY ...` (or `EXACT NEAREST {num_results} BY ...`) to fall within that range."
                )));
            }
        };
        let left = self
            .resolve_query_plan_with_hidden_fields(*left, state)
            .await?;
        let right = self
            .resolve_query_plan_with_hidden_fields(*right, state)
            .await?;
        let schema = build_join_schema(left.schema(), right.schema(), &JoinType::Inner)?;
        let schema = Arc::new(schema);
        let named = self
            .resolve_named_expression(ranking, &schema, state)
            .await?;
        let ranking = named.expr.unalias_nested().data;
        let field = ranking.to_field(&schema)?.1;
        if has_no_order(&field) {
            return Err(PlanError::analysis(format!(
                "[NEAREST_BY_JOIN.NON_ORDERABLE_RANKING_EXPRESSION] Invalid nearest-by join. The ranking expression \"{}\" of type \"{}\" is not orderable. Provide an expression that returns an orderable type, such as a numeric distance like abs(a.col - b.col) or a numeric similarity score.",
                named.name.join(", "),
                spark_sql_type(&field)
            )));
        }
        let ranking = Ranking {
            rank: ranking,
            smallest_first,
            count,
            is_outer,
        };
        self.join_first(left, right, vec![], ranking, state)
    }

    /// Joins each row of the left side with the first `count` rows of the right side by `rank`,
    /// among those that fulfil the conditions and have a rank.
    fn join_first(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        mut conditions: Vec<Expr>,
        ranking: Ranking,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let Ranking {
            rank,
            smallest_first,
            count,
            is_outer,
        } = ranking;
        // A volatile rank is another value each time that it is computed.
        if !rank.is_volatile() {
            conditions.push(rank.clone().is_not_null());
        }
        let all = columns(&left).into_iter().chain(columns(&right));
        let all = all.collect::<Vec<_>>();
        let id = state.next_field_id();
        let left = LogicalPlan::Extension(Extension {
            node: Arc::new(MonotonicIdNode::try_new(Arc::new(left), id.clone())?),
        });
        let join_type = match is_outer {
            true => JoinType::Left,
            false => JoinType::Inner,
        };
        let condition = conditions.into_iter().reduce(Expr::and);
        let number = state.next_field_id();
        let row_number = Expr::WindowFunction(Box::new(WindowFunction {
            fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            params: WindowFunctionParams {
                args: vec![],
                partition_by: vec![Expr::Column(Column::new_unqualified(id))],
                order_by: vec![rank.sort(smallest_first, false)],
                window_frame: WindowFrame::new(Some(true)),
                filter: None,
                null_treatment: None,
                distinct: false,
            },
        }));
        let plan = LogicalPlanBuilder::from(left)
            .join_on(right, join_type, condition)?
            .window(vec![row_number.alias(number.clone())])?
            .filter(Expr::Column(Column::new_unqualified(number)).lt_eq(lit(count)))?
            .project(all)?
            .build()?;
        Ok(plan)
    }
}

/// Whether Spark does not sort values of the type of `field`.
fn has_no_order(field: &Field) -> bool {
    if lakeserve_common_datafusion::variant::is_variant_storage_field(field) {
        return true;
    }
    match field.data_type() {
        DataType::Map(..) => true,
        DataType::List(field) | DataType::LargeList(field) => has_no_order(field),
        DataType::Struct(fields) => fields.iter().any(|field| has_no_order(field)),
        _ => false,
    }
}
