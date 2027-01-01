use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::functions_aggregate::{bit_and_or_xor, bool_and_or, count, min_max, sum};
use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, Result as DataFusionResult, ScalarValue,
    field_not_found,
};
use datafusion_expr::expr::{Exists, InSubquery};
use datafusion_expr::expr_rewriter::{normalize_col, strip_outer_reference};
use datafusion_expr::logical_plan::{FetchType, SkipType, Subquery};
use datafusion_expr::utils::{enumerate_grouping_sets, find_aggregate_exprs};
use datafusion_expr::{
    Aggregate, AggregateUDF, Expr, ExprFunctionExt, ExprSchemable, Extension, GroupingSet,
    LogicalPlan, LogicalPlanBuilder, Projection, ScalarUDF, SortExpr, Volatility, bitwise_and,
    bitwise_or, bitwise_shift_left, bitwise_shift_right, cast, col, lit,
};
use datafusion_spark::function::aggregate::try_sum::SparkTrySum;
use lakeserve_common::spec;
use lakeserve_common_datafusion::input_file::is_input_file_metadata_function;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::aggregate::avg::SparkAvg;
use lakeserve_function::aggregate::try_avg::TryAvgFunction;
use lakeserve_function::scalar::datetime::spark_session_window::SparkSessionWindow;
use lakeserve_function::scalar::datetime::spark_window_buckets::SparkWindowBuckets;
use lakeserve_function::scalar::explode::Explode;
use lakeserve_function::scalar::misc::monotonically_increasing_id::SparkMonotonicallyIncreasingId;
use lakeserve_function::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;
use lakeserve_function::scalar::misc::spark_aes::{SparkAESEncrypt, SparkTryAESEncrypt};
use lakeserve_function::scalar::misc::spark_partition_id::SparkPartitionId;
use lakeserve_function::scalar::spark_cast::{SparkCast, SparkCastMode};
use lakeserve_function::window::spark_merge_sessions_udwf;
use lakeserve_logical_plan::monotonic_id::MonotonicIdNode;
use lakeserve_logical_plan::sort::{RequiredSortNode, SortWithinPartitionsNode};
use lakeserve_logical_plan::spark_partition_id::SparkPartitionIdNode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::unresolved::position_out_of_range;
use crate::resolver::expression::{NamedExpr, check_grouping_key};
use crate::resolver::state::{AggregateState, PlanResolverState};
use crate::resolver::tree::exists::ExistsRewriter;
use crate::resolver::tree::explode::ExplodeRewriter;
use crate::resolver::tree::monotonic_id::MonotonicIdRewriter;
use crate::resolver::tree::spark_partition_id::SparkPartitionIdRewriter;

/// Projections resolved by index, with typed columns for lateral dependencies.
/// A `None` marks a projection deferred until grouping is materialized.
struct ResolvedProjections {
    expressions: Vec<Option<NamedExpr>>,
    deferred: Vec<(usize, spec::Expr)>,
    lateral_columns: Vec<Column>,
    schema: DFSchemaRef,
}

/// The grouping of an aggregate.
struct AggregateGrouping {
    expressions: Vec<NamedExpr>,
    /// The expressions listed before `GROUPING SETS`. They are the columns of the grouping, also those
    /// that are in no set.
    listed: Vec<NamedExpr>,
    /// Whether the columns of the grouping come before the projections.
    in_output: bool,
}

struct AggregateProjections {
    expressions: Vec<NamedExpr>,
    lateral_columns: Vec<Column>,
}

/// The expressions of a grouping, by which `grouping` and `grouping_id` read its grouping ID.
pub(super) struct GroupingColumns {
    /// The expressions in the order of the grouping as written, the order of Spark's bits.
    pub(super) written: Vec<Expr>,
    /// Those of the expressions that are in a grouping set, in the order of the bits of the grouping
    /// ID, the highest first.
    pub(super) bits: Vec<Expr>,
    pub(super) has_grouping_set: bool,
    /// Whether the grouping ID has an ordinal of equal grouping sets above its bits.
    pub(super) duplicate_sets: bool,
}

/// A map from a grouping expression to the column that materializes it.
type GroupingReplacements = Vec<(Expr, Expr)>;

/// The row count that [`PlanResolver::remove_empty_input_grand_totals`] adds to an aggregate.
const GROUP_INPUT_ROWS: &str = "__group_input_rows";

/// Whether Spark takes `function` for deterministic though it is volatile here.
/// Encryption draws an initialization vector where the query gives none, so
/// two calls of it return two values, and Spark accepts it in an aggregate
/// query all the same.
fn is_deterministic_in_spark(function: &ScalarUDF) -> bool {
    let function = function.inner();
    function.is::<SparkAESEncrypt>() || function.is::<SparkTryAESEncrypt>()
}

/// Returns the name of a volatile (non-deterministic) scalar expression found
/// in an aggregate context. Catches two Spark CheckAnalysis violations:
/// 1. Volatile scalar UDF used directly in aggregate projections (outside any aggregate fn)
/// 2. Volatile scalar UDF nested inside aggregate function arguments
fn find_volatile_in_aggregate_context(expr: &Expr) -> Option<String> {
    let mut found_name: Option<String> = None;
    let _ = expr.apply(|e| {
        if let Expr::ScalarFunction(f) = e
            && f.func.signature().volatility == Volatility::Volatile
            // This internal assertion is evaluation-sensitive, but does not
            // make the scalar subquery's value non-deterministic.
            && !f.func.inner().is::<ScalarSubqueryResult>()
            && !is_deterministic_in_spark(f.func.as_ref())
        {
            found_name = Some(f.func.name().to_string());
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found_name
}

/// The function of the time windows that `expr` explodes: the call of `window` or `session_window`.
fn time_window(expr: &Expr) -> Option<&ScalarUDF> {
    let Expr::ScalarFunction(explode) = expr else {
        return None;
    };
    match explode.args.as_slice() {
        [Expr::ScalarFunction(windows)] if explode.func.inner().is::<Explode>() => {
            let function = windows.func.inner();
            (function.is::<SparkWindowBuckets>() || function.is::<SparkSessionWindow>())
                .then_some(windows.func.as_ref())
        }
        _ => None,
    }
}

fn is_session_window(expr: &Expr) -> bool {
    time_window(expr).is_some_and(|function| function.inner().is::<SparkSessionWindow>())
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_aggregate(
        &self,
        aggregate: spec::Aggregate,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Aggregate {
            input,
            mut grouping,
            grouping_sets,
            aggregate: projections,
            having,
            with_grouping_expressions,
            is_pipe,
        } = aggregate;

        let input = self
            .resolve_query_plan_with_hidden_fields(*input, state)
            .await?;
        let key_count = grouping.len();
        // The listed expressions go through the same steps as the sets before them.
        let has_listed = grouping_sets.is_some();
        if let Some(sets) = grouping_sets {
            grouping.insert(0, spec::Expr::GroupingSets(sets));
        }
        let (grouping, projections) = if is_pipe {
            self.pipe_aggregate_keys(&input, grouping, projections, state)?
        } else {
            (grouping, projections)
        };
        let schema = input.schema();
        let mut scope = state.enter_aggregate_subquery_scope();
        let state = scope.state();

        // Resolve the projections, deferring any that reference a grouping output
        // until the grouping is materialized below.
        let ResolvedProjections {
            expressions: resolved_projections,
            deferred: deferred_projections,
            lateral_columns,
            schema: lateral_schema,
        } = self
            .resolve_projections_deferring(&projections, &input, state)
            .await?;

        let infer_grouping = match grouping.as_slice() {
            [spec::Expr::UnresolvedAttribute { name, .. }]
                if name.parts().len() == 1
                    && name.parts()[0].as_ref().eq_ignore_ascii_case("all") =>
            {
                let name = name.parts()[0].as_ref();
                let has_alias = self.config.group_by_aliases
                    && resolved_projections.iter().flatten().any(|projection| {
                        matches!(projection.name.as_slice(), [alias]
                            if self.merge_name_key(alias) == self.merge_name_key(name))
                    });
                !has_alias
                    && self
                        .resolve_column_candidates(schema, name, None, state)
                        .is_empty()
            }
            _ => false,
        };
        let grouping = if infer_grouping {
            let expanded = resolved_projections.iter().flatten().cloned().collect();
            let expanded = if lateral_columns.is_empty() {
                self.rewrite_wildcard(input.clone(), expanded, state)?.1
            } else {
                expanded
            };
            let mut aggregate_aliases = std::collections::HashSet::new();
            expanded
                .into_iter()
                .enumerate()
                .filter_map(|(index, named)| {
                    let aggregate = !find_aggregate_exprs(std::slice::from_ref(&named.expr))
                        .is_empty()
                        || named
                            .expr
                            .column_refs()
                            .iter()
                            .any(|column| aggregate_aliases.contains(*column));
                    if aggregate {
                        if let Some(column) = lateral_columns.get(index) {
                            aggregate_aliases.insert(column.clone());
                        }
                        None
                    } else {
                        Some(named)
                    }
                })
                .collect()
        } else {
            let projections = resolved_projections.iter().flatten().cloned().collect();
            let mut scope = state.enter_aggregate_scope(AggregateState::Grouping { projections });
            let state = scope.state();
            self.resolve_named_expressions(grouping, &lateral_schema, state)
                .await?
        };

        // Expand a generator (e.g. window's `explode`) in the grouping into a named
        // column; a no-op for ordinary aggregates.
        let (input, grouping, generator_replacements) =
            self.expand_grouping_generators(input, grouping, state)?;
        let schema = input.schema();
        for group in &grouping {
            let keys = match &group.expr {
                Expr::GroupingSet(set) => Self::grouping_set_columns(set),
                key => vec![key],
            };
            for key in keys {
                check_grouping_key(key, schema)?;
            }
        }

        // Resolve the deferred projections (grouping columns are now in scope) and
        // inline any re-used generator expressions.
        let projections = self
            .finish_projections(
                resolved_projections,
                deferred_projections,
                &generator_replacements,
                schema,
                state,
            )
            .await?;

        let (input, projections) = if lateral_columns.is_empty() {
            self.rewrite_wildcard(input, projections, state)?
        } else {
            (input, projections)
        };
        if is_pipe {
            Self::check_pipe_aggregates(projections.get(key_count..).unwrap_or_default())?;
        }
        let grouping = if infer_grouping || is_pipe {
            grouping
        } else {
            self.resolve_grouping_positions(grouping, &projections)?
        };
        let (input, projections, grouping, lateral_replacements) =
            self.prepare_lateral_grouping(input, projections, grouping, &lateral_columns, state)?;
        let (input, projections, grouping) =
            self.prepare_aggregate_input(input, projections, grouping, state)?;
        let schema = input.schema();

        let having = {
            let mut having_schema = schema.as_ref().clone();
            having_schema.merge(&lateral_schema);
            let having_schema = Arc::new(having_schema);
            let mut scope = state.enter_aggregate_scope(AggregateState::Having {
                projections: projections.clone(),
                grouping: grouping.clone(),
            });
            let state = scope.state();
            match having {
                Some(having) => {
                    let having = self
                        .resolve_expression(having, &having_schema, state)
                        .await?;
                    // Unlike in WHERE, a condition of another type is cast.
                    let having = match having.get_type(&having_schema) {
                        Ok(data_type) if data_type != DataType::Boolean => {
                            let mode = SparkCastMode::new(self.config.ansi_mode);
                            SparkCast::cast(having, &data_type, &DataType::Boolean, mode)?
                        }
                        _ => having,
                    };
                    Some(Self::replace_grouping_expressions(
                        Self::replace_grouping_expressions(having, &lateral_replacements)?,
                        &generator_replacements,
                    )?)
                }
                None => None,
            }
        };

        let session = generator_replacements
            .iter()
            .find(|(generator, _)| is_session_window(generator))
            .map(|(_, column)| column);
        let input = match session {
            Some(Expr::Column(session)) => {
                Self::merge_session_windows(input, &grouping, session, state)?
            }
            _ => input,
        };
        let (input, replacements) =
            Self::materialize_grouping_input_file_metadata(input, &grouping, state)?;
        let rewrite = |named: NamedExpr| -> PlanResult<NamedExpr> {
            Ok(NamedExpr {
                expr: Self::replace_grouping_expressions(named.expr, &replacements)?,
                ..named
            })
        };
        let mut grouping = grouping
            .into_iter()
            .map(rewrite)
            .collect::<PlanResult<Vec<_>>>()?;
        let projections = projections
            .into_iter()
            .map(rewrite)
            .collect::<PlanResult<Vec<_>>>()?;
        let having = having
            .map(|expr| Self::replace_grouping_expressions(expr, &replacements))
            .transpose()?;

        // Grouping keys now reference input columns; other volatile calls remain invalid.
        for proj in &projections {
            if let Some(name) = find_volatile_in_aggregate_context(&proj.expr) {
                return Err(PlanError::AnalysisError(format!(
                    "Non-deterministic expression {name} should not appear in an aggregate query",
                )));
            }
        }

        self.rewrite_prepared_aggregate(
            input,
            AggregateProjections {
                expressions: projections,
                lateral_columns,
            },
            AggregateGrouping {
                listed: if has_listed {
                    grouping.split_off(1)
                } else {
                    vec![]
                },
                expressions: grouping,
                in_output: with_grouping_expressions,
            },
            having,
            state,
        )
    }

    /// The grouping expressions of a `|> AGGREGATE` and its columns, of which they are the first. A
    /// number is the position of a column of the input, unless it has an alias.
    fn pipe_aggregate_keys(
        &self,
        input: &LogicalPlan,
        mut grouping: Vec<spec::Expr>,
        mut projections: Vec<spec::Expr>,
        state: &PlanResolverState,
    ) -> PlanResult<(Vec<spec::Expr>, Vec<spec::Expr>)> {
        let unsupported = |case: &str| {
            PlanError::unsupported(format!(
                "[UNSUPPORTED_FEATURE.PIPE_OPERATOR_AGGREGATE_UNSUPPORTED_CASE] The SQL pipe operator syntax with aggregation (using |> AGGREGATE) does not support {case}."
            ))
        };
        let only_key = grouping.len() == 1;
        let columns = input
            .schema()
            .fields()
            .iter()
            .map(|field| state.get_field_info(field.name()))
            .filter(|field| !field.as_ref().is_ok_and(|field| field.is_hidden()))
            .map(|field| Ok(field?.name().to_string()))
            .collect::<PlanResult<Vec<_>>>()?;
        for (key, projection) in grouping.iter_mut().zip(&mut projections) {
            match key {
                spec::Expr::UnresolvedAttribute { name, .. }
                    if only_key
                        && matches!(name.parts(), [name] if name.as_ref().eq_ignore_ascii_case("all")) =>
                {
                    return Err(unsupported("GROUP BY ALL"));
                }
                spec::Expr::Rollup(_) => return Err(unsupported("GROUP BY ROLLUP")),
                spec::Expr::Cube(_) => return Err(unsupported("GROUP BY CUBE")),
                spec::Expr::GroupingSets(_) => return Err(unsupported("GROUPING SETS")),
                spec::Expr::Literal(spec::Literal::Int32 {
                    value: Some(position),
                }) if self.config.group_by_ordinal
                    && !matches!(projection, spec::Expr::Alias { .. }) =>
                {
                    let position = *position;
                    let name = usize::try_from(position)
                        .ok()
                        .and_then(|position| columns.get(position.checked_sub(1)?))
                        .ok_or_else(|| {
                            PlanError::AnalysisError(format!(
                                "[GROUP_BY_POS_OUT_OF_RANGE] GROUP BY position {position} is not in select list (valid range is [1, {}]).",
                                columns.len()
                            ))
                        })?;
                    let column = spec::Expr::UnresolvedAttribute {
                        name: spec::ObjectName::bare(name.as_str()),
                        plan_id: None,
                        is_metadata_column: false,
                    };
                    *projection = column.clone();
                    *key = column;
                }
                _ => {}
            }
        }
        Ok((grouping, projections))
    }

    /// Fails for an expression of `|> AGGREGATE` with no aggregate function, or with a window.
    fn check_pipe_aggregates(projections: &[NamedExpr]) -> PlanResult<()> {
        for NamedExpr { name, expr, .. } in projections {
            let name = name.join(", ");
            if expr.exists(|expr| Ok(matches!(expr, Expr::WindowFunction(_))))? {
                return Err(PlanError::unsupported(format!(
                    "[UNSUPPORTED_FEATURE.PIPE_OPERATOR_AGGREGATE_UNSUPPORTED_CASE] The SQL pipe operator syntax with aggregation (using |> AGGREGATE) does not support window functions; please update the query to move the window functions to a subsequent |> SELECT operator instead: {name}."
                )));
            }
            if find_aggregate_exprs(std::slice::from_ref(expr)).is_empty() {
                return Err(PlanError::AnalysisError(format!(
                    "[PIPE_OPERATOR_AGGREGATE_EXPRESSION_CONTAINS_NO_AGGREGATE_FUNCTION] Non-grouping expression {name} is provided as an argument to the |> AGGREGATE pipe operator but does not contain any aggregate function; please update it to include an aggregate function and then retry the query again."
                )));
            }
        }
        Ok(())
    }

    /// `exprs` with each integer literal in place of a grouping expression, also one of a
    /// grouping set, replaced by the projection at that position. It is grouped by without its
    /// alias, so that the expressions that read the same columns find it.
    fn resolve_grouping_positions(
        &self,
        exprs: Vec<NamedExpr>,
        projections: &[NamedExpr],
    ) -> PlanResult<Vec<NamedExpr>> {
        if !self.config.group_by_ordinal {
            return Ok(exprs);
        }
        let projection_at = |expr: &Expr| -> PlanResult<Option<&NamedExpr>> {
            let position = match expr {
                Expr::Literal(ScalarValue::Int32(Some(position)), _) => i64::from(*position),
                Expr::Literal(ScalarValue::Int64(Some(position)), _) => *position,
                _ => return Ok(None),
            };
            usize::try_from(position)
                .ok()
                .and_then(|position| projections.get(position.checked_sub(1)?))
                .map(Some)
                .ok_or_else(|| position_out_of_range("GROUP_BY", position, projections.len()))
        };
        exprs
            .into_iter()
            .map(|named| {
                let Expr::GroupingSet(set) = &named.expr else {
                    return Ok(match projection_at(&named.expr)? {
                        Some(projection) => NamedExpr {
                            expr: projection.expr.clone().unalias(),
                            ..projection.clone()
                        },
                        None => named,
                    });
                };
                let mut projected = HashMap::new();
                let mut names = HashMap::new();
                for (expr, name) in Self::grouping_set_columns(set).into_iter().zip(&named.name) {
                    if let Some(projection) = projection_at(expr)? {
                        let grouped = projection.expr.clone().unalias();
                        projected.insert(expr.clone(), grouped.clone());
                        names.insert(grouped, projection.name.clone().one()?);
                    } else {
                        names.insert(expr.clone(), name.clone());
                    }
                }
                if projected.is_empty() {
                    return Ok(named);
                }
                let expr = named
                    .expr
                    .map_children(|expr| {
                        Ok(match projected.get(&expr) {
                            Some(projection) => Transformed::yes(projection.clone()),
                            None => Transformed::no(expr),
                        })
                    })
                    .data()?;
                let name = match &expr {
                    Expr::GroupingSet(set) => Self::grouping_set_columns(set)
                        .into_iter()
                        .filter_map(|expr| names.get(expr).cloned())
                        .collect(),
                    _ => named.name,
                };
                Ok(NamedExpr {
                    name,
                    expr,
                    metadata: named.metadata,
                    written: None,
                })
            })
            .collect()
    }

    /// The expressions that the names of a [`NamedExpr`] of grouping sets are for.
    fn grouping_set_columns(set: &GroupingSet) -> Vec<&Expr> {
        match set {
            GroupingSet::Rollup(exprs) | GroupingSet::Cube(exprs) => exprs.iter().collect(),
            GroupingSet::GroupingSets(_) => set.distinct_expr(),
        }
    }

    pub(super) fn rewrite_aggregate(
        &self,
        input: LogicalPlan,
        projections: Vec<NamedExpr>,
        grouping: Vec<NamedExpr>,
        having: Option<Expr>,
        with_grouping_expressions: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let grouping = self.resolve_grouping_positions(grouping, &projections)?;
        let (input, projections, grouping) =
            self.prepare_aggregate_input(input, projections, grouping, state)?;
        self.rewrite_prepared_aggregate(
            input,
            AggregateProjections {
                expressions: projections,
                lateral_columns: vec![],
            },
            AggregateGrouping {
                expressions: grouping,
                listed: vec![],
                in_output: with_grouping_expressions,
            },
            having,
            state,
        )
    }

    /// Materialize aliases needed by grouping keys on the input, keeping their
    /// dependency graph as columns instead of recursively expanding expressions.
    fn prepare_lateral_grouping(
        &self,
        input: LogicalPlan,
        projections: Vec<NamedExpr>,
        grouping: Vec<NamedExpr>,
        columns: &[Column],
        state: &mut PlanResolverState,
    ) -> PlanResult<(
        LogicalPlan,
        Vec<NamedExpr>,
        Vec<NamedExpr>,
        GroupingReplacements,
    )> {
        let mut required = grouping
            .iter()
            .flat_map(|named| named.expr.column_refs().into_iter().cloned())
            .collect::<std::collections::HashSet<_>>();
        for (column, named) in columns.iter().zip(&projections).rev() {
            if required.contains(column) {
                required.extend(named.expr.column_refs().into_iter().cloned());
            }
        }
        let mut expressions = vec![];
        let mut fields = vec![];
        let mut replacements = vec![];
        for (column, named) in columns.iter().zip(&projections) {
            if !required.contains(column) {
                continue;
            }
            if !find_aggregate_exprs(std::slice::from_ref(&named.expr)).is_empty() {
                return Err(aggregate_in_group_by(named));
            }
            let value = Expr::Column(column.clone());
            replacements.push((named.expr.clone(), value.clone()));
            replacements.push((named.expr.clone().unalias(), value));
            expressions.push(named.clone());
            fields.push(column.clone());
        }
        if expressions.is_empty() {
            return Ok((input, projections, grouping, vec![]));
        }
        let (input, _) = self.materialize_lateral_expressions(input, expressions, fields, state)?;
        let replace = |named: NamedExpr| -> PlanResult<NamedExpr> {
            Ok(NamedExpr {
                expr: Self::replace_grouping_expressions(named.expr, &replacements)?,
                ..named
            })
        };
        let original_grouping = grouping;
        let grouping = original_grouping
            .iter()
            .cloned()
            .map(replace)
            .collect::<PlanResult<Vec<_>>>()?;
        // Only replace actual grouping keys in the output. Intermediate aliases
        // still need to be computed from grouped values above the aggregate.
        let replacements = original_grouping
            .iter()
            .zip(&grouping)
            .flat_map(|(original, grouped)| {
                [
                    (original.expr.clone(), grouped.expr.clone()),
                    (
                        original.expr.clone().unalias(),
                        grouped.expr.clone().unalias(),
                    ),
                ]
            })
            .collect::<Vec<_>>();
        let projections = projections
            .into_iter()
            .map(|named| {
                Ok(NamedExpr {
                    expr: Self::replace_grouping_expressions(named.expr, &replacements)?,
                    ..named
                })
            })
            .collect::<PlanResult<_>>()?;
        Ok((input, projections, grouping, replacements))
    }

    fn prepare_aggregate_input(
        &self,
        input: LogicalPlan,
        projections: Vec<NamedExpr>,
        grouping: Vec<NamedExpr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<(LogicalPlan, Vec<NamedExpr>, Vec<NamedExpr>)> {
        // Spark materializes non-deterministic grouping keys before CheckAnalysis,
        // and reuses those values wherever the grouping expressions occur.
        let mut partition_expressions = vec![];
        for group in &grouping {
            group.expr.apply(|expr| {
                if let Expr::ScalarFunction(function) = expr
                    && (function.func.inner().is::<SparkMonotonicallyIncreasingId>()
                        || function.func.inner().is::<SparkPartitionId>())
                    && !partition_expressions.contains(expr)
                {
                    partition_expressions.push(expr.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        let (input, columns) =
            self.rewrite_partition_expressions(input, partition_expressions.clone(), state)?;
        let replacements = partition_expressions
            .into_iter()
            .zip(columns.into_iter().map(Expr::unalias))
            .collect::<Vec<_>>();
        let replace = |named: NamedExpr| -> PlanResult<NamedExpr> {
            Ok(NamedExpr {
                expr: Self::replace_grouping_expressions(named.expr, &replacements)?,
                ..named
            })
        };
        let grouping = grouping
            .into_iter()
            .map(replace)
            .collect::<PlanResult<Vec<_>>>()?;
        let projections = projections
            .into_iter()
            .map(replace)
            .collect::<PlanResult<Vec<_>>>()?;
        Ok((input, projections, grouping))
    }

    fn rewrite_prepared_aggregate(
        &self,
        input: LogicalPlan,
        projections: AggregateProjections,
        grouping: AggregateGrouping,
        having: Option<Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let AggregateProjections {
            expressions: projections,
            mut lateral_columns,
        } = projections;
        let AggregateGrouping {
            expressions: grouping,
            listed,
            in_output,
        } = grouping;
        for named in &grouping {
            if !find_aggregate_exprs(std::slice::from_ref(&named.expr)).is_empty() {
                return Err(aggregate_in_group_by(named));
            }
        }
        let group_exprs = grouping.iter().map(|x| x.expr.clone()).collect::<Vec<_>>();
        let has_grouping_set = Self::has_grouping_set(&group_exprs);
        let grouped = Self::distinct_grouping_expressions_from_exprs(&group_exprs);
        // The listed expressions come first, and then those that only a set has.
        let written = Self::without_repeats(listed.iter().map(|x| &x.expr).chain(&grouped));
        let group_exprs = Self::expand_grouping_sets(group_exprs)?;
        let duplicate_sets = has_grouping_set
            && Self::correlation_keeps_grouping(&input, &group_exprs)?
            && !having
                .as_ref()
                .is_some_and(Self::compares_grouping_with_outer)
            && !projections
                .iter()
                .any(|x| Self::compares_grouping_with_outer(&x.expr))
            && Self::has_duplicate_grouping_sets(&group_exprs)?;
        let columns = GroupingColumns {
            bits: Self::distinct_grouping_expressions_from_exprs(&group_exprs),
            written,
            has_grouping_set,
            duplicate_sets,
        };
        if has_grouping_set {
            state.set_written_grouping(group_exprs.clone(), columns.written.clone());
        }
        let projections = projections
            .into_iter()
            .map(|x| Self::rewrite_grouping_functions(x, &columns))
            .collect::<PlanResult<Vec<_>>>()?;
        let having = having
            .map(|having| Self::rewrite_grouping_expr(having, &columns))
            .transpose()?;
        let absent = columns.written.iter().filter(|x| !grouped.contains(x));
        let absent = absent
            .map(|x| {
                let null = ScalarValue::try_from(&x.get_type(input.schema())?)?;
                Ok((x.clone(), Expr::Literal(null, None)))
            })
            .collect::<PlanResult<GroupingReplacements>>()?;
        let null_absent = |named: NamedExpr| -> PlanResult<NamedExpr> {
            Ok(NamedExpr {
                expr: Self::null_absent_keys(named.expr, &grouped, &absent)?,
                ..named
            })
        };
        let projections = projections
            .into_iter()
            .map(null_absent)
            .collect::<PlanResult<Vec<_>>>()?;
        let listed = listed
            .into_iter()
            .map(null_absent)
            .collect::<PlanResult<Vec<_>>>()?;
        let having = having
            .map(|having| Self::null_absent_keys(having, &grouped, &absent))
            .transpose()?;
        let mut aggregate_candidates = projections
            .iter()
            .map(|x| x.expr.clone())
            .collect::<Vec<_>>();
        if let Some(having) = having.as_ref() {
            aggregate_candidates.push(having.clone());
        }
        aggregate_candidates.extend(Self::outer_aggregates(
            &aggregate_candidates,
            input.schema(),
        )?);
        let aggregate_exprs = find_aggregate_exprs(&aggregate_candidates);
        for aggregate in &aggregate_exprs {
            check_aggregate_arguments(aggregate)?;
        }
        let without_keys = group_exprs.is_empty();
        let (mut named_aggregate_exprs, renamed) =
            Self::name_aggregates_apart(&aggregate_exprs, state);
        if group_exprs.is_empty() && named_aggregate_exprs.is_empty() {
            // `HAVING` alone makes one group of all rows, for which the aggregate needs a function.
            let name = state.register_field_name("");
            named_aggregate_exprs.push(count::count(lit(1_i64)).alias(name));
        }
        let plan = LogicalPlanBuilder::from(input)
            .aggregate(group_exprs, named_aggregate_exprs)?
            .build()?;
        let (grouping_exprs, aggregate_or_grouping_exprs) = {
            let mut grouping_exprs = vec![];
            let mut aggregate_or_grouping_exprs = aggregate_exprs;
            for expr in grouping {
                let NamedExpr {
                    name,
                    expr,
                    metadata,
                    ..
                } = expr;
                let exprs = match expr {
                    Expr::GroupingSet(g) => g.distinct_expr().into_iter().cloned().collect(),
                    expr => vec![expr],
                };
                if name.len() != exprs.len() {
                    return Err(PlanError::internal(format!(
                        "group-by name count does not match expression count: {name:?} {exprs:?}",
                    )));
                }
                grouping_exprs.extend(exprs.iter().zip(name).map(|(expr, name)| NamedExpr {
                    name: vec![name],
                    expr: expr.clone(),
                    metadata: metadata.clone(),
                    written: None,
                }));
                aggregate_or_grouping_exprs.extend(exprs);
            }
            (grouping_exprs, aggregate_or_grouping_exprs)
        };
        let grouping_exprs = if listed.is_empty() {
            grouping_exprs
        } else {
            listed
        };
        let projections = if in_output {
            if !lateral_columns.is_empty() {
                let mut columns = grouping_exprs
                    .iter()
                    .map(|_| Column::new_unqualified(state.register_field_name("")))
                    .collect::<Vec<_>>();
                columns.extend(lateral_columns);
                lateral_columns = columns;
            }
            grouping_exprs.into_iter().chain(projections).collect()
        } else {
            projections
        };
        let projections = projections
            .into_iter()
            .map(|x| {
                let NamedExpr {
                    name,
                    expr,
                    metadata,
                    ..
                } = x;
                let expr = Self::rename_aggregates(expr, &renamed)?;
                let expr = Self::rebase_expression(expr, &aggregate_or_grouping_exprs, &plan)?;
                let expr = Self::rebase_outer_aggregates(expr, &renamed, &plan)?;
                check_grouped(&expr, plan.schema(), &lateral_columns, without_keys, state)?;
                Ok(NamedExpr {
                    name,
                    expr,
                    metadata,
                    written: None,
                })
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let (plan, projections) = if lateral_columns.is_empty() {
            (plan, projections)
        } else {
            self.materialize_lateral_expressions(plan, projections, lateral_columns, state)?
        };
        let plan = match having {
            Some(having) => {
                let (plan, having) =
                    self.rewrite_partition_expressions(plan, vec![having], state)?;
                let having = Self::rename_aggregates(having.one()?, &renamed)?;
                let having = Self::rebase_expression(having, &aggregate_or_grouping_exprs, &plan)?;
                let having = Self::rebase_outer_aggregates(having, &renamed, &plan)?;
                for column in having.column_refs() {
                    if !plan.schema().has_column(column) {
                        return Err(ungrouped_column(column, plan.schema()));
                    }
                }
                LogicalPlanBuilder::from(plan).having(having)?.build()?
            }
            None => plan,
        };
        let (plan, projections) =
            self.rewrite_projection::<MonotonicIdRewriter>(plan, projections, state)?;
        let (plan, projections) =
            self.rewrite_projection::<SparkPartitionIdRewriter>(plan, projections, state)?;
        let (plan, projections) =
            self.rewrite_projection::<ExplodeRewriter>(plan, projections, state)?;
        let projections = self.rewrite_multi_expr(projections)?;
        let (plan, projections) = self.rewrite_window_projection(plan, projections, state)?;
        let (plan, projections) =
            self.rewrite_projection::<ExistsRewriter>(plan, projections, state)?;
        let projections = projections
            .into_iter()
            .map(|x| {
                let NamedExpr { name, expr, .. } = x;
                let name = name.one()?;
                // A key that is a column of the input stays that column, but for grouping sets,
                // in which it can be NULL.
                let field = match &expr {
                    Expr::Column(key)
                        if !has_grouping_set && state.get_field_info(&key.name).is_ok() =>
                    {
                        state.register_identity_field(name, &key.name)?
                    }
                    _ => state.register_field_name(name),
                };
                Ok(expr.alias(field))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(LogicalPlanBuilder::from(plan)
            .project(projections)?
            .build()?)
    }

    pub(crate) fn input_sort_ordering(input: &LogicalPlan) -> Option<Vec<SortExpr>> {
        Self::find_input_sort_ordering(input)?
            .into_iter()
            .map(|sort| {
                Some(SortExpr {
                    expr: normalize_col(sort.expr, input).ok()?,
                    asc: sort.asc,
                    nulls_first: sort.nulls_first,
                })
            })
            .collect()
    }

    pub(in crate::resolver) fn find_input_sort_ordering(
        input: &LogicalPlan,
    ) -> Option<Vec<SortExpr>> {
        match input {
            LogicalPlan::Sort(sort) => Some(sort.expr.clone()),
            LogicalPlan::SubqueryAlias(alias) => {
                let ordering = Self::find_input_sort_ordering(alias.input.as_ref())?;
                ordering
                    .into_iter()
                    .map(|sort| {
                        let expr = sort
                            .expr
                            .transform(|expr| match expr {
                                Expr::Column(mut column) => {
                                    column.relation = Some(alias.alias.clone());
                                    Ok(Transformed::yes(Expr::Column(column)))
                                }
                                expr => Ok(Transformed::no(expr)),
                            })
                            .data()
                            .ok()?;
                        Some(SortExpr { expr, ..sort })
                    })
                    .collect()
            }
            LogicalPlan::Filter(filter) => Self::find_input_sort_ordering(filter.input.as_ref()),
            LogicalPlan::Limit(limit) => Self::find_input_sort_ordering(limit.input.as_ref()),
            LogicalPlan::Projection(projection) => {
                let ordering = Self::find_input_sort_ordering(projection.input.as_ref())?;
                ordering
                    .into_iter()
                    .map(|sort| {
                        let expr = Self::remap_through_projection(sort.expr, projection)?;
                        Some(SortExpr { expr, ..sort })
                    })
                    .collect()
            }
            LogicalPlan::Window(window) => {
                let [Expr::WindowFunction(function)] = window.window_expr.as_slice() else {
                    return None;
                };
                let mut required = function
                    .params
                    .partition_by
                    .iter()
                    .cloned()
                    .map(|expr| SortExpr {
                        expr,
                        asc: true,
                        nulls_first: true,
                    })
                    .collect::<Vec<_>>();
                required.extend(function.params.order_by.clone());

                let child = Self::find_input_sort_ordering(window.input.as_ref());
                if required.is_empty() {
                    child
                } else {
                    match child {
                        Some(child) if child.starts_with(&required) => Some(child),
                        _ => Some(required),
                    }
                }
            }
            LogicalPlan::Unnest(unnest) => {
                let ordering = Self::find_input_sort_ordering(unnest.input.as_ref())?;
                let references_unnested_column = ordering.iter().any(|sort| {
                    sort.expr.column_refs().iter().any(|column| {
                        unnest
                            .input
                            .schema()
                            .maybe_index_of_column(column)
                            .is_none_or(|index| {
                                unnest
                                    .list_type_columns
                                    .iter()
                                    .any(|(unnested, _)| *unnested == index)
                                    || unnest.struct_type_columns.contains(&index)
                            })
                    })
                });
                (!references_unnested_column).then_some(ordering)
            }
            LogicalPlan::Extension(extension) => {
                let node = extension.node.as_any();
                if let Some(sort) = node.downcast_ref::<RequiredSortNode>() {
                    Some(sort.sort_expr().to_vec())
                } else if let Some(sort) = node.downcast_ref::<SortWithinPartitionsNode>() {
                    Some(sort.sort_expr().to_vec())
                } else if let Some(node) = node.downcast_ref::<MonotonicIdNode>() {
                    Self::find_input_sort_ordering(node.input().as_ref())
                } else if let Some(node) = node.downcast_ref::<SparkPartitionIdNode>() {
                    Self::find_input_sort_ordering(node.input().as_ref())
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    fn remap_through_projection(expr: Expr, projection: &Projection) -> Option<Expr> {
        let rewritten = expr
            .transform_down(|expr| {
                match projection
                    .expr
                    .iter()
                    .position(|projection| projection.clone().unalias() == expr)
                {
                    Some(index) => {
                        let (qualifier, field) = projection.schema.qualified_field(index);
                        Ok(Transformed::new(
                            Expr::from(Column::from((qualifier, field))),
                            true,
                            TreeNodeRecursion::Jump,
                        ))
                    }
                    None => Ok(Transformed::no(expr)),
                }
            })
            .data()
            .ok()?;
        let mut derivable = true;
        let _ = rewritten.apply(|expr| {
            if let Expr::Column(column) = expr
                && projection
                    .schema
                    .qualified_field_from_column(column)
                    .is_err()
            {
                derivable = false;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        derivable.then_some(rewritten)
    }

    pub(crate) fn is_order_irrelevant_udaf(
        udf: &AggregateUDF,
        args: &[Expr],
        schema: &DFSchemaRef,
    ) -> PlanResult<bool> {
        if udf == min_max::min_udaf().as_ref()
            || udf == min_max::max_udaf().as_ref()
            || udf == count::count_udaf().as_ref()
            || udf == bit_and_or_xor::bit_and_udaf().as_ref()
            || udf == bit_and_or_xor::bit_or_udaf().as_ref()
            || udf == bit_and_or_xor::bit_xor_udaf().as_ref()
            || udf == bool_and_or::bool_and_udaf().as_ref()
            || udf == bool_and_or::bool_or_udaf().as_ref()
        {
            return Ok(true);
        }

        if udf == sum::sum_udaf().as_ref()
            || udf.inner().is::<SparkAvg>()
            || udf.inner().is::<SparkTrySum>()
            || udf.inner().is::<TryAvgFunction>()
        {
            let Some(arg) = args.first() else {
                return Ok(false);
            };
            return Ok(!matches!(
                arg.get_type(schema.as_ref())?,
                DataType::Float16 | DataType::Float32 | DataType::Float64
            ));
        }

        Ok(false)
    }

    fn requires_input_order(
        aggregates: &[Expr],
        schema: &DFSchemaRef,
        has_grouping: bool,
    ) -> PlanResult<bool> {
        for aggregate in aggregates {
            let Expr::AggregateFunction(function) = aggregate else {
                return Ok(true);
            };
            let udf = function.func.as_ref();
            if !has_grouping && (udf == sum::sum_udaf().as_ref() || udf.inner().is::<SparkAvg>()) {
                continue;
            }
            if !Self::is_order_irrelevant_udaf(udf, &function.params.args, schema)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn preserve_order_sensitive_aggregate_sorts(
        plan: LogicalPlan,
    ) -> PlanResult<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                let LogicalPlan::Aggregate(mut aggregate) = plan else {
                    return Ok(Transformed::no(plan));
                };
                let aggregate_exprs = find_aggregate_exprs(&aggregate.aggr_expr);
                if !Self::requires_input_order(
                    &aggregate_exprs,
                    aggregate.input.schema(),
                    !aggregate.group_expr.is_empty(),
                )
                .map_err(|error| DataFusionError::External(Box::new(error)))?
                {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }

                let (input, found, _) = Self::require_input_sort_inner(Arc::unwrap_or_clone(
                    Arc::clone(&aggregate.input),
                ))
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
                if !found {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }
                aggregate.input = Arc::new(input);
                Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
            })
            .data()?)
    }

    /// `plan` with its aggregates over grouping sets returning no rows for an empty input, as in
    /// Spark: each keeps only the groups that count input rows, which drops the grand totals of
    /// empty grouping sets (`()`, and those ROLLUP and CUBE add).
    ///
    /// It runs on the resolved plan, since resolution expects each aggregate right below its
    /// projection.
    pub(crate) fn remove_empty_input_grand_totals(plan: LogicalPlan) -> PlanResult<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                let LogicalPlan::Aggregate(aggregate) = plan else {
                    return Ok(Transformed::no(plan));
                };
                if !Self::has_empty_grouping_set(&aggregate.group_expr)
                    || aggregate
                        .schema
                        .has_column_with_unqualified_name(GROUP_INPUT_ROWS)
                {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }
                let output = aggregate
                    .schema
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect::<Vec<_>>();
                let Aggregate {
                    input,
                    group_expr,
                    mut aggr_expr,
                    ..
                } = aggregate;
                aggr_expr.push(count::count(lit(1_i64)).alias(GROUP_INPUT_ROWS));
                let plan = LogicalPlanBuilder::from(LogicalPlan::Aggregate(Aggregate::try_new(
                    input, group_expr, aggr_expr,
                )?))
                .filter(col(GROUP_INPUT_ROWS).gt(lit(0_i64)))?
                .project(output)?
                .build()?;
                Ok(Transformed::yes(plan))
            })
            .data()?)
    }

    /// Whether the grouping of an aggregate has an empty grouping set. An aggregate holds at
    /// most one grouping set expression (see [`Aggregate::try_new`]).
    fn has_empty_grouping_set(group_expr: &[Expr]) -> bool {
        match group_expr {
            [Expr::GroupingSet(GroupingSet::Rollup(_) | GroupingSet::Cube(_))] => true,
            [Expr::GroupingSet(GroupingSet::GroupingSets(sets))] => sets.iter().any(Vec::is_empty),
            _ => false,
        }
    }

    pub(crate) fn require_input_sort_inner(
        plan: LogicalPlan,
    ) -> PlanResult<(LogicalPlan, bool, bool)> {
        match plan {
            LogicalPlan::Sort(sort) => Ok((
                LogicalPlan::Extension(Extension {
                    node: Arc::new(RequiredSortNode::new(
                        sort.input, sort.expr, sort.fetch, false,
                    )),
                }),
                true,
                true,
            )),
            LogicalPlan::Limit(mut limit) => {
                let fetch = match (limit.get_skip_type()?, limit.get_fetch_type()?) {
                    (SkipType::Literal(skip), FetchType::Literal(Some(fetch))) => Some(
                        skip.checked_add(fetch)
                            .ok_or_else(|| PlanError::invalid("LIMIT + OFFSET overflow"))?,
                    ),
                    _ => None,
                };
                let input = Arc::unwrap_or_clone(std::mem::replace(
                    &mut limit.input,
                    Arc::new(LogicalPlan::default()),
                ));
                let (input, found, global) = match fetch {
                    Some(fetch) => Self::require_input_sort_with_fetch(input, fetch)?,
                    None => Self::require_input_sort_inner(input)?,
                };
                limit.input = Arc::new(input);
                Ok((LogicalPlan::Limit(limit), found, global))
            }
            LogicalPlan::Extension(extension) => {
                if let Some(sort) = extension.node.as_any().downcast_ref::<RequiredSortNode>() {
                    let global = !sort.preserve_partitioning();
                    return Ok((LogicalPlan::Extension(extension), true, global));
                }
                if let Some(sort) = extension
                    .node
                    .as_any()
                    .downcast_ref::<SortWithinPartitionsNode>()
                {
                    return Ok((
                        LogicalPlan::Extension(Extension {
                            node: Arc::new(RequiredSortNode::new(
                                Arc::clone(sort.input()),
                                sort.sort_expr().to_vec(),
                                sort.fetch(),
                                true,
                            )),
                        }),
                        true,
                        false,
                    ));
                }
                if !extension.node.as_any().is::<MonotonicIdNode>()
                    && !extension.node.as_any().is::<SparkPartitionIdNode>()
                {
                    return Ok((LogicalPlan::Extension(extension), false, false));
                }

                let plan = LogicalPlan::Extension(extension);
                let expressions = plan.expressions();
                let child = plan.inputs().one()?.clone();
                let (child, found, global) = Self::require_input_sort_inner(child)?;
                if found {
                    Ok((plan.with_new_exprs(expressions, vec![child])?, true, global))
                } else {
                    Ok((plan, false, false))
                }
            }
            plan => {
                let transparent = matches!(
                    plan,
                    LogicalPlan::SubqueryAlias(_)
                        | LogicalPlan::Projection(_)
                        | LogicalPlan::Filter(_)
                        | LogicalPlan::Window(_)
                        | LogicalPlan::Unnest(_)
                );
                if !transparent {
                    return Ok((plan, false, false));
                }

                // Unnest's with_new_exprs requires no expressions and rebuilds from its own exec_columns.
                let expressions = if matches!(&plan, LogicalPlan::Unnest(_)) {
                    vec![]
                } else {
                    plan.expressions()
                };
                let child = plan.inputs().one()?.clone();
                let (child, found, global) = Self::require_input_sort_inner(child)?;
                if found {
                    Ok((plan.with_new_exprs(expressions, vec![child])?, true, global))
                } else {
                    Ok((plan, false, false))
                }
            }
        }
    }

    fn require_input_sort_with_fetch(
        plan: LogicalPlan,
        fetch: usize,
    ) -> PlanResult<(LogicalPlan, bool, bool)> {
        match plan {
            LogicalPlan::Sort(sort) => Ok((
                LogicalPlan::Extension(Extension {
                    node: Arc::new(RequiredSortNode::new(
                        sort.input,
                        sort.expr,
                        Some(sort.fetch.map_or(fetch, |old| old.min(fetch))),
                        false,
                    )),
                }),
                true,
                true,
            )),
            plan => {
                if !matches!(
                    plan,
                    LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_)
                ) {
                    return Self::require_input_sort_inner(plan);
                }

                let expressions = plan.expressions();
                let child = plan.inputs().one()?.clone();
                let (child, found, global) = Self::require_input_sort_with_fetch(child, fetch)?;
                if found {
                    Ok((plan.with_new_exprs(expressions, vec![child])?, true, global))
                } else {
                    Ok((plan, false, false))
                }
            }
        }
    }

    pub(super) fn has_grouping_set(grouping: &[Expr]) -> bool {
        grouping.iter().any(|x| matches!(x, Expr::GroupingSet(_)))
    }

    /// The expressions of a grouping, each once, in the order they first appear in.
    pub(super) fn distinct_grouping_expressions_from_exprs(grouping: &[Expr]) -> Vec<Expr> {
        Self::without_repeats(grouping.iter().flat_map(|x| match x {
            Expr::GroupingSet(g) => g.distinct_expr(),
            expr => vec![expr],
        }))
    }

    fn without_repeats<'a>(exprs: impl IntoIterator<Item = &'a Expr>) -> Vec<Expr> {
        let mut seen = HashSet::new();
        exprs
            .into_iter()
            .filter(|expr| seen.insert(*expr))
            .cloned()
            .collect()
    }

    /// The one expression that DataFusion makes of grouping sets and the other items of a
    /// grouping. A ROLLUP or CUBE that repeats an expression, which DataFusion does not take, is
    /// written out as grouping sets that hold it once.
    fn expand_grouping_sets(group_exprs: Vec<Expr>) -> PlanResult<Vec<Expr>> {
        let repeats = |exprs: &[Expr]| Self::without_repeats(exprs).len() < exprs.len();
        let sets = match group_exprs.as_slice() {
            [Expr::GroupingSet(GroupingSet::Rollup(exprs))] if repeats(exprs) => (0..=exprs.len())
                .map(|size| Self::without_repeats(&exprs[..size]))
                .collect(),
            // DataFusion reports a CUBE with too many sets.
            [Expr::GroupingSet(GroupingSet::Cube(exprs))]
                if repeats(exprs) && exprs.len() <= 16 =>
            {
                (0..1_usize << exprs.len())
                    .map(|set| {
                        let exprs = exprs.iter().enumerate();
                        let chosen = exprs.filter(|(index, _)| set & (1 << index) != 0);
                        Self::without_repeats(chosen.map(|(_, expr)| expr))
                    })
                    .collect()
            }
            _ => return Ok(enumerate_grouping_sets(group_exprs)?),
        };
        Ok(vec![Expr::GroupingSet(GroupingSet::GroupingSets(sets))])
    }

    /// Resolve each projection once, deferring only expressions that need the
    /// grouping output to be materialized before their names can resolve.
    async fn resolve_projections_deferring(
        &self,
        projections: &[spec::Expr],
        input: &LogicalPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<ResolvedProjections> {
        let resolved = self
            .resolve_lateral_expressions(projections.to_vec(), input, true, state)
            .await?;
        Ok(ResolvedProjections {
            expressions: resolved.expressions,
            deferred: resolved.deferred,
            lateral_columns: resolved.columns,
            schema: resolved.schema,
        })
    }

    /// Resolves the deferred projections (the grouping columns are now in scope) and
    /// inlines re-used generator expressions, producing the final projection list.
    async fn finish_projections(
        &self,
        mut resolved: Vec<Option<NamedExpr>>,
        deferred: Vec<(usize, spec::Expr)>,
        generator_replacements: &[(Expr, Expr)],
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<NamedExpr>> {
        for (index, projection) in deferred {
            resolved[index] = Some(
                self.resolve_named_expression(projection, schema, state)
                    .await?,
            );
        }
        resolved
            .into_iter()
            .enumerate()
            .map(|(index, named)| {
                let NamedExpr {
                    name,
                    expr,
                    metadata,
                    ..
                } = named.ok_or_else(|| {
                    PlanError::internal(format!("projection {index} was not resolved"))
                })?;
                Ok(NamedExpr {
                    name,
                    expr: Self::replace_grouping_expressions(expr, generator_replacements)?,
                    metadata,
                    written: None,
                })
            })
            .collect()
    }

    /// `expr` with NULL for the grouping expressions that are in no grouping set, except where an
    /// aggregate function reads them.
    fn null_absent_keys(
        expr: Expr,
        grouped: &[Expr],
        absent: &GroupingReplacements,
    ) -> PlanResult<Expr> {
        if absent.is_empty() {
            return Ok(expr);
        }
        Ok(expr
            .transform_down(|expr| {
                if matches!(expr, Expr::AggregateFunction(_)) || grouped.contains(&expr) {
                    return Ok(Transformed::new(expr, false, TreeNodeRecursion::Jump));
                }
                Ok(match absent.iter().find(|(key, _)| *key == expr) {
                    Some((_, null)) => {
                        Transformed::new(null.clone(), true, TreeNodeRecursion::Jump)
                    }
                    None => Transformed::no(expr),
                })
            })
            .data()?)
    }

    fn rewrite_grouping_functions(
        named_expr: NamedExpr,
        columns: &GroupingColumns,
    ) -> PlanResult<NamedExpr> {
        let NamedExpr {
            name,
            expr,
            metadata,
            ..
        } = named_expr;
        Ok(NamedExpr {
            name,
            expr: Self::rewrite_grouping_expr(expr, columns)?,
            metadata,
            written: None,
        })
    }

    pub(super) fn rewrite_grouping_expr(expr: Expr, columns: &GroupingColumns) -> PlanResult<Expr> {
        Ok(expr
            .transform_down(|expr| {
                if let Expr::AggregateFunction(function) = expr {
                    match function.func.name() {
                        "grouping" => Ok(Transformed::yes(Self::grouping_on_grouping_id(
                            function, columns,
                        )?)),
                        "grouping_id" => Ok(Transformed::yes(Self::grouping_id_on_grouping_id(
                            function, columns,
                        )?)),
                        _ => Ok(Transformed::no(Expr::AggregateFunction(function))),
                    }
                } else {
                    Ok(Transformed::no(expr))
                }
            })
            .data()?)
    }

    fn grouping_id_column() -> Expr {
        Expr::Column(Column::from(Aggregate::INTERNAL_GROUPING_ID))
    }

    fn grouping_bitmask_literal(value: u64, grouping_expr_count: usize) -> Expr {
        let value = if grouping_expr_count <= 8 {
            ScalarValue::UInt8(Some(value as u8))
        } else if grouping_expr_count <= 16 {
            ScalarValue::UInt16(Some(value as u16))
        } else if grouping_expr_count <= 32 {
            ScalarValue::UInt32(Some(value as u32))
        } else {
            ScalarValue::UInt64(Some(value))
        };
        Expr::Literal(value, None)
    }

    fn format_grouping_exprs(exprs: &[Expr]) -> String {
        exprs
            .iter()
            .map(|expr| expr.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn reject_grouping_clause(
        function: &datafusion_expr::expr::AggregateFunction,
    ) -> DataFusionResult<()> {
        if function.params.distinct
            || function.params.filter.is_some()
            || !function.params.order_by.is_empty()
            || function.params.null_treatment.is_some()
        {
            Err(DataFusionError::Plan(format!(
                "invalid {} function clause",
                function.func.name()
            )))
        } else {
            Ok(())
        }
    }

    fn grouping_on_grouping_id(
        function: datafusion_expr::expr::AggregateFunction,
        columns: &GroupingColumns,
    ) -> DataFusionResult<Expr> {
        Self::reject_grouping_clause(&function)?;
        if !columns.has_grouping_set {
            return Err(DataFusionError::Plan(
                "[UNSUPPORTED_GROUPING_EXPRESSION] grouping functions can only be used with grouping sets, cube, or rollup".to_string(),
            ));
        }
        let args = &function.params.args;
        let [arg] = args.as_slice() else {
            return Err(DataFusionError::Plan(
                "grouping requires exactly one argument".to_string(),
            ));
        };
        if !columns.written.contains(arg) {
            return Err(DataFusionError::Plan(format!(
                "[GROUPING_COLUMN_MISMATCH] grouping column {} is not in grouping columns ({})",
                arg,
                Self::format_grouping_exprs(&columns.written)
            )));
        }
        Ok(cast(
            Self::grouping_bit(arg, columns)?,
            datafusion_common::arrow::datatypes::DataType::Int8,
        ))
    }

    /// The bit of the grouping ID for `expr`: 1 in the sets that leave it out, which are all sets if the
    /// grouping ID has no bit for it.
    fn grouping_bit(expr: &Expr, columns: &GroupingColumns) -> DataFusionResult<Expr> {
        let Some(position) = columns.bits.iter().position(|bit| bit == expr) else {
            return Ok(lit(1_i32));
        };
        let bitmap_index = columns.bits.len() - 1 - position;
        // The duplicate-set ordinal can widen the grouping ID past the literal type.
        let (grouping_id, width) = if columns.duplicate_sets {
            (
                cast(
                    Self::grouping_id_column(),
                    datafusion_common::arrow::datatypes::DataType::UInt64,
                ),
                64,
            )
        } else {
            (Self::grouping_id_column(), columns.bits.len())
        };
        let group_bit = bitwise_and(
            grouping_id,
            Self::grouping_bitmask_literal(1_u64 << bitmap_index, width),
        );
        Ok(if bitmap_index == 0 {
            group_bit
        } else {
            bitwise_shift_right(
                group_bit,
                Self::grouping_bitmask_literal(bitmap_index as u64, width),
            )
        })
    }

    fn grouping_id_on_grouping_id(
        function: datafusion_expr::expr::AggregateFunction,
        columns: &GroupingColumns,
    ) -> DataFusionResult<Expr> {
        Self::reject_grouping_clause(&function)?;
        if !columns.has_grouping_set {
            return Err(DataFusionError::Plan(
                "[UNSUPPORTED_GROUPING_EXPRESSION] grouping functions can only be used with grouping sets, cube, or rollup".to_string(),
            ));
        }
        if columns.written.len() > 64 {
            return Err(DataFusionError::Plan(
                "[GROUPING_SIZE_LIMIT_EXCEEDED] grouping set size cannot be greater than 64"
                    .to_string(),
            ));
        }
        let grouping_exprs = columns.written.as_slice();
        let args = &function.params.args;
        if !args.is_empty() && args.as_slice() != grouping_exprs {
            return Err(DataFusionError::Plan(format!(
                "[GROUPING_ID_COLUMN_MISMATCH] grouping_id columns ({}) do not match grouping columns ({})",
                Self::format_grouping_exprs(args),
                Self::format_grouping_exprs(grouping_exprs)
            )));
        }
        let grouping_id = if columns.bits != columns.written {
            // Spark numbers the bits by the grouping as written, and the grouping ID by the
            // grouping sets it expands to.
            let last = grouping_exprs.len() - 1;
            let mut bits = vec![];
            for (index, expr) in grouping_exprs.iter().enumerate() {
                let bit = cast(
                    Self::grouping_bit(expr, columns)?,
                    datafusion_common::arrow::datatypes::DataType::Int64,
                );
                bits.push(bitwise_shift_left(
                    bit,
                    datafusion_expr::lit((last - index) as i64),
                ));
            }
            bits.into_iter()
                .reduce(bitwise_or)
                .unwrap_or_else(|| datafusion_expr::lit(0_i64))
        } else if columns.duplicate_sets {
            // Like Spark, keep only the grouping bits: DataFusion packs a duplicate-set
            // ordinal above them.
            let mask = match grouping_exprs.len() {
                0 => 0,
                count => u64::MAX >> (64 - count),
            };
            // The ordinal can widen the grouping ID past the type of a grouping-bit literal.
            bitwise_and(
                cast(
                    Self::grouping_id_column(),
                    datafusion_common::arrow::datatypes::DataType::UInt64,
                ),
                datafusion_expr::lit(mask),
            )
        } else {
            Self::grouping_id_column()
        };
        Ok(cast(
            grouping_id,
            datafusion_common::arrow::datatypes::DataType::Int64,
        ))
    }

    /// Whether native decorrelation keeps the grouping bits in place: it groups every set
    /// by the inner columns that correlations compare, which adds nothing when each is
    /// already grouped in every set. `NormalizeScalarSubqueryKeys` masks the other
    /// correlated grouping IDs it rewrites.
    pub(super) fn correlation_keeps_grouping(
        plan: &LogicalPlan,
        group_exprs: &[Expr],
    ) -> PlanResult<bool> {
        let mut columns = Vec::new();
        let mut filters_only = true;
        plan.apply(|node| {
            match node {
                LogicalPlan::Filter(filter) => columns.extend(
                    datafusion_expr::utils::split_conjunction(&filter.predicate)
                        .into_iter()
                        .filter(|expr| expr.contains_outer())
                        .flat_map(Expr::column_refs)
                        .cloned(),
                ),
                node => filters_only &= !node.contains_outer_reference(),
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if columns.is_empty() || !filters_only {
            return Ok(filters_only);
        }
        let expanded = datafusion_expr::utils::enumerate_grouping_sets(group_exprs.to_vec())?;
        let [Expr::GroupingSet(datafusion_expr::GroupingSet::GroupingSets(sets))] =
            expanded.as_slice()
        else {
            // Some rollup or cube set omits every expression.
            return Ok(false);
        };
        Ok(columns.into_iter().all(|column| {
            let column = Expr::Column(column);
            sets.iter().all(|set| set.contains(&column))
        }))
    }

    /// Whether an expression reads both the outer query and a grouping function, which
    /// native decorrelation cannot pull up once the grouping ID is masked.
    fn compares_grouping_with_outer(expr: &Expr) -> bool {
        expr.contains_outer()
            && expr
                .exists(|expr| {
                    Ok(matches!(expr, Expr::AggregateFunction(function)
                        if matches!(function.func.name(), "grouping" | "grouping_id")))
                })
                .unwrap_or(true)
    }

    /// Whether two grouping sets group by the same expressions, in any order.
    pub(super) fn has_duplicate_grouping_sets(group_exprs: &[Expr]) -> PlanResult<bool> {
        let expanded = datafusion_expr::utils::enumerate_grouping_sets(group_exprs.to_vec())?;
        let sets = match expanded.as_slice() {
            [Expr::GroupingSet(datafusion_expr::GroupingSet::GroupingSets(sets))] => sets,
            // Only a repeated expression makes two rollup or cube sets equal.
            [
                Expr::GroupingSet(
                    datafusion_expr::GroupingSet::Rollup(exprs)
                    | datafusion_expr::GroupingSet::Cube(exprs),
                ),
            ] => {
                let mut seen = std::collections::HashSet::new();
                return Ok(!exprs.iter().all(|expr| seen.insert(expr)));
            }
            _ => return Ok(false),
        };
        let groups = datafusion_expr::utils::grouping_set_to_exprlist(&expanded)?;
        let mut seen = std::collections::HashSet::new();
        Ok(!sets.iter().all(|set| {
            seen.insert(
                groups
                    .iter()
                    .map(|group| set.contains(group))
                    .collect::<Vec<_>>(),
            )
        }))
    }

    /// Expands a generator in the grouping into rows, naming the unnested column
    /// after the grouping output. Returns a map from each generator to its column.
    /// A no-op when the grouping has no generator.
    pub(super) fn expand_grouping_generators(
        &self,
        input: LogicalPlan,
        grouping: Vec<NamedExpr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<(LogicalPlan, Vec<NamedExpr>, GroupingReplacements)> {
        if !grouping.iter().any(Self::grouping_has_generator) {
            return Ok((input, grouping, vec![]));
        }
        for group in &grouping {
            if let Expr::GroupingSet(set) = &group.expr
                && Self::grouping_set_columns(set)
                    .into_iter()
                    .any(is_session_window)
            {
                return Err(Self::session_window_in_grouping_sets());
            }
        }
        let generators = grouping.iter().map(|x| x.expr.clone()).collect::<Vec<_>>();
        let windows = generators
            .iter()
            .filter(|generator| time_window(generator).is_some())
            .collect::<HashSet<_>>();
        if windows.len() > 1 {
            return Err(PlanError::AnalysisError(
                "Multiple time/session window expressions would result in a cartesian product of rows, therefore they are currently not supported."
                    .to_string(),
            ));
        }
        let (input, mut grouping) =
            self.rewrite_projection::<ExplodeRewriter>(input, grouping, state)?;
        let mut replacements = vec![];
        for (group, generator) in grouping.iter_mut().zip(generators) {
            // The rewriter returns the unnested column wrapped in an alias. Rename
            // that column to the grouping's output name and use it directly.
            let column = match (&group.expr, group.name.as_slice()) {
                (Expr::Alias(alias), [name]) => match alias.expr.as_ref() {
                    Expr::Column(column) => {
                        state.set_field_name(column.name(), name);
                        Some(Expr::Column(column.clone()))
                    }
                    _ => None,
                },
                _ => None,
            };
            if let Some(column) = column {
                replacements.push((generator, column.clone()));
                group.expr = column;
            }
        }
        Ok((input, grouping, replacements))
    }

    fn session_window_in_grouping_sets() -> PlanError {
        PlanError::unsupported("`session_window` in GROUPING SETS, ROLLUP or CUBE")
    }

    /// Puts the session of each row in the column `session`, which holds the window of the row alone.
    /// The windows of rows with the same other keys belong to one session if they touch.
    fn merge_session_windows(
        input: LogicalPlan,
        grouping: &[NamedExpr],
        session: &Column,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if grouping
            .iter()
            .any(|group| matches!(group.expr, Expr::GroupingSet(_)))
        {
            return Err(Self::session_window_in_grouping_sets());
        }
        let window = Expr::Column(session.clone());
        let keys = grouping
            .iter()
            .map(|group| group.expr.clone().unalias())
            .filter(|key| *key != window)
            .collect::<Vec<_>>();
        let name = state.register_field_name("");
        let merged = spark_merge_sessions_udwf()
            .call(vec![window.clone()])
            .partition_by(keys)
            .order_by(vec![window.field("start").sort(true, true)])
            .build()?
            .alias(&name);
        let columns = input.schema().columns();
        let columns = columns.into_iter().map(|column| {
            if column == *session {
                Expr::Column(Column::from_name(&name)).alias_qualified(column.relation, column.name)
            } else {
                Expr::Column(column)
            }
        });
        Ok(LogicalPlanBuilder::from(input)
            .window(vec![merged])?
            .project(columns.collect::<Vec<_>>())?
            .build()?)
    }

    /// Whether a grouping expression contains a generator (e.g. `explode`) and so
    /// must expand the input rows before grouping.
    fn grouping_has_generator(group: &NamedExpr) -> bool {
        group
            .expr
            .exists(|e| Ok(matches!(e, Expr::ScalarFunction(f) if f.func.inner().is::<Explode>())))
            .unwrap_or(false)
    }

    fn materialize_grouping_input_file_metadata(
        input: LogicalPlan,
        grouping: &[NamedExpr],
        state: &mut PlanResolverState,
    ) -> PlanResult<(LogicalPlan, GroupingReplacements)> {
        let mut metadata = Vec::new();
        for group in grouping {
            group.expr.apply(|expr| {
                if let Expr::ScalarFunction(function) = expr
                    && is_input_file_metadata_function(&function.func)
                    && !metadata.contains(expr)
                {
                    metadata.push(expr.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        if metadata.is_empty() {
            return Ok((input, vec![]));
        }

        let mut projection = input
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let replacements = metadata
            .into_iter()
            .map(|expr| {
                let name = state.register_field_name("");
                projection.push(expr.clone().alias(&name));
                (expr, Expr::Column(Column::from_name(name)))
            })
            .collect();
        let input = LogicalPlan::Projection(Projection::try_new(projection, Arc::new(input))?);
        Ok((input, replacements))
    }

    /// Reuses the input column for each materialized grouping expression.
    pub(super) fn replace_grouping_expressions(
        expr: Expr,
        replacements: &[(Expr, Expr)],
    ) -> PlanResult<Expr> {
        if replacements.is_empty() {
            return Ok(expr);
        }
        Ok(expr
            .transform_down(|e| match replacements.iter().find(|(from, _)| *from == e) {
                Some((_, to)) => Ok(Transformed::yes(to.clone())),
                None => Ok(Transformed::no(e)),
            })
            .data()?)
    }

    /// Reference: [datafusion_sql::utils::rebase_expr]
    /// `aggregates` as an aggregation computes them, with each that shares its name with an
    /// earlier one renamed, and the renamed ones with their names. DataFusion names a cast after
    /// its input, so `max(CAST(k AS BIGINT))` and `max(k)` would share a column.
    fn name_aggregates_apart(
        aggregates: &[Expr],
        state: &mut PlanResolverState,
    ) -> (Vec<Expr>, Vec<(Expr, String)>) {
        let mut names = std::collections::HashSet::new();
        let mut renamed = vec![];
        let named = aggregates
            .iter()
            .map(|expr| {
                let name = expr.schema_name().to_string();
                if names.insert(name.clone()) {
                    expr.clone()
                } else {
                    let unique = state.register_hidden_field_name(name);
                    renamed.push((expr.clone(), unique.clone()));
                    expr.clone().alias(unique)
                }
            })
            .collect();
        (named, renamed)
    }

    /// `expr` reading each aggregation that [`Self::name_aggregates_apart`] renamed from its
    /// column.
    fn rename_aggregates(expr: Expr, renamed: &[(Expr, String)]) -> PlanResult<Expr> {
        if renamed.is_empty() {
            return Ok(expr);
        }
        Ok(expr
            .transform_down(|e| {
                Ok(
                    match renamed.iter().find(|(aggregate, _)| *aggregate == e) {
                        Some((_, name)) => Transformed::yes(Expr::Column(Column::from_name(name))),
                        None => Transformed::no(e),
                    },
                )
            })
            .data()?)
    }

    pub(super) fn rebase_expression(
        expr: Expr,
        base: &[Expr],
        plan: &LogicalPlan,
    ) -> PlanResult<Expr> {
        Ok(expr
            .transform_down(|e| {
                if base.contains(&e) {
                    Ok(Transformed::yes(
                        Self::expr_as_column_expr(&e, plan)
                            .map_err(|e| DataFusionError::External(Box::new(e)))?,
                    ))
                } else {
                    Ok(Transformed::no(e))
                }
            })
            .data()?)
    }

    /// The aggregations of the rows of `input` that the subqueries in `exprs` refer to, as in
    /// `HAVING max(b) = (SELECT 20 WHERE max(b) = 20)`.
    fn outer_aggregates(exprs: &[Expr], input: &DFSchema) -> PlanResult<Vec<Expr>> {
        let mut found = vec![];
        for expr in exprs {
            expr.apply(|expr| {
                let Some(subquery) = subquery_of(expr) else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                subquery.subquery.apply(|node| {
                    if computes_aggregates(node) {
                        return Ok(TreeNodeRecursion::Continue);
                    }
                    node.apply_expressions(|expr| {
                        expr.apply(|expr| {
                            if is_outer_aggregate(expr) {
                                let aggregate = strip_outer_reference(expr.clone());
                                if aggregate.column_refs().iter().all(|x| input.has_column(x)) {
                                    found.push(aggregate);
                                }
                                return Ok(TreeNodeRecursion::Jump);
                            }
                            Ok(TreeNodeRecursion::Continue)
                        })
                    })
                })
            })?;
        }
        Ok(found)
    }

    /// `expr` whose subqueries read the [`Self::outer_aggregates`] from the columns of `plan`, the
    /// aggregation.
    fn rebase_outer_aggregates(
        expr: Expr,
        renamed: &[(Expr, String)],
        plan: &LogicalPlan,
    ) -> PlanResult<Expr> {
        let rebase = |expr: Expr| {
            if !is_outer_aggregate(&expr) {
                return Ok(Transformed::no(expr));
            }
            let aggregate = strip_outer_reference(expr.clone());
            let name = match renamed.iter().find(|(from, _)| *from == aggregate) {
                Some((_, name)) => name.clone(),
                None => aggregate.schema_name().to_string(),
            };
            let column = Column::from_name(name);
            Ok(match plan.schema().qualified_field_from_column(&column) {
                Ok((_, field)) => {
                    Transformed::yes(Expr::OuterReferenceColumn(Arc::clone(field), column))
                }
                Err(_) => Transformed::no(expr),
            })
        };
        Ok(expr
            .transform_down(|mut expr| {
                let Some(subquery) = subquery_of_mut(&mut expr) else {
                    return Ok(Transformed::no(expr));
                };
                let rebased = subquery.subquery.as_ref().clone().transform_down(|node| {
                    if computes_aggregates(&node) {
                        return Ok(Transformed::no(node));
                    }
                    node.map_expressions(|expr| expr.transform_down(rebase))
                })?;
                if !rebased.transformed {
                    return Ok(Transformed::no(expr));
                }
                subquery.outer_ref_columns = rebased.data.all_out_ref_exprs();
                subquery.subquery = Arc::new(rebased.data);
                Ok(Transformed::yes(expr))
            })
            .data()?)
    }

    // Modification of DataFusion's `expr_as_column_expr`
    fn expr_as_column_expr(expr: &Expr, plan: &LogicalPlan) -> PlanResult<Expr> {
        match expr {
            Expr::Column(column) => {
                let result = plan
                    .schema()
                    .qualified_field_from_column(column)
                    .or_else(|_| {
                        let column = Column::new_unqualified(column.name.clone());
                        plan.schema().qualified_field_from_column(&column)
                    })?;
                let (qualifier, field) = result;
                Ok(Expr::from(Column::from((qualifier, field))))
            }
            _ => Ok(Expr::Column(Column::from_name(
                expr.schema_name().to_string(),
            ))),
        }
    }
}

fn subquery_of(expr: &Expr) -> Option<&Subquery> {
    match expr {
        Expr::ScalarSubquery(subquery)
        | Expr::Exists(Exists { subquery, .. })
        | Expr::InSubquery(InSubquery { subquery, .. }) => Some(subquery),
        _ => None,
    }
}

fn subquery_of_mut(expr: &mut Expr) -> Option<&mut Subquery> {
    match expr {
        Expr::ScalarSubquery(subquery)
        | Expr::Exists(Exists { subquery, .. })
        | Expr::InSubquery(InSubquery { subquery, .. }) => Some(subquery),
        _ => None,
    }
}

/// Whether the aggregate functions in the expressions of `node` are its own.
fn computes_aggregates(node: &LogicalPlan) -> bool {
    matches!(node, LogicalPlan::Aggregate(_) | LogicalPlan::Window(_))
}

/// The error of a `GROUP BY` expression with an aggregate function.
fn aggregate_in_group_by(named: &NamedExpr) -> PlanError {
    PlanError::condition("GROUP_BY_AGGREGATE", &[("sqlExpr", &named.name.join(", "))])
}

/// Checks that the arguments of `aggregate` have a value for each row of its group.
fn check_aggregate_arguments(aggregate: &Expr) -> PlanResult<()> {
    let mut checked = Ok(());
    aggregate.apply_children(|argument| {
        argument.apply(|expr| {
            let error = match expr {
                Expr::AggregateFunction(_) if !is_outer_aggregate(expr) => {
                    PlanError::condition("NESTED_AGGREGATE_FUNCTION", &[])
                }
                Expr::WindowFunction(_) => PlanError::analysis(
                    "It is not allowed to use a window function inside an aggregate function. \
                     Please use the inner window function in a sub-query.",
                ),
                _ => return Ok(TreeNodeRecursion::Continue),
            };
            checked = Err(error);
            Ok(TreeNodeRecursion::Stop)
        })
    })?;
    checked
}

/// Checks that `expr` of a select list reads only what its groups have one value of: the columns of
/// `grouped`, the output of the aggregation, and those of `aliases` in the same list.
fn check_grouped(
    expr: &Expr,
    grouped: &DFSchema,
    aliases: &[Column],
    without_keys: bool,
    state: &PlanResolverState,
) -> PlanResult<()> {
    let columns = expr.column_refs();
    let mut other = columns
        .into_iter()
        .filter(|column| !grouped.has_column(column) && !aliases.contains(column))
        .collect::<Vec<_>>();
    other.sort_unstable();
    let Some(column) = other.first() else {
        return Ok(());
    };
    if without_keys {
        return Err(PlanError::condition("MISSING_GROUP_BY", &[]));
    }
    let name = state.get_field_info(column.name())?.name();
    Err(PlanError::condition(
        "MISSING_AGGREGATION",
        &[
            ("expression", &format!("\"{name}\"")),
            ("expressionAnyValue", &format!("\"any_value({name})\"")),
        ],
    ))
}

/// The error of a `column` in a clause after `GROUP BY` that `grouped`, the output of the
/// aggregation, does not have.
pub(super) fn ungrouped_column(column: &Column, grouped: &DFSchema) -> PlanError {
    PlanError::from(field_not_found(
        column.relation.clone(),
        column.name(),
        grouped,
    ))
}

/// Whether `expr` aggregates rows of an outer query only.
pub(super) fn is_outer_aggregate(expr: &Expr) -> bool {
    matches!(expr, Expr::AggregateFunction(_)) && expr.contains_outer() && !expr.any_column_refs()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::{MemTable, provider_as_source};
    use datafusion::prelude::SessionContext;

    use super::*;

    fn rollup_count(values: Vec<i64>) -> PlanResult<LogicalPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let partition = if values.is_empty() {
            vec![]
        } else {
            vec![RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(values))],
            )?]
        };
        let table = MemTable::try_new(schema, vec![partition])?;
        Ok(
            LogicalPlanBuilder::scan("t", provider_as_source(Arc::new(table)), None)?
                .aggregate(
                    vec![Expr::GroupingSet(GroupingSet::Rollup(vec![col("a")]))],
                    vec![count::count(lit(1_i64))],
                )?
                .build()?,
        )
    }

    async fn output_rows(plan: LogicalPlan) -> PlanResult<usize> {
        let plan = PlanResolver::remove_empty_input_grand_totals(plan)?;
        let batches = SessionContext::new()
            .execute_logical_plan(plan)
            .await?
            .collect()
            .await?;
        Ok(batches.iter().map(RecordBatch::num_rows).sum())
    }

    #[tokio::test]
    async fn grouping_sets_over_empty_input_return_no_rows() -> PlanResult<()> {
        assert_eq!(output_rows(rollup_count(vec![])?).await?, 0);
        assert_eq!(output_rows(rollup_count(vec![1, 2])?).await?, 3);
        Ok(())
    }

    /// `count(DISTINCT b), count(*)` by `ROLLUP (a)` over `rows` of `(a, b)`, without the grand
    /// total of an empty input, as rows of text, run with the distinct rewrite or without.
    async fn rollup_distinct_count(
        rows: Vec<(i64, i64)>,
        rewrite: bool,
    ) -> PlanResult<Vec<String>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let (a, b): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(a)), Arc::new(Int64Array::from(b))],
        )?;
        let table = MemTable::try_new(schema, vec![vec![batch]])?;
        let plan = LogicalPlanBuilder::scan("t", provider_as_source(Arc::new(table)), None)?
            .aggregate(
                vec![Expr::GroupingSet(GroupingSet::Rollup(vec![col("a")]))],
                vec![count::count_distinct(col("b")), count::count(lit(1_i64))],
            )?
            .build()?;
        let plan = PlanResolver::remove_empty_input_grand_totals(plan)?;
        let mut config = datafusion::prelude::SessionConfig::new();
        config
            .options_mut()
            .optimizer
            .enable_single_distinct_to_group_by = rewrite;
        let ctx = SessionContext::new_with_config(config);
        let optimized = ctx.state().optimize(&plan)?;
        let rewritten = optimized.exists(|node| {
            Ok(matches!(node, LogicalPlan::Aggregate(aggregate)
                if aggregate.schema.has_column_with_unqualified_name("alias1")))
        })?;
        assert_eq!(rewritten, rewrite);
        let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
        let mut rows = datafusion::arrow::util::pretty::pretty_format_batches(&batches)?
            .to_string()
            .lines()
            .filter(|line| line.starts_with("| "))
            .skip(1)
            .map(str::to_string)
            .collect::<Vec<_>>();
        rows.sort();
        Ok(rows)
    }

    #[tokio::test]
    async fn distinct_counts_over_grouping_sets_take_the_rewrite() -> PlanResult<()> {
        let rows = vec![(1, 10), (1, 10), (1, 11), (2, 10), (2, 12)];
        let written = rollup_distinct_count(rows.clone(), false).await?;
        assert_eq!(written.len(), 3);
        assert_eq!(rollup_distinct_count(rows, true).await?, written);
        assert!(rollup_distinct_count(vec![], true).await?.is_empty());
        Ok(())
    }

    #[test]
    fn grand_totals_are_removed_once() -> PlanResult<()> {
        let once = PlanResolver::remove_empty_input_grand_totals(rollup_count(vec![])?)?;
        let twice = PlanResolver::remove_empty_input_grand_totals(once.clone())?;
        assert_eq!(once, twice);
        Ok(())
    }
}
