use std::sync::Arc;

use async_recursion::async_recursion;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema};
use datafusion::catalog::cte_worktable::CteWorkTable;
use datafusion::datasource::provider_as_source;
use datafusion::optimizer::AnalyzerRule;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, JoinType, NullEquality, RecursionLimits, TableReference};
use datafusion_expr::{LogicalPlan, LogicalPlanBuilder, RecursiveQuery, SubqueryAlias, TableScan};
use lakeserve_common::spec;
use lakeserve_common::stack::Deeper;
use lakeserve_common_datafusion::nesting::make_room_to_resolve;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_logical_optimizer::type_coercion::{TypeCoercion, union_by_position};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::common_type;
use crate::resolver::query::cte::{CteInfo, CteKind};
use crate::resolver::query::set_op::SetOperator;
use crate::resolver::state::PlanResolverState;

/// The CTE of a `WITH RECURSIVE` clause that is being defined.
pub(super) struct Recursion {
    /// The name by which its recursive term refers to it.
    reference: TableReference,
    /// The names of its columns, or none if its anchor names them.
    columns: Vec<spec::Identifier>,
    /// How far it may go.
    limits: RecursionLimits,
}

impl PlanResolver<'_> {
    /// Resolves a CTE of a `WITH RECURSIVE` clause, which is recursive if it refers to itself.
    #[async_recursion]
    pub(super) async fn resolve_recursive_cte(
        &self,
        cte: spec::CommonTableExpression,
        reference: TableReference,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::CommonTableExpression {
            name: _,
            query,
            max_recursion_level,
        } = cte;
        let (query, columns) = match query.node {
            spec::QueryNode::TableAlias { input, columns, .. } => (*input, columns),
            _ => (query, vec![]),
        };
        let recursion = Recursion {
            reference: reference.clone(),
            columns,
            limits: RecursionLimits {
                levels: max_recursion_level.or(self.config.cte_recursion_level_limit),
                rows: self.config.cte_recursion_row_limit,
            },
        };
        state.insert_cte_info(self.cte_name(&reference), CteInfo::undefined());
        Deeper::new(self.resolve_recursive_definition(query, &recursion, state)).await
    }

    /// Resolves the definition of `recursion`, with its column names.
    #[async_recursion]
    pub(super) async fn resolve_recursive_definition(
        &self,
        query: spec::QueryPlan,
        recursion: &Recursion,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let node = match query.node {
            // The last input of a long chain is its recursive term, as of a short one.
            spec::QueryNode::UnionAll { mut inputs } => match inputs.pop() {
                Some(term) => {
                    let anchor = spec::QueryPlan::union_all(inputs);
                    spec::QueryNode::SetOperation(spec::SetOperation::union_all(anchor, term))
                }
                None => spec::QueryNode::UnionAll { inputs },
            },
            node => node,
        };
        let plan = match node {
            // A `WITH` clause of the definition itself stands before its anchor.
            spec::QueryNode::WithCtes {
                input,
                recursive,
                ctes,
            } => {
                return self
                    .resolve_query_with_ctes_of(*input, recursive, ctes, Some(recursion), state)
                    .await;
            }
            spec::QueryNode::SetOperation(op)
                if matches!(op.set_op_type, spec::SetOpType::Union) =>
            {
                let (anchor, term, operator) = SetOperator::of(op);
                let anchor = self.resolve_query_plan(anchor, state).await?;
                let refers_to_itself = state
                    .get_cte(&self.cte_name(&recursion.reference))
                    .is_some_and(|cte| cte.is_undefined());
                if refers_to_itself {
                    return self
                        .resolve_recursive_union(anchor, term, operator, recursion, state)
                        .await;
                }
                // The `WITH` clause of the definition has a CTE of the same name.
                let term = self.resolve_query_plan(term, state).await?;
                self.combine_query_set_operation(anchor, term, operator, state)?
            }
            node => {
                let query = spec::QueryPlan {
                    node,
                    plan_id: query.plan_id,
                };
                self.resolve_query_plan(query, state).await?
            }
        };
        Self::name_recursion_output(plan, recursion, state)
    }

    /// Resolves the union of an anchor and a term that may refer to `recursion`.
    async fn resolve_recursive_union(
        &self,
        anchor: LogicalPlan,
        term: spec::QueryPlan,
        operator: SetOperator,
        recursion: &Recursion,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        // What follows recurses over plans that may nest deeper than the statement.
        make_room_to_resolve(&anchor).await?;
        let config = self.ctx.state();
        let config = config.config_options();
        // The recursive term reads rows of any iteration, so what the anchor tells of its rows
        // beyond their types, as that a column has no nulls, does not hold for them.
        let typed_anchor = TypeCoercion::new().analyze(anchor.clone(), config)?;
        let types: Vec<_> = typed_anchor
            .schema()
            .fields()
            .iter()
            .map(|field| {
                let data_type = with_nullable_values(field.data_type());
                field.as_ref().clone().with_data_type(data_type)
            })
            .collect();
        let typed_anchor = self.cast_set_operation_input(typed_anchor, &types)?;
        let typed_anchor = Self::name_recursion_output(typed_anchor, recursion, state)?;

        let names = Self::get_field_names(typed_anchor.schema(), state)?;
        let schema = Schema::new(
            names
                .into_iter()
                .zip(&types)
                .map(|(name, field)| {
                    let field = field.clone().with_name(state.register_field_name(name));
                    field.with_nullable(true)
                })
                .collect::<Vec<_>>(),
        );
        // A name of its own, since a term may define another recursive CTE of the same name.
        let name = format!("{}{}", recursion.reference.table(), state.next_field_id());
        let table = CteWorkTable::new(&name, Arc::new(schema));
        let table = LogicalPlanBuilder::scan(
            TableReference::bare(name.as_str()),
            provider_as_source(Arc::new(table)),
            None,
        )?
        .build()?;
        let table = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
            Arc::new(table),
            recursion.reference.clone(),
        )?);
        let table = CteInfo::try_new(table, CteKind::Definition, state)?;
        state.insert_cte_info(self.cte_name(&recursion.reference), table);
        let term = self.resolve_query_plan(term, state).await?;
        make_room_to_resolve(&term).await?;

        if !check_recursive_references(&term, &name)? {
            let plan = self.combine_query_set_operation(anchor, term, operator, state)?;
            return Self::name_recursion_output(plan, recursion, state);
        }
        if !operator.is_all {
            return Err(PlanError::analysis(
                "[UNION_NOT_SUPPORTED_IN_RECURSIVE_CTE] The UNION operator is not yet supported \
                 within recursive common table expressions (WITH clauses that refer to \
                 themselves, directly or indirectly). Please use UNION ALL instead.",
            ));
        }
        let term = TypeCoercion::new().analyze(term, config)?;
        self.check_recursive_term_types(typed_anchor.schema(), term.schema())?;
        let term = union_by_position(Arc::new(term), typed_anchor.schema())?;
        let term = self.cast_set_operation_input(Arc::unwrap_or_clone(term), &types)?;
        if is_correlated(&typed_anchor)? || is_correlated(&term)? {
            return Err(PlanError::analysis(
                "[UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_\
                 ALLOWED] Unsupported subquery expression: Accessing outer query column is not \
                 allowed in this location: the definition of a recursive CTE.",
            ));
        }
        let query = RecursiveQuery::try_new(name, Arc::new(typed_anchor), Arc::new(term), false)?
            .with_limits(recursion.limits);
        Ok(LogicalPlan::RecursiveQuery(query))
    }

    /// Gives the columns of a definition the names that its CTE has for them, if any.
    fn name_recursion_output(
        plan: LogicalPlan,
        recursion: &Recursion,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if recursion.columns.is_empty() {
            Ok(plan)
        } else {
            Self::rename_query_output(plan, recursion.columns.clone(), state)
        }
    }

    /// As in Spark, the anchor has the types of a recursive CTE, and the recursive term only types
    /// that a union with them keeps.
    fn check_recursive_term_types(&self, anchor: &DFSchema, term: &DFSchema) -> PlanResult<()> {
        let (anchor, term) = (anchor.fields(), term.fields());
        if anchor.len() != term.len() {
            return Err(PlanError::analysis(format!(
                "[NUM_COLUMNS_MISMATCH] UNION can only be performed on inputs with the same \
                 number of columns, but the first input has {} columns and the second input has \
                 {} columns.",
                anchor.len(),
                term.len()
            )));
        }
        let timezone = self.config.session_timezone_label();
        let common_type = common_type(true, &timezone, &self.config);
        for (anchor, term) in anchor.iter().zip(term) {
            let common = common_type.of([anchor.as_ref(), term.as_ref()]);
            let common = common.map(|common| spark_sql_type(&common));
            let (anchor, term) = (spark_sql_type(anchor), spark_sql_type(term));
            if common.as_ref() != Some(&anchor) {
                return Err(PlanError::analysis(format!(
                    "[CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE] Failed to merge incompatible data \
                     types {anchor} and {term}. Please check the data types of the columns being merged \
                     and ensure that they are compatible. If necessary, consider casting the \
                     columns to compatible data types before attempting the merge."
                )));
            }
        }
        Ok(())
    }
}

/// Spark's error for a CTE that refers to itself elsewhere than in the second input of a union.
pub(super) fn invalid_recursive_cte() -> PlanError {
    PlanError::analysis(
        "[INVALID_RECURSIVE_CTE] Invalid recursive definition found. Recursive queries must \
         contain an UNION or an UNION ALL statement with 2 children. The first child needs to be \
         the anchor term without any recursive references. Any top level inner CTE must not \
         contain self references.",
    )
}

/// Whether `plan` refers to columns of a query around it.
fn is_correlated(plan: &LogicalPlan) -> PlanResult<bool> {
    let mut correlated = false;
    plan.apply(|node| {
        // The lateral input of a join refers to the other one.
        if matches!(node, LogicalPlan::Subquery(_)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        correlated = node.contains_outer_reference();
        Ok(if correlated {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(correlated)
}

/// Whether `plan` reads the rows of the previous iteration of the recursive query `name`. Fails
/// if it does where the rows of one iteration do not give the answer for all, as Spark does.
fn check_recursive_references(plan: &LogicalPlan, name: &str) -> PlanResult<bool> {
    if let LogicalPlan::TableScan(TableScan { table_name, .. }) = plan {
        return Ok(table_name.schema().is_none() && table_name.table() == name);
    }
    // The join of an `INTERSECT` or `EXCEPT` may read them in either input, which it numbers the
    // rows of itself for `ALL`.
    let is_set_operation = matches!(
        plan,
        LogicalPlan::Join(join) if join.null_equality == NullEquality::NullEqualsNull
    );
    let mut inputs = vec![];
    for input in plan.inputs() {
        let input = match input {
            LogicalPlan::Window(window) if is_set_operation => window.input.as_ref(),
            _ => input,
        };
        inputs.push(check_recursive_references(input, name)?);
    }
    let left = inputs.first() == Some(&true);
    let right = inputs.get(1) == Some(&true);
    let misplaced = match plan {
        LogicalPlan::Aggregate(_) | LogicalPlan::Window(_) | LogicalPlan::Sort(_) => left,
        LogicalPlan::Join(join) if !is_set_operation => match join.join_type {
            JoinType::Inner => false,
            JoinType::Full => left || right,
            JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => right,
            JoinType::Right | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                left
            }
        },
        _ => false,
    };
    if misplaced {
        return Err(PlanError::analysis(
            "[INVALID_RECURSIVE_REFERENCE.PLACE] Invalid recursive reference found inside WITH \
             RECURSIVE clause. Recursive references cannot be used on the right side of left \
             outer/semi/anti joins, on the left side of right outer joins, in full outer joins, \
             in aggregates, window functions or sorts",
        ));
    }
    let mut reads = left || right || inputs.contains(&true);
    let mut error = None;
    plan.apply_subqueries(|subquery| {
        let input = match subquery {
            LogicalPlan::Subquery(subquery) => subquery.subquery.as_ref(),
            other => other,
        };
        Ok(match check_recursive_references(input, name) {
            Ok(found) => {
                reads |= found;
                TreeNodeRecursion::Continue
            }
            Err(e) => {
                error = Some(e);
                TreeNodeRecursion::Stop
            }
        })
    })?;
    match error {
        Some(error) => Err(error),
        None => Ok(reads),
    }
}

/// `data_type` with values that may be null wherever it holds any.
fn with_nullable_values(data_type: &DataType) -> DataType {
    let values = |field: &FieldRef| -> FieldRef {
        let data_type = with_nullable_values(field.data_type());
        let field = field.as_ref().clone().with_data_type(data_type);
        Arc::new(field.with_nullable(true))
    };
    match data_type {
        DataType::List(field) => DataType::List(values(field)),
        DataType::LargeList(field) => DataType::LargeList(values(field)),
        DataType::ListView(field) => DataType::ListView(values(field)),
        DataType::LargeListView(field) => DataType::LargeListView(values(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(values(field), *size),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(values).collect()),
        DataType::Map(entries, sorted) => match entries.data_type() {
            // The entries and keys of a map are never null.
            DataType::Struct(fields) if fields.len() == 2 => {
                let fields = Fields::from(vec![Arc::clone(&fields[0]), values(&fields[1])]);
                let entries = entries.as_ref().clone();
                DataType::Map(
                    Arc::new(entries.with_data_type(DataType::Struct(fields))),
                    *sorted,
                )
            }
            _ => data_type.clone(),
        },
        _ => data_type.clone(),
    }
}
