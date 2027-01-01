use either::Either;
use lakeserve_common::spec;
use lakeserve_common::stack::{below, check_chain, deeper};
use lakeserve_sql_parser::ast::expression::{
    AtomExpr, DuplicateTreatment, Expr, OrderByExpr, UnaryOperator,
};
use lakeserve_sql_parser::ast::identifier::{Ident, ObjectName};
use lakeserve_sql_parser::ast::literal::IntegerLiteral;
use lakeserve_sql_parser::ast::operator::Comma;
use lakeserve_sql_parser::ast::query::{
    AliasClause, ClusterByClause, DistributeByClause, FromClause, FromFirstBody, GroupByClause,
    GroupByModifier, HavingClause, HintClause, IdentList, JoinCriteria, JoinOperator,
    LateralViewClause, LimitClause, LimitValue, NamedExpr, NamedExprList, NamedQuery, NamedWindow,
    OffsetClause, OrderByClause, PipeAssignment, PipeGroupByClause, PipeModifiers, PipeOperator,
    PivotClause, Query, QueryBody, QueryFromFirst, QueryModifier, QuerySelect, QueryTerm,
    QueryTransform, SelectClause, SetOperator, SetQuantifier, SortByClause, TableExtension,
    TableFactor, TableFunction, TableJoin, TableModifier, TableSampleClause, TableSampleKind,
    TableSampleMethod, TableSampleRepeatable, TableWithJoins, TemporalClause, UnpivotClause,
    UnpivotColumnSet, UnpivotColumns, UnpivotNulls, ValuesClause, WatermarkClause, WhereClause,
    WindowClause, WithClause,
};
use lakeserve_sql_parser::ast::statement::RowFormat;
use lakeserve_sql_parser::common::Sequence;
use lakeserve_sql_parser::tree::TreeText;

use crate::error::{SqlError, SqlResult};
use crate::expression::{
    expr_with_default_column_values, from_ast_expression, from_ast_function_arguments,
    from_ast_grouping_expression, from_ast_grouping_set, from_ast_identifier_list,
    from_ast_object_name, from_ast_order_by, from_ast_window,
};
use crate::parse_checks::references_columns;
use crate::statement::from_ast_table_options;
use crate::value::from_ast_string;

/// The table alias that Spark generates for an unaliased derived table.
pub const AUTO_GENERATED_SUBQUERY_NAME: &str = "__auto_generated_subquery_name";

#[derive(Default)]
struct QueryModifiers {
    sort_by: Option<Vec<OrderByExpr>>,
    order_by: Option<Vec<OrderByExpr>>,
    cluster_by: Option<Vec<Expr>>,
    distribute_by: Option<Vec<Expr>>,
    offset: Option<Expr>,
    limit: Option<LimitValue>,
    window: Option<Vec<NamedWindow>>,
}

impl TryFrom<Vec<QueryModifier>> for QueryModifiers {
    type Error = SqlError;

    fn try_from(value: Vec<QueryModifier>) -> SqlResult<Self> {
        let mut output = Self::default();
        for modifier in value {
            match modifier {
                QueryModifier::Window(WindowClause { window: _, items }) => {
                    if output
                        .window
                        .replace(items.into_items().collect())
                        .is_some()
                    {
                        return Err(SqlError::invalid("duplicated WINDOW clause"));
                    }
                }
                QueryModifier::OrderBy(OrderByClause { order_by: _, items }) => {
                    if output
                        .order_by
                        .replace(items.into_items().collect())
                        .is_some()
                    {
                        return Err(SqlError::invalid("duplicated ORDER BY clause"));
                    }
                }
                QueryModifier::SortBy(SortByClause { sort_by: _, items }) => {
                    if output
                        .sort_by
                        .replace(items.into_items().collect())
                        .is_some()
                    {
                        return Err(SqlError::invalid("duplicated SORT BY clause"));
                    }
                }
                QueryModifier::ClusterBy(ClusterByClause {
                    cluster_by: _,
                    items,
                }) => {
                    if output
                        .cluster_by
                        .replace(items.into_items().collect())
                        .is_some()
                    {
                        return Err(SqlError::invalid("duplicated CLUSTER BY clause"));
                    }
                }
                QueryModifier::DistributeBy(DistributeByClause {
                    distribute_by: _,
                    items,
                }) => {
                    if output
                        .distribute_by
                        .replace(items.into_items().collect())
                        .is_some()
                    {
                        return Err(SqlError::invalid("duplicated DISTRIBUTE BY clause"));
                    }
                }
                QueryModifier::Limit(LimitClause { limit: _, value }) => {
                    if output.limit.replace(value).is_some() {
                        return Err(SqlError::invalid("duplicated LIMIT clause"));
                    }
                }
                QueryModifier::Offset(OffsetClause { offset: _, value }) => {
                    if output.offset.replace(value).is_some() {
                        return Err(SqlError::invalid("duplicated OFFSET clause"));
                    }
                }
            }
        }
        Ok(output)
    }
}

pub fn from_ast_named_expression(expr: NamedExpr) -> SqlResult<spec::Expr> {
    let NamedExpr { expr, alias } = expr;
    let expr = from_ast_expression(expr)?;
    if let Some((_, name)) = alias {
        let name = match name {
            Either::Left(Ident { value, .. }) => vec![value.into()],
            Either::Right(x @ IdentList { .. }) => from_ast_identifier_list(x)?,
        };
        Ok(spec::Expr::Alias {
            expr: Box::new(expr),
            name,
            metadata: None,
        })
    } else {
        Ok(expr)
    }
}

pub(crate) fn from_ast_query(query: Query) -> SqlResult<spec::QueryPlan> {
    deeper(|| from_ast_nested_query(query))
}

fn from_ast_nested_query(query: Query) -> SqlResult<spec::QueryPlan> {
    let Query {
        with,
        body,
        pipes,
        modifiers,
    } = query;

    // Each operator is above those before it.
    check_chain(pipes.len() + 1)?;
    let plan = below(pipes.len(), || {
        let plan = from_ast_query_body(*body)?;
        pipes.into_iter().try_fold(plan, |plan, (_, operator)| {
            query_plan_with_pipe(plan, operator)
        })
    })?;

    let plan = query_plan_with_modifiers(plan, modifiers.try_into()?)?;
    from_ast_with_clause(plan, with)
}

fn query_plan_with_modifiers(
    plan: spec::QueryPlan,
    modifiers: QueryModifiers,
) -> SqlResult<spec::QueryPlan> {
    let QueryModifiers {
        sort_by,
        order_by,
        cluster_by,
        distribute_by,
        offset,
        limit,
        window,
    } = modifiers;

    // As Spark, ORDER BY stands alone, and CLUSTER BY too; SORT BY and DISTRIBUTE BY combine.
    if (order_by.is_some()
        && (sort_by.is_some() || distribute_by.is_some() || cluster_by.is_some()))
        || (cluster_by.is_some() && (sort_by.is_some() || distribute_by.is_some()))
    {
        return Err(SqlError::invalid(
            "[UNSUPPORTED_FEATURE.COMBINATION_QUERY_RESULT_CLAUSES] The feature is not supported: Combination of ORDER BY/SORT BY/DISTRIBUTE BY/CLUSTER BY.",
        ));
    }
    // `CLUSTER BY x` is `DISTRIBUTE BY x SORT BY x`.
    let (distribute_by, sort_by) = match cluster_by {
        Some(items) => {
            let sort = items
                .iter()
                .map(|expr| OrderByExpr {
                    expr: expr.clone(),
                    direction: None,
                    nulls: None,
                })
                .collect();
            (Some(items), Some(sort))
        }
        None => (distribute_by, sort_by),
    };

    let plan = if let Some(items) = distribute_by {
        spec::QueryPlan::new(spec::QueryNode::RepartitionByExpression {
            input: Box::new(plan),
            keys: spec::RepartitionKeys::Hash(
                items
                    .into_iter()
                    .map(from_ast_expression)
                    .collect::<SqlResult<_>>()?,
            ),
            num_partitions: None,
        })
    } else {
        plan
    };

    let plan = if let Some(items) = sort_by {
        let sort_by = items
            .into_iter()
            .map(from_ast_order_by)
            .collect::<SqlResult<_>>()?;
        spec::QueryPlan::new(spec::QueryNode::Sort {
            input: Box::new(plan),
            order: sort_by,
            is_global: false,
        })
    } else {
        plan
    };

    let plan = if let Some(items) = order_by {
        let order_by = items
            .into_iter()
            .map(from_ast_order_by)
            .collect::<SqlResult<_>>()?;
        spec::QueryPlan::new(spec::QueryNode::Sort {
            input: Box::new(plan),
            order: order_by,
            is_global: true,
        })
    } else {
        plan
    };

    let limit = match limit {
        None => None,
        Some(LimitValue::All(_)) => None,
        Some(LimitValue::Value(value)) => Some(*value),
    };

    let mut plan = match (offset, limit) {
        (None, None) => plan,
        (offset, limit) => {
            let offset = offset.map(from_ast_expression).transpose()?;
            let limit = limit.map(from_ast_expression).transpose()?;
            spec::QueryPlan::new(spec::QueryNode::Limit {
                input: Box::new(plan),
                skip: offset,
                limit,
            })
        }
    };

    if let Some(w) = window {
        plan = spec::QueryPlan::new(spec::QueryNode::NamedWindows {
            input: Box::new(plan),
            windows: from_ast_named_windows(w)?,
        });
    }
    Ok(plan)
}

pub(crate) fn from_ast_with_clause(
    plan: spec::QueryPlan,
    with: Option<WithClause>,
) -> SqlResult<spec::QueryPlan> {
    if let Some(WithClause {
        with: _,
        recursive,
        ctes,
    }) = with
    {
        let ctes = from_ast_with(ctes, recursive.is_some())?;
        Ok(spec::QueryPlan::new(spec::QueryNode::WithCtes {
            input: Box::new(plan),
            recursive: recursive.is_some(),
            ctes,
        }))
    } else {
        Ok(plan)
    }
}

fn from_ast_query_term(term: QueryTerm) -> SqlResult<spec::QueryPlan> {
    match term {
        QueryTerm::Select(select) => from_ast_query_select(*select),
        QueryTerm::Table(_, name) => from_ast_query_table(name),
        QueryTerm::Values(values) => from_ast_values(values),
        QueryTerm::Nested(_, query, _) => from_ast_query(query),
        QueryTerm::Transform(transform) => {
            let QueryTransform {
                select: _,
                transform: _,
                left: _,
                expressions,
                right: _,
                input_format,
                record_writer: _,
                using: _,
                script,
                output: _,
                output_format,
                record_reader: _,
                from,
                lateral_views,
                r#where,
            } = *transform;
            // As Spark without Hive.
            if [input_format, output_format]
                .iter()
                .any(|f| matches!(f, Some((_, _, RowFormat::Serde { .. }))))
            {
                return Err(SqlError::invalid(
                    "[UNSUPPORTED_FEATURE.TRANSFORM_NON_HIVE] The feature is not supported: TRANSFORM with SERDE is only supported in hive mode.",
                ));
            }
            let tables = from
                .map(|FromClause { from: _, tables }| tables.into_items().collect())
                .unwrap_or_default();
            let plan = from_ast_tables(tables)?;
            let plan = match r#where {
                Some(WhereClause {
                    r#where: _,
                    condition,
                }) => query_plan_with_filter(plan, condition)?,
                None => plan,
            };
            let plan = query_plan_with_lateral_views(plan, lateral_views)?;
            Ok(spec::QueryPlan::new(
                spec::QueryNode::ScriptTransformation {
                    input: Box::new(plan),
                    expressions: expressions
                        .into_items()
                        .map(from_ast_expression)
                        .collect::<SqlResult<_>>()?,
                    script: from_ast_string(script)?,
                },
            ))
        }
        QueryTerm::FromFirst(query) => {
            let QueryFromFirst {
                from,
                mut lateral_views,
                body,
            } = *query;
            match body {
                Some(FromFirstBody {
                    select,
                    lateral_views: more_lateral_views,
                    r#where,
                    group_by,
                    having,
                }) => {
                    lateral_views.extend(more_lateral_views);
                    from_ast_query_select(QuerySelect {
                        select,
                        from: Some(from),
                        lateral_views,
                        r#where,
                        group_by,
                        having,
                    })
                }
                None => {
                    let plan = below(lateral_views.len(), || {
                        from_ast_tables(from.tables.into_items().collect())
                    })?;
                    query_plan_with_lateral_views(plan, lateral_views)
                }
            }
        }
    }
}

fn from_ast_query_select(select: QuerySelect) -> SqlResult<spec::QueryPlan> {
    let QuerySelect {
        select:
            SelectClause {
                select: _,
                hints,
                quantifier,
                projection,
            },
        from,
        lateral_views,
        r#where,
        group_by,
        having,
    } = select;

    let tables = from
        .map(|FromClause { from: _, tables }| tables.into_items().collect())
        .unwrap_or_default();
    // The tables are below each lateral view and hint.
    let hint_count = hints.iter().map(|hint| hint.items.items().count()).sum();
    let plan = below(lateral_views.len().max(hint_count), || {
        from_ast_tables(tables)
    })?;

    let condition = r#where.map(
        |WhereClause {
             r#where: _,
             condition,
         }| condition,
    );
    // WHERE reads the columns of the lateral views too.
    let plan = query_plan_with_lateral_views(plan, lateral_views)?;
    let plan = if let Some(condition) = condition {
        query_plan_with_filter(plan, condition)?
    } else {
        plan
    };

    let projection = projection
        .into_items()
        .map(from_ast_named_expression)
        .collect::<SqlResult<_>>()?;

    let (group_by, grouping_sets) = group_by
        .map(|x| -> SqlResult<_> {
            let GroupByClause {
                group_by: _,
                expressions,
                modifier,
            } = x;
            let expr = expressions
                .into_items()
                .map(from_ast_grouping_expression)
                .collect::<SqlResult<Vec<spec::Expr>>>()?;
            let expr = match modifier {
                None => expr,
                Some(GroupByModifier::WithRollup(_, _)) => vec![spec::Expr::Rollup(expr)],
                Some(GroupByModifier::WithCube(_, _)) => vec![spec::Expr::Cube(expr)],
                Some(GroupByModifier::GroupingSets(_, _, _, sets, _)) => {
                    let sets = sets
                        .into_items()
                        .map(from_ast_grouping_set)
                        .collect::<SqlResult<Vec<_>>>()?;
                    return Ok((expr, Some(sets)));
                }
            };
            Ok((expr, None))
        })
        .transpose()?
        .unwrap_or_default();

    let having = having
        .map(
            |HavingClause {
                 having: _,
                 condition,
             }| from_ast_expression(condition),
        )
        .transpose()?;

    let plan = if group_by.is_empty() && having.is_none() {
        spec::QueryPlan::new(spec::QueryNode::Project {
            input: Some(Box::new(plan)),
            expressions: projection,
            pipe: None,
        })
    } else {
        spec::QueryPlan::new(spec::QueryNode::Aggregate(spec::Aggregate {
            input: Box::new(plan),
            grouping: group_by,
            grouping_sets,
            aggregate: projection,
            having,
            with_grouping_expressions: false,
            is_pipe: false,
        }))
    };

    query_plan_with_select_modifiers(plan, quantifier, hints)
}

/// `plan`, the rows of a SELECT, with its DISTINCT and hints.
fn query_plan_with_select_modifiers(
    plan: spec::QueryPlan,
    quantifier: Option<DuplicateTreatment>,
    hints: Vec<HintClause>,
) -> SqlResult<spec::QueryPlan> {
    let plan = match quantifier {
        None | Some(DuplicateTreatment::All(_)) => plan,
        Some(DuplicateTreatment::Distinct(_)) => {
            spec::QueryPlan::new(spec::QueryNode::Deduplicate(spec::Deduplicate {
                input: Box::new(plan),
                column_names: vec![],
                all_columns_as_keys: true,
                within_watermark: false,
            }))
        }
    };

    let hints = hints
        .into_iter()
        .flat_map(|hint| hint.items.into_items())
        .collect::<Vec<_>>();
    hints.into_iter().rev().try_fold(plan, |input, hint| {
        let parameters = hint
            .parameters
            .map(|parameters| parameters.items)
            .map(|items| {
                items
                    .into_items()
                    .map(|item| {
                        if !is_hint_parameter(&item) {
                            return Err(SqlError::invalid(format!(
                                "[PARSE_SYNTAX_ERROR] Syntax error: a hint parameter must be a primary expression, got: {}",
                                item.text()
                            )));
                        }
                        from_ast_expression(item)
                    })
                    .collect::<SqlResult<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        Ok(spec::QueryPlan::new(spec::QueryNode::Hint {
            input: Box::new(input),
            name: hint.name.value,
            parameters,
        }))
    })
}

/// Spark's grammar allows only primary expressions, such as literals, column references and
/// function calls, as hint parameters. A negative number is a literal.
fn is_hint_parameter(expr: &Expr) -> bool {
    match expr {
        Expr::Atom(_)
        | Expr::Field(..)
        | Expr::Subscript(..)
        | Expr::VariantPath(..)
        | Expr::Cast(..)
        | Expr::Collate(..)
        | Expr::Wildcard(..) => true,
        Expr::UnaryOperator(UnaryOperator::Minus(_), operand) => {
            matches!(operand.as_ref(), Expr::Atom(AtomExpr::NumberLiteral(_)))
        }
        _ => false,
    }
}

fn from_ast_query_body(body: QueryBody) -> SqlResult<spec::QueryPlan> {
    // The parser builds a chain of set operations from the left, one level deeper for each.
    let mut reversed = vec![];
    let mut body = body;
    let first = loop {
        match body {
            QueryBody::Term(term) => break *term,
            QueryBody::SetOperation {
                left,
                operator,
                quantifier,
                right,
            } => {
                reversed.push((operator, quantifier, *right));
                body = *left;
            }
        }
    };
    check_chain(reversed.len() + 1)?;
    reversed.reverse();
    let operations = reversed;
    let is_union_all = |operator: &SetOperator, quantifier: &Option<SetQuantifier>| {
        matches!(
            (operator, quantifier),
            (SetOperator::Union(_), Some(SetQuantifier::All(_)))
        )
    };
    // The levels that the operations nest: one for each, but for a long run of `UNION ALL`, which
    // is one operation.
    let levels = operations
        .chunk_by(|(o1, q1, _), (o2, q2, _)| is_union_all(o1, q1) && is_union_all(o2, q2))
        .map(|run| match run.len() < spec::MAX_NESTED_CHAIN {
            true => run.len(),
            false => 1,
        })
        .sum();
    let mut operations = operations.into_iter().peekable();
    below(levels, || {
        let mut plan = from_ast_query_term(first)?;
        while let Some((operator, quantifier, right)) = operations.next() {
            let right = from_ast_query_body(right)?;
            if is_union_all(&operator, &quantifier) {
                let mut inputs = vec![plan, right];
                while let Some((_, _, right)) = operations.next_if(|(o, q, _)| is_union_all(o, q)) {
                    inputs.push(from_ast_query_body(right)?);
                }
                plan = spec::QueryPlan::union_all(inputs);
                continue;
            }
            plan = query_plan_with_set_operation(plan, operator, quantifier, right);
        }
        Ok(plan)
    })
}

fn query_plan_with_set_operation(
    left: spec::QueryPlan,
    operator: SetOperator,
    quantifier: Option<SetQuantifier>,
    right: spec::QueryPlan,
) -> spec::QueryPlan {
    let (is_all, by_name) = match quantifier {
        Some(SetQuantifier::All(_)) => (true, false),
        Some(SetQuantifier::Distinct(_)) | None => (false, false),
        Some(SetQuantifier::AllByName(_, _, _)) => (true, true),
        Some(SetQuantifier::ByName(_, _)) | Some(SetQuantifier::DistinctByName(_, _, _)) => {
            (false, true)
        }
    };
    let set_op_type = match operator {
        SetOperator::Union(_) => spec::SetOpType::Union,
        SetOperator::Except(_) | SetOperator::Minus(_) => spec::SetOpType::Except,
        SetOperator::Intersect(_) => spec::SetOpType::Intersect,
    };
    spec::QueryPlan::new(spec::QueryNode::SetOperation(spec::SetOperation {
        left: Box::new(left),
        right: Box::new(right),
        set_op_type,
        is_all,
        by_name,
        allow_missing_columns: false,
    }))
}

/// `plan`, the input of a `|>`, with the operator after it.
/// <https://spark.apache.org/docs/latest/sql-pipe-syntax.html>
fn query_plan_with_pipe(
    plan: spec::QueryPlan,
    operator: PipeOperator,
) -> SqlResult<spec::QueryPlan> {
    let own_columns = |plan| {
        Box::new(spec::QueryPlan::new(spec::QueryNode::PipeInput {
            input: Box::new(plan),
        }))
    };
    let project = |plan, expressions, clause| {
        spec::QueryPlan::new(spec::QueryNode::Project {
            input: Some(Box::new(plan)),
            expressions,
            pipe: Some(clause),
        })
    };
    let named_expressions = |items: Sequence<NamedExpr, Comma>| {
        let expressions = items.into_items().map(from_ast_named_expression);
        expressions.collect::<SqlResult<Vec<_>>>()
    };
    let star = |wildcard_options| spec::Expr::UnresolvedStar {
        target: None,
        plan_id: None,
        wildcard_options,
    };
    Ok(match operator {
        PipeOperator::Select(select, window) => {
            let SelectClause {
                select: _,
                hints,
                quantifier,
                projection,
            } = *select;
            let expressions = named_expressions(projection)?;
            let plan = project(plan, expressions, spec::PipeClause::Select);
            let plan = query_plan_with_select_modifiers(plan, quantifier, hints)?;
            match window {
                Some(window) => spec::QueryPlan::new(spec::QueryNode::NamedWindows {
                    input: Box::new(plan),
                    windows: from_ast_named_windows(window.items.into_items().collect())?,
                }),
                None => plan,
            }
        }
        PipeOperator::Extend(_, items) => {
            let mut expressions = vec![star(Default::default())];
            for expression in named_expressions(items)? {
                if matches!(expression, spec::Expr::UnresolvedStar { .. }) {
                    return Err(SqlError::invalid(
                        "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid usage of '*' in |> EXTEND.",
                    ));
                }
                expressions.push(expression);
            }
            project(plan, expressions, spec::PipeClause::Extend)
        }
        // One after the other, as each can read the column that the last one set.
        PipeOperator::Set(_, assignments) => {
            let assignments = assignments.into_items().collect::<Vec<_>>();
            check_chain(assignments.len() + 1)?;
            assignments.into_iter().try_fold(plan, |plan, assignment| {
                let PipeAssignment {
                    column,
                    equals: _,
                    value,
                } = assignment;
                let mut names = column.0.into_items();
                let (Some(column), None) = (names.next(), names.next()) else {
                    return Err(SqlError::invalid(
                        "Operation not allowed: SQL pipe syntax |> SET operator with multi-part assignment key (only single-part keys are allowed).",
                    ));
                };
                let replaced = spec::WildcardReplaceColumn {
                    expression: Box::new(from_ast_expression(value)?),
                    column_name: column.value.into(),
                    as_keyword: true,
                };
                let options = spec::WildcardOptions {
                    replace_columns: Some(vec![replaced]),
                    ..Default::default()
                };
                Ok(project(plan, vec![star(options)], spec::PipeClause::Set))
            })?
        }
        PipeOperator::Drop(_, columns) => {
            let columns = columns.into_items().map(|column| column.value.into());
            let options = spec::WildcardOptions {
                except_columns: Some(columns.collect()),
                ..Default::default()
            };
            project(plan, vec![star(options)], spec::PipeClause::Select)
        }
        PipeOperator::As(_, name) => spec::QueryPlan::new(spec::QueryNode::TableAlias {
            input: Box::new(plan),
            name: name.value.into(),
            columns: vec![],
        }),
        PipeOperator::Where(WhereClause {
            r#where: _,
            condition,
        }) => query_plan_with_filter(*own_columns(plan), condition)?,
        PipeOperator::Pivot(pivot) => {
            query_plan_with_table_modifier(plan, TableModifier::Pivot(*pivot))?
        }
        PipeOperator::Unpivot(unpivot) => {
            query_plan_with_table_modifier(plan, TableModifier::Unpivot(*unpivot))?
        }
        PipeOperator::Sample(sample) => query_plan_with_table_sample(plan, *sample)?,
        PipeOperator::Join(join) => query_plan_with_join(plan, *join)?,
        PipeOperator::SetOperation(operator, quantifier, right) => {
            let right = from_ast_query_term(*right)?;
            query_plan_with_set_operation(plan, operator, quantifier, right)
        }
        PipeOperator::GroupBy(_, group_by) => {
            query_plan_with_pipe_aggregate(plan, vec![], Some(group_by))?
        }
        PipeOperator::Aggregate(_, items, group_by) => {
            query_plan_with_pipe_aggregate(plan, named_expressions(items)?, group_by)?
        }
        PipeOperator::Modifiers(modifiers) => {
            let PipeModifiers {
                order_by,
                cluster_by,
                distribute_by,
                sort_by,
                limit,
                offset,
            } = *modifiers;
            let is_sorted = order_by.is_some()
                || cluster_by.is_some()
                || distribute_by.is_some()
                || sort_by.is_some();
            let is_limited = limit.is_some() || offset.is_some();
            if is_sorted && is_limited {
                return Err(SqlError::invalid(
                    "[MULTIPLE_QUERY_RESULT_CLAUSES_WITH_PIPE_OPERATORS] ORDER BY and LIMIT cannot coexist in the same SQL pipe operator using '|>'. Please separate the multiple result clauses into separate pipe operators and then retry the query again.",
                ));
            }
            if !is_sorted && !is_limited {
                return Err(SqlError::invalid(
                    "[PARSE_SYNTAX_ERROR] Syntax error: expected an operator after '|>'.",
                ));
            }
            let modifiers = [
                order_by.map(QueryModifier::OrderBy),
                cluster_by.map(QueryModifier::ClusterBy),
                distribute_by.map(QueryModifier::DistributeBy),
                sort_by.map(QueryModifier::SortBy),
                limit.map(QueryModifier::Limit),
                offset.map(QueryModifier::Offset),
            ];
            let modifiers = modifiers.into_iter().flatten().collect::<Vec<_>>();
            query_plan_with_modifiers(*own_columns(plan), modifiers.try_into()?)?
        }
    })
}

/// `plan |> AGGREGATE aggregates GROUP BY group_by`, whose columns are those that it groups by and
/// then the aggregates.
fn query_plan_with_pipe_aggregate(
    plan: spec::QueryPlan,
    aggregates: Vec<spec::Expr>,
    group_by: Option<PipeGroupByClause>,
) -> SqlResult<spec::QueryPlan> {
    let keys = group_by.map(|group_by| {
        let keys = group_by.expressions.into_items();
        keys.map(from_ast_named_expression).collect()
    });
    let keys: Vec<spec::Expr> = keys.transpose()?.unwrap_or_default();
    let grouping = keys.iter().map(|key| match key {
        spec::Expr::Alias { expr, .. } => expr.as_ref().clone(),
        key => key.clone(),
    });
    Ok(spec::QueryPlan::new(spec::QueryNode::Aggregate(
        spec::Aggregate {
            input: Box::new(plan),
            grouping: grouping.collect(),
            grouping_sets: None,
            aggregate: keys.iter().cloned().chain(aggregates).collect(),
            having: None,
            with_grouping_expressions: false,
            is_pipe: true,
        },
    )))
}

fn from_ast_query_table(name: ObjectName) -> SqlResult<spec::QueryPlan> {
    Ok(spec::QueryPlan::new(spec::QueryNode::Read {
        is_streaming: false,
        read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
            name: from_ast_object_name(name)?,
            temporal: None,
            sample: None,
            options: Default::default(),
        })),
    }))
}

fn from_ast_values(values: ValuesClause) -> SqlResult<spec::QueryPlan> {
    let ValuesClause {
        values: _,
        expressions,
        alias,
    } = values;
    let rows = expressions
        .into_items()
        .map(|row| match row {
            Expr::Atom(AtomExpr::Tuple(_, expressions, _)) => expressions
                .into_items()
                .map(from_ast_named_expression)
                .map(|result| result.map(expr_with_default_column_values))
                .collect::<SqlResult<Vec<_>>>(),
            x => Ok(vec![expr_with_default_column_values(from_ast_expression(
                x,
            )?)]),
        })
        .collect::<SqlResult<Vec<_>>>()?;
    let plan = spec::QueryPlan::new(spec::QueryNode::Values(rows));
    query_plan_with_table_alias(plan, alias)
}

fn from_ast_table(
    input: Option<spec::QueryPlan>,
    table: TableWithJoins,
) -> SqlResult<spec::QueryPlan> {
    let TableWithJoins {
        lateral,
        table,
        extensions,
    } = table;
    if lateral.is_some() {
        let count = extensions.len();
        let plan = below(count, || match &table {
            TableFactor::TableFunction { .. } => {
                query_plan_with_lateral_table_factor(input, table, false)
            }
            TableFactor::Query { .. } => {
                query_plan_with_lateral_subquery(input, table, None, spec::JoinType::Cross)
            }
            _ => Err(SqlError::invalid(
                "expected function or subquery for lateral table factor",
            )),
        })?;
        extensions
            .into_iter()
            .try_fold(plan, query_plan_with_table_extension)
    } else {
        query_plan_with_table_factor(input, table, extensions)
    }
}

pub fn from_ast_tables(tables: Vec<TableWithJoins>) -> SqlResult<spec::QueryPlan> {
    // Each table is below the joins with those after it.
    let plan = below(tables.len(), || {
        tables
            .into_iter()
            .try_fold(None, |plan, table| from_ast_table(plan, table).map(Some))
    })?
    .unwrap_or_else(|| {
        spec::QueryPlan::new(spec::QueryNode::Empty {
            produce_one_row: true,
        })
    });
    Ok(plan)
}

pub fn from_ast_table_factor_with_joins(
    table: TableFactor,
    extensions: Vec<TableExtension>,
) -> SqlResult<spec::QueryPlan> {
    below(extensions.len(), || {
        let plan = from_ast_table_factor(table)?;
        extensions
            .into_iter()
            .try_fold(plan, query_plan_with_table_extension)
    })
}

fn query_plan_with_table_extension(
    plan: spec::QueryPlan,
    extension: TableExtension,
) -> SqlResult<spec::QueryPlan> {
    match extension {
        TableExtension::Join(join) => query_plan_with_join(plan, *join),
        TableExtension::Modifier(modifier, alias) => {
            let plan = query_plan_with_table_modifier(plan, *modifier)?;
            query_plan_with_table_alias(plan, alias)
        }
    }
}

fn from_ast_table_factor(table: TableFactor) -> SqlResult<spec::QueryPlan> {
    let modifiers = match &table {
        TableFactor::Query { modifiers, .. }
        | TableFactor::Nested { modifiers, .. }
        | TableFactor::Identifier { modifiers, .. }
        | TableFactor::TableFunction { modifiers, .. }
        | TableFactor::Name { modifiers, .. } => modifiers.len(),
        TableFactor::Values { .. } | TableFactor::File { .. } => 0,
    };
    below(modifiers + 1, || from_ast_nested_table_factor(table))
}

fn from_ast_nested_table_factor(table: TableFactor) -> SqlResult<spec::QueryPlan> {
    match table {
        TableFactor::Name {
            name,
            temporal,
            options,
            sample,
            modifiers,
            alias,
        } => {
            let temporal = temporal.map(|t| from_ast_temporal(*t)).transpose()?;
            let sample = sample.map(|s| from_ast_table_sample(*s)).transpose()?;
            let (sample, rows) = match sample {
                Some(TableSampling::Fraction(sample)) => (Some(sample), None),
                Some(TableSampling::Rows(rows)) => (None, Some(rows)),
                None => (None, None),
            };
            let plan = spec::QueryPlan::new(spec::QueryNode::Read {
                is_streaming: false,
                read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                    name: from_ast_object_name(name)?,
                    temporal,
                    sample,
                    options: from_ast_table_options(options)?,
                })),
            });
            let plan = match rows {
                Some(rows) => query_plan_with_row_sample(plan, rows),
                None => plan,
            };
            let plan = query_plan_with_table_modifiers(plan, modifiers)?;
            query_plan_with_table_alias(plan, alias)
        }
        TableFactor::Query {
            left: _,
            query,
            right: _,
            sample,
            modifiers,
            alias,
        } => {
            let plan = from_ast_query(query)?;
            let plan = if let Some(sample) = sample {
                query_plan_with_table_sample(plan, *sample)?
            } else {
                plan
            };
            // Like Spark, alias an unaliased derived table so that enclosing
            // operators cannot resolve columns hidden inside the subquery.
            let plan = if alias.is_none() {
                spec::QueryPlan::new(spec::QueryNode::TableAlias {
                    input: Box::new(plan),
                    name: spec::Identifier::from(AUTO_GENERATED_SUBQUERY_NAME),
                    columns: vec![],
                })
            } else {
                plan
            };
            let plan = query_plan_with_table_modifiers(plan, modifiers)?;
            query_plan_with_table_alias(plan, alias)
        }
        TableFactor::Nested {
            left: _,
            table,
            right: _,
            modifiers,
            alias,
        } => {
            let plan = from_ast_table(None, *table)?;
            let plan = query_plan_with_table_modifiers(plan, modifiers)?;
            query_plan_with_table_alias(plan, alias)
        }
        TableFactor::TableFunction {
            function,
            modifiers,
            alias,
        } => {
            let TableFunction {
                name,
                left: _,
                arguments,
                right: _,
            } = function;
            let (arguments, named_arguments) = arguments
                .map(|x| from_ast_function_arguments(x.into_items()))
                .transpose()?
                .unwrap_or_default();
            let name = from_ast_object_name(name)?;
            let plan = spec::QueryPlan::new(spec::QueryNode::Read {
                is_streaming: false,
                read_type: spec::ReadType::Udtf(Box::new(spec::ReadUdtf {
                    name,
                    arguments,
                    named_arguments,
                    options: Default::default(),
                })),
            });
            let plan = query_plan_with_table_modifiers(plan, modifiers)?;
            query_plan_with_table_alias(plan, alias)
        }
        TableFactor::Values { values, alias } => {
            let plan = from_ast_values(values)?;
            query_plan_with_table_alias(plan, alias)
        }
        TableFactor::File { path, alias } => {
            // The same read as `read_files('<path>')`.
            let plan = spec::QueryPlan::new(spec::QueryNode::Read {
                is_streaming: false,
                read_type: spec::ReadType::Udtf(Box::new(spec::ReadUdtf {
                    name: spec::ObjectName::bare("read_files"),
                    arguments: vec![spec::Expr::Literal(spec::Literal::Utf8 {
                        value: Some(from_ast_string(path)?),
                    })],
                    named_arguments: vec![],
                    options: Default::default(),
                })),
            });
            query_plan_with_table_alias(plan, alias)
        }
        TableFactor::Identifier {
            identifier: _,
            left: _,
            expr,
            right: _,
            modifiers,
            alias,
        } => {
            let plan = spec::QueryPlan::new(spec::QueryNode::Read {
                is_streaming: false,
                read_type: spec::ReadType::DynamicTable(Box::new(spec::ReadDynamicTable {
                    name: from_ast_expression(expr)?,
                    sample: None,
                    options: Default::default(),
                })),
            });
            let plan = query_plan_with_table_modifiers(plan, modifiers)?;
            query_plan_with_table_alias(plan, alias)
        }
    }
}

fn from_ast_temporal(temporal: TemporalClause) -> SqlResult<spec::TableTemporal> {
    match temporal {
        TemporalClause::Version {
            r#for: _,
            version: _,
            as_of: _,
            value,
        } => Ok(spec::TableTemporal::Version {
            value: from_ast_expression(value)?,
        }),
        TemporalClause::Timestamp {
            r#for: _,
            timestamp: _,
            as_of: _,
            value,
        } => {
            if references_columns(&value) {
                return Err(SqlError::invalid(
                    "[_LEGACY_ERROR_TEMP_0056] Invalid time travel spec: timestamp expression cannot refer to any columns.",
                ));
            }
            Ok(spec::TableTemporal::Timestamp {
                value: from_ast_expression(value)?,
            })
        }
    }
}

fn from_ast_bucket_count(bucket: IntegerLiteral) -> SqlResult<usize> {
    let IntegerLiteral { value, span: _ } = bucket;
    usize::try_from(value).map_err(|_| SqlError::invalid(format!("bucket count: {value}")))
}

/// The value of a percentage written as Spark's grammar takes it: a number, maybe negated.
fn literal_percent(value: &Expr) -> Option<f64> {
    match value {
        Expr::Atom(AtomExpr::NumberLiteral(number)) if number.suffix.is_none() => {
            number.value.parse().ok()
        }
        Expr::UnaryOperator(UnaryOperator::Minus(_), value) => literal_percent(value).map(|v| -v),
        _ => None,
    }
}

/// What `TABLESAMPLE` keeps of a table.
enum TableSampling {
    /// A fraction of the rows, or of the files.
    Fraction(spec::TableSample),
    /// `TABLESAMPLE (n ROWS)`: the first `n` rows, whichever they are.
    Rows(spec::Expr),
}

fn query_plan_with_table_sample(
    plan: spec::QueryPlan,
    sample: TableSampleClause,
) -> SqlResult<spec::QueryPlan> {
    Ok(match from_ast_table_sample(sample)? {
        TableSampling::Fraction(sample) => spec::QueryPlan::new(spec::QueryNode::TableSample {
            input: Box::new(plan),
            sample,
        }),
        TableSampling::Rows(rows) => query_plan_with_row_sample(plan, rows),
    })
}

/// Spark plans a sample of a number of rows as a limit too.
fn query_plan_with_row_sample(plan: spec::QueryPlan, rows: spec::Expr) -> spec::QueryPlan {
    spec::QueryPlan::new(spec::QueryNode::Limit {
        input: Box::new(plan),
        skip: None,
        limit: Some(rows),
    })
}

fn from_ast_table_sample(sample: TableSampleClause) -> SqlResult<TableSampling> {
    let TableSampleClause {
        sample: _,
        kind,
        left: _,
        method,
        right: _,
        repeatable,
    } = sample;
    let system = matches!(kind, Some(TableSampleKind::System(_)));
    if system {
        if repeatable.is_some() {
            return Err(SqlError::unsupported(
                "[UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_REPEATABLE] The feature is not supported: TABLESAMPLE SYSTEM does not support the REPEATABLE clause. Use TABLESAMPLE BERNOULLI for repeatable sampling with a seed.",
            ));
        }
        let unsupported = match method {
            TableSampleMethod::Percent { .. } => None,
            TableSampleMethod::Rows { .. } => Some("ROWS"),
            TableSampleMethod::Buckets { .. } => Some("BUCKET"),
        };
        if let Some(unsupported) = unsupported {
            return Err(SqlError::unsupported(format!(
                "[UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_SAMPLE_METHOD] The feature is not supported: TABLESAMPLE SYSTEM does not support {unsupported} sampling. Only PERCENT sampling is supported."
            )));
        }
    }
    let method = match method {
        TableSampleMethod::Percent { value, percent: _ } => {
            if let Some(percent) = literal_percent(&value) {
                // Spark's parser checks a literal percentage, as `RandomSampler` would, within
                // its rounding epsilon.
                let fraction = percent / 100.0;
                if !(-1e-6..=1.0 + 1e-6).contains(&fraction) {
                    return Err(SqlError::invalid(format!(
                        "[_LEGACY_ERROR_TEMP_0064] Sampling fraction ({fraction:?}) must be on interval [0, 1]."
                    )));
                }
            }
            spec::TableSampleMethod::Percent {
                value: Box::new(from_ast_expression(value)?),
            }
        }
        TableSampleMethod::Rows { value, rows: _ } => {
            return Ok(TableSampling::Rows(from_ast_expression(value)?));
        }
        TableSampleMethod::Buckets {
            bucket: _,
            numerator,
            out_of: _,
            denominator,
        } => {
            let numerator = from_ast_bucket_count(numerator)?;
            let denominator = from_ast_bucket_count(denominator)?;
            let fraction = numerator as f64 / denominator as f64;
            if !(0.0..=1.0).contains(&fraction) {
                return Err(SqlError::invalid(format!(
                    "[_LEGACY_ERROR_TEMP_0064] Sampling fraction ({fraction}) must be on interval [0, 1]."
                )));
            }
            spec::TableSampleMethod::Bucket {
                numerator,
                denominator,
            }
        }
    };
    let seed = repeatable.map(|x| {
        let TableSampleRepeatable {
            repeatable: _,
            left: _,
            seed: IntegerLiteral { value, span: _ },
            right: _,
        } = x;
        value
    });
    Ok(TableSampling::Fraction(spec::TableSample {
        method,
        seed,
        system,
    }))
}

fn from_ast_column_name(name: ObjectName) -> SqlResult<spec::Expr> {
    Ok(spec::Expr::UnresolvedAttribute {
        name: from_ast_object_name(name)?,
        plan_id: None,
        is_metadata_column: false,
    })
}

fn query_plan_with_table_modifiers(
    plan: spec::QueryPlan,
    modifier: Vec<TableModifier>,
) -> SqlResult<spec::QueryPlan> {
    modifier
        .into_iter()
        .try_fold(plan, query_plan_with_table_modifier)
}

fn query_plan_with_table_modifier(
    plan: spec::QueryPlan,
    modifier: TableModifier,
) -> SqlResult<spec::QueryPlan> {
    match modifier {
        TableModifier::Pivot(pivot) => {
            let PivotClause {
                pivot: _,
                left: _,
                aggregates,
                r#for: _,
                columns,
                r#in: _,
                values,
                right: _,
            } = pivot;
            let aggregate = aggregates
                .into_items()
                .map(from_ast_named_expression)
                .collect::<SqlResult<Vec<_>>>()?;
            let columns = match columns {
                Either::Left(column) => vec![column.value.into()],
                Either::Right(columns) => from_ast_identifier_list(columns)?,
            };
            let columns = columns
                .into_iter()
                .map(|c| spec::Expr::UnresolvedAttribute {
                    name: spec::ObjectName::bare(c),
                    plan_id: None,
                    is_metadata_column: false,
                })
                .collect();
            let NamedExprList {
                left: _,
                items: values,
                right: _,
            } = values;
            let values = values
                .into_items()
                .map(|e| {
                    let NamedExpr { expr, alias } = e;
                    let expr = match expr {
                        Expr::Atom(AtomExpr::Tuple(_, expressions, _)) => expressions
                            .into_items()
                            .map(from_ast_named_expression)
                            .collect::<SqlResult<Vec<_>>>()?,
                        _ => vec![from_ast_expression(expr)?],
                    };
                    // Pivot values are foldable expressions (literals, typed literals such as
                    // `DATE'...'`, or casts); the resolver evaluates each to a scalar. Passing the
                    // expressions through here lets all of those forms work, matching Spark.
                    let values = expr;
                    let alias = match alias {
                        Some((_, Either::Left(x))) => Some(x.value.into()),
                        Some((_, Either::Right(IdentList { .. }))) => {
                            return Err(SqlError::invalid("multiple alias for pivot value"));
                        }
                        None => None,
                    };
                    Ok(spec::PivotValue { values, alias })
                })
                .collect::<SqlResult<Vec<_>>>()?;
            Ok(spec::QueryPlan::new(spec::QueryNode::Pivot(spec::Pivot {
                input: Box::new(plan),
                grouping: None,
                aggregate,
                columns,
                values,
            })))
        }
        TableModifier::Unpivot(unpivot) => {
            let UnpivotClause {
                unpivot: _,
                nulls,
                left: _,
                columns,
                right: _,
            } = unpivot;
            let include_nulls = match nulls {
                Some(UnpivotNulls::IncludeNulls(_, _)) => true,
                None | Some(UnpivotNulls::ExcludeNulls(_, _)) => false,
            };
            let (values, name, columns) = match columns {
                UnpivotColumns::SingleValue {
                    values,
                    r#for: _,
                    name,
                    r#in: _,
                    left: _,
                    columns,
                    right: _,
                } => {
                    let columns = columns
                        .into_items()
                        .map(|(item, alias)| (vec![item], alias.map(|(_, alias)| alias)))
                        .collect::<Vec<_>>();
                    (vec![values], name, columns)
                }
                UnpivotColumns::MultiValue {
                    values:
                        IdentList {
                            left: _,
                            names: values,
                            right: _,
                        },
                    r#for: _,
                    name,
                    r#in: _,
                    left: _,
                    columns,
                    right: _,
                } => {
                    let values = values.into_items().collect();
                    let columns = columns
                        .into_items()
                        .map(|(item, alias)| {
                            let UnpivotColumnSet {
                                left: _,
                                names: items,
                                right: _,
                            } = item;
                            (items.into_items().collect(), alias.map(|(_, alias)| alias))
                        })
                        .collect::<Vec<_>>();
                    (values, name, columns)
                }
            };
            let variable_column_name = name.value.into();
            let value_column_names = values.into_iter().map(|x| x.value.into()).collect();
            let values = columns
                .into_iter()
                .map(|(columns, alias)| {
                    let columns = columns
                        .into_iter()
                        .map(from_ast_column_name)
                        .collect::<SqlResult<Vec<_>>>()?;
                    let alias = alias.map(|alias| alias.value.into());
                    Ok(spec::UnpivotValue { columns, alias })
                })
                .collect::<SqlResult<Vec<_>>>()?;
            Ok(spec::QueryPlan::new(spec::QueryNode::Unpivot(
                spec::Unpivot {
                    input: Box::new(plan),
                    ids: None,
                    values: Some(values),
                    variable_column_name,
                    value_column_names,
                    include_nulls,
                },
            )))
        }
        TableModifier::Watermark(watermark) => {
            let WatermarkClause {
                watermark: _,
                event_time,
                delay: _,
                threshold,
            } = *watermark;
            let delay_threshold = threshold.text().trim().to_string();
            // An event time other than a column is a new column, as Spark adds it.
            let (plan, event_time) = match from_ast_named_expression(event_time)? {
                spec::Expr::UnresolvedAttribute {
                    name,
                    plan_id: None,
                    is_metadata_column: false,
                } if name.parts().len() == 1 => (plan, name.parts()[0].as_ref().to_string()),
                spec::Expr::Alias {
                    expr,
                    name,
                    metadata,
                } if name.len() == 1 => {
                    let column = name[0].as_ref().to_string();
                    let plan = spec::QueryPlan::new(spec::QueryNode::Project {
                        input: Some(Box::new(plan)),
                        expressions: vec![
                            spec::Expr::UnresolvedStar {
                                target: None,
                                plan_id: None,
                                wildcard_options: Default::default(),
                            },
                            spec::Expr::Alias {
                                expr,
                                name,
                                metadata,
                            },
                        ],
                        pipe: None,
                    });
                    (plan, column)
                }
                _ => {
                    return Err(SqlError::unsupported(
                        "WATERMARK of an expression without a name: add `AS name`",
                    ));
                }
            };
            Ok(spec::QueryPlan::new(spec::QueryNode::WithWatermark(
                spec::WithWatermark {
                    input: Box::new(plan),
                    event_time,
                    delay_threshold,
                },
            )))
        }
    }
}

pub fn from_ast_with(
    ctes: Sequence<NamedQuery, Comma>,
    recursive: bool,
) -> SqlResult<Vec<spec::CommonTableExpression>> {
    // As Spark 4.2, the names of a WITH clause differ in more than case, whatever
    // `spark.sql.caseSensitive` is. Spark 4.1 let the last of two such names hide the other.
    let mut names = std::collections::HashSet::new();
    let mut duplicates = vec![];
    for cte in ctes.items() {
        let name = cte.name.value.to_lowercase();
        if !names.insert(name.clone()) && !duplicates.contains(&name) {
            duplicates.push(name);
        }
    }
    if !duplicates.is_empty() {
        let duplicates = duplicates
            .iter()
            .map(|n| format!("`{n}`"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(SqlError::invalid(format!(
            "[DUPLICATED_CTE_NAMES] CTE definition can't have duplicate names: {duplicates}."
        )));
    }
    ctes.into_items()
        .map(|cte| {
            let NamedQuery {
                name,
                columns,
                max_recursion_level,
                r#as: _,
                left: _,
                query,
                right: _,
            } = cte;
            let max_recursion_level = match max_recursion_level {
                Some(_) if !recursive => {
                    return Err(SqlError::invalid(
                        "Cannot specify MAX RECURSION LEVEL when the CTE is not marked as RECURSIVE",
                    ));
                }
                Some((_, _, _, level)) => Some(
                    i32::try_from(level.value)
                        .ok()
                        .and_then(|level| usize::try_from(level).ok())
                        .ok_or_else(|| {
                            SqlError::invalid(format!("MAX RECURSION LEVEL {}", level.value))
                        })?,
                ),
                None => None,
            };
            let plan = from_ast_query(query)?;
            let name = spec::Identifier::from(name.value);
            let columns = columns
                .map(from_ast_identifier_list)
                .transpose()?
                .unwrap_or_default();
            let plan = spec::QueryPlan::new(spec::QueryNode::TableAlias {
                input: Box::new(plan),
                name: name.clone(),
                columns,
            });
            Ok(spec::CommonTableExpression {
                name,
                query: plan,
                max_recursion_level,
            })
        })
        .collect::<SqlResult<Vec<_>>>()
}

pub fn from_ast_named_windows(
    windows: Vec<NamedWindow>,
) -> SqlResult<Vec<(spec::Identifier, spec::Window)>> {
    windows
        .into_iter()
        .map(|window| {
            let name = spec::Identifier::from(window.name.value);
            let window = from_ast_window(window.window)?;
            Ok((name, window))
        })
        .collect::<SqlResult<Vec<_>>>()
}

pub fn query_plan_with_filter(
    plan: spec::QueryPlan,
    condition: Expr,
) -> SqlResult<spec::QueryPlan> {
    let condition = from_ast_expression(condition)?;
    Ok(spec::QueryPlan::new(spec::QueryNode::Filter {
        input: Box::new(plan),
        condition,
    }))
}

/// The name of a table and of its columns. Spark's grammar takes the `AS` of `AS (a, b)` as the name.
pub(crate) fn from_ast_alias(
    alias: AliasClause,
) -> SqlResult<(spec::Identifier, Option<Vec<spec::Identifier>>)> {
    let (table, columns) = match alias {
        AliasClause::Table { table, columns, .. } => (table.value, columns),
        AliasClause::Columns { columns, .. } => ("AS".to_string(), Some(columns)),
    };
    Ok((
        table.into(),
        columns.map(from_ast_identifier_list).transpose()?,
    ))
}

fn query_plan_with_table_alias(
    plan: spec::QueryPlan,
    alias: Option<AliasClause>,
) -> SqlResult<spec::QueryPlan> {
    match alias {
        None => Ok(plan),
        Some(alias) => {
            let (name, columns) = from_ast_alias(alias)?;
            Ok(spec::QueryPlan::new(spec::QueryNode::TableAlias {
                input: Box::new(plan),
                name,
                columns: columns.unwrap_or_default(),
            }))
        }
    }
}

fn query_plan_with_table_factor(
    left: Option<spec::QueryPlan>,
    table: TableFactor,
    extensions: Vec<TableExtension>,
) -> SqlResult<spec::QueryPlan> {
    let right = from_ast_table_factor_with_joins(table, extensions)?;
    match left {
        Some(left) => Ok(spec::QueryPlan::new(spec::QueryNode::Join(spec::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: spec::JoinType::Cross,
            join_criteria: None,
            join_data_type: None,
        }))),
        None => Ok(right),
    }
}

fn query_plan_with_join(left: spec::QueryPlan, join: TableJoin) -> SqlResult<spec::QueryPlan> {
    let TableJoin {
        natural,
        operator,
        join: _,
        lateral,
        other: right,
        criteria,
    } = join;
    if lateral.is_some() && natural.is_some() {
        return Err(SqlError::unsupported(
            "[UNSUPPORTED_FEATURE.LATERAL_NATURAL_JOIN] The feature is not supported: NATURAL join \
             with LATERAL correlation.",
        ));
    }
    if lateral.is_some() {
        return match &right {
            TableFactor::TableFunction { .. } => {
                let outer = match operator {
                    None | Some(JoinOperator::Inner(_)) | Some(JoinOperator::Cross(_)) => false,
                    Some(JoinOperator::LeftOuter(_, _)) | Some(JoinOperator::Left(_)) => true,
                    _ => return Err(SqlError::invalid("LATERAL JOIN operator")),
                };
                match criteria {
                    None => query_plan_with_lateral_table_factor(Some(left), right, outer),
                    Some(JoinCriteria::On(_, condition)) if outer => {
                        // The rows of the function are those of a subquery, of which the
                        // condition keeps some.
                        let right = query_plan_with_lateral_table_factor(None, right, false)?;
                        Ok(spec::QueryPlan::new(spec::QueryNode::LateralJoin {
                            left: Box::new(left),
                            right: Box::new(right),
                            join_condition: Some(from_ast_expression(condition)?),
                            join_type: spec::JoinType::LeftOuter,
                        }))
                    }
                    Some(JoinCriteria::On(_, condition)) => {
                        let plan = query_plan_with_lateral_table_factor(Some(left), right, false)?;
                        query_plan_with_filter(plan, condition)
                    }
                    Some(JoinCriteria::Using(..)) => {
                        Err(SqlError::unsupported("LATERAL JOIN with USING"))
                    }
                }
            }
            TableFactor::Query { .. } => {
                let join_type = match operator {
                    None | Some(JoinOperator::Inner(_)) => spec::JoinType::Inner,
                    Some(JoinOperator::LeftOuter(_, _)) | Some(JoinOperator::Left(_)) => {
                        spec::JoinType::LeftOuter
                    }
                    Some(JoinOperator::Cross(_)) => spec::JoinType::Cross,
                    _ => return Err(SqlError::invalid("LATERAL JOIN operator")),
                };
                query_plan_with_lateral_subquery(Some(left), right, criteria, join_type)
            }
            _ => Err(SqlError::invalid(
                "expected function or subquery for lateral join",
            )),
        };
    }
    let right = from_ast_table_factor(right)?;
    let join_type = match operator {
        None | Some(JoinOperator::Inner(_)) => spec::JoinType::Inner,
        Some(JoinOperator::LeftOuter(_, _)) | Some(JoinOperator::Left(_)) => {
            spec::JoinType::LeftOuter
        }
        Some(JoinOperator::RightOuter(_, _)) | Some(JoinOperator::Right(_)) => {
            spec::JoinType::RightOuter
        }
        Some(JoinOperator::FullOuter(_, _))
        | Some(JoinOperator::Full(_))
        | Some(JoinOperator::Outer(_)) => spec::JoinType::FullOuter,
        Some(JoinOperator::Cross(_)) => spec::JoinType::Cross,
        Some(JoinOperator::Semi(_)) | Some(JoinOperator::LeftSemi(_, _)) => {
            spec::JoinType::LeftSemi
        }
        Some(JoinOperator::RightSemi(_, _)) => spec::JoinType::RightSemi,
        Some(JoinOperator::Anti(_)) | Some(JoinOperator::LeftAnti(_, _)) => {
            spec::JoinType::LeftAnti
        }
        Some(JoinOperator::RightAnti(_, _)) => spec::JoinType::RightAnti,
    };
    if natural.is_some() && join_type == spec::JoinType::Cross {
        return Err(SqlError::invalid(
            "[INCOMPATIBLE_JOIN_TYPES] The join types NATURAL and CROSS are incompatible.",
        ));
    }
    let join_criteria = match (natural, criteria) {
        (Some(_), None) => Some(spec::JoinCriteria::Natural),
        (Some(_), Some(_)) => return Err(SqlError::invalid("NATURAL JOIN with criteria")),
        (None, Some(JoinCriteria::On(_, expr))) => {
            let expr = from_ast_expression(expr)?;
            Some(spec::JoinCriteria::On(expr))
        }
        (None, Some(JoinCriteria::Using(_, columns))) => {
            let columns = from_ast_identifier_list(columns)?;
            Some(spec::JoinCriteria::Using(columns))
        }
        (None, None) => None,
    };
    Ok(spec::QueryPlan::new(spec::QueryNode::Join(spec::Join {
        left: Box::new(left),
        right: Box::new(right),
        join_type,
        join_criteria,
        join_data_type: None,
    })))
}

fn query_plan_with_lateral_table_factor(
    input: Option<spec::QueryPlan>,
    table: TableFactor,
    outer: bool,
) -> SqlResult<spec::QueryPlan> {
    let TableFactor::TableFunction {
        function:
            TableFunction {
                name,
                left: _,
                arguments,
                right: _,
            },
        modifiers,
        alias,
    } = table
    else {
        return Err(SqlError::invalid(
            "expected function for lateral table factor",
        ));
    };
    if !modifiers.is_empty() {
        return Err(SqlError::invalid(
            "a lateral table function does not take PIVOT, UNPIVOT or WATERMARK",
        ));
    }
    let function = from_ast_object_name(name)?;
    let (arguments, named_arguments) = arguments
        .map(|x| from_ast_function_arguments(x.into_items()))
        .transpose()?
        .unwrap_or_default();
    let (table_alias, column_aliases) = if let Some(alias) = alias {
        let (table, columns) = from_ast_alias(alias)?;
        (Some(vec![table].into()), columns)
    } else {
        (None, None)
    };
    Ok(spec::QueryPlan::new(spec::QueryNode::LateralView {
        input: input.map(Box::new),
        function,
        arguments,
        named_arguments,
        table_alias,
        column_aliases,
        outer,
    }))
}

fn query_plan_with_lateral_views(
    plan: spec::QueryPlan,
    lateral_views: Vec<LateralViewClause>,
) -> SqlResult<spec::QueryPlan> {
    lateral_views
        .into_iter()
        .try_fold(plan, |plan, lateral_view| -> SqlResult<_> {
            let LateralViewClause {
                lateral_view: _,
                outer,
                function,
                left: _,
                arguments,
                right: _,
                table,
                columns,
            } = lateral_view;
            let function = from_ast_object_name(function)?;
            let (arguments, named_arguments) = arguments
                .map(|x| from_ast_function_arguments(x.into_items()))
                .transpose()?
                .unwrap_or_default();
            let table_alias = table.map(from_ast_object_name).transpose()?;
            let column_aliases = if let Some((_, columns)) = columns {
                Some(columns.into_items().map(|x| x.value.into()).collect())
            } else {
                None
            };
            Ok(spec::QueryPlan::new(spec::QueryNode::LateralView {
                input: Some(Box::new(plan)),
                function,
                arguments,
                named_arguments,
                table_alias,
                column_aliases,
                outer: outer.is_some(),
            }))
        })
}

fn query_plan_with_lateral_subquery(
    input: Option<spec::QueryPlan>,
    table: TableFactor,
    criteria: Option<JoinCriteria>,
    join_type: spec::JoinType,
) -> SqlResult<spec::QueryPlan> {
    let TableFactor::Query {
        left: _,
        query,
        right: _,
        sample,
        modifiers,
        alias,
    } = table
    else {
        return Err(SqlError::invalid("expected subquery for lateral join"));
    };
    if sample.is_some() || !modifiers.is_empty() {
        return Err(SqlError::unsupported(
            "TABLESAMPLE, PIVOT, UNPIVOT or WATERMARK of a LATERAL subquery",
        ));
    }

    let right = from_ast_query(query)?;
    let right = query_plan_with_table_alias(right, alias)?;
    let left = input.unwrap_or_else(|| {
        spec::QueryPlan::new(spec::QueryNode::Empty {
            produce_one_row: true,
        })
    });

    let join_condition = match criteria {
        Some(JoinCriteria::On(_, expr)) => Some(from_ast_expression(expr)?),
        Some(JoinCriteria::Using(_, _)) => {
            return Err(SqlError::unsupported("LATERAL JOIN with USING"));
        }
        None => None,
    };

    Ok(spec::QueryPlan::new(spec::QueryNode::LateralJoin {
        left: Box::new(left),
        right: Box::new(right),
        join_condition,
        join_type,
    }))
}
