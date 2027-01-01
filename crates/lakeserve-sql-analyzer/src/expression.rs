use std::iter::once;

use chrono::{NaiveDate, NaiveTime};
use lakeserve_common::spec::{self};
use lakeserve_common::stack::{check_chain, deeper};
use lakeserve_common::utils::datetime::SpecialDatetime;
use lakeserve_sql_parser::ast::expression::{
    AtomExpr, BinaryOperator, CaseElse, CaseWhen, DuplicateTreatment, Expr, FilterClause,
    FunctionArgument, FunctionArgumentList, FunctionExpr, GroupingAnalytics, GroupingColumns,
    GroupingElement, GroupingExpr, GroupingSet, LambdaFunctionParameters, NullTreatment,
    OrderByExpr, OrderDirection, OrderNulls, OverClause, PatternEscape, PatternQuantifier,
    TableArgumentExprs, TableArgumentOrder, TableArgumentPartitioning, TableArgumentPartitions,
    TableArgumentSortItems, TableExpr, TrimExpr, UnaryOperator, VariantPath, VariantPathElement,
    VariantPathStart, VariantPathStep, WildcardExcept, WindowFrame, WindowFrameBound,
    WindowModifier, WindowSpec, WithinGroupClause,
};
use lakeserve_sql_parser::ast::identifier::{ObjectName, QualifiedWildcard};
use lakeserve_sql_parser::ast::literal::{NumberLiteral, StringLiteral};
use lakeserve_sql_parser::ast::operator::Comma;
use lakeserve_sql_parser::ast::query::{
    ClusterByClause, DistributeByClause, IdentList, NamedExpr, OrderByClause, PartitionByClause,
    SortByClause,
};
use lakeserve_sql_parser::common::Sequence;
use lakeserve_sql_parser::tree::TreeText;

use crate::data_type::from_ast_data_type;
use crate::error::{SqlError, SqlResult};
use crate::literal::interval::{IntervalValue, from_ast_signed_interval};
use crate::literal::utils::{Signed, trim_all};
use crate::parse_checks::is_resolved_literal;
use crate::parser::{parse_date, parse_time, parse_timestamp};
use crate::query::{from_ast_named_expression, from_ast_query};
use crate::value::{
    from_ast_boolean_literal, from_ast_number_literal, from_ast_string, from_ast_string_literal,
    from_ast_typed_literal,
};

/// The most columns of a `CUBE` written out as grouping sets, for 32,768 of them.
const MAX_EXPANDED_CUBE_COLUMNS: usize = 15;

#[derive(Default)]
struct WindowModifiers {
    cluster_by: Option<Vec<Expr>>,
    partition_by: Option<Vec<Expr>>,
    order_by: Option<Vec<OrderByExpr>>,
}

impl TryFrom<Vec<WindowModifier>> for WindowModifiers {
    type Error = SqlError;

    fn try_from(value: Vec<WindowModifier>) -> SqlResult<Self> {
        let mut output = Self::default();
        for modifier in value {
            match modifier {
                WindowModifier::ClusterBy(ClusterByClause {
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
                WindowModifier::PartitionBy(PartitionByClause {
                    partition_by: _,
                    items,
                })
                | WindowModifier::DistributeBy(DistributeByClause {
                    distribute_by: _,
                    items,
                }) => {
                    if output
                        .partition_by
                        .replace(items.into_items().collect())
                        .is_some()
                    {
                        return Err(SqlError::invalid(
                            "duplicated PARTITION BY or DISTRIBUTED BY clause",
                        ));
                    }
                }
                WindowModifier::OrderBy(OrderByClause { order_by: _, items })
                | WindowModifier::SortBy(SortByClause { sort_by: _, items }) => {
                    if output
                        .order_by
                        .replace(items.into_items().collect())
                        .is_some()
                    {
                        return Err(SqlError::invalid("duplicated ORDER BY or SORT BY clause"));
                    }
                }
            }
        }
        Ok(output)
    }
}
fn negated(expr: spec::Expr) -> spec::Expr {
    function_call("not", vec![expr])
}

/// The path in the form of a JSON path, and its last name, which is that of the column.
fn from_ast_variant_path(path: VariantPath) -> SqlResult<(String, Option<String>)> {
    fn push_name(name: String, text: &mut String, last: &mut Option<String>) {
        if name.contains(['.', '[', '\'', '"', '`', '\\']) || name.is_empty() {
            let name = name.replace('\\', "\\\\").replace('\'', "\\'");
            text.push_str(&format!("['{name}']"));
        } else {
            text.push('.');
            text.push_str(&name);
        }
        *last = Some(name);
    }

    let mut text = "$".to_string();
    let mut last = None;
    let push_element = |element, text: &mut String, last: &mut Option<String>| {
        match element {
            VariantPathElement::Name(name) => push_name(from_ast_string(name)?, text, last),
            VariantPathElement::Index(index) => {
                if index.suffix.is_some() || !index.value.bytes().all(|c| c.is_ascii_digit()) {
                    return Err(SqlError::invalid(format!(
                        "position in a variant's array: {}",
                        index.value
                    )));
                }
                text.push_str(&format!("[{}]", index.value));
            }
        }
        Ok(())
    };
    match path.first {
        VariantPathStart::Field(name) => push_name(name.value, &mut text, &mut last),
        VariantPathStart::Element(_, element, _) => {
            push_element(element, &mut text, &mut last)?;
        }
    }
    for step in path.steps {
        match step {
            VariantPathStep::Field(_, name) => push_name(name.value, &mut text, &mut last),
            VariantPathStep::Element(_, element, _) => {
                push_element(element, &mut text, &mut last)?;
            }
        }
    }
    Ok((text, last))
}

fn function_call(name: &str, arguments: Vec<spec::Expr>) -> spec::Expr {
    spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
        function_name: spec::ObjectName::bare(name),
        arguments,
        named_arguments: vec![],
        is_distinct: false,
        is_user_defined_function: false,
        is_internal: None,
        ignore_nulls: None,
        filter: None,
        order_by: None,
    })
}

#[expect(clippy::type_complexity)]
pub(crate) fn from_ast_function_arguments(
    args: impl IntoIterator<Item = FunctionArgument>,
) -> SqlResult<(Vec<spec::Expr>, Vec<(spec::Identifier, spec::Expr)>)> {
    let mut arguments = vec![];
    let mut named_arguments = vec![];
    for arg in args {
        match arg {
            FunctionArgument::Named(name, _, expr) => {
                let expr = from_ast_expression(expr)?;
                named_arguments.push((name.value.into(), expr));
            }
            FunctionArgument::Unnamed(expr) => {
                if !named_arguments.is_empty() {
                    return Err(SqlError::analysis(
                        "[UNEXPECTED_POSITIONAL_ARGUMENT] Positional argument follows a named (keyword) argument.",
                    ));
                }
                let expr = from_ast_expression(expr)?;
                arguments.push(expr);
            }
        }
    }
    Ok((arguments, named_arguments))
}

pub fn from_ast_object_name(name: ObjectName) -> SqlResult<spec::ObjectName> {
    let ObjectName(parts) = name;
    Ok(parts
        .into_items()
        .map(|i| i.value)
        .collect::<Vec<_>>()
        .into())
}

fn from_ast_wildcard_except(except: Option<WildcardExcept>) -> spec::WildcardOptions {
    spec::WildcardOptions {
        except_columns: except.map(|except| {
            let names = except.columns.into_items();
            names.map(|name| name.value.into()).collect()
        }),
        ..Default::default()
    }
}

pub fn from_ast_qualified_wildcard(wildcard: QualifiedWildcard) -> SqlResult<spec::ObjectName> {
    let QualifiedWildcard(qualifier, _, _) = wildcard;
    Ok(qualifier
        .into_items()
        .map(|x| x.value)
        .collect::<Vec<_>>()
        .into())
}

fn from_ast_unary_operator(op: UnaryOperator) -> SqlResult<String> {
    match op {
        UnaryOperator::Plus(_) => Ok("+".to_string()),
        UnaryOperator::Minus(_) => Ok("-".to_string()),
        UnaryOperator::Not(_) => Ok("not".to_string()),
        UnaryOperator::BitwiseNot(_) => Ok("~".to_string()),
        UnaryOperator::LogicalNot(_) => Ok("!".to_string()),
    }
}

fn from_ast_binary_operator(op: BinaryOperator) -> SqlResult<String> {
    match op {
        BinaryOperator::Plus(_) => Ok("+".to_string()),
        BinaryOperator::Minus(_) => Ok("-".to_string()),
        BinaryOperator::Multiply(_) => Ok("*".to_string()),
        BinaryOperator::Divide(_) => Ok("/".to_string()),
        BinaryOperator::Modulo(_) => Ok("%".to_string()),
        BinaryOperator::StringConcat(_) => Ok("concat".to_string()),
        BinaryOperator::Gt(_) => Ok(">".to_string()),
        BinaryOperator::Lt(_) => Ok("<".to_string()),
        BinaryOperator::GtEq(_) => Ok(">=".to_string()),
        BinaryOperator::LtEq(_) => Ok("<=".to_string()),
        BinaryOperator::Spaceship(_) => Ok("<=>".to_string()),
        BinaryOperator::EqEq(_) => Ok("==".to_string()),
        BinaryOperator::NotEq(_) => Ok("!=".to_string()),
        BinaryOperator::NotGt(_) => Ok("<=".to_string()),
        BinaryOperator::NotLt(_) => Ok(">=".to_string()),
        BinaryOperator::And(_) => Ok("and".to_string()),
        BinaryOperator::Or(_) => Ok("or".to_string()),
        BinaryOperator::BitwiseOr(_) => Ok("|".to_string()),
        BinaryOperator::BitwiseAnd(_) => Ok("&".to_string()),
        BinaryOperator::BitwiseXor(_) => Ok("^".to_string()),
        BinaryOperator::IntegerDivide(_) => Ok("div".to_string()),
        BinaryOperator::Eq(_) => Ok("==".to_string()),
        BinaryOperator::LtGt(_) => Ok("!=".to_string()),
        BinaryOperator::BitwiseShiftLeft(_) => Ok("<<".to_string()),
        BinaryOperator::BitwiseShiftRight(_) => Ok(">>".to_string()),
        BinaryOperator::BitwiseShiftRightUnsigned(_) => Ok(">>>".to_string()),
    }
}

pub(crate) fn from_ast_order_by(order_by: OrderByExpr) -> SqlResult<spec::SortOrder> {
    let OrderByExpr {
        expr,
        direction,
        nulls,
    } = order_by;
    let direction = match direction {
        None => spec::SortDirection::Unspecified,
        Some(OrderDirection::Asc(_)) => spec::SortDirection::Ascending,
        Some(OrderDirection::Desc(_)) => spec::SortDirection::Descending,
    };
    let null_ordering = match nulls {
        None => spec::NullOrdering::Unspecified,
        Some(OrderNulls::First(_, _)) => spec::NullOrdering::NullsFirst,
        Some(OrderNulls::Last(_, _)) => spec::NullOrdering::NullsLast,
    };
    Ok(spec::SortOrder {
        child: Box::new(from_ast_expression(expr)?),
        direction,
        null_ordering,
    })
}

fn from_ast_window_frame(frame: WindowFrame) -> SqlResult<spec::WindowFrame> {
    let (frame_type, start_bound, end_bound) = match frame {
        WindowFrame::Rows(_, start) => (spec::WindowFrameType::Row, start, None),
        WindowFrame::Range(_, start) => (spec::WindowFrameType::Range, start, None),
        WindowFrame::RangeBetween(_, _, start, _, end) => {
            (spec::WindowFrameType::Range, start, Some(end))
        }
        WindowFrame::RowsBetween(_, _, start, _, end) => {
            (spec::WindowFrameType::Row, start, Some(end))
        }
    };
    let lower = from_ast_window_frame_bound(start_bound)?;
    let upper = end_bound
        .map(from_ast_window_frame_bound)
        .transpose()?
        .unwrap_or(spec::WindowFrameBoundary::CurrentRow);
    Ok(spec::WindowFrame {
        frame_type,
        lower,
        upper,
    })
}

fn from_ast_window_frame_bound(bound: WindowFrameBound) -> SqlResult<spec::WindowFrameBoundary> {
    match bound {
        WindowFrameBound::CurrentRow(_, _) => Ok(spec::WindowFrameBoundary::CurrentRow),
        WindowFrameBound::UnboundedPreceding(_, _) => {
            Ok(spec::WindowFrameBoundary::UnboundedPreceding)
        }
        WindowFrameBound::UnboundedFollowing(_, _) => {
            Ok(spec::WindowFrameBoundary::UnboundedFollowing)
        }
        WindowFrameBound::Preceding(e, _) => Ok(spec::WindowFrameBoundary::Preceding(Box::new(
            from_ast_frame_bound_value(e)?,
        ))),
        WindowFrameBound::Following(e, _) => Ok(spec::WindowFrameBoundary::Following(Box::new(
            from_ast_frame_bound_value(e)?,
        ))),
    }
}

/// The value of a `PRECEDING` or `FOLLOWING` frame bound, which Spark's parser requires to be
/// a literal: an expression it builds resolved and foldable.
fn from_ast_frame_bound_value(expr: Expr) -> SqlResult<spec::Expr> {
    if !is_resolved_literal(&expr) {
        return Err(SqlError::invalid(
            "[_LEGACY_ERROR_TEMP_0064] Frame bound value must be a literal.",
        ));
    }
    from_ast_expression(expr)
}

pub fn from_ast_expression(expr: Expr) -> SqlResult<spec::Expr> {
    deeper(|| from_ast_nested_expression(expr))
}

/// The terms of a chain of `AND` or `OR`, as `a`, `b` and `c` of `(a OR b) OR c`, which the parser
/// builds one level deeper for each term.
fn from_ast_logical_chain(left: Expr, op: BinaryOperator, right: Expr) -> SqlResult<spec::Expr> {
    let is_and = matches!(op, BinaryOperator::And(_));
    let mut reversed = vec![right];
    let mut left = left;
    let first = loop {
        match left {
            Expr::BinaryOperator(l, BinaryOperator::And(_), r) if is_and => {
                reversed.push(*r);
                left = *l;
            }
            Expr::BinaryOperator(l, BinaryOperator::Or(_), r) if !is_and => {
                reversed.push(*r);
                left = *l;
            }
            first => break first,
        }
    };
    check_chain(reversed.len() + 1)?;
    let terms = once(first)
        .chain(reversed.into_iter().rev())
        .map(from_ast_expression)
        .collect::<SqlResult<Vec<_>>>()?;
    let operator = if is_and {
        spec::LogicalOperator::And
    } else {
        spec::LogicalOperator::Or
    };
    Ok(spec::Expr::logical_chain(operator, terms))
}

fn from_ast_nested_expression(expr: Expr) -> SqlResult<spec::Expr> {
    match expr {
        Expr::Atom(atom) => from_ast_atom_expression(atom),
        Expr::UnaryOperator(op, expr) => {
            // As in Spark, a minus sign directly before a number is part of the literal, so
            // that `-2147483648` is an INT and `-128Y` a TINYINT.
            let expr = match (&op, *expr) {
                (UnaryOperator::Minus(_), Expr::Atom(AtomExpr::NumberLiteral(literal))) => {
                    return from_ast_number_literal(NumberLiteral {
                        value: format!("-{}", literal.value),
                        ..literal
                    });
                }
                (_, expr) => expr,
            };
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare(from_ast_unary_operator(op)?),
                arguments: vec![from_ast_expression(expr)?],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        Expr::BinaryOperator(
            left,
            op @ (BinaryOperator::And(_) | BinaryOperator::Or(_)),
            right,
        ) => from_ast_logical_chain(*left, op, *right),
        Expr::BinaryOperator(left, op, right) => {
            let op = from_ast_binary_operator(op)?;
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare(op),
                arguments: vec![from_ast_expression(*left)?, from_ast_expression(*right)?],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        Expr::Wildcard(expr, _, _, except) => {
            let expr = from_ast_expression(*expr)?;
            match expr {
                spec::Expr::UnresolvedAttribute {
                    name,
                    plan_id: None,
                    is_metadata_column: false,
                } => Ok(spec::Expr::UnresolvedStar {
                    target: Some(name),
                    plan_id: None,
                    wildcard_options: from_ast_wildcard_except(except),
                }),
                _ => Err(SqlError::invalid("wildcard qualifier")),
            }
        }
        Expr::Field(expr, _, field) => {
            let expr = from_ast_expression(*expr)?;
            match expr {
                spec::Expr::UnresolvedAttribute {
                    name,
                    plan_id,
                    is_metadata_column,
                } => Ok(spec::Expr::UnresolvedAttribute {
                    name: name.child(field.value),
                    plan_id,
                    is_metadata_column,
                }),
                _ => Ok(spec::Expr::UnresolvedExtractValue {
                    child: Box::new(expr),
                    extraction: Box::new(spec::Expr::Literal(spec::Literal::Utf8 {
                        value: Some(field.value),
                    })),
                }),
            }
        }
        Expr::Subscript(expr, _, subscript, _) => {
            let expr = from_ast_expression(*expr)?;
            Ok(spec::Expr::UnresolvedExtractValue {
                child: Box::new(expr),
                extraction: Box::new(from_ast_expression(*subscript)?),
            })
        }
        Expr::VariantPath(expr, _, path) => {
            let (path, name) = from_ast_variant_path(path)?;
            let path = spec::Expr::Literal(spec::Literal::Utf8 { value: Some(path) });
            let value = function_call("variant_get", vec![from_ast_expression(*expr)?, path]);
            Ok(match name {
                Some(name) => spec::Expr::Alias {
                    expr: Box::new(value),
                    name: vec![name.into()],
                    metadata: None,
                },
                None => value,
            })
        }
        Expr::Collate(expr, _, collation) => {
            let expr = from_ast_expression(*expr)?;
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("collate"),
                arguments: vec![
                    expr,
                    spec::Expr::Literal(spec::Literal::Utf8 {
                        value: Some(collation.value),
                    }),
                ],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        Expr::Cast(expr, _, data_type) => {
            let expr = from_ast_expression(*expr)?;
            Ok(spec::Expr::Cast {
                expr: Box::new(expr),
                cast_to_type: from_ast_data_type(data_type)?,
                rename: false,
                is_try: false,
            })
        }
        Expr::IsFalse(expr, _, not, _) => {
            let expr = from_ast_expression(*expr)?;
            if not.is_some() {
                Ok(spec::Expr::IsNotFalse(Box::new(expr)))
            } else {
                Ok(spec::Expr::IsFalse(Box::new(expr)))
            }
        }
        Expr::IsTrue(expr, _, not, _) => {
            let expr = from_ast_expression(*expr)?;
            if not.is_some() {
                Ok(spec::Expr::IsNotTrue(Box::new(expr)))
            } else {
                Ok(spec::Expr::IsTrue(Box::new(expr)))
            }
        }
        Expr::IsUnknown(expr, _, not, _) => {
            let expr = from_ast_expression(*expr)?;
            if not.is_some() {
                Ok(spec::Expr::IsNotUnknown(Box::new(expr)))
            } else {
                Ok(spec::Expr::IsUnknown(Box::new(expr)))
            }
        }
        Expr::IsNull(expr, _, not, _) => {
            let expr = from_ast_expression(*expr)?;
            if not.is_some() {
                Ok(spec::Expr::IsNotNull(Box::new(expr)))
            } else {
                Ok(spec::Expr::IsNull(Box::new(expr)))
            }
        }
        Expr::IsDistinctFrom(expr, _, not, _, _, other) => {
            let expr = from_ast_expression(*expr)?;
            let other = from_ast_expression(*other)?;
            if not.is_some() {
                Ok(spec::Expr::IsNotDistinctFrom {
                    left: Box::new(expr),
                    right: Box::new(other),
                })
            } else {
                Ok(spec::Expr::IsDistinctFrom {
                    left: Box::new(expr),
                    right: Box::new(other),
                })
            }
        }
        Expr::InList(expr, not, _, _, list, _) => {
            let expr = from_ast_expression(*expr)?;
            Ok(spec::Expr::InList {
                expr: Box::new(expr),
                list: list
                    .into_items()
                    .map(from_ast_expression)
                    .collect::<SqlResult<Vec<_>>>()?,
                negated: not.is_some(),
            })
        }
        Expr::InSubquery(expr, not, _, _, query, _) => {
            let expr = from_ast_expression(*expr)?;
            Ok(spec::Expr::InSubquery {
                expr: Box::new(expr),
                subquery: Box::new(from_ast_query(query)?),
                negated: not.is_some(),
            })
        }
        Expr::Between(expr, not, _, low, _, high) => {
            let expr = from_ast_expression(*expr)?;
            Ok(spec::Expr::Between {
                expr: Box::new(expr),
                negated: not.is_some(),
                low: Box::new(from_ast_expression(*low)?),
                high: Box::new(from_ast_expression(*high)?),
            })
        }
        Expr::Like(expr, not, _, quantifier, pattern, escape) => {
            from_ast_pattern_match("like", *expr, not.is_some(), quantifier, *pattern, escape)
        }
        Expr::ILike(expr, not, _, quantifier, pattern, escape) => {
            from_ast_pattern_match("ilike", *expr, not.is_some(), quantifier, *pattern, escape)
        }
        Expr::RLike(expr, not, _, pattern) => {
            let expr = from_ast_expression(*expr)?;
            let pattern = from_ast_expression(*pattern)?;
            let expr = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("rlike"),
                arguments: vec![expr, pattern],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            });
            if not.is_some() {
                Ok(negated(expr))
            } else {
                Ok(expr)
            }
        }
        Expr::RegExp(expr, not, _, pattern) => {
            let expr = from_ast_expression(*expr)?;
            let pattern = from_ast_expression(*pattern)?;
            let expr = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("rlike"),
                arguments: vec![expr, pattern],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            });
            if not.is_some() {
                Ok(negated(expr))
            } else {
                Ok(expr)
            }
        }
        Expr::SimilarTo(expr, not, _, _, pattern, escape) => {
            let expr = from_ast_expression(*expr)?;
            let escape_char = from_ast_pattern_escape_string(escape)?;
            Ok(spec::Expr::SimilarTo {
                expr: Box::new(expr),
                pattern: Box::new(from_ast_expression(*pattern)?),
                negated: not.is_some(),
                escape_char,
                case_insensitive: false,
            })
        }
    }
}

// FIXME: Move DEFAULT interpretation to plan resolution and keep it unresolved here.
pub(crate) fn expr_with_default_column_values(expr: spec::Expr) -> spec::Expr {
    match expr {
        spec::Expr::UnresolvedAttribute {
            name,
            plan_id,
            is_metadata_column,
        } if plan_id.is_none()
            && !is_metadata_column
            && matches!(name.parts(), [part] if part.as_ref().eq_ignore_ascii_case("DEFAULT")) =>
        {
            spec::Expr::DefaultColumnValue
        }
        spec::Expr::UnresolvedAttribute {
            name,
            plan_id,
            is_metadata_column,
        } => spec::Expr::UnresolvedAttribute {
            name,
            plan_id,
            is_metadata_column,
        },
        spec::Expr::UnresolvedFunction(mut function) => {
            function.arguments = function
                .arguments
                .into_iter()
                .map(expr_with_default_column_values)
                .collect();
            function.named_arguments = function
                .named_arguments
                .into_iter()
                .map(|(name, expr)| (name, expr_with_default_column_values(expr)))
                .collect();
            function.filter = function
                .filter
                .map(|expr| Box::new(expr_with_default_column_values(*expr)));
            function.order_by = function.order_by.map(|order_by| {
                order_by
                    .into_iter()
                    .map(sort_order_with_default_column_values)
                    .collect()
            });
            spec::Expr::UnresolvedFunction(function)
        }
        spec::Expr::Alias {
            expr,
            name,
            metadata,
        } => spec::Expr::Alias {
            expr: Box::new(expr_with_default_column_values(*expr)),
            name,
            metadata,
        },
        spec::Expr::Cast {
            expr,
            cast_to_type,
            rename,
            is_try,
        } => spec::Expr::Cast {
            expr: Box::new(expr_with_default_column_values(*expr)),
            cast_to_type,
            rename,
            is_try,
        },
        spec::Expr::SortOrder(sort) => {
            spec::Expr::SortOrder(sort_order_with_default_column_values(sort))
        }
        spec::Expr::LambdaFunction {
            function,
            arguments,
        } => spec::Expr::LambdaFunction {
            function: Box::new(expr_with_default_column_values(*function)),
            arguments,
        },
        spec::Expr::Window {
            window_function,
            window,
        } => spec::Expr::Window {
            window_function: Box::new(expr_with_default_column_values(*window_function)),
            window,
        },
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            spec::Expr::UnresolvedExtractValue {
                child: Box::new(expr_with_default_column_values(*child)),
                extraction: Box::new(expr_with_default_column_values(*extraction)),
            }
        }
        spec::Expr::UpdateFields {
            struct_expression,
            field_name,
            value_expression,
        } => spec::Expr::UpdateFields {
            struct_expression: Box::new(expr_with_default_column_values(*struct_expression)),
            field_name,
            value_expression: value_expression
                .map(|expr| Box::new(expr_with_default_column_values(*expr))),
        },
        spec::Expr::CallFunction {
            function_name,
            arguments,
        } => spec::Expr::CallFunction {
            function_name,
            arguments: arguments
                .into_iter()
                .map(expr_with_default_column_values)
                .collect(),
        },
        spec::Expr::NamedArgument { key, value } => spec::Expr::NamedArgument {
            key,
            value: Box::new(expr_with_default_column_values(*value)),
        },
        spec::Expr::Rollup(exprs) => spec::Expr::Rollup(
            exprs
                .into_iter()
                .map(expr_with_default_column_values)
                .collect(),
        ),
        spec::Expr::Cube(exprs) => spec::Expr::Cube(
            exprs
                .into_iter()
                .map(expr_with_default_column_values)
                .collect(),
        ),
        spec::Expr::GroupingSets(sets) => spec::Expr::GroupingSets(
            sets.into_iter()
                .map(|set| {
                    set.into_iter()
                        .map(expr_with_default_column_values)
                        .collect()
                })
                .collect(),
        ),
        spec::Expr::InSubquery {
            expr,
            subquery,
            negated,
        } => spec::Expr::InSubquery {
            expr: Box::new(expr_with_default_column_values(*expr)),
            subquery,
            negated,
        },
        other => other,
    }
}

fn sort_order_with_default_column_values(sort: spec::SortOrder) -> spec::SortOrder {
    let spec::SortOrder {
        child,
        direction,
        null_ordering,
    } = sort;
    spec::SortOrder {
        child: Box::new(expr_with_default_column_values(*child)),
        direction,
        null_ordering,
    }
}

fn from_ast_atom_expression(atom: AtomExpr) -> SqlResult<spec::Expr> {
    match atom {
        AtomExpr::Subquery(_, query, _) => Ok(spec::Expr::ScalarSubquery {
            subquery: Box::new(from_ast_query(query)?),
        }),
        AtomExpr::Exists(_, _, query, _) => Ok(spec::Expr::Exists {
            subquery: Box::new(from_ast_query(query)?),
            negated: false,
        }),
        AtomExpr::Table(_, expr, partitioning) => {
            let expr = match (expr, partitioning) {
                (TableExpr::Name(name), _) => {
                    return Err(SqlError::invalid(format!(
                        "[INVALID_SQL_SYNTAX.INVALID_TABLE_FUNCTION_IDENTIFIER_ARGUMENT_MISSING_PARENTHESES] Invalid SQL syntax: Syntax error: call to table-valued function is invalid because parentheses are missing around the provided TABLE argument {}; please surround this with parentheses and try again.",
                        name.text()
                    )));
                }
                (TableExpr::NestedName(_, x, _), None) => spec::Expr::UnresolvedAttribute {
                    name: from_ast_object_name(x)?,
                    plan_id: None,
                    is_metadata_column: false,
                },
                (TableExpr::NestedName(_, x, _), Some(partitioning)) => {
                    let plan = spec::QueryPlan::new(spec::QueryNode::Read {
                        is_streaming: false,
                        read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                            name: from_ast_object_name(x)?,
                            temporal: None,
                            sample: None,
                            options: Default::default(),
                        })),
                    });
                    spec::Expr::ScalarSubquery {
                        subquery: Box::new(table_argument_with_partitioning(plan, *partitioning)?),
                    }
                }
                (TableExpr::Query(_, query, _), partitioning) => {
                    let plan = from_ast_query(query)?;
                    let plan = match partitioning {
                        Some(partitioning) => {
                            table_argument_with_partitioning(plan, *partitioning)?
                        }
                        None => plan,
                    };
                    spec::Expr::ScalarSubquery {
                        subquery: Box::new(plan),
                    }
                }
            };
            Ok(spec::Expr::Table {
                expr: Box::new(expr),
            })
        }
        AtomExpr::LambdaFunction {
            params,
            arrow: _,
            body,
        } => {
            let arguments = match params {
                LambdaFunctionParameters::Single(ident) => vec![ident],
                LambdaFunctionParameters::Multiple(_, idents, _) => idents.into_items().collect(),
            };
            let arguments = arguments
                .into_iter()
                .map(|arg| spec::UnresolvedNamedLambdaVariable {
                    name: spec::ObjectName::bare(arg.value),
                })
                .collect();
            let function = from_ast_expression(*body)?;
            Ok(spec::Expr::LambdaFunction {
                arguments,
                function: Box::new(function),
            })
        }
        AtomExpr::Nested(_, e, _) => from_ast_expression(*e),
        AtomExpr::Tuple(_, expressions, _) => {
            let arguments = expressions
                .into_items()
                .map(from_ast_named_expression)
                .collect::<SqlResult<Vec<_>>>()?;
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("struct"),
                arguments,
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::Struct(_, _, expressions, _) => {
            let arguments = expressions
                .into_items()
                .map(from_ast_named_expression)
                .collect::<SqlResult<Vec<_>>>()?;
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("struct"),
                arguments,
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::Case {
            case: _,
            operand,
            first_condition,
            other_conditions,
            r#else,
            end: _,
        } => {
            let operand = operand.map(|x| from_ast_expression(*x)).transpose()?;
            let mut arguments = vec![];
            once(*first_condition)
                .chain(other_conditions)
                .try_for_each::<_, SqlResult<_>>(|x| {
                    let CaseWhen {
                        when: _,
                        condition,
                        then: _,
                        result,
                    } = x;
                    let condition = from_ast_expression(condition)?;
                    let condition = if let Some(ref operand) = operand {
                        spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                            function_name: spec::ObjectName::bare("=="),
                            arguments: vec![operand.clone(), condition],
                            named_arguments: vec![],
                            is_distinct: false,
                            is_user_defined_function: false,
                            is_internal: None,
                            ignore_nulls: None,
                            filter: None,
                            order_by: None,
                        })
                    } else {
                        condition
                    };
                    arguments.push(condition);
                    arguments.push(from_ast_expression(result)?);
                    Ok(())
                })?;
            if let Some(r#else) = r#else {
                let CaseElse { r#else: _, result } = *r#else;
                arguments.push(from_ast_expression(result)?);
            }
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("when"),
                arguments,
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::Cast(_, _, expr, _, data_type, _) => Ok(spec::Expr::Cast {
            expr: Box::new(from_ast_expression(*expr)?),
            cast_to_type: from_ast_data_type(data_type)?,
            rename: true,
            is_try: false,
        }),
        AtomExpr::TryCast(_, _, expr, _, data_type, _) => Ok(spec::Expr::Cast {
            expr: Box::new(from_ast_expression(*expr)?),
            cast_to_type: from_ast_data_type(data_type)?,
            rename: true,
            is_try: true,
        }),
        AtomExpr::Extract(_, _, ident, _, expr, _) => {
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("extract"),
                arguments: vec![
                    spec::Expr::Literal(spec::Literal::Utf8 {
                        value: Some(ident.value),
                    }),
                    from_ast_expression(*expr)?,
                ],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::Substring(_, _, expr, r#from, r#for, _) => {
            let mut arguments = vec![from_ast_expression(*expr)?];
            if let Some((_, pos)) = r#from {
                arguments.push(from_ast_expression(*pos)?);
            }
            if let Some((_, len)) = r#for {
                arguments.push(from_ast_expression(*len)?);
            }
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("substring"),
                arguments,
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::Trim(_, _, trim, _) => {
            let (name, arguments) = match *trim {
                TrimExpr::LeadingSpace(_, _, e) => ("ltrim", vec![from_ast_expression(e)?]),
                TrimExpr::Leading(_, what, _, e) => (
                    "ltrim",
                    vec![from_ast_expression(what)?, from_ast_expression(e)?],
                ),
                TrimExpr::TrailingSpace(_, _, e) => ("rtrim", vec![from_ast_expression(e)?]),
                TrimExpr::Trailing(_, what, _, e) => (
                    "rtrim",
                    vec![from_ast_expression(what)?, from_ast_expression(e)?],
                ),
                TrimExpr::BothSpace(_, _, e) => ("trim", vec![from_ast_expression(e)?]),
                TrimExpr::Both(_, what, _, e) => (
                    "trim",
                    vec![from_ast_expression(what)?, from_ast_expression(e)?],
                ),
            };
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare(name),
                arguments,
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::Overlay(_, _, e, _, what, _, pos, r#for, _) => {
            let mut arguments = vec![
                from_ast_expression(*e)?,
                from_ast_expression(*what)?,
                from_ast_expression(*pos)?,
            ];
            if let Some((_, len)) = r#for {
                arguments.push(from_ast_expression(*len)?);
            }
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("overlay"),
                arguments,
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::Position(_, _, what, _, e, _) => {
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("locate"),
                arguments: vec![from_ast_expression(*what)?, from_ast_expression(*e)?],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::CurrentUser(_, _) => {
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("current_user"),
                arguments: vec![],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::CurrentTimestamp(_, _) => {
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("current_timestamp"),
                arguments: vec![],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::CurrentDate(_, _) => {
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("current_date"),
                arguments: vec![],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        AtomExpr::TimestampLiteral(_, value) => Ok(spec::Expr::UnresolvedTimestamp {
            value: typed_literal(value, "TIMESTAMP")?,
            timestamp_type: spec::TimestampType::Configured,
        }),
        AtomExpr::TimestampLtzLiteral(_, value) => Ok(spec::Expr::UnresolvedTimestamp {
            value: typed_literal(value, "TIMESTAMP_LTZ")?,
            timestamp_type: spec::TimestampType::WithLocalTimeZone,
        }),
        AtomExpr::TimestampNtzLiteral(_, value) => Ok(spec::Expr::UnresolvedTimestamp {
            value: typed_literal(value, "TIMESTAMP_NTZ")?,
            timestamp_type: spec::TimestampType::WithoutTimeZone,
        }),
        AtomExpr::DateLiteral(_, value) => Ok(spec::Expr::UnresolvedDate {
            value: typed_literal(value, "DATE")?,
        }),
        AtomExpr::TimeLiteral(_, value) => Ok(spec::Expr::UnresolvedTime {
            value: typed_literal(value, "TIME")?,
        }),
        AtomExpr::Function(function) => {
            let FunctionExpr {
                name,
                arguments,
                null_treatment,
                within_group,
                filter,
                filter_null_treatment,
                over_clause,
            } = *function;
            let FunctionArgumentList {
                left: _,
                duplicate_treatment,
                arguments,
                null_treatment: inner_null_treatment,
                right: _,
            } = arguments;
            let function_name = from_ast_object_name(name)?;
            let (arguments, named_arguments) = arguments
                .map(|x| from_ast_function_arguments(x.into_items()))
                .transpose()?
                .unwrap_or_default();
            let is_distinct = match duplicate_treatment {
                Some(DuplicateTreatment::All(_)) | None => false,
                Some(DuplicateTreatment::Distinct(_)) => true,
            };
            let mut null_treatments = [inner_null_treatment, null_treatment, filter_null_treatment]
                .into_iter()
                .flatten();
            let ignore_nulls = match null_treatments.next() {
                Some(NullTreatment::IgnoreNulls(_, _)) => Some(true),
                Some(NullTreatment::RespectNulls(_, _)) => Some(false),
                None => None,
            };
            if null_treatments.next().is_some() {
                return Err(SqlError::invalid(
                    "more than one IGNORE NULLS or RESPECT NULLS clause for a function",
                ));
            }
            let filter = filter
                .map(|x| {
                    let FilterClause {
                        filter: _,
                        left: _,
                        r#where: _,
                        condition,
                        right: _,
                    } = x;
                    from_ast_expression(condition).map(Box::new)
                })
                .transpose()?;
            let order_by = within_group
                .map(|x| {
                    let WithinGroupClause {
                        within_group: _,
                        left: _,
                        order_by: _,
                        expressions,
                        right: _,
                    } = x;
                    expressions
                        .into_items()
                        .map(from_ast_order_by)
                        .collect::<SqlResult<Vec<_>>>()
                })
                .transpose()?;
            let function = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name,
                arguments,
                named_arguments,
                is_distinct,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls,
                filter,
                order_by,
            });
            if let Some(over_clause) = over_clause {
                let OverClause { over: _, window } = over_clause;
                Ok(spec::Expr::Window {
                    window_function: Box::new(function),
                    window: from_ast_window(window)?,
                })
            } else {
                Ok(function)
            }
        }
        AtomExpr::Wildcard(_, except) => Ok(spec::Expr::UnresolvedStar {
            target: None,
            plan_id: None,
            wildcard_options: from_ast_wildcard_except(except),
        }),
        AtomExpr::StringLiteral(head, tail) => from_ast_string_literal(head, tail),
        AtomExpr::NumberLiteral(value) => from_ast_number_literal(value),
        AtomExpr::BooleanLiteral(value) => from_ast_boolean_literal(value),
        AtomExpr::Null(_) => Ok(spec::Expr::Literal(spec::Literal::Null)),
        AtomExpr::Interval(_, value) => match from_ast_signed_interval(Signed::Positive(*value))? {
            // TODO: allow calendar intervals when `spark.sql.legacy.interval.enabled` is `true`
            IntervalValue::MonthDayNanosecond { .. } => Err(SqlError::invalid(
                "[_LEGACY_ERROR_TEMP_0029] Cannot mix year-month and day-time fields in an interval literal.",
            )),
            value => Ok(spec::Expr::Literal(value.into())),
        },
        AtomExpr::TypedLiteral(type_name, value) => from_ast_typed_literal(type_name, value),
        AtomExpr::Placeholder(variable) => Ok(spec::Expr::Placeholder(variable.value)),
        AtomExpr::Identifier(x) => Ok(spec::Expr::UnresolvedAttribute {
            name: spec::ObjectName::bare(x.value),
            plan_id: None,
            is_metadata_column: false,
        }),
        AtomExpr::IdentifierClause(_, _, expr, _) => Ok(spec::Expr::IdentifierClause {
            expr: Box::new(from_ast_expression(*expr)?),
        }),
    }
}

/// A table argument repartitioned (`PARTITION BY`, or one partition) and sorted within its
/// partitions (`ORDER BY`), as the table function will read it.
fn table_argument_with_partitioning(
    plan: spec::QueryPlan,
    partitioning: TableArgumentPartitioning,
) -> SqlResult<spec::QueryPlan> {
    let TableArgumentPartitioning {
        partitioning,
        order,
    } = partitioning;
    let plan = match partitioning {
        TableArgumentPartitions::Single(_, _, _) => {
            spec::QueryPlan::new(spec::QueryNode::Repartition {
                input: Box::new(plan),
                num_partitions: 1,
                shuffle: true,
            })
        }
        TableArgumentPartitions::By(_, _, items) => {
            let items = match *items {
                TableArgumentExprs::Many(_, items, _) => items.into_items().collect(),
                TableArgumentExprs::One(item) => vec![item],
            };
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
        }
    };
    let Some(TableArgumentOrder {
        order: _,
        by: _,
        items,
    }) = order
    else {
        return Ok(plan);
    };
    let items = match items {
        TableArgumentSortItems::Many(_, items, _) => items.into_items().collect(),
        TableArgumentSortItems::One(item) => vec![*item],
    };
    Ok(spec::QueryPlan::new(spec::QueryNode::Sort {
        input: Box::new(plan),
        order: items
            .into_iter()
            .map(from_ast_order_by)
            .collect::<SqlResult<_>>()?,
        is_global: false,
    }))
}

pub(crate) fn from_ast_grouping_expression(expr: GroupingExpr) -> SqlResult<spec::Expr> {
    match expr {
        GroupingExpr::Analytics(GroupingAnalytics::GroupingSets(_, _, _, elements, _)) => Ok(
            spec::Expr::GroupingSets(from_ast_grouping_elements(elements)?),
        ),
        // Only grouping sets can hold a column of several expressions.
        GroupingExpr::Analytics(GroupingAnalytics::Cube(_, columns)) => {
            let columns = from_ast_grouping_columns(columns)?;
            if columns.iter().all(|column| column.len() == 1) {
                Ok(spec::Expr::Cube(columns.concat()))
            } else {
                Ok(spec::Expr::GroupingSets(cube_grouping_sets(&columns)?))
            }
        }
        GroupingExpr::Analytics(GroupingAnalytics::Rollup(_, columns)) => {
            let columns = from_ast_grouping_columns(columns)?;
            if columns.iter().all(|column| column.len() == 1) {
                Ok(spec::Expr::Rollup(columns.concat()))
            } else {
                Ok(spec::Expr::GroupingSets(rollup_grouping_sets(&columns)))
            }
        }
        GroupingExpr::Default(expr) => from_ast_expression(expr),
    }
}

/// The grouping sets of `GROUPING SETS (...)`, with those of the `ROLLUP`, `CUBE` and
/// `GROUPING SETS` nested in it in their place, as in Spark.
fn from_ast_grouping_elements(
    elements: Sequence<GroupingElement, Comma>,
) -> SqlResult<Vec<Vec<spec::Expr>>> {
    let mut sets = vec![];
    for element in elements.into_items() {
        match element {
            GroupingElement::Analytics(GroupingAnalytics::GroupingSets(_, _, _, elements, _)) => {
                sets.extend(from_ast_grouping_elements(elements)?);
            }
            GroupingElement::Analytics(GroupingAnalytics::Cube(_, columns)) => {
                sets.extend(cube_grouping_sets(&from_ast_grouping_columns(columns)?)?);
            }
            GroupingElement::Analytics(GroupingAnalytics::Rollup(_, columns)) => {
                sets.extend(rollup_grouping_sets(&from_ast_grouping_columns(columns)?));
            }
            GroupingElement::Set(set) => sets.push(from_ast_grouping_set(set)?),
        }
    }
    Ok(sets)
}

pub(crate) fn from_ast_grouping_set(set: GroupingSet) -> SqlResult<Vec<spec::Expr>> {
    match set {
        GroupingSet::Expression(expr) => from_ast_grouping_column(expr),
        GroupingSet::Empty(_, _) => Ok(vec![]),
    }
}

fn from_ast_grouping_columns(columns: GroupingColumns) -> SqlResult<Vec<Vec<spec::Expr>>> {
    let GroupingColumns {
        left: _,
        expressions,
        right: _,
    } = columns;
    expressions
        .into_iter()
        .flat_map(Sequence::into_items)
        .map(from_ast_grouping_column)
        .collect()
}

/// The expressions of a grouping set or of a column of `ROLLUP` or `CUBE`: those of a tuple, or
/// the expression alone. A tuple that names one of its expressions is a struct, as in Spark.
fn from_ast_grouping_column(expr: Expr) -> SqlResult<Vec<spec::Expr>> {
    match expr {
        Expr::Atom(AtomExpr::Tuple(_, expressions, _))
            if expressions.items().all(|x| x.alias.is_none()) =>
        {
            expressions
                .into_items()
                .map(|x| from_ast_expression(x.expr))
                .collect()
        }
        expr => Ok(vec![from_ast_expression(expr)?]),
    }
}

/// The grouping sets of `ROLLUP (columns)`: every prefix of the columns, the longest first.
fn rollup_grouping_sets(columns: &[Vec<spec::Expr>]) -> Vec<Vec<spec::Expr>> {
    (0..=columns.len())
        .rev()
        .map(|length| columns[..length].concat())
        .collect()
}

/// The grouping sets of `CUBE (columns)`: every subset of the columns, in Spark's order.
fn cube_grouping_sets(columns: &[Vec<spec::Expr>]) -> SqlResult<Vec<Vec<spec::Expr>>> {
    if columns.len() > MAX_EXPANDED_CUBE_COLUMNS {
        return Err(SqlError::unsupported(format!(
            "CUBE of more than {MAX_EXPANDED_CUBE_COLUMNS} columns in GROUPING SETS or with a column of several expressions"
        )));
    }
    Ok((0..1_usize << columns.len())
        .rev()
        .map(|subset| {
            columns
                .iter()
                .rev()
                .enumerate()
                .rev()
                .filter(|(bit, _)| subset & (1 << bit) != 0)
                .flat_map(|(_, column)| column.iter().cloned())
                .collect()
        })
        .collect())
}

pub(crate) fn from_ast_identifier_list(identifiers: IdentList) -> SqlResult<Vec<spec::Identifier>> {
    let IdentList {
        left: _,
        names,
        right: _,
    } = identifiers;
    Ok(names.into_items().map(|x| x.value.into()).collect())
}

/// `expr [NOT] LIKE pattern` with `function` as the match, or, with a quantifier, whether it
/// holds for any or all of several patterns.
fn from_ast_pattern_match(
    function: &str,
    expr: Expr,
    not: bool,
    quantifier: Option<PatternQuantifier>,
    pattern: Expr,
    escape: Option<PatternEscape>,
) -> SqlResult<spec::Expr> {
    let expr = from_ast_expression(expr)?;
    let escape = from_ast_pattern_escape_string(escape)?;
    let matches = |pattern: Expr| -> SqlResult<spec::Expr> {
        let mut arguments = vec![expr.clone(), from_ast_expression(pattern)?];
        if let Some(escape) = escape {
            arguments.push(spec::Expr::Literal(spec::Literal::Utf8 {
                value: Some(escape.to_string()),
            }));
        }
        let expr = function_call(function, arguments);
        Ok(if not { negated(expr) } else { expr })
    };
    let Some(quantifier) = quantifier else {
        return matches(pattern);
    };
    if escape.is_some() {
        return Err(SqlError::invalid("ESCAPE after LIKE ANY, SOME or ALL"));
    }
    let patterns = match pattern {
        Expr::Atom(AtomExpr::Nested(_, pattern, _)) => vec![matches(*pattern)?],
        Expr::Atom(AtomExpr::Tuple(_, patterns, _)) => patterns
            .into_items()
            .map(|x| {
                let NamedExpr { expr, alias: None } = x else {
                    return Err(SqlError::invalid("pattern expression with alias"));
                };
                matches(expr)
            })
            .collect::<SqlResult<Vec<_>>>()?,
        _ => return Err(SqlError::invalid("quantified pattern expression")),
    };
    let operator = match quantifier {
        PatternQuantifier::All(_) => "and",
        PatternQuantifier::Any(_) | PatternQuantifier::Some(_) => "or",
    };
    // A balanced tree, since each level of nesting takes planner stack.
    let mut patterns = patterns;
    while patterns.len() > 1 {
        let mut rest = patterns.into_iter();
        patterns = std::iter::from_fn(|| {
            let left = rest.next()?;
            Some(match rest.next() {
                Some(right) => function_call(operator, vec![left, right]),
                None => left,
            })
        })
        .collect();
    }
    patterns
        .pop()
        .ok_or_else(|| SqlError::invalid("quantified pattern expression"))
}

fn from_ast_pattern_escape_string(escape: Option<PatternEscape>) -> SqlResult<Option<char>> {
    let Some(escape) = escape else {
        return Ok(None);
    };
    let PatternEscape { escape: _, value } = escape;
    let value = from_ast_string(value)?;
    let mut chars = value.chars();
    match (chars.next(), chars.next()) {
        (Some(x), None) => Ok(Some(x)),
        _ => Err(SqlError::invalid(format!(
            "invalid escape character: {value}"
        ))),
    }
}

pub(crate) fn from_ast_window(window: WindowSpec) -> SqlResult<spec::Window> {
    match window {
        WindowSpec::Named(x) => Ok(spec::Window::Named(x.value.into())),
        WindowSpec::Unnamed {
            left: _,
            modifiers,
            window_frame,
            right: _,
        } => {
            let WindowModifiers {
                cluster_by,
                partition_by,
                order_by,
            } = modifiers.try_into()?;
            let cluster_by = cluster_by
                .unwrap_or_default()
                .into_iter()
                .map(from_ast_expression)
                .collect::<SqlResult<Vec<_>>>()?;
            let partition_by = partition_by
                .unwrap_or_default()
                .into_iter()
                .map(from_ast_expression)
                .collect::<SqlResult<Vec<_>>>()?;
            let order_by = order_by
                .unwrap_or_default()
                .into_iter()
                .map(from_ast_order_by)
                .collect::<SqlResult<Vec<_>>>()?;
            let frame = window_frame
                .map(|f| from_ast_window_frame(*f))
                .transpose()?;
            Ok(spec::Window::Unnamed {
                cluster_by,
                partition_by,
                order_by,
                frame,
            })
        }
    }
}

/// The value of a typed literal, which must parse as its type, as Spark checks it while parsing.
fn typed_literal(value: StringLiteral, type_name: &str) -> SqlResult<String> {
    let value = trim_all(&from_ast_string(value)?).to_string();
    let special = type_name != "TIME" && SpecialDatetime::parse(&value).is_some();
    let valid = match type_name {
        _ if special => true,
        "DATE" => parse_date(&value).and_then(NaiveDate::try_from).is_ok(),
        "TIME" => parse_time(&value).and_then(NaiveTime::try_from).is_ok(),
        _ => parse_timestamp(&value).and_then(|x| x.into_naive()).is_ok(),
    };
    if !valid {
        return Err(SqlError::invalid(format!(
            "[INVALID_TYPED_LITERAL] The value of the typed literal \"{type_name}\" is invalid: '{value}'."
        )));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use lakeserve_common::spec;

    use crate::error::SqlResult;
    use crate::parser::parse_one_statement;
    use crate::statement::from_ast_statement;

    fn grouped_by(grouping: &str) -> SqlResult<spec::Plan> {
        let sql = format!("SELECT count(*) FROM t GROUP BY {grouping}");
        from_ast_statement(parse_one_statement(&sql)?)
    }

    #[test]
    fn grouping_analytics_are_the_grouping_sets_they_stand_for() -> SqlResult<()> {
        for (grouping, sets) in [
            ("GROUPING SETS (a, b)", "(a), (b)"),
            ("GROUPING SETS (a, (a, b), ())", "(a), (a, b), ()"),
            ("GROUPING SETS ((a) + 1, (b))", "(a + 1), (b)"),
            ("GROUPING SETS (cube, rollup)", "(`cube`), (`rollup`)"),
            ("GROUPING SETS (ROLLUP (a, b), c)", "(a, b), (a), (), (c)"),
            (
                "GROUPING SETS (c, CUBE (a, b))",
                "(c), (a, b), (a), (b), ()",
            ),
            (
                "GROUPING SETS (GROUPING SETS (ROLLUP (a), b), (b, a))",
                "(a), (), (b), (b, a)",
            ),
            (
                "GROUPING SETS (ROLLUP ((a, b), c))",
                "(a, b, c), (a, b), ()",
            ),
            ("ROLLUP ((a, b), c)", "(a, b, c), (a, b), ()"),
            ("CUBE (a, (b, c))", "(a, b, c), (a), (b, c), ()"),
            // Two pairs of parentheses, or a name in them, make a struct of the expressions.
            ("GROUPING SETS (((a, b)), c)", "(struct(a, b)), (c)"),
            ("GROUPING SETS ((a AS x, b))", "(struct(a AS x, b))"),
        ] {
            assert_eq!(
                grouped_by(grouping)?,
                grouped_by(&format!("GROUPING SETS ({sets})"))?,
                "{grouping}"
            );
        }
        // These keep the plan nodes that the optimizer knows.
        assert_ne!(
            grouped_by("ROLLUP (a, (b))")?,
            grouped_by("GROUPING SETS ((a, b), (a), ())")?
        );
        assert_eq!(grouped_by("a, b WITH CUBE")?, grouped_by("CUBE (a, (b))")?);
        assert_eq!(
            grouped_by("a, b GROUPING SETS (a, (a, b))")?,
            grouped_by("a, b GROUPING SETS ((a), (a, b))")?
        );
        Ok(())
    }

    #[test]
    fn quantified_patterns_are_the_matches_they_stand_for() -> SqlResult<()> {
        for (quantified, matches) in [
            ("a LIKE ANY ('x%', b)", "a LIKE 'x%' OR a LIKE b"),
            (
                "a NOT LIKE SOME ('x', 'y')",
                "a NOT LIKE 'x' OR a NOT LIKE 'y'",
            ),
            (
                "a ILIKE ALL ('x', 'y', 'z')",
                "(a ILIKE 'x' AND a ILIKE 'y') AND a ILIKE 'z'",
            ),
            ("a NOT ILIKE ALL ('x')", "a NOT ILIKE 'x'"),
        ] {
            assert_eq!(
                grouped_by(quantified)?,
                grouped_by(matches)?,
                "{quantified}"
            );
        }
        for invalid in [
            "a LIKE ANY 'x'",
            "a LIKE ANY ()",
            "a LIKE ANY ('x') ESCAPE '/'",
        ] {
            assert!(grouped_by(invalid).is_err(), "{invalid}");
        }
        Ok(())
    }

    #[test]
    fn grouping_analytics_that_spark_rejects_or_that_expand_too_far_fail() {
        let columns = |count: usize| {
            (0..count)
                .map(|i| format!("c{i}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        for grouping in [
            "GROUPING SETS ()".to_string(),
            "GROUPING SETS (a AS x)".to_string(),
            "ROLLUP (a, ())".to_string(),
            "()".to_string(),
            format!("GROUPING SETS (CUBE ({}))", columns(16)),
        ] {
            assert!(grouped_by(&grouping).is_err(), "{grouping}");
        }
        assert!(grouped_by(&format!("GROUPING SETS (CUBE ({}))", columns(10))).is_ok());
    }
}
