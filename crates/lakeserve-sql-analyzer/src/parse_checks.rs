//! What Spark's parser knows of an expression before analysis, for the checks Spark's
//! `AstBuilder` makes while it builds the plan.
//!
//! Spark's parser builds operators, literals, casts and a few special forms as resolved
//! expressions, and leaves names and function calls unresolved for the analyzer.

use lakeserve_sql_parser::ast::expression::{
    AtomExpr, CaseElse, CaseWhen, Expr, FunctionArgument, FunctionExpr, IntervalExpr, TrimExpr,
    WindowModifier, WindowSpec,
};
use lakeserve_sql_parser::ast::query::NamedExpr;

/// Whether Spark's parser builds `expr` resolved and foldable, as a window frame bound must
/// be: from literals, operators, casts, `CASE`, `struct`, `POSITION`, `OVERLAY` and
/// `SUBSTRING ... FROM` alone. A name, a function call, a subquery or a form that Spark parses
/// as a function call, such as `BETWEEN`, `LIKE`, `EXTRACT` or `TRIM`, is not.
pub(crate) fn is_resolved_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Atom(atom) => is_resolved_literal_atom(atom),
        Expr::UnaryOperator(_, expr)
        | Expr::Cast(expr, _, _)
        | Expr::IsFalse(expr, _, _, _)
        | Expr::IsTrue(expr, _, _, _)
        | Expr::IsUnknown(expr, _, _, _)
        | Expr::IsNull(expr, _, _, _) => is_resolved_literal(expr),
        Expr::BinaryOperator(left, _, right) | Expr::IsDistinctFrom(left, _, _, _, _, right) => {
            is_resolved_literal(left) && is_resolved_literal(right)
        }
        Expr::InList(expr, _, _, _, list, _) => {
            is_resolved_literal(expr) && list.items().all(is_resolved_literal)
        }
        Expr::Wildcard(..)
        | Expr::Field(..)
        | Expr::Subscript(..)
        | Expr::VariantPath(..)
        | Expr::Collate(..)
        | Expr::InSubquery(..)
        | Expr::Between(..)
        | Expr::Like(..)
        | Expr::ILike(..)
        | Expr::RLike(..)
        | Expr::RegExp(..)
        | Expr::SimilarTo(..) => false,
    }
}

fn is_resolved_literal_atom(atom: &AtomExpr) -> bool {
    match atom {
        AtomExpr::StringLiteral(..)
        | AtomExpr::NumberLiteral(_)
        | AtomExpr::BooleanLiteral(_)
        | AtomExpr::TimestampLiteral(..)
        | AtomExpr::TimestampLtzLiteral(..)
        | AtomExpr::TimestampNtzLiteral(..)
        | AtomExpr::DateLiteral(..)
        | AtomExpr::TimeLiteral(..)
        | AtomExpr::Null(_)
        | AtomExpr::Interval(..)
        | AtomExpr::TypedLiteral(..)
        // A parameter is bound to a literal before the plan is analyzed.
        | AtomExpr::Placeholder(_) => true,
        AtomExpr::Nested(_, expr, _)
        | AtomExpr::Cast(_, _, expr, _, _, _)
        | AtomExpr::TryCast(_, _, expr, _, _, _) => is_resolved_literal(expr),
        AtomExpr::Tuple(_, items, _) | AtomExpr::Struct(_, _, items, _) => {
            items.items().all(|item| is_resolved_literal(&item.expr))
        }
        AtomExpr::Case {
            operand,
            first_condition,
            other_conditions,
            r#else,
            ..
        } => {
            operand.as_deref().is_none_or(is_resolved_literal)
                && std::iter::once(first_condition.as_ref())
                    .chain(other_conditions)
                    .all(|CaseWhen { condition, result, .. }| {
                        is_resolved_literal(condition) && is_resolved_literal(result)
                    })
                && r#else
                    .as_deref()
                    .is_none_or(|CaseElse { result, .. }| is_resolved_literal(result))
        }
        AtomExpr::Position(_, _, what, _, expr, _) => {
            is_resolved_literal(what) && is_resolved_literal(expr)
        }
        AtomExpr::Overlay(_, _, expr, _, what, _, position, length, _) => {
            is_resolved_literal(expr)
                && is_resolved_literal(what)
                && is_resolved_literal(position)
                && length
                    .as_ref()
                    .is_none_or(|(_, length)| is_resolved_literal(length))
        }
        AtomExpr::Substring(_, _, expr, start, length, _) => {
            is_resolved_literal(expr)
                && start.as_ref().is_some_and(|(_, start)| is_resolved_literal(start))
                && length
                    .as_ref()
                    .is_none_or(|(_, length)| is_resolved_literal(length))
        }
        AtomExpr::Subquery(..)
        | AtomExpr::Exists(..)
        | AtomExpr::Table(..)
        | AtomExpr::LambdaFunction { .. }
        | AtomExpr::Extract(..)
        | AtomExpr::Trim(..)
        | AtomExpr::CurrentUser(..)
        | AtomExpr::CurrentTimestamp(..)
        | AtomExpr::CurrentDate(..)
        | AtomExpr::IdentifierClause(..)
        | AtomExpr::Function(_)
        | AtomExpr::Wildcard(..)
        | AtomExpr::Identifier(_) => false,
    }
}

/// Whether `expr` refers to a column, as Spark's parser sees its references: a name anywhere
/// in it, but not in a subquery, whose names are its own, nor in a lambda function, whose names
/// may be its parameters, nor in `IDENTIFIER(...)` or a star, which Spark expands later.
pub(crate) fn references_columns(expr: &Expr) -> bool {
    match expr {
        Expr::Atom(atom) => atom_references_columns(atom),
        Expr::UnaryOperator(_, expr)
        | Expr::Field(expr, _, _)
        | Expr::Cast(expr, _, _)
        | Expr::VariantPath(expr, _, _)
        | Expr::Collate(expr, _, _)
        | Expr::IsFalse(expr, _, _, _)
        | Expr::IsTrue(expr, _, _, _)
        | Expr::IsUnknown(expr, _, _, _)
        | Expr::IsNull(expr, _, _, _)
        | Expr::InSubquery(expr, _, _, _, _, _) => references_columns(expr),
        Expr::Wildcard(..) => false,
        Expr::BinaryOperator(left, _, right)
        | Expr::Subscript(left, _, right, _)
        | Expr::IsDistinctFrom(left, _, _, _, _, right)
        | Expr::RLike(left, _, _, right)
        | Expr::RegExp(left, _, _, right)
        | Expr::Like(left, _, _, _, right, _)
        | Expr::ILike(left, _, _, _, right, _)
        | Expr::SimilarTo(left, _, _, _, right, _) => {
            references_columns(left) || references_columns(right)
        }
        Expr::InList(expr, _, _, _, list, _) => {
            references_columns(expr) || list.items().any(references_columns)
        }
        Expr::Between(expr, _, _, low, _, high) => {
            references_columns(expr) || references_columns(low) || references_columns(high)
        }
    }
}

fn atom_references_columns(atom: &AtomExpr) -> bool {
    match atom {
        AtomExpr::Identifier(_) => true,
        AtomExpr::Subquery(..)
        | AtomExpr::Exists(..)
        | AtomExpr::Table(..)
        | AtomExpr::LambdaFunction { .. }
        | AtomExpr::IdentifierClause(..)
        | AtomExpr::Wildcard(..)
        | AtomExpr::StringLiteral(..)
        | AtomExpr::NumberLiteral(_)
        | AtomExpr::BooleanLiteral(_)
        | AtomExpr::TimestampLiteral(..)
        | AtomExpr::TimestampLtzLiteral(..)
        | AtomExpr::TimestampNtzLiteral(..)
        | AtomExpr::DateLiteral(..)
        | AtomExpr::TimeLiteral(..)
        | AtomExpr::TypedLiteral(..)
        | AtomExpr::Null(_)
        | AtomExpr::Placeholder(_)
        | AtomExpr::CurrentUser(..)
        | AtomExpr::CurrentTimestamp(..)
        | AtomExpr::CurrentDate(..) => false,
        AtomExpr::Nested(_, expr, _)
        | AtomExpr::Cast(_, _, expr, _, _, _)
        | AtomExpr::TryCast(_, _, expr, _, _, _)
        | AtomExpr::Extract(_, _, _, _, expr, _) => references_columns(expr),
        AtomExpr::Tuple(_, items, _) | AtomExpr::Struct(_, _, items, _) => items
            .items()
            .any(|NamedExpr { expr, .. }| references_columns(expr)),
        AtomExpr::Case {
            operand,
            first_condition,
            other_conditions,
            r#else,
            ..
        } => {
            operand.as_deref().is_some_and(references_columns)
                || std::iter::once(first_condition.as_ref())
                    .chain(other_conditions)
                    .any(
                        |CaseWhen {
                             condition, result, ..
                         }| {
                            references_columns(condition) || references_columns(result)
                        },
                    )
                || r#else
                    .as_deref()
                    .is_some_and(|CaseElse { result, .. }| references_columns(result))
        }
        AtomExpr::Substring(_, _, expr, start, length, _) => {
            references_columns(expr)
                || start.as_ref().is_some_and(|(_, e)| references_columns(e))
                || length.as_ref().is_some_and(|(_, e)| references_columns(e))
        }
        AtomExpr::Trim(_, _, trim, _) => match trim.as_ref() {
            TrimExpr::LeadingSpace(_, _, expr)
            | TrimExpr::TrailingSpace(_, _, expr)
            | TrimExpr::BothSpace(_, _, expr) => references_columns(expr),
            TrimExpr::Leading(_, what, _, expr)
            | TrimExpr::Trailing(_, what, _, expr)
            | TrimExpr::Both(_, what, _, expr) => {
                references_columns(what) || references_columns(expr)
            }
        },
        AtomExpr::Overlay(_, _, expr, _, what, _, position, length, _) => {
            references_columns(expr)
                || references_columns(what)
                || references_columns(position)
                || length.as_ref().is_some_and(|(_, e)| references_columns(e))
        }
        AtomExpr::Position(_, _, what, _, expr, _) => {
            references_columns(what) || references_columns(expr)
        }
        AtomExpr::Interval(_, interval) => interval_references_columns(interval),
        AtomExpr::Function(function) => function_references_columns(function),
    }
}

fn interval_references_columns(interval: &IntervalExpr) -> bool {
    match interval {
        IntervalExpr::MultiUnit { head, tail, .. } => std::iter::once(head)
            .chain(tail)
            .any(|value| references_columns(&value.value)),
        IntervalExpr::Standard { value, .. } => references_columns(value),
        IntervalExpr::Literal(_) => false,
    }
}

fn function_references_columns(function: &FunctionExpr) -> bool {
    let FunctionExpr {
        name: _,
        arguments,
        null_treatment: _,
        within_group,
        filter,
        filter_null_treatment: _,
        over_clause,
    } = function;
    let arguments = arguments.arguments.iter().flat_map(|list| list.items());
    let ordering = within_group
        .iter()
        .flat_map(|group| group.expressions.items().map(|order| &order.expr));
    let window = over_clause.iter().flat_map(|over| match &over.window {
        WindowSpec::Named(_) => vec![],
        WindowSpec::Unnamed { modifiers, .. } => modifiers
            .iter()
            .flat_map(|modifier| match modifier {
                WindowModifier::ClusterBy(clause) => clause.items.items().collect::<Vec<_>>(),
                WindowModifier::PartitionBy(clause) => clause.items.items().collect(),
                WindowModifier::DistributeBy(clause) => clause.items.items().collect(),
                WindowModifier::OrderBy(clause) => {
                    clause.items.items().map(|order| &order.expr).collect()
                }
                WindowModifier::SortBy(clause) => {
                    clause.items.items().map(|order| &order.expr).collect()
                }
            })
            .collect(),
    });
    arguments
        .map(|argument| match argument {
            FunctionArgument::Named(_, _, expr) | FunctionArgument::Unnamed(expr) => expr,
        })
        .chain(ordering)
        .chain(filter.iter().map(|filter| &filter.condition))
        .chain(window)
        .any(references_columns)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::SqlResult;
    use crate::parser::parse_expression;

    // The frame bounds that Spark 4.2 accepts as literals, and those it rejects with
    // "Frame bound value must be a literal".
    const LITERAL_BOUNDS: &[&str] = &[
        "1",
        "1 + 1",
        "-1",
        "(1)",
        "2 * (3 - 1)",
        "~1",
        "CAST(1 AS INT)",
        "TRY_CAST(1 AS INT)",
        "1::int",
        "INTERVAL 1 DAY",
        "DATE '2024-01-01'",
        "X'0A'",
        "X '0A'",
        "NULL",
        "'a'",
        "'a' || 'b'",
        "1 > 0",
        "true AND false",
        "1 IN (1)",
        "1 IS NULL",
        "1 IS DISTINCT FROM 2",
        "CASE WHEN true THEN 1 END",
        "(1, 2)",
        "struct(1)",
        "position('a' IN 'ba')",
        "overlay('abc' PLACING 'x' FROM 1)",
        "substring('abc' FROM 1 FOR 1)",
    ];
    const NON_LITERAL_BOUNDS: &[&str] = &[
        "b",
        "exp(b)",
        "exp(1)",
        "abs(-1)",
        "rand()",
        "(SELECT 1)",
        "current_date()",
        "current_date",
        "current_user()",
        "float(1)",
        "extract(DAY FROM DATE '2024-01-02')",
        "trim(' a ')",
        "1 BETWEEN 0 AND 2",
        "1 LIKE 1",
        "1 RLIKE 1",
        "1 COLLATE UTF8_BINARY",
        "IDENTIFIER('b')",
        "array(1)[0]",
        "named_struct('a', 1).a",
        "CASE WHEN b > 0 THEN 1 END",
        "1 + b",
    ];

    #[test]
    fn frame_bounds_are_literals_as_spark_parses_them() -> SqlResult<()> {
        for bound in LITERAL_BOUNDS {
            assert!(is_resolved_literal(&parse_expression(bound)?), "{bound}");
        }
        for bound in NON_LITERAL_BOUNDS {
            assert!(!is_resolved_literal(&parse_expression(bound)?), "{bound}");
        }
        Ok(())
    }

    #[test]
    fn column_references_are_found_as_spark_finds_them() -> SqlResult<()> {
        let referencing = [
            "col",
            "x.col",
            "date_add(col, 1)",
            "concat(col, '')",
            "struct(col)",
            "CASE WHEN col THEN 1 END",
            "sum(1) OVER (PARTITION BY col)",
            "array(1)[col]",
            "extract(DAY FROM col)",
            "trim(col)",
            "count(1) FILTER (WHERE col > 0)",
            "col + INTERVAL 1 DAY",
        ];
        let not_referencing = [
            "current_timestamp()",
            "'2024-01-01'",
            "TIMESTAMP '2024-01-01' + INTERVAL 1 DAY",
            "(SELECT max(a) FROM w)",
            "transform(array(1), x -> x)",
            "transform(array(1), x -> col)",
            "IDENTIFIER('col')",
            "count(*)",
            "named_struct('a', 1).a",
        ];
        for expr in referencing {
            assert!(references_columns(&parse_expression(expr)?), "{expr}");
        }
        for expr in not_referencing {
            assert!(!references_columns(&parse_expression(expr)?), "{expr}");
        }
        Ok(())
    }
}
