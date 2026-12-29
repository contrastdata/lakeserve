//! Only for positive scan conjuncts. These operations do not make
//! substring or regex filters usable as Iceberg metadata predicates.

use datafusion::functions::string::contains::ContainsFunc;
use datafusion::functions::unicode::strpos::StrposFunc;
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, Operator};
use lakeserve_function::scalar::string::spark_regex::{SparkRegex, TokenPattern};

use super::{Analyzer, IndexConfig, Needle, inverted};
use crate::datasource::predicate::{scalar_string, source_field};
use crate::spec::Schema;

fn extract(expr: &Expr) -> Option<(&Expr, &str, TokenPattern)> {
    let (function, position) = match expr {
        Expr::Like(like) if !like.negated && !like.case_insensitive => {
            let Expr::Literal(lit, _) = like.pattern.as_ref() else {
                return None;
            };
            let pattern = scalar_string(lit)?;
            if pattern.contains(like.escape_char.unwrap_or('\\')) {
                return None;
            }
            let literal = pattern.strip_prefix('%')?.strip_suffix('%')?;
            return Some((&like.expr, literal, TokenPattern::substring(literal)?));
        }
        Expr::ScalarFunction(f) => (f, false),
        Expr::BinaryExpr(binary) => {
            let (expr, other) = match binary.op {
                Operator::Gt => (&binary.left, &binary.right),
                Operator::Lt => (&binary.right, &binary.left),
                _ => return None,
            };
            let (
                Expr::ScalarFunction(f),
                Expr::Literal(ScalarValue::Int32(Some(0)) | ScalarValue::Int64(Some(0)), _),
            ) = (expr.as_ref(), other.as_ref())
            else {
                return None;
            };
            (f, true)
        }
        _ => return None,
    };
    let [column, Expr::Literal(value, _)] = function.args.as_slice() else {
        return None;
    };
    let literal = scalar_string(value)?;
    let udf = function.func.inner();
    let matcher = if position {
        if !udf.is::<StrposFunc>() {
            return None;
        }
        TokenPattern::substring(literal)?
    } else if udf.is::<ContainsFunc>() {
        TokenPattern::substring(literal)?
    } else {
        udf.downcast_ref::<SparkRegex>()?.token_pattern(literal)?
    };
    Some((column, literal, matcher))
}

pub(super) fn needle(schema: &Schema, config: &IndexConfig, expr: &Expr) -> Option<Needle> {
    let (column, literal, matcher) = extract(expr)?;
    let id = source_field(schema, column)?.id;
    config
        .fields
        .iter()
        .any(|f| f.field_id == id && f.kind == Analyzer::Text)
        .then_some(())?;
    Some(Needle {
        field_id: id,
        lookup: inverted::Lookup::pattern(literal, matcher)?,
    })
}

// Only scan the dictionary if doing so discharges the pattern filters
// on this column. If two independent words can occur in different tokens,
// fetching both the dictionary and the original text is often costlier
// than checking both conditions directly. Leave them together in SQL.
pub(super) fn select(
    schema: &Schema,
    config: &IndexConfig,
    residual: &mut Vec<Expr>,
) -> Option<Needle> {
    let mut selected: Option<Needle> = None;
    let mut covered = Vec::new();
    for (i, expr) in residual.iter().enumerate() {
        let Some(next) = needle(schema, config, expr) else {
            continue;
        };
        if let Some(current) = &selected {
            if current.field_id != next.field_id {
                continue;
            }
            if current == &next || current.lookup.implies(&next.lookup) {
                covered.push(i);
                continue;
            }
            if !next.lookup.implies(&current.lookup) {
                return None;
            }
        }
        selected = Some(next);
        covered.push(i);
    }
    let selected = selected?;
    // Only now is it safe to remove the proven conjuncts.
    let mut covered = covered.into_iter().peekable();
    let mut i = 0;
    residual.retain(|_| {
        let keep = covered.next_if_eq(&i).is_none();
        i += 1;
        keep
    });
    Some(selected)
}
