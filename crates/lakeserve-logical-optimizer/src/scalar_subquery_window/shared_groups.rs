use std::sync::Arc;

use datafusion::functions_aggregate::average::Avg;
use datafusion::functions_aggregate::count::Count;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result};
use datafusion_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion_expr::logical_plan::{Aggregate, Projection};
use datafusion_expr::{Expr, LogicalPlan, WindowFrame, WindowFunctionDefinition};
use lakeserve_function::aggregate::avg::SparkAvg;

use super::{Candidate, base_relation, has_subquery, same_scan};

/// AVG over the same grouped counts as a HAVING input can read the groups
/// already produced for HAVING. Both aggregations must read identical scan
/// rows and compute the same grouping keys and order-independent counts.
pub(super) fn candidate(
    projection: Option<&Projection>,
    scalar: &Aggregate,
    outer: &Aggregate,
) -> Result<Option<Candidate>> {
    let [function] = scalar.aggr_expr.as_slice() else {
        return Ok(None);
    };
    let Expr::AggregateFunction(function) = function else {
        return Ok(None);
    };
    let args = &function.params;
    let [arg] = args.args.as_slice() else {
        return Ok(None);
    };
    if !scalar.group_expr.is_empty()
        || !(function.func.inner().is::<SparkAvg>() || function.func.inner().is::<Avg>())
        || args.distinct
        || args.filter.is_some()
        || !args.order_by.is_empty()
    {
        return Ok(None);
    }
    let Expr::Column(column) = arg else {
        return Ok(None);
    };
    let mut input = scalar.input.as_ref();
    // A relation alias renames fields but preserves their positions.
    let index = input.schema().index_of_column(column)?;
    if let LogicalPlan::SubqueryAlias(alias) = input {
        input = &alias.input;
    }
    let arg = match input {
        LogicalPlan::Projection(p) => {
            if p.expr.len() != 1 {
                return Ok(None);
            }
            input = &p.input;
            p.expr[index].clone().unalias_nested().data
        }
        _ => Expr::Column(datafusion_common::Column::from(
            input.schema().qualified_field(index),
        )),
    };
    let LogicalPlan::Aggregate(inner) = input else {
        return Ok(None);
    };
    if unsafe_to_reuse(&arg)
        || arg.column_refs().into_iter().any(
            |c| !matches!(inner.schema.index_of_column(c), Ok(i) if i >= inner.group_expr.len()),
        )
        || !same_groups(inner, outer)?
    {
        return Ok(None);
    }
    let cols = outer
        .schema
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    let arg = bind(arg, &inner.schema, &cols)?;
    let output = scalar.schema.qualified_field(0);
    let column = datafusion_common::Column::from(output);
    let value = Expr::Column(column.clone());
    if let Some(p) = projection
        && !matches!(p.expr.as_slice(), [expr] if expr.clone().unalias_nested().data == value)
    {
        // A fallible expression over an empty global aggregate must still run
        // when the outer grouping emits no rows.
        return Ok(None);
    }
    Ok(Some(Candidate {
        windows: vec![Expr::from(WindowFunction {
            fun: WindowFunctionDefinition::AggregateUDF(Arc::clone(&function.func)),
            params: WindowFunctionParams {
                args: vec![arg],
                partition_by: vec![],
                order_by: vec![],
                window_frame: WindowFrame::new(None),
                filter: None,
                null_treatment: args.null_treatment,
                distinct: false,
            },
        })],
        outputs: vec![(column, output.1.data_type().clone())],
        value,
        unbound: vec![],
    }))
}

fn unsafe_to_reuse(expr: &Expr) -> bool {
    expr.contains_outer() || expr.is_volatile() || has_subquery(expr)
}

fn bind(expr: Expr, schema: &DFSchema, values: &[Expr]) -> Result<Expr> {
    Ok(expr
        .transform(|e| match &e {
            Expr::Column(c) => Ok(Transformed::yes(values[schema.index_of_column(c)?].clone())),
            _ => Ok(Transformed::no(e)),
        })?
        .data)
}

fn simple_count(expr: &Expr) -> bool {
    let Expr::AggregateFunction(f) = expr else {
        return false;
    };
    f.func.inner().is::<Count>()
        && f.params.filter.is_none()
        && f.params.order_by.is_empty()
        && f.params
            .args
            .iter()
            .all(|arg| matches!(arg, Expr::Column(_) | Expr::Literal(_, _)))
}

fn same_groups(inner: &Aggregate, outer: &Aggregate) -> Result<bool> {
    if inner.group_expr.is_empty()
        || inner.group_expr.len() != outer.group_expr.len()
        || inner.aggr_expr.len() != outer.aggr_expr.len()
        || !inner
            .group_expr
            .iter()
            .all(|e| matches!(e, Expr::Column(_)))
        || !inner.aggr_expr.iter().all(simple_count)
    {
        return Ok(false);
    }
    let Some((left, li)) = base_relation(&inner.input) else {
        return Ok(false);
    };
    let Some((right, ri)) = base_relation(&outer.input) else {
        return Ok(false);
    };
    if !same_scan(left, right)
        || left.fetch.is_some()
        || left.source.get_logical_plan().is_some()
        || left.filters.iter().any(unsafe_to_reuse)
    {
        return Ok(false);
    }
    let cols = left.projected_schema.columns();
    let source_cols = |indices: &[usize]| {
        indices
            .iter()
            .map(|&i| Expr::Column(cols[i].clone()))
            .collect::<Vec<_>>()
    };
    let li = source_cols(&li);
    let ri = source_cols(&ri);
    for (l, r) in inner
        .group_expr
        .iter()
        .chain(&inner.aggr_expr)
        .zip(outer.group_expr.iter().chain(&outer.aggr_expr))
    {
        if bind(l.clone(), inner.input.schema(), &li)?
            != bind(r.clone(), outer.input.schema(), &ri)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}
