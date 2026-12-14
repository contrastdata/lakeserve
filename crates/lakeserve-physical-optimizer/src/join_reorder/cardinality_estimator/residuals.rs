//! The conditions of a graph's edges besides their equalities, which the reconstructor puts in
//! the filter of the first join that holds every relation they read, and which the estimate of
//! that join applies (see [`ResidualFilter`]).

use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::JoinSide;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{PhysicalExpr, conjunction, split_conjunction};

use super::{RelationKey, SetStatistics};
use crate::join_reorder::graph::{QueryGraph, StableColumn};
use crate::join_reorder::join_set::JoinSet;
use crate::statistics::{ResidualFilter, column_relation};

/// A conjunct of the condition of an edge that is none of its equalities.
pub(super) struct Residual {
    predicate: Arc<dyn PhysicalExpr>,
    /// The relations whose columns it reads.
    relations: JoinSet,
    /// The columns it reads, by relation and index.
    pub columns: Vec<RelationKey>,
}

/// The conjuncts of the conditions of the edges of `graph` that are none of their equalities, in
/// the order of the edges, as `Reconstructor::build_join_filter` takes them: those that read
/// columns of the graph's relations alone.
pub(super) fn residuals(graph: &QueryGraph) -> Vec<Residual> {
    let mut residuals = vec![];
    for edge in &graph.edges {
        for conjunct in split_conjunction(&edge.filter) {
            let is_equality = conjunct.downcast_ref::<BinaryExpr>().is_some_and(|binary| {
                let column = |expr: &Arc<dyn PhysicalExpr>| {
                    expr.downcast_ref::<Column>().map(|c| c.name().to_string())
                };
                *binary.op() == Operator::Eq
                    && match (column(binary.left()), column(binary.right())) {
                        (Some(l), Some(r)) => edge.equi_pairs.iter().any(|(a, b)| {
                            (l == a.name && r == b.name) || (l == b.name && r == a.name)
                        }),
                        _ => false,
                    }
            });
            if is_equality {
                continue;
            }
            let Some(columns) = collect_columns(conjunct)
                .iter()
                .map(|column| StableColumn::parse_stable_name(column.name()))
                .collect::<Option<Vec<_>>>()
            else {
                continue;
            };
            let mut relations = JoinSet::new();
            let mut keys = vec![];
            for (relation, index) in columns {
                let Ok(relation_set) = JoinSet::new_singleton(relation) else {
                    continue;
                };
                relations |= relation_set;
                if !keys.contains(&(relation, index)) {
                    keys.push((relation, index));
                }
            }
            residuals.push(Residual {
                predicate: Arc::clone(conjunct),
                relations,
                columns: keys,
            });
        }
    }
    residuals
}

/// The residual filter of a join of `left` and `right`, owned (see [`ResidualFilter`]).
pub(super) struct JoinResidual {
    predicate: Arc<dyn PhysicalExpr>,
    schema: SchemaRef,
    columns: Vec<(JoinSide, usize)>,
    relations: Vec<usize>,
}

impl JoinResidual {
    pub fn filter(&self) -> ResidualFilter<'_> {
        ResidualFilter {
            predicate: &self.predicate,
            schema: &self.schema,
            columns: &self.columns,
            relations: &self.relations,
        }
    }
}

/// The filter of a join of `left` and `right` of `graph`: the conjunction of the `residuals` that
/// read relations of both and none outside them, which no join below holds all the relations of,
/// over the columns of the two sides. `None` if there are none, or a side lacks a column one
/// reads.
pub(super) fn join_residual(
    graph: &QueryGraph,
    residuals: &[Residual],
    (left_set, left): (JoinSet, &SetStatistics),
    (right_set, right): (JoinSet, &SetStatistics),
) -> Option<JoinResidual> {
    let set = left_set | right_set;
    let applied = residuals
        .iter()
        .filter(|residual| {
            residual.relations.is_subset(&set)
                && !residual.relations.is_subset(&left_set)
                && !residual.relations.is_subset(&right_set)
        })
        .collect::<Vec<_>>();
    if applied.is_empty() {
        return None;
    }
    let mut keys: Vec<RelationKey> = vec![];
    for residual in &applied {
        for &key in &residual.columns {
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
    }
    let columns = keys
        .iter()
        .map(|&key| match (left.position(key), right.position(key)) {
            (Some(index), _) => Some((JoinSide::Left, index)),
            (None, Some(index)) => Some((JoinSide::Right, index)),
            (None, None) => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let mut fields = vec![];
    let mut relations = vec![];
    for &(relation, index) in &keys {
        let plan = &graph.get_relation(relation)?.plan;
        let field = plan.schema().fields().get(index)?.clone();
        fields.push(Field::new(
            StableColumn::format_stable_name(relation, index),
            field.data_type().clone(),
            true,
        ));
        relations.push(column_relation(plan, index));
    }
    let predicate = conjunction(
        applied
            .iter()
            .map(|residual| Arc::clone(&residual.predicate)),
    )
    .transform(|expr| {
        let Some(column) = expr.downcast_ref::<Column>() else {
            return Ok(Transformed::no(expr));
        };
        let index = StableColumn::parse_stable_name(column.name())
            .and_then(|key| keys.iter().position(|&k| k == key));
        Ok(match index {
            Some(index) => Transformed::yes(
                Arc::new(Column::new(column.name(), index)) as Arc<dyn PhysicalExpr>
            ),
            None => Transformed::no(expr),
        })
    })
    .ok()?
    .data;
    Some(JoinResidual {
        predicate,
        schema: Arc::new(Schema::new(fields)),
        columns,
        relations,
    })
}
