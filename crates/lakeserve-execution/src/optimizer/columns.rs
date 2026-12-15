//! Track columns that can travel through a plan in another representation.
//!
//! A use of the value anywhere on the path wins over all the aliases that merely
//! forward it. The caller decides which sources to change and where to restore
//! the original values. Positions stay fixed when the types change.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Constraints, JoinSide, Result};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::{ProjectionMapping, ProjectionTargets};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::joins::utils::build_join_schema;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};

use crate::reuse_rows::recompute;

/// What the nodes above a column need of it.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) enum Demand {
    /// Nothing: no node reads it, and none passes it on to the top.
    #[default]
    None,
    /// The top returns it at these positions, and no node reads it on the way.
    Passed(BTreeSet<usize>),
    /// A node reads it.
    Read,
}

impl Demand {
    pub(super) fn add(&mut self, other: &Demand) {
        *self = match (std::mem::take(self), other) {
            (Demand::Read, _) | (_, Demand::Read) => Demand::Read,
            (Demand::Passed(mut a), Demand::Passed(b)) => {
                a.extend(b);
                Demand::Passed(a)
            }
            (Demand::None, other) => other.clone(),
            (this, Demand::None) => this,
        };
    }
}

pub(super) fn read(columns: &mut [Demand], expr: &Arc<dyn PhysicalExpr>) {
    for column in collect_columns(expr) {
        if let Some(demand) = columns.get_mut(column.index()) {
            *demand = Demand::Read;
        }
    }
}

fn projection_input(projection: &ProjectionExec, demand: &[Demand]) -> Vec<Demand> {
    let mut input = vec![Demand::None; projection.input().schema().fields().len()];
    for (expr, demand) in projection.expr().iter().zip(demand) {
        match expr.expr.downcast_ref::<Column>() {
            Some(column) => input[column.index()].add(demand),
            None => read(&mut input, &expr.expr),
        }
    }
    input
}

fn filter_input(filter: &FilterExec, demand: Vec<Demand>) -> Vec<Demand> {
    let mut input = if let Some(projection) = filter.projection() {
        let mut input = vec![Demand::None; filter.input().schema().fields().len()];
        for (&column, demand) in projection.iter().zip(&demand) {
            input[column].add(demand);
        }
        input
    } else {
        demand
    };
    read(&mut input, filter.predicate());
    input
}

fn join_inputs(join: &HashJoinExec, demand: &[Demand]) -> [Vec<Demand>; 2] {
    let (left, right) = (join.left(), join.right());
    let (_, origins) = build_join_schema(&left.schema(), &right.schema(), join.join_type());
    let mut sides = [
        vec![Demand::None; left.schema().fields().len()],
        vec![Demand::None; right.schema().fields().len()],
    ];
    for (position, demand) in demand.iter().enumerate() {
        let index = match &join.projection {
            Some(projection) => projection[position],
            None => position,
        };
        let origin = &origins[index];
        match origin.side {
            JoinSide::Left => sides[0][origin.index].add(demand),
            JoinSide::Right => sides[1][origin.index].add(demand),
            JoinSide::None => {}
        }
    }
    for (left, right) in join.on() {
        read(&mut sides[0], left);
        read(&mut sides[1], right);
    }
    if let Some(filter) = join.filter() {
        for column in filter.column_indices() {
            match column.side {
                JoinSide::Left => sides[0][column.index] = Demand::Read,
                JoinSide::Right => sides[1][column.index] = Demand::Read,
                JoinSide::None => {}
            }
        }
    }

    sides
}

fn repartition_reads(repartition: &RepartitionExec) -> Option<Vec<Arc<dyn PhysicalExpr>>> {
    let mut exprs = match repartition.partitioning() {
        Partitioning::Hash(exprs, _) => exprs.clone(),
        Partitioning::RoundRobinBatch(_) => vec![],
        _ => return None,
    };
    if repartition.preserve_order()
        && let Some(ordering) = repartition.input().output_ordering()
    {
        exprs.extend(ordering.iter().map(|sort| Arc::clone(&sort.expr)));
    }
    Some(exprs)
}

type Plan = Arc<dyn ExecutionPlan>;

/// The inputs that can pass columns through to the output. A join is also
/// a place where a caller may choose a new representation for its build.
pub(super) enum Inputs<'a> {
    One(&'a Plan, Vec<Demand>),
    Join(&'a HashJoinExec, [Vec<Demand>; 2]),
}

/// Follow all aliases and mark every value use. An unknown operator stops the
/// walk, even if it happens to produce the same schema as its child.
pub(super) fn inputs(node: &Plan, mut demand: Vec<Demand>) -> Option<Inputs<'_>> {
    if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
        return Some(Inputs::One(
            projection.input(),
            projection_input(projection, &demand),
        ));
    }
    if let Some(filter) = node.downcast_ref::<FilterExec>() {
        return Some(Inputs::One(filter.input(), filter_input(filter, demand)));
    }
    if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        return Some(Inputs::Join(join, join_inputs(join, &demand)));
    }
    if let Some(exchange) = node.downcast_ref::<RepartitionExec>() {
        for expr in repartition_reads(exchange)? {
            read(&mut demand, &expr);
        }
    } else if let Some(sort) = node.downcast_ref::<SortExec>() {
        for expr in sort.expr().iter() {
            read(&mut demand, &expr.expr);
        }
    } else if let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>() {
        for expr in merge.expr().iter() {
            read(&mut demand, &expr.expr);
        }
    } else if !(node.is::<CoalescePartitionsExec>()
        || node.is::<CooperativeExec>()
        || node.is::<GlobalLimitExec>()
        || node.is::<LocalLimitExec>())
    {
        return None;
    }
    let children = node.children();
    let [input] = children.as_slice() else {
        return None;
    };
    Some(Inputs::One(input, demand))
}

pub(super) fn address(plan: &Plan) -> usize {
    Arc::as_ptr(plan) as *const () as usize
}

/// Count paths including ones beyond a barrier. An unseen use of the same
/// input must never receive a replacement meant for another branch.
pub(super) fn visits(plan: &Plan) -> Result<HashMap<usize, usize>> {
    let mut counts = HashMap::new();
    plan.apply(|node| {
        *counts.entry(address(node)).or_default() += 1;
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(counts)
}

/// Replace nodes by address, rebuilding just the paths with changed inputs.
pub(super) fn rebuilt(node: &Plan, replaced: &HashMap<usize, Plan>) -> Result<Option<Plan>> {
    if let Some(scan) = replaced.get(&address(node)) {
        return Ok(Some(Arc::clone(scan)));
    }
    let mut changed = false;
    let mut children = vec![];
    for child in node.children() {
        match rebuilt(child, replaced)? {
            Some(child) => {
                changed = true;
                children.push(child);
            }
            None => children.push(Arc::clone(child)),
        }
    }
    if !changed {
        return Ok(None);
    }
    // A projection given new inputs keeps the output schema it computed of its old ones.
    if let Some(projection) = node.downcast_ref::<ProjectionExec>()
        && let [input] = children.as_slice()
    {
        let projection = ProjectionExec::try_new_with_schema_metadata(
            projection.expr().iter().cloned(),
            Arc::clone(input),
            &node.schema(),
        )?;
        return Ok(Some(Arc::new(projection)));
    }
    Ok(Some(
        Arc::clone(node).replace_children(children, recompute())?,
    ))
}

/// Preserve equalities, ordering and partitioning of unchanged columns only. A
/// placeholder or a dictionary code no longer satisfies the original constraints.
pub(crate) fn unchanged_properties(
    input: &Arc<dyn ExecutionPlan>,
    filled: &[bool],
    schema: &SchemaRef,
) -> (EquivalenceProperties, Partitioning) {
    let input_schema = input.schema();
    let mapping: ProjectionMapping = filled
        .iter()
        .enumerate()
        .filter(|(_, filled)| !**filled)
        .map(|(position, _)| {
            let source: Arc<dyn PhysicalExpr> =
                Arc::new(Column::new(input_schema.field(position).name(), position));
            let target: Arc<dyn PhysicalExpr> =
                Arc::new(Column::new(schema.field(position).name(), position));
            (source, ProjectionTargets::from(vec![(target, position)]))
        })
        .collect();

    let eq = input.equivalence_properties();
    (
        eq.project(&mapping, Arc::clone(schema))
            .with_constraints(Constraints::default()),
        input.output_partitioning().project(&mapping, eq),
    )
}
