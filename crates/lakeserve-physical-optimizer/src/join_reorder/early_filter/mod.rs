//! Redundant semijoin reductions for selective dimension joins.
//!
//! A predicate on dimension attributes cannot be copied to a fact's foreign key.
//! Instead, copy the *eligible keys*, retaining the original join and its residual
//! predicate. Semijoins preserve fact multiplicity even when dimension keys repeat.
//! Only direct column lineage and inner/semi equality joins are traversed; grouping
//! keys are safe because removing entire groups leaves retained aggregates unchanged.
//!
//! A reduction is only generated below an aggregate or a semi join whose filter side
//! is more than a scan, which join enumeration never reorders across. Among inner
//! joins, enumeration can normally place the dimension next to a fact already, and a
//! copy of its keys would only repeat the probe of the original join.

use std::sync::Arc;

use datafusion::common::NullEquality;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::logical_expr::{JoinType, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, InListExpr,
};
use datafusion::physical_expr::{PhysicalExpr, split_conjunction};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};
use lakeserve_common_datafusion::statistics::Estimates;

use crate::join_shape::{CollectThresholds, InputSize};

// Bound plan growth: each reduction duplicates a small, filtered scan. This is a
// single pass over the original tree, never a fixed point over the added joins.
const MAX_REDUCTIONS: usize = 64;

mod benefit;
mod key_copy;

struct Context<'a> {
    remaining: usize,
    mode: PartitionMode,
    partitioned_groups: Option<usize>,
    options: &'a super::JoinReorderOptions,
    /// The session's estimates, which every decision of the reduction sizes plans by.
    estimates: &'a Estimates<'a>,
}

pub(super) fn propagate(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    options: &super::JoinReorderOptions,
    estimates: &Estimates<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut context = Context {
        remaining: MAX_REDUCTIONS,
        mode: PartitionMode::Auto,
        partitioned_groups: None,
        options,
        estimates,
    };
    visit(plan, config, &mut context)
}

fn visit(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    context: &mut Context<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let children = plan
        .children()
        .into_iter()
        .map(|child| visit(Arc::clone(child), config, context))
        .collect::<Result<Vec<_>>>()?;
    let plan = replace_children_if_necessary(plan, children)?;
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(plan);
    };
    if !matches!(
        join.join_type(),
        JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi
    ) || context.remaining == 0
    {
        return Ok(plan);
    }

    let mut children = vec![Arc::clone(join.left()), Arc::clone(join.right())];
    for source_side in 0..2 {
        // A semi join only requires its output side to have matches in the other
        // side. Filtering the non-output side by its own matches is redundant too.
        let source = &children[source_side];
        let Some(scan_rows) = filtered_scan_rows(source, false)? else {
            continue;
        };
        // Each reduction executes the source independently. A small filtered
        // result bounds the hash table, but does not make a large scan cheap:
        // `benefit::worthwhile` charges the scan's rows against the work the
        // reduction saves, so a dimension of any size qualifies when its filter
        // keeps few enough rows and the target is large enough to repay its scan.
        let max_rows = config.optimizer.hash_join_single_partition_threshold_rows;
        let Some(rows) = row_count(context.estimates, source)? else {
            continue;
        };
        if rows > max_rows {
            continue;
        }
        let mut source_keys = Vec::new();
        let mut target_keys = Vec::new();
        for (left, right) in join.on() {
            let (source, target) = if source_side == 0 {
                (left, right)
            } else {
                (right, left)
            };
            let (Some(source), Some(target)) = (
                source.downcast_ref::<Column>(),
                target.downcast_ref::<Column>(),
            ) else {
                continue;
            };
            source_keys.push(source.index());
            target_keys.push(target.index());
        }
        if source_keys.is_empty() {
            continue;
        }
        let keys = key_copy::project(source, &source_keys)?;
        let key_stats = context.estimates.statistics(&keys)?;
        // The keys must be a build that join selection collects: the benefit
        // estimate does not account for hash-repartitioning the target scan.
        let mut key_size = InputSize::of(keys.as_ref(), &key_stats);
        key_size.rows = key_size.rows.or(Some(rows));
        if !key_size.below(&CollectThresholds::of(&config.optimizer)) {
            continue;
        }
        let restriction = Restriction {
            keys,
            rows,
            scan_rows,
            null_equality: join.null_equality(),
        };
        children[1 - source_side] = push(
            Arc::clone(&children[1 - source_side]),
            &target_keys,
            &restriction,
            0.0,
            context,
        )?;
    }
    replace_children_if_necessary(plan, children)
}

/// Return the pre-filter row count of a deterministic filtered file scan.
/// IS NOT NULL introduced by join planning is not enough to justify duplication.
/// Unknown scan sizes and sources without pre-filter statistics are ineligible.
fn filtered_scan_rows(plan: &Arc<dyn ExecutionPlan>, filtered: bool) -> Result<Option<usize>> {
    if plan.fetch().is_some() {
        return Ok(None);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        for expr in projection.expr() {
            if volatile(&expr.expr)? {
                return Ok(None);
            }
        }
        return filtered_scan_rows(projection.input(), filtered);
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        if volatile(filter.predicate())? {
            return Ok(None);
        }
        let selective = filter.predicate().exists(|expr| {
            Ok(expr.is::<InListExpr>()
                || expr.downcast_ref::<BinaryExpr>().is_some_and(|binary| {
                    matches!(
                        binary.op(),
                        Operator::Eq
                            | Operator::Lt
                            | Operator::LtEq
                            | Operator::Gt
                            | Operator::GtEq
                    )
                }))
        })?;
        return filtered_scan_rows(filter.input(), filtered || selective);
    }
    if !filtered {
        return Ok(None);
    }
    let Some(scan) = plan.downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(None);
    };
    // FileScanConfig retains the input counts even when a predicate is pushed
    // into the file source; statistics() only marks those counts as inexact.
    Ok(config.statistics().num_rows.get_value().copied())
}

struct Restriction {
    keys: Arc<dyn ExecutionPlan>,
    rows: usize,
    scan_rows: usize,
    null_equality: NullEquality,
}

/// Reduce the probe's groups with a copy of the selected build's join keys.
/// The caller bounds the deterministic build, including its input scans. The
/// original inner join still evaluates its residual predicate and duplicates.
pub fn reduce_join_groups(
    join: &HashJoinExec,
    rows: usize,
    scan_rows: usize,
    partitioned_groups: Option<usize>,
    estimates: &Estimates<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if join.on().is_empty() || *join.join_type() != JoinType::Inner || join.null_aware {
        return Ok(None);
    }
    let mut source = Vec::new();
    let mut target = Vec::new();
    for (build, probe) in join.on() {
        let (Some(build), Some(probe)) = (
            build.downcast_ref::<Column>(),
            probe.downcast_ref::<Column>(),
        ) else {
            return Ok(None);
        };
        source.push(build.index());
        target.push(probe.index());
    }
    let restriction = Restriction {
        keys: key_copy::project(join.left(), &source)?,
        rows,
        scan_rows,
        null_equality: join.null_equality(),
    };
    let mut context = Context {
        remaining: 1,
        mode: *join.partition_mode(),
        partitioned_groups,
        options: &super::JoinReorderOptions::default(),
        estimates,
    };
    let reduced = push(
        Arc::clone(join.right()),
        &target,
        &restriction,
        0.0,
        &mut context,
    )?;
    Ok((context.remaining == 0).then_some(reduced))
}

fn push(
    plan: Arc<dyn ExecutionPlan>,
    keys: &[usize],
    restriction: &Restriction,
    downstream_work: f64,
    context: &mut Context<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if context.remaining == 0 || plan.fetch().is_some() {
        return Ok(plan);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        for expr in projection.expr() {
            if volatile(&expr.expr)? {
                return Ok(plan);
            }
        }
        // Preserve a narrow projection before the new semijoin. The partitioned
        // case exchanges its entire probe schema; a scan predicate can otherwise
        // keep an unused string column alive across that exchange.
        if context.mode != PartitionMode::Auto
            && downstream_work > 0.0
            && projection.schema().fields().len() < projection.input().schema().fields().len()
            && projected_scan_input(projection.input())?
        {
            return insert(plan, keys, restriction, downstream_work, context);
        }
        let mapped = keys
            .iter()
            .map(|&i| {
                projection
                    .expr()
                    .get(i)?
                    .expr
                    .downcast_ref::<Column>()
                    .map(Column::index)
            })
            .collect::<Option<Vec<_>>>();
        if let Some(mapped) = mapped {
            let child = push(
                Arc::clone(projection.input()),
                &mapped,
                restriction,
                downstream_work,
                context,
            )?;
            return replace_children_if_necessary(plan, vec![child]);
        }
        // A key computed over a scan, such as the cast of a narrower one, is filtered above it.
        if is_scan_pipeline(projection.input(), true)? {
            return insert(plan, keys, restriction, downstream_work, context);
        }
    } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        if !volatile(filter.predicate())? {
            // Preserve existing scan filters below the reduction. Besides avoiding
            // extra probes, this costs the candidate using the filtered target's
            // key domain (e.g. facts already restricted to the selected year).
            if is_scan_pipeline(filter.input(), true)? {
                return insert(plan, keys, restriction, downstream_work, context);
            }
            let mapped = keys
                .iter()
                .map(|&i| filter.projection().as_ref().map_or(i, |p| p[i]))
                .collect::<Vec<_>>();
            let child = push(
                Arc::clone(filter.input()),
                &mapped,
                restriction,
                downstream_work,
                context,
            )?;
            return replace_children_if_necessary(plan, vec![child]);
        }
    } else if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        if context.mode == PartitionMode::Partitioned && !aggregate.aggr_expr().is_empty() {
            return Ok(plan);
        }
        for (expr, _) in aggregate.group_expr().expr() {
            if volatile(expr)? {
                return Ok(plan);
            }
        }
        // Grouping sets can synthesize NULL keys and global aggregation can emit
        // a row on empty input. Neither allows this transformation.
        if !aggregate.group_expr().has_grouping_set() {
            let mapped = keys
                .iter()
                .map(|&i| {
                    aggregate
                        .group_expr()
                        .expr()
                        .get(i)?
                        .0
                        .downcast_ref::<Column>()
                        .map(Column::index)
                })
                .collect::<Option<Vec<_>>>();
            if let Some(mapped) = mapped {
                let child = push(
                    Arc::clone(aggregate.input()),
                    &mapped,
                    restriction,
                    context.options.build_side_weight + context.options.output_weight,
                    context,
                )?;
                return replace_children_if_necessary(plan, vec![child]);
            }
        }
    } else if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        // Another join can destroy ownership by the grouping keys before the
        // original dimension consumes the groups.
        if context.mode == PartitionMode::Partitioned || already_reduced(join, keys, restriction) {
            return Ok(plan);
        }
        if matches!(
            join.join_type(),
            JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi
        ) {
            let mapped = join_input_keys(join, keys);
            // Credit starts below a reorder boundary. Until one is crossed, the inputs
            // of an inner join are relations that join enumeration can normally place
            // the dimension next to itself.
            let credited = downstream_work > 0.0
                || (context.mode == PartitionMode::Auto && reorder_boundary(join)?);
            let mut children = vec![Arc::clone(join.left()), Arc::clone(join.right())];
            for (side, keys) in mapped.into_iter().enumerate() {
                if let Some(keys) = keys {
                    let downstream_work = if credited {
                        context.options.output_weight
                            + if side == 0 {
                                context.options.build_side_weight
                            } else {
                                context.options.probe_side_weight
                            }
                    } else {
                        0.0
                    };
                    children[side] = push(
                        Arc::clone(&children[side]),
                        &keys,
                        restriction,
                        downstream_work,
                        context,
                    )?;
                }
            }
            return replace_children_if_necessary(plan, children);
        }
    } else if plan.is::<DataSourceExec>() {
        return insert(plan, keys, restriction, downstream_work, context);
    } else if context.mode != PartitionMode::Auto
        && let Some(union) = plan.downcast_ref::<UnionExec>()
    {
        // Iceberg may expose one scan per partition value. All arms produce the
        // union's schema, so a single semijoin above the union can filter these
        // rows before grouping without duplicating its key build per arm.
        for input in union.inputs() {
            if !is_scan_pipeline(input, false)? {
                return Ok(plan);
            }
        }
        return insert(plan, keys, restriction, downstream_work, context);
    }
    // Outer/anti/mark joins, limits, windows, computed keys and unknown operators
    // are boundaries. Never infer equality through casts or aggregate results.
    Ok(plan)
}

fn insert(
    plan: Arc<dyn ExecutionPlan>,
    keys: &[usize],
    restriction: &Restriction,
    downstream_work: f64,
    context: &mut Context<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if downstream_work <= 0.0
        || !benefit::worthwhile(
            &plan,
            keys,
            restriction,
            downstream_work,
            context.options,
            context.estimates,
        )?
    {
        return Ok(plan);
    }
    // Repartitioning before DISTINCT can replace both the composite grouping
    // exchange and the subsequent join-key exchange. Reject an early exchange
    // if its input alone exceeds two exchanges of the estimated groups.
    if let Some(groups) = context.partitioned_groups
        && row_count(context.estimates, &plan)?.is_none_or(|rows| rows >= groups.saturating_mul(2))
    {
        return Ok(plan);
    }
    let on: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, &key)| (column(&restriction.keys, i), column(&plan, key)))
        .collect();
    context.remaining -= 1;
    // Hash semijoins enumerate duplicate build matches before discarding them.
    // Deduplicate only the copied keys; the original join retains multiplicity.
    let key_source = reset_plan_states(Arc::clone(&restriction.keys))?;
    let build: Arc<dyn ExecutionPlan> = if context.mode == PartitionMode::Partitioned {
        // The semijoin already preserves probe multiplicity. Gathering a large
        // key set for a global distinct would undo the partition-local bound.
        key_source
    } else {
        // Each partition of the keys deduplicates its own, in parallel, and
        // stops trying where it finds few repeats: a distinct over the gathered
        // keys would run on one core, ahead of the build that every probe waits
        // for. Keys that partitions share reach the collected table more than
        // once, which a semijoin tolerates.
        Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(
                (0..keys.len())
                    .map(|i| {
                        (
                            column(&restriction.keys, i),
                            format!("__early_join_key_{i}"),
                        )
                    })
                    .collect(),
            ),
            vec![],
            vec![],
            key_source,
            restriction.keys.schema(),
        )?)
    };
    Ok(Arc::new(HashJoinExec::try_new(
        build,
        plan,
        on,
        None,
        &JoinType::RightSemi,
        None,
        context.mode,
        restriction.null_equality,
        false,
    )?))
}

/// Whether `join` is a semi join by the keys of `restriction` on the columns `keys` of its output:
/// a reduction that the planning of another join or an earlier pass inserted, or a semi join that
/// filters by the same dimension. A second one would probe the same keys again.
fn already_reduced(join: &HashJoinExec, keys: &[usize], restriction: &Restriction) -> bool {
    if *join.join_type() != JoinType::RightSemi {
        return false;
    }
    let probes = join
        .on()
        .iter()
        .map(|(_, probe)| probe.downcast_ref::<Column>().map(Column::index))
        .collect::<Option<Vec<_>>>();
    if probes.as_deref() != Some(keys) {
        return false;
    }
    join.on().iter().enumerate().all(|(i, (build, _))| {
        let Some(build) = build.downcast_ref::<Column>() else {
            return false;
        };
        let origin = key_origin(join.left(), build.index());
        origin.is_some() && origin == key_origin(&restriction.keys, i)
    })
}

/// Where column `index` of `plan` is read: the files of its scan, the conjuncts of the scan's and
/// filters' own predicates, and the table column. It is traced through projections of columns,
/// filters, aggregates without aggregate expressions, and exchanges. Dynamic filters, which joins
/// push into a scan as planning goes on, are left out.
fn key_origin(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
) -> Option<(Vec<String>, Vec<String>, String)> {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let column = projection
            .expr()
            .get(index)?
            .expr
            .downcast_ref::<Column>()?;
        return key_origin(projection.input(), column.index());
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let index = match filter.projection() {
            Some(projection) => *projection.get(index)?,
            None => index,
        };
        let (files, mut conjuncts, column) = key_origin(filter.input(), index)?;
        conjuncts.extend(static_conjuncts(filter.predicate(), |column| {
            key_origin(filter.input(), column.index()).map(|(_, _, name)| name)
        })?);
        conjuncts.sort();
        return Some((files, conjuncts, column));
    }
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        if !aggregate.aggr_expr().is_empty() || aggregate.group_expr().has_grouping_set() {
            return None;
        }
        let (expr, _) = aggregate.group_expr().expr().get(index)?;
        return key_origin(aggregate.input(), expr.downcast_ref::<Column>()?.index());
    }
    if plan.is::<RepartitionExec>() || plan.is::<CoalescePartitionsExec>() {
        return key_origin(plan.children()[0], index);
    }
    let config = plan
        .downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<FileScanConfig>()?;
    let source = config.file_source();
    let column = match source.projection() {
        Some(projection) => projection
            .iter()
            .nth(index)?
            .expr
            .downcast_ref::<Column>()?
            .name()
            .to_string(),
        None => source
            .table_schema()
            .table_schema()
            .fields()
            .get(index)?
            .name()
            .clone(),
    };
    let mut files = config
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .map(|file| file.object_meta.location.to_string())
        .collect::<Vec<_>>();
    files.sort();
    files.dedup();
    let mut conjuncts = match source.filter() {
        Some(predicate) => static_conjuncts(&predicate, |column| Some(column.name().to_string()))?,
        None => vec![],
    };
    conjuncts.sort();
    Some((files, conjuncts, column))
}

/// The conjuncts of `predicate` other than dynamic filters, as text with each column named by
/// `table_column` rather than by its position, which differs between a scan's file schema and the
/// projected input of a filter.
fn static_conjuncts(
    predicate: &Arc<dyn PhysicalExpr>,
    table_column: impl Fn(&Column) -> Option<String>,
) -> Option<Vec<String>> {
    split_conjunction(predicate)
        .into_iter()
        .filter(|conjunct| !conjunct.is::<DynamicFilterPhysicalExpr>())
        .map(|conjunct| {
            let mut resolved = true;
            let named = Arc::clone(conjunct)
                .transform_up(|expr| {
                    let Some(column) = expr.downcast_ref::<Column>() else {
                        return Ok(Transformed::no(expr));
                    };
                    let Some(name) = table_column(column) else {
                        resolved = false;
                        return Ok(Transformed::no(expr));
                    };
                    Ok(Transformed::yes(Arc::new(Column::new(&name, 0)) as _))
                })
                .ok()?
                .data;
            resolved.then(|| named.to_string())
        })
        .collect()
}

/// Whether the inputs of `join` are out of reach of join enumeration. An inner join
/// is not: enumeration normally orders inner joins itself. No semi join is reordered,
/// but one that merely filters by a scan (e.g. a dimension join rewritten for
/// DISTINCT) is as cheap to probe as the reduction. This shape test is conservative:
/// only a filter side that is more than a projected and filtered scan, such as an
/// aggregate, counts.
fn reorder_boundary(join: &HashJoinExec) -> Result<bool> {
    Ok(match join.join_type() {
        JoinType::LeftSemi => !is_scan_pipeline(join.right(), false)?,
        JoinType::RightSemi => !is_scan_pipeline(join.left(), false)?,
        _ => false,
    })
}

/// Whether a projection's input consists only of deterministic scan pipelines.
fn projected_scan_input(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    if plan.fetch().is_some() {
        return Ok(false);
    }
    if let Some(union) = plan.downcast_ref::<UnionExec>() {
        for child in union.inputs() {
            if !is_scan_pipeline(child, false)? {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    if let Some(p) = plan.downcast_ref::<ProjectionExec>() {
        for expr in p.expr() {
            if volatile(&expr.expr)? {
                return Ok(false);
            }
        }
        return projected_scan_input(p.input());
    }
    if let Some(f) = plan.downcast_ref::<FilterExec>() {
        return Ok(!volatile(f.predicate())? && projected_scan_input(f.input())?);
    }
    Ok(plan.is::<DataSourceExec>())
}

/// `column_only` rejects computed projections, which keys cannot be mapped through.
fn is_scan_pipeline(plan: &Arc<dyn ExecutionPlan>, column_only: bool) -> Result<bool> {
    if plan.fetch().is_some() {
        return Ok(false);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let mut supported = true;
        for p in projection.expr() {
            supported &= p.expr.is::<Column>() || (!column_only && !volatile(&p.expr)?);
        }
        if supported {
            return is_scan_pipeline(projection.input(), column_only);
        }
    } else if let Some(filter) = plan.downcast_ref::<FilterExec>()
        && !volatile(filter.predicate())?
    {
        return is_scan_pipeline(filter.input(), column_only);
    }
    Ok(plan.is::<DataSourceExec>())
}

/// Map each key to both inputs using column equality. Keeping the incoming null
/// equality is safe even across ordinary equality: the original join still rejects
/// null matches. Requiring the whole tuple on an input preserves composite keys.
fn join_input_keys(join: &HashJoinExec, keys: &[usize]) -> [Option<Vec<usize>>; 2] {
    let left_len = join.left().schema().fields().len();
    let output = keys
        .iter()
        .map(|&i| {
            let i = join.projection.as_ref().map_or(i, |p| p[i]);
            match join.join_type() {
                JoinType::LeftSemi => (0, i),
                JoinType::RightSemi => (1, i),
                _ if i < left_len => (0, i),
                _ => (1, i - left_len),
            }
        })
        .collect::<Vec<_>>();
    [0, 1].map(|side| {
        output
            .iter()
            .map(|&(origin, index)| {
                if origin == side {
                    return Some(index);
                }
                join.on().iter().find_map(|(left, right)| {
                    let (from, to) = if origin == 0 {
                        (left, right)
                    } else {
                        (right, left)
                    };
                    let from = from.downcast_ref::<Column>()?;
                    let to = to.downcast_ref::<Column>()?;
                    (from.index() == index).then_some(to.index())
                })
            })
            .collect()
    })
}

fn column(plan: &Arc<dyn ExecutionPlan>, index: usize) -> Arc<dyn PhysicalExpr> {
    Arc::new(Column::new(plan.schema().field(index).name(), index))
}

fn volatile(expr: &Arc<dyn PhysicalExpr>) -> Result<bool> {
    expr.exists(|expr| Ok(expr.is_volatile_node()))
}

fn row_count(estimates: &Estimates<'_>, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<usize>> {
    Ok(estimates.statistics(plan)?.num_rows.get_value().copied())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::empty::EmptyExec;

    use super::*;

    /// `value`, or an error that fails the test.
    fn some<T>(value: Option<T>) -> Result<T> {
        value.ok_or_else(|| datafusion::error::DataFusionError::Internal("missing".to_string()))
    }

    fn join(join_type: JoinType, projection: Option<Vec<usize>>) -> Result<HashJoinExec> {
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, true),
            Field::new("tenant", DataType::Int64, true),
            Field::new("value", DataType::Int64, true),
        ]))));
        HashJoinExec::try_new(
            Arc::clone(&input),
            Arc::clone(&input),
            vec![
                (column(&input, 0), column(&input, 0)),
                (column(&input, 1), column(&input, 1)),
            ],
            None,
            &join_type,
            projection,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false,
        )
    }

    #[test]
    fn collected_keys_filter_one_scan_union_only_below_grouping() -> Result<()> {
        use datafusion::common::stats::Precision;
        use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
        use datafusion::execution::object_store::ObjectStoreUrl;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let scan = |file: &str, rows: usize, high: i64| {
            let stats = Statistics {
                num_rows: Precision::Exact(rows),
                total_byte_size: Precision::Exact(rows * 8),
                column_statistics: vec![ColumnStatistics {
                    min_value: Precision::Exact(ScalarValue::from(0i64)),
                    max_value: Precision::Exact(ScalarValue::from(high)),
                    null_count: Precision::Exact(0),
                    ..ColumnStatistics::new_unknown()
                }],
            };
            let scan = FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file(
                PartitionedFile::new(file, (rows * 8) as u64)
                    .with_statistics(Arc::new(stats.clone())),
            )
            .with_statistics(stats)
            .build();
            let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
            plan
        };
        let build = scan("d", 10, 9);
        let fact = UnionExec::try_new(vec![scan("w1", 100_000, 9999), scan("w2", 100_000, 9999)])?;
        let keyed_join = |probe: Arc<dyn ExecutionPlan>, mode| {
            let on = vec![(column(&build, 0), column(&probe, 0))];
            HashJoinExec::try_new(
                Arc::clone(&build),
                probe,
                on,
                None,
                &JoinType::Inner,
                None,
                mode,
                NullEquality::NullEqualsNothing,
                false,
            )
        };
        assert!(
            reduce_join_groups(
                &keyed_join(Arc::clone(&fact), PartitionMode::CollectLeft)?,
                10,
                100,
                None,
                &Estimates::unregistered(),
            )?
            .is_none()
        );
        let group: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(column(&fact, 0), "id".to_string())]),
            vec![],
            vec![],
            Arc::clone(&fact),
            fact.schema(),
        )?);
        let partitioned = keyed_join(Arc::clone(&group), PartitionMode::Partitioned)?;
        assert!(
            reduce_join_groups(
                &partitioned,
                10,
                100,
                Some(1_000),
                &Estimates::unregistered()
            )?
            .is_none()
        );
        let local_groups = some(reduce_join_groups(
            &partitioned,
            10,
            100,
            Some(180_000),
            &Estimates::unregistered(),
        )?)?;
        let local = some(local_groups.downcast_ref::<AggregateExec>())?.input();
        let local = some(local.downcast_ref::<HashJoinExec>())?;
        assert_eq!(local.partition_mode(), &PartitionMode::Partitioned);
        assert!(local.left().is::<ProjectionExec>());
        assert!(Arc::ptr_eq(local.right(), &fact));

        let raw = scan("partition", 100_000, 9999);
        let wide: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            ["id", "scan_predicate"]
                .into_iter()
                .map(|name| ProjectionExpr {
                    expr: column(&raw, 0),
                    alias: name.to_string(),
                })
                .collect::<Vec<_>>(),
            raw,
        )?);
        let union = UnionExec::try_new(vec![Arc::clone(&wide), wide])?;
        let narrow: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            [ProjectionExpr {
                expr: column(&union, 0),
                alias: "id".to_string(),
            }],
            union,
        )?);
        let grouped = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(column(&narrow, 0), "id".to_string())]),
            vec![],
            vec![],
            Arc::clone(&narrow),
            narrow.schema(),
        )?);
        let reduced_narrow = some(reduce_join_groups(
            &keyed_join(grouped, PartitionMode::Partitioned)?,
            10,
            100,
            Some(180_000),
            &Estimates::unregistered(),
        )?)?;
        let semi = some(
            some(reduced_narrow.downcast_ref::<AggregateExec>())?
                .input()
                .downcast_ref::<HashJoinExec>(),
        )?;
        assert!(Arc::ptr_eq(semi.right(), &narrow));

        let reduced = some(reduce_join_groups(
            &keyed_join(group, PartitionMode::CollectLeft)?,
            10,
            100,
            None,
            &Estimates::unregistered(),
        )?)?;
        let group = some(reduced.downcast_ref::<AggregateExec>())?;
        let semi = some(group.input().downcast_ref::<HashJoinExec>())?;
        assert_eq!(semi.join_type(), &JoinType::RightSemi);
        assert_eq!(semi.partition_mode(), &PartitionMode::CollectLeft);
        assert!(Arc::ptr_eq(semi.right(), &fact));
        // The collected keys are deduplicated by each of their partitions.
        let keys = some(semi.left().downcast_ref::<AggregateExec>())?;
        assert_eq!(keys.mode(), &AggregateMode::Partial);
        // The same keys reach the reduction again from a second join, or a later pass.
        assert!(
            reduce_join_groups(
                &keyed_join(reduced, PartitionMode::CollectLeft)?,
                10,
                100,
                None,
                &Estimates::unregistered(),
            )?
            .is_none()
        );
        Ok(())
    }

    /// A grouping of `fact_rows` rows of keys 0 to 199,999, joined with the dimension rows of
    /// `dimension_rows` whose `kind` is 7, one in 20,000: whether a copy of their keys reduces the
    /// grouped rows. If the key is `cast`, a projection over the fact's scan computes it.
    fn reduces_grouped_fact(dimension_rows: usize, fact_rows: usize, cast: bool) -> Result<bool> {
        use datafusion::common::stats::Precision;
        use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_expr::expressions::CastExpr;
        use datafusion::physical_expr::expressions::{Literal, binary};

        let scan = |file: &str, rows: usize, columns: &[(&str, i64)]| {
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|(name, _)| Field::new(*name, DataType::Int64, true))
                    .collect::<Vec<_>>(),
            ));
            let stats = Statistics {
                num_rows: Precision::Exact(rows),
                total_byte_size: Precision::Exact(rows * 8 * columns.len()),
                column_statistics: columns
                    .iter()
                    .map(|&(_, high)| ColumnStatistics {
                        min_value: Precision::Exact(ScalarValue::from(0i64)),
                        max_value: Precision::Exact(ScalarValue::from(high)),
                        null_count: Precision::Exact(0),
                        ..ColumnStatistics::new_unknown()
                    })
                    .collect(),
            };
            let config = FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file(
                PartitionedFile::new(file, (rows * 8) as u64)
                    .with_statistics(Arc::new(stats.clone())),
            )
            .with_statistics(stats)
            .build();
            let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
            plan
        };
        let dimension = scan("d", dimension_rows, &[("id", 199_999), ("kind", 19_999)]);
        let predicate = binary(
            column(&dimension, 1),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::from(7i64))),
            &dimension.schema(),
        )?;
        let dimension: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, dimension)?);
        let mut fact = scan("f", fact_rows, &[("id", 199_999)]);
        if cast {
            let key = CastExpr::new(column(&fact, 0), DataType::Int64, None);
            fact = Arc::new(ProjectionExec::try_new(
                [ProjectionExpr::new(Arc::new(key), "id")],
                fact,
            )?);
        }
        let group: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(column(&fact, 0), "id".to_string())]),
            vec![],
            vec![],
            Arc::clone(&fact),
            fact.schema(),
        )?);
        let on = vec![(column(&dimension, 0), column(&group, 0))];
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            dimension,
            group,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let plan = propagate(
            join,
            &ConfigOptions::default(),
            &super::super::JoinReorderOptions::default(),
            &Estimates::unregistered(),
        )?;
        plan.exists(|node| {
            Ok(node
                .downcast_ref::<HashJoinExec>()
                .is_some_and(|join| join.join_type() == &JoinType::RightSemi))
        })
    }

    #[test]
    fn a_dimension_of_any_size_reduces_a_fact_that_repays_its_scan() -> Result<()> {
        // A dimension of more rows than a collected join builds from, of which the filter keeps
        // 10, reduces 10 million grouped rows.
        assert!(reduces_grouped_fact(200_000, 10_000_000, false)?);
        // Scanning 200 million dimension rows to reduce the same grouping costs more than it
        // saves.
        assert!(!reduces_grouped_fact(200_000_000, 10_000_000, false)?);
        // A key computed over the scan is filtered above the projection.
        assert!(reduces_grouped_fact(200_000, 10_000_000, true)?);
        Ok(())
    }

    #[test]
    fn a_key_filtered_before_or_after_projection_reads_the_same_rows() -> Result<()> {
        use datafusion::common::ScalarValue;
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_expr::expressions::{Literal, binary};

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("kind", DataType::Int64, true),
            Field::new("score", DataType::Int64, true),
        ]));
        let at_least = |plan: &Arc<dyn ExecutionPlan>, index: usize, value: i64| {
            binary(
                column(plan, index),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::from(value))),
                &plan.schema(),
            )
        };
        let scan = |predicate: Option<Arc<dyn PhysicalExpr>>| {
            let mut source = ParquetSource::new(Arc::clone(&schema));
            if let Some(predicate) = predicate {
                source = source.with_predicate(predicate);
            }
            let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                    .with_file(PartitionedFile::new("dimension", 8))
                    .build(),
            );
            plan
        };
        let raw = scan(None);
        let filtered = |plan: Arc<dyn ExecutionPlan>, index, value| -> Result<_> {
            let predicate = at_least(&plan, index, value)?;
            let plan: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, plan)?);
            Ok(plan)
        };
        let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            [0, 2].map(|index| ProjectionExpr {
                expr: column(&raw, index),
                alias: raw.schema().field(index).name().clone(),
            }),
            Arc::clone(&raw),
        )?);
        let direct = some(key_origin(&filtered(Arc::clone(&raw), 2, 7)?, 0))?;
        assert_eq!(
            key_origin(&filtered(projected, 1, 7)?, 0),
            Some(direct.clone())
        );
        let pushed = scan(Some(at_least(&raw, 2, 7)?));
        assert_eq!(key_origin(&pushed, 0), Some(direct.clone()));
        assert_ne!(key_origin(&filtered(raw, 2, 8)?, 0), Some(direct));
        Ok(())
    }

    #[test]
    fn composite_keys_follow_join_projection_and_equalities() -> Result<()> {
        let join = join(JoinType::Inner, Some(vec![4, 0, 5]))?;
        assert_eq!(
            join_input_keys(&join, &[0, 1]),
            [Some(vec![1, 0]), Some(vec![1, 0])]
        );
        // The non-key column cannot be inferred on the other input, even when
        // another component of the restriction has an equality there.
        assert_eq!(join_input_keys(&join, &[0, 2]), [None, Some(vec![1, 2])]);
        Ok(())
    }

    #[test]
    fn only_a_semi_join_with_a_computed_filter_side_is_a_reorder_boundary() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
        let scan: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let computed: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
        let boundary =
            |left: &Arc<dyn ExecutionPlan>, right: &Arc<dyn ExecutionPlan>, join_type| {
                reorder_boundary(&HashJoinExec::try_new(
                    Arc::clone(left),
                    Arc::clone(right),
                    vec![(column(left, 0), column(right, 0))],
                    None,
                    &join_type,
                    None,
                    PartitionMode::Auto,
                    NullEquality::NullEqualsNothing,
                    false,
                )?)
            };
        assert!(boundary(&scan, &computed, JoinType::LeftSemi)?);
        assert!(!boundary(&computed, &scan, JoinType::LeftSemi)?);
        assert!(boundary(&computed, &scan, JoinType::RightSemi)?);
        assert!(!boundary(&scan, &computed, JoinType::RightSemi)?);
        assert!(!boundary(&computed, &computed, JoinType::Inner)?);
        Ok(())
    }

    #[test]
    fn semi_join_output_indices_are_relative_to_the_preserved_side() -> Result<()> {
        for join_type in [JoinType::LeftSemi, JoinType::RightSemi] {
            let join = join(join_type, Some(vec![1, 0, 2]))?;
            assert_eq!(
                join_input_keys(&join, &[0, 1]),
                [Some(vec![1, 0]), Some(vec![1, 0])]
            );
            let expected = if join_type == JoinType::LeftSemi {
                [Some(vec![2]), None]
            } else {
                [None, Some(vec![2])]
            };
            assert_eq!(join_input_keys(&join, &[2]), expected);
        }
        Ok(())
    }
}
