//! Execute a region of a physical plan on compact column values.
//!
//! Start at an equality consumer, trace aliases back through operators which
//! only transport the values, and encode where the small side of a hash join
//! would otherwise copy strings onto many rows. Restore the SQL types at the
//! consumer's output. Run after placement so every dictionary, including one
//! used by several partitions, lives entirely in one process and one attempt.
//!
//! Codes therefore never cross an exchange. A stage that finishes an
//! aggregation of another stage's groups encodes the text keys that repeat as
//! it reads them, so that it too hashes, compares and keeps integers.

mod dictionary;

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue};
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_optimizer::sanity_checker::{
    check_input_requirements, input_requirements_hold,
};
use datafusion::physical_plan::aggregates::{
    AggregateExec, AggregateMode, GroupClusteringMode, PhysicalGroupBy,
};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_common_datafusion::session::topology::{Role, Site};
use lakeserve_common_datafusion::statistics::Estimates;

use self::dictionary::{Columns, Dictionary, DictionaryExec};
use super::columns::{Demand, Inputs, address, inputs, read, rebuilt, visits};
use crate::options::LakeserveOptions;
use crate::reuse_rows::recompute;
use crate::shared_subplans::SharedSubplanExec;

type Plan = Arc<dyn ExecutionPlan>;

/// Estimate a hash entry, a view and a reverse lookup, excluding the text.
const BYTES_PER_LABEL: usize = 64;

/// Allocate dictionaries only after splitting the query into local plans.
/// Estimates guide admission only. Actual storage is charged to the query's
/// memory pool, and a retry under memory pressure keeps the original plan.
///
/// `forwards` tells the nodes of the caller's own that return the rows of their
/// only input as they are, in whatever partitions.
pub fn compress(
    plan: Plan,
    config: &SessionConfig,
    site: &Site,
    forwards: &dyn Fn(&Plan) -> bool,
) -> Result<Plan> {
    // Only a hash join build or the groups of another stage can introduce codes.
    // Skip the statistics context and column demand analysis even for string
    // groups on a single scan.
    if !LakeserveOptions::of(config.options())?
        .optimizer
        .dictionary_encoding
        || QueryPolicy::of(config).memory_retry
        || !plan.exists(|node| Ok(node.is::<HashJoinExec>() || finishes_groups(node)))?
    {
        return Ok(plan);
    }
    let estimates = std::cell::LazyCell::new(|| Estimates::of_session(config));
    // Leave most of the pool for the hash tables and anything above them.
    let mut room =
        site.process.query_memory.unwrap_or(u64::MAX) / site.concurrent.max(1) as u64 / 8;
    let mut encoded_final = false;
    // A shared producer may feed readers with different plans. Neither its
    // partitioning nor its IDs can depend on which copy happens to run first.
    let rewritten = Arc::clone(&plan).transform_down_up(
        |node| {
            if node.is::<SharedSubplanExec>() {
                Ok(Transformed::new(node, false, TreeNodeRecursion::Jump))
            } else {
                Ok(Transformed::no(node))
            }
        },
        |node| {
            if encoded_final
                && config.options().optimizer.enable_topk_aggregation
                && config.options().execution.fused_aggregation
                && let Some(sort) = node.downcast_ref::<SortExec>()
                && let Some(fetch) = sort.fetch()
                && sort.expr().iter().all(|key| key.expr.is::<Column>())
                && let Some(input) = prune_completed_groups(sort.input(), fetch, sort.expr())?
            {
                return Ok(Transformed::yes(
                    node.replace_children(vec![input], recompute())?,
                ));
            }
            let Some(agg) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            if matches!(
                agg.mode(),
                AggregateMode::Final | AggregateMode::FinalPartitioned
            ) {
                // Only a complete local plan exposes all users of its partitioning.
                if matches!(site.role, Role::Local | Role::WorkerWhole)
                    && let Some(plan) = through_final(agg)?
                {
                    encoded_final = true;
                    return Ok(Transformed::yes(plan));
                }
                if finishes_groups(&node)
                    && let Some(plan) =
                        encode_groups(agg, &estimates, config.batch_size(), &mut room)?
                {
                    encoded_final = true;
                    return Ok(Transformed::yes(plan));
                }
                return Ok(Transformed::no(node));
            }
            if !agg
                .schema()
                .fields()
                .iter()
                .take(agg.group_expr().expr().len())
                .any(|f| string(f.data_type()))
            {
                return Ok(Transformed::no(node));
            }
            let mut region = Region {
                estimates: &estimates,
                forwards,
                batch_size: config.batch_size(),
                room,
                replacements: HashMap::new(),
                decode: vec![],
            };
            match region.aggregate(agg)? {
                Some(new) => {
                    room = region.room;
                    Ok(Transformed::yes(new))
                }
                None => Ok(Transformed::no(node)),
            }
        },
    );
    match rewritten {
        Ok(new) if !new.transformed || requirements_kept(&plan, &new.data, site.role) => {
            Ok(new.data)
        }
        // In particular, a parent may still need the original string hash.
        Ok(_) => Ok(plan),
        // A prepared build, for example, cannot accept a different input.
        Err(error) => {
            log::debug!("keeping original column representations: {error}");
            Ok(plan)
        }
    }
}

/// Whether `new` meets every input requirement that `plan` met. A worker's stage
/// does not meet them all by its own account: the rows it reads of an exchange
/// are partitioned by their keys, which their reader, holding some of the
/// partitions, does not declare. There a requirement that `new` breaks adds to
/// those that `plan` does not meet, as new nodes only lose properties, and codes
/// decide the partition of no row. Elsewhere they may ([`through_final`]).
fn requirements_kept(plan: &Plan, new: &Plan, role: Role) -> bool {
    fn unmet(plan: &Plan) -> usize {
        let children = plan.children().into_iter().map(unmet).sum::<usize>();
        children + usize::from(check_input_requirements(plan).is_err())
    }
    input_requirements_hold(new) || (role == Role::WorkerStage && unmet(new) <= unmet(plan))
}

/// Whether `node` finishes groups that it reads from another stage, by text keys.
fn finishes_groups(node: &Plan) -> bool {
    node.downcast_ref::<AggregateExec>().is_some_and(|agg| {
        matches!(
            agg.mode(),
            AggregateMode::Final | AggregateMode::FinalPartitioned
        ) && agg.input().children().is_empty()
            && !agg.group_expr().has_grouping_set()
            && agg
                .group_expr()
                .expr()
                .iter()
                .zip(agg.schema().fields())
                .any(|((key, _), field)| key.is::<Column>() && string(field.data_type()))
    })
}

/// Encode the text keys of the groups that `agg` reads from another stage where
/// their values repeat, as those of a small table joined to a large one do. A key
/// that is almost unique would be hashed and kept twice to save little.
fn encode_groups(
    agg: &AggregateExec,
    estimates: &Estimates<'_>,
    batch_size: usize,
    room: &mut u64,
) -> Result<Option<Plan>> {
    let input = agg.input();
    if !unordered(agg) {
        return Ok(None);
    }
    let Ok(statistics) = estimates.statistics(input) else {
        return Ok(None);
    };
    let Some(&rows) = statistics.num_rows.get_value() else {
        return Ok(None);
    };
    if rows < batch_size {
        return Ok(None);
    }
    let schema = input.schema();
    let (mut encoded, mut decoded) = (vec![], vec![]);
    for (index, (key, _)) in agg.group_expr().expr().iter().enumerate() {
        let Some(column) = key.downcast_ref::<Column>().map(Column::index) else {
            continue;
        };
        if !string(schema.field(column).data_type()) {
            continue;
        }
        let distinct = statistics
            .column_statistics
            .get(column)
            .and_then(|column| column.distinct_count.get_value().copied());
        let Some(distinct) = distinct.filter(|&n| n <= rows / 8 && n <= u32::MAX as usize) else {
            continue;
        };
        // The text itself, unknown, is taken to be as large as the entries.
        let bytes = (distinct as u64).saturating_mul(2 * BYTES_PER_LABEL as u64);
        if bytes > *room {
            continue;
        }
        *room -= bytes;
        let dict = Dictionary::new(&schema.fields()[column])?;
        encoded.push((column, dict.clone()));
        decoded.push((index, dict));
    }
    if encoded.is_empty() {
        return Ok(None);
    }
    let result = AggregateExec::try_new(
        *agg.mode(),
        agg.group_expr().clone(),
        agg.aggr_expr().to_vec(),
        agg.filter_expr().to_vec(),
        DictionaryExec::encode(Arc::clone(input), encoded),
        agg.input_schema(),
    )?
    .with_keeps_aggregating(agg.keeps_aggregating());
    DictionaryExec::decode(Arc::new(result), decoded, agg.schema()).map(Some)
}

fn unordered(agg: &AggregateExec) -> bool {
    agg.limit_options().is_none()
        && agg.dynamic_expressions_produced().is_empty()
        && agg.group_clustering_mode() == &GroupClusteringMode::None
}

/// A matching two-phase aggregate can hash and merge codes locally. No other
/// branch may use that hash as the partitioning of the restored strings (the
/// decoder drops that property and the caller checks all input requirements).
fn through_final(agg: &AggregateExec) -> Result<Option<Plan>> {
    let exchange = agg.input();
    let decoded = if let Some(hash) = exchange.downcast_ref::<RepartitionExec>() {
        let Partitioning::Hash(exprs, _) = hash.partitioning() else {
            return Ok(None);
        };
        if hash.preserve_order() || !exprs.iter().all(|expr| expr.is::<Column>()) {
            return Ok(None);
        }
        hash.input()
    } else if let Some(merge) = exchange.downcast_ref::<CoalescePartitionsExec>() {
        merge.input()
    } else {
        return Ok(None);
    };
    let Some((encoded, columns)) = DictionaryExec::decoder(decoded) else {
        return Ok(None);
    };
    let Some(partial) = encoded.downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    if partial.mode() != &AggregateMode::Partial
        || !unordered(agg)
        || partial.group_expr().as_final() != *agg.group_expr()
    {
        return Ok(None);
    }
    let input = Arc::clone(exchange).replace_children(vec![Arc::clone(encoded)], recompute())?;
    let result = AggregateExec::try_new(
        *agg.mode(),
        agg.group_expr().clone(),
        agg.aggr_expr().to_vec(),
        agg.filter_expr().to_vec(),
        input,
        partial.input_schema(),
    )?
    .with_keeps_aggregating(agg.keeps_aggregating());
    DictionaryExec::decode(Arc::new(result), columns.clone(), agg.schema()).map(Some)
}

/// Rebuilding a final aggregation with integer keys loses DataFusion's fused
/// top-K hint. Reapply it from the bounded sort above our decoder. Only pass
/// through projections that cannot filter, fail or compute a different rank.
/// The sort still sees strings, including when it breaks ties on a label.
fn prune_completed_groups(input: &Plan, fetch: usize, order: &LexOrdering) -> Result<Option<Plan>> {
    let child: Plan = if let Some((encoded, _)) = DictionaryExec::decoder(input) {
        let Some(pruned) = encoded
            .downcast_ref::<AggregateExec>()
            .and_then(|agg| agg.clone().try_optimize_fused_topk(fetch, order))
        else {
            return Ok(None);
        };
        Arc::new(pruned)
    } else if let Some(projection) = input.downcast_ref::<ProjectionExec>()
        && projection
            .expr()
            .iter()
            .all(|item| item.expr.is::<Column>() || item.expr.is::<Literal>())
    {
        let keys = order
            .iter()
            .cloned()
            .map(|mut key| {
                key.expr = projection.projection_expr().unproject_expr(&key.expr)?;
                Ok(key)
            })
            .collect::<Result<Vec<_>>>()?;
        let Some(keys) = LexOrdering::new(keys) else {
            return Ok(None);
        };
        let Some(child) = prune_completed_groups(projection.input(), fetch, &keys)? else {
            return Ok(None);
        };
        child
    } else {
        return Ok(None);
    };
    Arc::clone(input)
        .replace_children(vec![child], recompute())
        .map(Some)
}

struct Region<'a> {
    estimates: &'a Estimates<'a>,
    forwards: &'a dyn Fn(&Plan) -> bool,
    batch_size: usize,
    room: u64,
    replacements: HashMap<usize, Plan>,
    decode: Columns,
}

fn string(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
}

impl Region<'_> {
    fn aggregate(&mut self, agg: &AggregateExec) -> Result<Option<Plan>> {
        let group = agg.group_expr();
        if !matches!(
            agg.mode(),
            AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned
        ) || !unordered(agg)
        {
            return Ok(None);
        }

        // Only plain keys accept codes. If a value is also used by a filter,
        // an aggregate function or a computed key, the original is needed.
        let mut demand = vec![Demand::None; agg.input().schema().fields().len()];
        for (index, (expr, _)) in group.expr().iter().enumerate() {
            if let Some(column) = expr.downcast_ref::<Column>() {
                demand[column.index()].add(&Demand::Passed(BTreeSet::from([index])));
            } else {
                read(&mut demand, expr);
            }
        }
        for aggregate in agg.aggr_expr() {
            let args = aggregate.all_expressions();
            for expr in args.args.iter().chain(&args.order_by_exprs) {
                read(&mut demand, expr);
            }
        }
        for expr in agg.filter_expr().iter().flatten() {
            read(&mut demand, expr);
        }
        let Some(input) = self.rewrite(agg.input(), demand)? else {
            return Ok(None);
        };

        // ROLLUP, CUBE and GROUPING SETS add real NULL columns for keys
        // absent from a set. Their types change with the keys; masks and the
        // grouping ID do not.
        let mut nulls = group.null_expr().to_vec();
        if !nulls.is_empty() {
            for (index, _) in &self.decode {
                let Some((expr, _)) = nulls.get_mut(*index) else {
                    return Ok(None);
                };
                if !expr
                    .downcast_ref::<Literal>()
                    .is_some_and(|lit| lit.value().is_null())
                {
                    return Ok(None);
                }
                *expr = Arc::new(Literal::new(ScalarValue::UInt32(None)));
            }
        }
        let keys = PhysicalGroupBy::new(
            group.expr().to_vec(),
            nulls,
            group.groups().to_vec(),
            group.has_grouping_set(),
        );
        let encoded = AggregateExec::try_new(
            *agg.mode(),
            keys,
            agg.aggr_expr().to_vec(),
            agg.filter_expr().to_vec(),
            Arc::clone(&input),
            input.schema(),
        )?
        .with_keeps_aggregating(agg.keeps_aggregating());
        let decode = DictionaryExec::decode(
            Arc::new(encoded),
            std::mem::take(&mut self.decode),
            agg.schema(),
        )?;
        Ok(Some(decode))
    }

    fn rewrite(&mut self, input: &Plan, demand: Vec<Demand>) -> Result<Option<Plan>> {
        self.find(input, demand)?;
        if self.replacements.is_empty() {
            return Ok(None);
        }
        // A shared input could also feed an operator outside the path we
        // inspected. Never replace it by address in both places.
        let reached = visits(input)?;
        if self
            .replacements
            .keys()
            .any(|id| reached.get(id) != Some(&1))
        {
            return Ok(None);
        }
        rebuilt(input, &self.replacements)
    }

    fn find(&mut self, node: &Plan, demand: Vec<Demand>) -> Result<()> {
        if !demand
            .iter()
            .zip(node.schema().fields())
            .any(|(d, f)| matches!(d, Demand::Passed(_)) && string(f.data_type()))
        {
            return Ok(());
        }
        if (self.forwards)(node)
            && let [input] = node.children().as_slice()
        {
            return self.find(input, demand);
        }
        match inputs(node, demand) {
            Some(Inputs::One(child, demand)) => self.find(child, demand)?,
            Some(Inputs::Join(join, [left, right])) => {
                if !self.encode_build(node, join, &left)? {
                    self.find(join.left(), left)?;
                }
                self.find(join.right(), right)?;
            }
            None => {}
        }
        Ok(())
    }

    /// Charge at least a batch of work for setup. Each build string must
    /// avoid several copies and hashes to pay for interning and recovery.
    fn encode_build(
        &mut self,
        output: &Plan,
        join: &HashJoinExec,
        demand: &[Demand],
    ) -> Result<bool> {
        let build = join.left();
        let schema = build.schema();
        let candidates = demand
            .iter()
            .enumerate()
            .filter_map(|(column, d)| match d {
                Demand::Passed(groups) if string(schema.field(column).data_type()) => {
                    Some((column, groups))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return Ok(false);
        }
        let Some(rows) = self.estimates.rows(build) else {
            return Ok(false);
        };
        let Some(probes) = self.estimates.rows(join.right()) else {
            return Ok(false);
        };
        // Only rows that survive the join carry a label. A selective join
        // can examine millions of probes and return very few build rows.
        let enough = |n: usize| n >= self.batch_size && rows <= n / 8;
        if rows == 0
            || rows > u32::MAX as usize
            || !enough(probes)
            || self.estimates.rows(output).is_some_and(|n| !enough(n))
        {
            return Ok(false);
        }
        // Assume no repetition on the build side.
        let bytes = (rows as u64)
            .saturating_mul(BYTES_PER_LABEL as u64)
            .saturating_mul(candidates.len() as u64)
            .saturating_add(self.estimates.bytes(build).unwrap_or(0) as u64);
        if bytes > self.room {
            return Ok(false);
        }
        self.room -= bytes;
        let mut columns = vec![];
        for (column, groups) in candidates {
            let dict = Dictionary::new(&schema.fields()[column])?;
            self.decode
                .extend(groups.iter().map(|&i| (i, dict.clone())));
            columns.push((column, dict));
        }
        self.replacements.insert(
            address(build),
            DictionaryExec::encode(Arc::clone(build), columns),
        );
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
