//! Planning predicate transfer: which inputs of a tree of joins pass filters to which, and how.
//!
//! The rule finds each maximal tree of inner and semi hash joins whose keys equal columns, with
//! the projections, filters and exchanges between them, and takes the subtrees below it as its
//! leaves. Columns that the joins' keys make equal form classes, and two leaves with columns in
//! the same classes are joined: a row of either without a match in the other cannot reach the
//! tree's output, since every join on the way keeps only rows with a match. The transfer runs
//! along a spanning tree of that graph rooted at the largest leaf by the bytes of its files,
//! which no estimate enters (LargestRoot, Zhao et al., SIGMOD 2025): each leaf joins the tree at
//! the largest leaf it is joined with, the larger leaves first, so filters flow from the smaller
//! leaves to the larger.
//!
//! Only leaves below which some predicate removes rows take part, as only they have a filter to
//! pass on. A leaf whose keys already reach its parent through the dynamic filter of a hash join
//! that builds on it and probes the parent is lazy, and runs when its consumer asks; every other
//! leaf is eager and runs ahead (see [`crate::predicate_transfer`]). A tree without an eager leaf
//! is left as it is: the plan's own filters already do what the transfer would.
//!
//! The rule runs before the filter pushdown that hands scans the dynamic filters, which takes
//! each leaf's filter into its scans. It is registered on servers without workers only: the
//! operators it adds run in one process.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{JoinSide, JoinType, NullEquality, Result};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::build_join_schema;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec,
};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};

use crate::options::LakeserveOptions;
use crate::predicate_transfer::{
    LeafRole, LeafSchedule, PredicateTransferExec, TransferLeafExec, TransferLimits, TransferTree,
};

/// The size below which a leaf may run ahead whatever its parent's size: holding it costs
/// little next to any scan.
const SMALL_LEAF_BYTES: u64 = 16 << 20;

/// Passes filters along the trees of joins of plans that run in this process.
#[derive(Debug, Default)]
pub struct PredicateTransfer;

impl PhysicalOptimizerRule for PredicateTransfer {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let options = &LakeserveOptions::of(config)?.optimizer;
        if !options.predicate_transfer {
            return Ok(plan);
        }
        let settings = Settings {
            limits: TransferLimits {
                max_held_bytes: options.predicate_transfer_max_held_bytes,
                max_bloom_bytes: options.predicate_transfer_max_bloom_bytes,
            },
            join_filters: config.optimizer.enable_join_dynamic_filter_pushdown,
            max_eager_share: options.predicate_transfer_max_eager_share,
        };
        rewrite(plan, &settings)
    }

    fn name(&self) -> &str {
        "PredicateTransfer"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

struct Settings {
    /// The largest share of its parent's size that an eager leaf may have.
    max_eager_share: f64,
    limits: TransferLimits,
    /// Whether hash joins hand their probe sides dynamic filters, which make a leaf lazy.
    join_filters: bool,
}

/// `plan` with every tree of joins in it transferring filters.
fn rewrite(plan: Arc<dyn ExecutionPlan>, settings: &Settings) -> Result<Arc<dyn ExecutionPlan>> {
    if tree_join(&plan).is_some() {
        return transfer(plan, settings);
    }
    rewrite_children(plan, settings)
}

fn rewrite_children(
    plan: Arc<dyn ExecutionPlan>,
    settings: &Settings,
) -> Result<Arc<dyn ExecutionPlan>> {
    let children: Vec<Arc<dyn ExecutionPlan>> = plan.children().into_iter().cloned().collect();
    if children.is_empty() {
        return Ok(plan);
    }
    let rewritten = children
        .iter()
        .map(|child| rewrite(Arc::clone(child), settings))
        .collect::<Result<Vec<_>>>()?;
    if rewritten
        .iter()
        .zip(&children)
        .all(|(a, b)| Arc::ptr_eq(a, b))
    {
        return Ok(plan);
    }
    replace_children(plan, rewritten)
}

fn replace_children(
    plan: Arc<dyn ExecutionPlan>,
    children: Vec<Arc<dyn ExecutionPlan>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.replace_children(
        children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// `plan` as a hash join of the tree's kinds: inner or semi, on keys that never equal NULL.
fn tree_join(plan: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
    plan.downcast_ref::<HashJoinExec>().filter(|join| {
        matches!(
            join.join_type(),
            JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi
        ) && join.null_equality() == NullEquality::NullEqualsNothing
            && !join.null_aware
    })
}

/// Whether `plan` only moves its input's rows between partitions or batches.
fn exchange(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<RepartitionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<CooperativeExec>()
}

/// Whether a join of the tree lies below `plan` through projections, filters and exchanges.
fn reaches_join(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if tree_join(plan).is_some() {
        return true;
    }
    if exchange(plan) || plan.is::<ProjectionExec>() || plan.is::<FilterExec>() {
        return plan
            .children()
            .first()
            .is_some_and(|child| reaches_join(child));
    }
    false
}

/// A column of a leaf: the leaf and the index of the column in its output.
type LeafColumn = (usize, usize);

/// What the rule learns of a tree of joins.
#[derive(Default)]
struct TreeShape {
    leaves: Vec<Arc<dyn ExecutionPlan>>,
    /// Pairs of leaf columns that a join's keys make equal.
    equalities: Vec<(LeafColumn, LeafColumn)>,
    /// For each pair of keys of a join that hands its probe side a dynamic filter, the columns of
    /// its build and probe sides.
    join_filters: Vec<(LeafColumn, LeafColumn)>,
}

impl TreeShape {
    /// The column of a leaf that each output column of `plan`, a node of the tree, is.
    fn analyze(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
        settings: &Settings,
    ) -> Result<Vec<Option<LeafColumn>>> {
        if let Some(join) = tree_join(plan) {
            let left = self.analyze(join.left(), settings)?;
            let right = self.analyze(join.right(), settings)?;
            let key =
                |side: &[Option<LeafColumn>],
                 expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>| {
                    expr.downcast_ref::<Column>()
                        .and_then(|column| side.get(column.index()).copied().flatten())
                };
            let probe_filtered = settings.join_filters && join.join_type().on_lr_is_preserved().1;
            for (l, r) in join.on() {
                if let (Some(l), Some(r)) = (key(&left, l), key(&right, r)) {
                    self.equalities.push((l, r));
                    if probe_filtered {
                        self.join_filters.push((l, r));
                    }
                }
            }
            let (_, indices) = build_join_schema(
                &join.left().schema(),
                &join.right().schema(),
                join.join_type(),
            );
            let lineage = |i: usize| {
                indices.get(i).and_then(|index| match index.side {
                    JoinSide::Left => left.get(index.index).copied().flatten(),
                    JoinSide::Right => right.get(index.index).copied().flatten(),
                    JoinSide::None => None,
                })
            };
            return Ok(match &join.projection {
                Some(projection) => projection.iter().map(|&i| lineage(i)).collect(),
                None => (0..indices.len()).map(lineage).collect(),
            });
        }
        let internal = exchange(plan)
            || ((plan.is::<ProjectionExec>() || plan.is::<FilterExec>()) && reaches_join(plan));
        let child = plan.children().first().map(|child| Arc::clone(child));
        if let (true, Some(child)) = (internal, child) {
            let below = self.analyze(&child, settings)?;
            if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
                return Ok(projection
                    .expr()
                    .iter()
                    .map(|expr| {
                        expr.expr
                            .downcast_ref::<Column>()
                            .and_then(|column| below.get(column.index()).copied().flatten())
                    })
                    .collect());
            }
            if let Some(filter) = plan.downcast_ref::<FilterExec>()
                && let Some(projection) = filter.projection()
            {
                return Ok(projection
                    .iter()
                    .map(|&i| below.get(i).copied().flatten())
                    .collect());
            }
            return Ok(below);
        }
        let leaf = self.leaves.len();
        self.leaves.push(Arc::clone(plan));
        Ok((0..plan.schema().fields().len())
            .map(|column| Some((leaf, column)))
            .collect())
    }
}

/// The joins in `top` and below it transferring filters between their leaves, if any leaf is
/// eager; the leaves' own trees transfer theirs in any case.
fn transfer(top: Arc<dyn ExecutionPlan>, settings: &Settings) -> Result<Arc<dyn ExecutionPlan>> {
    let mut shape = TreeShape::default();
    shape.analyze(&top, settings)?;
    let schedule = schedule(&shape, settings.max_eager_share);
    let tree = schedule
        .as_ref()
        .map(|(leaves, _)| TransferTree::new(leaves.clone(), settings.limits));
    let mut next = 0;
    let plan = rebuild(&top, &mut next, &|leaf, plan| {
        let plan = rewrite(plan, settings)?;
        match (&tree, &schedule) {
            (Some(tree), Some((_, indices))) => match indices.get(&leaf) {
                Some(&index) => Ok(Arc::new(TransferLeafExec::try_new(
                    plan,
                    Arc::clone(tree),
                    index,
                )?) as Arc<dyn ExecutionPlan>),
                None => Ok(plan),
            },
            _ => Ok(plan),
        }
    })?;
    Ok(match tree {
        Some(tree) => Arc::new(PredicateTransferExec::new(plan, tree)),
        None => plan,
    })
}

/// `plan`, a node of a tree, with each of its leaves, numbered in the order
/// [`TreeShape::analyze`] numbers them, replaced by `leaf` of it.
fn rebuild(
    plan: &Arc<dyn ExecutionPlan>,
    next: &mut usize,
    leaf: &dyn Fn(usize, Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let internal = tree_join(plan).is_some()
        || exchange(plan)
        || ((plan.is::<ProjectionExec>() || plan.is::<FilterExec>()) && reaches_join(plan));
    if !internal || plan.children().is_empty() {
        let index = *next;
        *next += 1;
        return leaf(index, Arc::clone(plan));
    }
    let children: Vec<Arc<dyn ExecutionPlan>> = plan.children().into_iter().cloned().collect();
    let rebuilt = children
        .iter()
        .map(|child| rebuild(child, next, leaf))
        .collect::<Result<Vec<_>>>()?;
    if rebuilt
        .iter()
        .zip(&children)
        .all(|(a, b)| Arc::ptr_eq(a, b))
    {
        return Ok(Arc::clone(plan));
    }
    replace_children(Arc::clone(plan), rebuilt)
}

/// The schedules of the leaves that take part in the transfer, and the index among them of each
/// leaf of `shape` that does; `None` if no leaf is eager.
fn schedule(
    shape: &TreeShape,
    max_eager_share: f64,
) -> Option<(Vec<LeafSchedule>, HashMap<usize, usize>)> {
    let n = shape.leaves.len();
    if n < 2 {
        return None;
    }
    let edges = edges(shape);
    let sizes: Vec<u64> = shape.leaves.iter().map(leaf_size).collect();
    let larger =
        |a: usize, b: usize| (sizes[a], std::cmp::Reverse(a)) > (sizes[b], std::cmp::Reverse(b));
    // The spanning forest: each component from its largest leaf, joining the larger leaves first,
    // each at the largest leaf of the tree it is joined with.
    let mut parent: Vec<Option<usize>> = vec![None; n];
    let mut placed = vec![false; n];
    let mut roots = vec![];
    while let Some(root) = (0..n)
        .filter(|&l| !placed[l])
        .reduce(|a, b| if larger(a, b) { a } else { b })
    {
        placed[root] = true;
        roots.push(root);
        loop {
            let next = edges
                .keys()
                .filter_map(|&(a, b)| match (placed[a], placed[b]) {
                    (true, false) => Some((b, a)),
                    (false, true) => Some((a, b)),
                    _ => None,
                })
                .reduce(|x, y| {
                    if larger(x.0, y.0) || (x.0 == y.0 && larger(x.1, y.1)) {
                        x
                    } else {
                        y
                    }
                });
            let Some((leaf, to)) = next else { break };
            placed[leaf] = true;
            parent[leaf] = Some(to);
        }
    }
    let children = |p: usize| -> Vec<usize> { (0..n).filter(|&c| parent[c] == Some(p)).collect() };
    // Which leaves have a predicate below them, themselves or through their children.
    let filtered: Vec<bool> = shape.leaves.iter().map(has_predicate).collect();
    let mut informative = filtered.clone();
    let mut order = vec![];
    for &root in &roots {
        let mut stack = vec![root];
        while let Some(leaf) = stack.pop() {
            order.push(leaf);
            stack.extend(children(leaf));
        }
    }
    for &leaf in order.iter().rev() {
        if children(leaf).into_iter().any(|c| informative[c]) {
            informative[leaf] = true;
        }
    }
    // A leaf that probes a hash join building on a smaller leaf with a predicate gets that
    // leaf's keys from the join's dynamic filter; run ahead, it would read its input before the
    // join builds, without them. Unless that leaf is its own child, which passes it the keys
    // anyway, or it is small, it is not run ahead. (A larger build side is the case transfer is
    // for: its filter removes little of the smaller probe side.)
    let bytes: Vec<u64> = shape.leaves.iter().map(file_bytes).collect();
    let loses_join_filter = |leaf: usize, p: usize| {
        bytes[leaf] > SMALL_LEAF_BYTES
            && shape.join_filters.iter().any(|((b, _), (q, _))| {
                *q == leaf
                    && *b != leaf
                    && *b != p
                    && filtered[*b]
                    && bytes[*b] < bytes[leaf]
                    && parent[*b] != Some(leaf)
            })
    };
    // Roles from the roots down: a child is lazy while its parent is not eager and a join's
    // dynamic filter carries its keys to the parent; eager otherwise, if it has keys to pass.
    let mut role: Vec<Option<LeafRole>> = vec![None; n];
    for &leaf in &order {
        role[leaf] = match parent[leaf] {
            None => Some(LeafRole::Root),
            Some(_) if !informative[leaf] => None,
            Some(p) => match role[p] {
                Some(LeafRole::Root | LeafRole::Lazy)
                    if shape
                        .join_filters
                        .iter()
                        .any(|((b, _), (q, _))| *b == leaf && *q == p) =>
                {
                    Some(LeafRole::Lazy)
                }
                // A child near its parent's size would put its whole scan ahead of the
                // parent's for a filter that can remove little of it: it is read when its
                // consumer asks, and passes nothing on.
                Some(_)
                    if (sizes[leaf] > SMALL_LEAF_BYTES
                        && sizes[leaf] as f64 > max_eager_share * sizes[p] as f64)
                        || loses_join_filter(leaf, p) =>
                {
                    Some(LeafRole::Lazy)
                }
                Some(_) => Some(LeafRole::Eager),
                None => None,
            },
        };
    }
    // An eager leaf passes something on only if a predicate removes its rows or an eager child
    // passes it a filter: lazy children pass nothing to an eager parent. A leaf left with
    // nothing to pass takes no part, from the bottom up.
    for &leaf in order.iter().rev() {
        if role[leaf] == Some(LeafRole::Eager)
            && !filtered[leaf]
            && !children(leaf)
                .into_iter()
                .any(|c| role[c] == Some(LeafRole::Eager))
        {
            role[leaf] = None;
        }
    }
    let eager: Vec<usize> = (0..n)
        .filter(|&l| role[l] == Some(LeafRole::Eager))
        .collect();
    if eager.is_empty() {
        return None;
    }
    // The leaves that take part: the eager ones and their parents.
    let mut taking_part: Vec<usize> = eager.clone();
    taking_part.extend(eager.iter().filter_map(|&l| parent[l]));
    taking_part.sort_unstable();
    taking_part.dedup();
    let indices: HashMap<usize, usize> = taking_part
        .iter()
        .enumerate()
        .map(|(i, &l)| (l, i))
        .collect();
    let schedules = taking_part
        .iter()
        .map(|&leaf| {
            let to_parent = (role[leaf] == Some(LeafRole::Eager))
                .then(|| parent[leaf])
                .flatten()
                .and_then(|p| {
                    let columns = edge_columns(&edges, leaf, p);
                    Some((*indices.get(&p)?, columns))
                });
            let from_children = children(leaf)
                .into_iter()
                .filter(|&c| role[c] == Some(LeafRole::Eager))
                .filter_map(|c| Some((*indices.get(&c)?, edge_columns(&edges, leaf, c))))
                .collect();
            LeafSchedule {
                role: role[leaf].unwrap_or(LeafRole::Lazy),
                parent: to_parent,
                children: from_children,
                label: label(&shape.leaves[leaf]),
            }
        })
        .collect();
    Some((schedules, indices))
}

/// For each pair of leaves joined by keys, the pairs of their columns that are equal, one per
/// class of equal columns, in the order of the classes; a pair is left out unless both columns
/// have the same type, so that their values hash alike.
fn edges(shape: &TreeShape) -> BTreeMap<(usize, usize), Vec<(usize, usize)>> {
    let mut classes = UnionFind::default();
    for (a, b) in &shape.equalities {
        classes.union(*a, *b);
    }
    // A leaf with a volatile expression takes no part: a filter pushed below it would see
    // other values than its rows carry.
    let volatile: Vec<bool> = shape.leaves.iter().map(has_volatile_expression).collect();
    let mut members: BTreeMap<LeafColumn, Vec<LeafColumn>> = BTreeMap::new();
    for column in classes.items() {
        if !volatile[column.0] {
            members
                .entry(classes.find(column))
                .or_default()
                .push(column);
        }
    }
    let mut edges: BTreeMap<(usize, usize), Vec<(usize, usize)>> = BTreeMap::new();
    for columns in members.values() {
        // The first column of each leaf in the class.
        let mut first: BTreeMap<usize, usize> = BTreeMap::new();
        for &(leaf, column) in columns {
            let entry = first.entry(leaf).or_insert(column);
            *entry = (*entry).min(column);
        }
        let first: Vec<(usize, usize)> = first.into_iter().collect();
        for (i, &(a, ca)) in first.iter().enumerate() {
            for &(b, cb) in &first[i + 1..] {
                let type_a = shape.leaves[a].schema().field(ca).data_type().clone();
                let type_b = shape.leaves[b].schema().field(cb).data_type().clone();
                if type_a == type_b {
                    edges.entry((a, b)).or_default().push((ca, cb));
                }
            }
        }
    }
    edges
}

/// The columns of `leaf` paired with those of `other` on their edge, in the edge's order.
fn edge_columns(
    edges: &BTreeMap<(usize, usize), Vec<(usize, usize)>>,
    leaf: usize,
    other: usize,
) -> Vec<usize> {
    if leaf < other {
        edges
            .get(&(leaf, other))
            .map(|pairs| pairs.iter().map(|p| p.0).collect())
    } else {
        edges
            .get(&(other, leaf))
            .map(|pairs| pairs.iter().map(|p| p.1).collect())
    }
    .unwrap_or_default()
}

/// Classes of equal leaf columns.
#[derive(Default)]
struct UnionFind {
    parent: BTreeMap<LeafColumn, LeafColumn>,
}

impl UnionFind {
    fn find(&mut self, item: LeafColumn) -> LeafColumn {
        let parent = *self.parent.entry(item).or_insert(item);
        if parent == item {
            return item;
        }
        let root = self.find(parent);
        self.parent.insert(item, root);
        root
    }

    fn union(&mut self, a: LeafColumn, b: LeafColumn) {
        let (a, b) = (self.find(a), self.find(b));
        if a != b {
            // The smaller item names the class, so that classes come in a stable order.
            let (low, high) = if a < b { (a, b) } else { (b, a) };
            self.parent.insert(high, low);
        }
    }

    fn items(&self) -> Vec<LeafColumn> {
        self.parent.keys().copied().collect()
    }
}

/// The size LargestRoot compares leaves by: the bytes of the files their scans read, known with
/// or without statistics. A leaf with an aggregation outputs at most its groups, which only an
/// estimate would tell: it counts as small, so that it never roots a tree for the size of the
/// tables below its aggregation.
fn leaf_size(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    if contains_aggregation(plan) {
        0
    } else {
        file_bytes(plan)
    }
}

fn contains_aggregation(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<AggregateExec>() || plan.children().into_iter().any(contains_aggregation)
}

/// The bytes of the files that `plan`'s scans read.
fn file_bytes(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    let own = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
        .map_or(0, |config| {
            config
                .file_groups
                .iter()
                .flat_map(|group| group.iter())
                .map(|file| match &file.range {
                    Some(range) => (range.end - range.start).max(0) as u64,
                    None => file.object_meta.size,
                })
                .sum()
        });
    own + plan.children().into_iter().map(file_bytes).sum::<u64>()
}

/// Whether some operator in `plan` may remove rows of its input: a filter, a scan's predicate, a
/// limit or a join.
fn has_predicate(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let own = plan.is::<FilterExec>()
        || plan.is::<GlobalLimitExec>()
        || plan.is::<LocalLimitExec>()
        || plan.is::<HashJoinExec>()
        || plan.is::<NestedLoopJoinExec>()
        || plan.is::<SortMergeJoinExec>()
        || plan.is::<CrossJoinExec>()
        || plan
            .downcast_ref::<SortExec>()
            .is_some_and(|sort| sort.fetch().is_some())
        || plan
            .downcast_ref::<DataSourceExec>()
            .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
            .is_some_and(|config| config.file_source().filter().is_some());
    own || plan.children().into_iter().any(has_predicate)
}

/// Whether an operator in `plan` evaluates a volatile expression, such as `random()`.
fn has_volatile_expression(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut volatile = false;
    let _ = plan.apply_expressions(&mut |expr| {
        volatile |= is_volatile(expr);
        Ok(if volatile {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    volatile || plan.children().into_iter().any(has_volatile_expression)
}

/// What EXPLAIN calls a leaf: the tables its scans read, by the directories of their files.
fn label(plan: &Arc<dyn ExecutionPlan>) -> String {
    let mut tables = vec![];
    collect_tables(plan, &mut tables);
    if tables.is_empty() {
        plan.name().to_string()
    } else {
        tables.join("+")
    }
}

fn collect_tables(plan: &Arc<dyn ExecutionPlan>, tables: &mut Vec<String>) {
    if let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
        && let Some(file) = config
            .file_groups
            .iter()
            .flat_map(|group| group.iter())
            .next()
    {
        let path = file.object_meta.location.as_ref();
        // Iceberg's TABLE/data/FILE, or a directory of files, or a file of its own.
        let table = path
            .rsplit_once("/data/")
            .map(|(table, _)| table)
            .or_else(|| path.rsplit_once('/').map(|(dir, _)| dir))
            .unwrap_or(path);
        let name = table.rsplit('/').next().unwrap_or(table).to_string();
        if !tables.contains(&name) {
            tables.push(name);
        }
    }
    for child in plan.children() {
        collect_tables(child, tables);
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{
        ArrayRef, Date32Array, Decimal128Array, DictionaryArray, Float64Array, Int32Array,
        Int64Array, RecordBatch, StringArray, StringViewArray,
    };
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::expr_fn::{binary_expr, in_subquery};
    use datafusion::logical_expr::{Expr, Operator, col, lit, not};
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
    use datafusion::physical_plan::execution_plan::reset_plan_states;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::{DataFrame, ParquetReadOptions, SessionConfig, SessionContext};

    use super::*;
    use crate::options::default_session_options;

    /// A context over `tables` as Parquet files in memory, read in `partitions` partitions, that
    /// plans joins in the order written: the left input of each join builds. With `broadcast`,
    /// small inputs build once for all partitions; without, every join is partitioned.
    async fn context(
        tables: Vec<(&str, RecordBatch)>,
        partitions: usize,
        broadcast: bool,
    ) -> SessionContext {
        let mut options = default_session_options();
        options.optimizer.join_reordering = false;
        options.execution.target_partitions = partitions;
        if !broadcast {
            options.optimizer.hash_join_single_partition_threshold = 0;
            options.optimizer.hash_join_single_partition_threshold_rows = 0;
        }
        let ctx = SessionContext::new_with_config(SessionConfig::from(options));
        let store = Arc::new(InMemory::new());
        let url = ObjectStoreUrl::parse("memory://").unwrap();
        ctx.register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        for (name, batch) in tables {
            let mut bytes = vec![];
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            store
                .put(&Path::from(format!("{name}/0.parquet")), bytes.into())
                .await
                .unwrap();
        }
        ctx
    }

    async fn table(ctx: &SessionContext, name: &str) -> DataFrame {
        ctx.read_parquet(format!("memory:///{name}/"), ParquetReadOptions::default())
            .await
            .unwrap()
    }

    /// The plan of `df` and its sorted rows, with predicate transfer if `transfer`, run twice
    /// with a reset between, as the out-of-memory rerun runs a plan; the filter pushdown that
    /// hands scans dynamic filters runs after the rule, as in Lakeserve.
    async fn run(
        ctx: &SessionContext,
        df: DataFrame,
        settings: &[(&str, &str)],
    ) -> (String, String, Vec<String>) {
        let plan = df.create_physical_plan().await.unwrap();
        let mut config = ctx.state().config_options().as_ref().clone();
        for (key, value) in settings {
            config.set(key, value).unwrap();
        }
        let plan = PredicateTransfer.optimize(plan, &config).unwrap();
        let plan = FilterPushdown::new_post_optimization()
            .optimize(plan, &config)
            .unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
        let metrics = displayable(plan.as_ref()).indent(true).to_string();
        let analyzed = datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(
            plan.as_ref(),
        )
        .indent(true)
        .to_string();
        let _ = metrics;
        let again = collect(
            reset_plan_states(Arc::clone(&plan)).unwrap(),
            ctx.task_ctx(),
        )
        .await
        .unwrap();
        let rows = sorted_rows(&batches);
        assert_eq!(rows, sorted_rows(&again), "a second run differs:\n{text}");
        (text, analyzed, rows)
    }

    fn sorted_rows(batches: &[RecordBatch]) -> Vec<String> {
        let text = pretty_format_batches(batches).unwrap().to_string();
        let mut rows: Vec<String> = text
            .lines()
            .filter(|line| line.starts_with('|'))
            .skip(1)
            .map(str::to_string)
            .collect();
        rows.sort();
        rows
    }

    const ON: &[(&str, &str)] = &[("lakeserve.optimizer.predicate_transfer", "true")];

    /// Asserts that `df` has the same rows with predicate transfer as without, and returns the
    /// plan with it.
    async fn same_answer(ctx: &SessionContext, df: DataFrame) -> String {
        let (_, _, expected) = run(ctx, df.clone(), &[]).await;
        let (plan, _, actual) = run(ctx, df, ON).await;
        assert_eq!(actual, expected, "{plan}");
        plan
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter(columns).unwrap()
    }

    fn ints(values: impl IntoIterator<Item = Option<i64>>) -> ArrayRef {
        Arc::new(Int64Array::from_iter(values))
    }

    /// A fact table `f` of 10,000 rows with keys into `d` (0 to 99) and `e` (0 to 9), some of
    /// them NULL, and the dimension tables `d`, with a NULL key, and `e`.
    fn star() -> Vec<(&'static str, RecordBatch)> {
        let n = 10_000;
        let f = batch(vec![
            ("f_id", ints((0..n).map(Some))),
            (
                "f_d",
                ints((0..n).map(|i| (i % 97 != 0).then_some(i % 100))),
            ),
            ("f_e", ints((0..n).map(|i| (i % 89 != 0).then_some(i % 10)))),
        ]);
        let d = batch(vec![
            ("d_id", ints((0..100).map(|i| (i != 50).then_some(i)))),
            ("d_kind", ints((0..100).map(|i| Some(i % 7)))),
        ]);
        let e = batch(vec![
            ("e_id", ints((0..10).map(Some))),
            ("e_kind", ints((0..10).map(|i| Some(i % 3)))),
        ]);
        vec![("f", f), ("d", d), ("e", e)]
    }

    fn eq(column: &str, value: i64) -> Expr {
        col(column).eq(lit(value))
    }

    /// `f`, building, joined with `d` and `e`, each filtered.
    async fn fact_builds(ctx: &SessionContext) -> DataFrame {
        let f = table(ctx, "f").await;
        let d = table(ctx, "d").await.filter(eq("d_kind", 1)).unwrap();
        let e = table(ctx, "e").await.filter(eq("e_kind", 2)).unwrap();
        f.join(d, JoinType::Inner, &["f_d"], &["d_id"], None)
            .unwrap()
            .join(e, JoinType::Inner, &["f_e"], &["e_id"], None)
            .unwrap()
            .select_columns(&["f_id", "d_kind", "e_kind"])
            .unwrap()
    }

    #[tokio::test]
    async fn off_by_default_the_plan_is_unchanged() {
        let ctx = context(star(), 4, false).await;
        let plan = fact_builds(&ctx)
            .await
            .create_physical_plan()
            .await
            .unwrap();
        let config = ctx.state().config_options().as_ref().clone();
        let optimized = PredicateTransfer
            .optimize(Arc::clone(&plan), &config)
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &optimized));
    }

    #[tokio::test]
    async fn filtered_probe_sides_reduce_a_larger_build_side() {
        for (partitions, broadcast) in [(1, false), (4, false), (4, true)] {
            let ctx = context(star(), partitions, broadcast).await;
            // The fact table builds: the dimensions' predicates reach it only by transfer.
            let plan = same_answer(&ctx, fact_builds(&ctx).await).await;
            assert!(plan.contains("role=eager"), "{plan}");
            assert!(plan.contains("PredicateTransferExec"), "{plan}");
            let root = plan
                .lines()
                .find(|line| line.contains("role=root"))
                .unwrap_or_default();
            assert!(
                root.contains("(f)"),
                "the largest leaf is the root:\n{plan}"
            );
            let (_, analyzed, _) = run(&ctx, fact_builds(&ctx).await, ON).await;
            assert!(analyzed.contains("transfer_keys="), "{analyzed}");
        }
    }

    #[tokio::test]
    async fn a_plan_whose_joins_already_filter_is_left_alone() {
        let ctx = context(star(), 4, false).await;
        // The dimension builds and its filter reaches the fact table: nothing to add.
        let d = table(&ctx, "d").await.filter(eq("d_kind", 1)).unwrap();
        let df = d
            .join(
                table(&ctx, "f").await,
                JoinType::Inner,
                &["d_id"],
                &["f_d"],
                None,
            )
            .unwrap();
        let plan = same_answer(&ctx, df).await;
        assert!(!plan.contains("PredicateTransferExec"), "{plan}");
    }

    #[tokio::test]
    async fn semi_joins_transfer_both_ways() {
        let ctx = context(star(), 4, false).await;
        let (f, d, e) = (
            table(&ctx, "f").await,
            table(&ctx, "d").await,
            table(&ctx, "e").await,
        );
        let cases = [
            f.clone()
                .join(
                    d.clone().filter(eq("d_kind", 3)).unwrap(),
                    JoinType::LeftSemi,
                    &["f_d"],
                    &["d_id"],
                    None,
                )
                .unwrap(),
            d.clone()
                .filter(eq("d_kind", 2))
                .unwrap()
                .join(
                    f.clone().filter(col("f_id").lt(lit(500))).unwrap(),
                    JoinType::LeftSemi,
                    &["d_id"],
                    &["f_d"],
                    None,
                )
                .unwrap(),
            d.clone()
                .filter(eq("d_kind", 2))
                .unwrap()
                .join(f.clone(), JoinType::RightSemi, &["d_id"], &["f_d"], None)
                .unwrap(),
            f.clone()
                .join(e.clone(), JoinType::Inner, &["f_e"], &["e_id"], None)
                .unwrap()
                .join(
                    d.clone().filter(eq("d_kind", 3)).unwrap(),
                    JoinType::LeftSemi,
                    &["f_d"],
                    &["d_id"],
                    None,
                )
                .unwrap()
                .filter(eq("e_kind", 0))
                .unwrap(),
        ];
        for df in cases {
            same_answer(&ctx, df).await;
        }
    }

    #[tokio::test]
    async fn outer_anti_and_null_aware_joins_do_not_transfer_through() {
        let ctx = context(star(), 4, false).await;
        let (f, d, e) = (
            table(&ctx, "f").await,
            table(&ctx, "d").await,
            table(&ctx, "e").await,
        );
        let d1 = d.clone().filter(eq("d_kind", 1)).unwrap();
        let not_in = in_subquery(
            col("f_d"),
            Arc::new(
                d1.clone()
                    .select_columns(&["d_id"])
                    .unwrap()
                    .into_unoptimized_plan(),
            ),
        );
        let cases = [
            // The preserved side keeps its unmatched rows: no filter may reach it.
            f.clone()
                .join(d1.clone(), JoinType::Left, &["f_d"], &["d_id"], None)
                .unwrap(),
            d.clone()
                .join(f.clone(), JoinType::Right, &["d_id"], &["f_d"], None)
                .unwrap()
                .filter(eq("d_kind", 1).or(col("d_kind").is_null()))
                .unwrap(),
            f.clone()
                .join(d1.clone(), JoinType::Full, &["f_d"], &["d_id"], None)
                .unwrap(),
            f.clone()
                .join(d1.clone(), JoinType::LeftAnti, &["f_d"], &["d_id"], None)
                .unwrap(),
            d1.clone()
                .join(f.clone(), JoinType::RightAnti, &["d_id"], &["f_d"], None)
                .unwrap(),
            f.clone().filter(not(not_in)).unwrap(),
            f.clone()
                .join(e.clone(), JoinType::Inner, &["f_e"], &["e_id"], None)
                .unwrap()
                .join(d.clone(), JoinType::Left, &["f_d"], &["d_id"], None)
                .unwrap()
                .filter(eq("e_kind", 1).and(col("d_kind").is_null()))
                .unwrap(),
            f.clone()
                .join_on(
                    d1.clone(),
                    JoinType::Inner,
                    [binary_expr(
                        col("f_d"),
                        Operator::IsNotDistinctFrom,
                        col("d_id"),
                    )],
                )
                .unwrap(),
        ];
        for df in cases {
            same_answer(&ctx, df).await;
        }
    }

    #[tokio::test]
    async fn an_empty_leaf_empties_the_tree() {
        let ctx = context(star(), 4, false).await;
        let d = table(&ctx, "d").await.filter(eq("d_kind", 100)).unwrap();
        let df = table(&ctx, "f")
            .await
            .join(d, JoinType::Inner, &["f_d"], &["d_id"], None)
            .unwrap();
        same_answer(&ctx, df).await;
    }

    /// The tables `a` (large) and `b` (small, filtered on `b_v`) with keys `a_k` and `b_k` built
    /// by `key` from the same integers.
    fn keyed(key: &dyn Fn(Vec<i64>) -> ArrayRef) -> Vec<(&'static str, RecordBatch)> {
        let a: Vec<i64> = (0..5_000).map(|i| i % 300).collect();
        let b: Vec<i64> = (0..300).collect();
        vec![
            (
                "a",
                batch(vec![("a_id", ints((0..5_000).map(Some))), ("a_k", key(a))]),
            ),
            (
                "b",
                batch(vec![
                    ("b_k", key(b)),
                    ("b_v", ints((0..300).map(|i| Some(i % 11)))),
                ]),
            ),
        ]
    }

    #[tokio::test]
    async fn every_key_type_hashes_alike_on_both_sides() {
        let types: Vec<Box<dyn Fn(Vec<i64>) -> ArrayRef>> = vec![
            Box::new(|v| Arc::new(Int32Array::from_iter_values(v.iter().map(|&x| x as i32)))),
            Box::new(|v| Arc::new(Int64Array::from(v))),
            Box::new(|v| {
                Arc::new(StringArray::from_iter_values(
                    v.iter().map(|x| format!("k{x}")),
                ))
            }),
            Box::new(|v| {
                Arc::new(StringViewArray::from_iter_values(
                    v.iter()
                        .map(|x| format!("a key longer than twelve bytes {x}")),
                ))
            }),
            Box::new(|v| {
                Arc::new(
                    Decimal128Array::from_iter_values(v.iter().map(|&x| x as i128 * 100))
                        .with_precision_and_scale(12, 2)
                        .unwrap(),
                )
            }),
            Box::new(|v| Arc::new(Date32Array::from_iter_values(v.iter().map(|&x| x as i32)))),
            // Signed zeros, NaN and infinities among the keys.
            Box::new(|v| {
                Arc::new(Float64Array::from_iter_values(v.iter().map(|&x| {
                    match x % 50 {
                        0 => 0.0,
                        1 => -0.0,
                        2 => f64::NAN,
                        3 => f64::INFINITY,
                        _ => x as f64 / 7.0,
                    }
                })))
            }),
            Box::new(|v| {
                let keys = Int32Array::from_iter_values(v.iter().map(|&x| (x % 40) as i32));
                let values = StringArray::from_iter_values((0..40).map(|x| format!("d{x}")));
                Arc::new(DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values)).unwrap())
            }),
        ];
        for key in &types {
            let ctx = context(keyed(key.as_ref()), 4, false).await;
            let b = table(&ctx, "b").await.filter(eq("b_v", 3)).unwrap();
            let df = table(&ctx, "a")
                .await
                .join(b, JoinType::Inner, &["a_k"], &["b_k"], None)
                .unwrap()
                .select_columns(&["a_id", "b_v"])
                .unwrap();
            let plan = same_answer(&ctx, df).await;
            assert!(plan.contains("role=eager"), "{plan}");
        }
    }

    #[tokio::test]
    async fn keys_of_several_columns_and_keys_cast_in_the_leaf() {
        let n = 4_000;
        let tables = vec![
            (
                "a",
                batch(vec![
                    ("a_x", ints((0..n).map(|i| Some(i % 40)))),
                    ("a_y", ints((0..n).map(|i| Some(i % 7)))),
                    (
                        "a_z",
                        Arc::new(Int32Array::from_iter_values(
                            (0..n).map(|i| (i % 40) as i32),
                        )) as ArrayRef,
                    ),
                ]),
            ),
            (
                "b",
                batch(vec![
                    ("b_x", ints((0..40).map(Some))),
                    ("b_y", ints((0..40).map(|i| Some(i % 7)))),
                    ("b_v", ints((0..40).map(|i| Some(i % 5)))),
                ]),
            ),
        ];
        let ctx = context(tables, 4, false).await;
        let b = table(&ctx, "b").await.filter(eq("b_v", 1)).unwrap();
        let df = table(&ctx, "a")
            .await
            .join(
                b.clone(),
                JoinType::Inner,
                &["a_x", "a_y"],
                &["b_x", "b_y"],
                None,
            )
            .unwrap();
        let plan = same_answer(&ctx, df).await;
        assert!(plan.contains("on [a_x, a_y]"), "{plan}");
        // An Int32 key compared with an Int64 one is cast in the leaf, whose output the filter
        // tests: both sides hash Int64 values.
        let df = table(&ctx, "a")
            .await
            .join_on(b, JoinType::Inner, [col("a_z").eq(col("b_x"))])
            .unwrap();
        let plan = same_answer(&ctx, df).await;
        assert!(plan.contains("a_z AS Int64)]"), "{plan}");
    }

    #[tokio::test]
    async fn a_leaf_past_its_budget_passes_no_filter_and_every_row() {
        let ctx = context(star(), 4, false).await;
        let (_, _, expected) = run(&ctx, fact_builds(&ctx).await, &[]).await;
        let settings = [
            ("lakeserve.optimizer.predicate_transfer", "true"),
            ("lakeserve.optimizer.predicate_transfer_max_held_bytes", "1"),
        ];
        let (plan, analyzed, actual) = run(&ctx, fact_builds(&ctx).await, &settings).await;
        assert_eq!(actual, expected, "{plan}");
        assert!(analyzed.contains("transfer_gave_up=1"), "{analyzed}");
    }

    #[tokio::test]
    async fn a_bloom_filter_too_large_leaves_the_bounds() {
        let ctx = context(star(), 4, false).await;
        let settings = [
            ("lakeserve.optimizer.predicate_transfer", "true"),
            (
                "lakeserve.optimizer.predicate_transfer_max_bloom_bytes",
                "0",
            ),
        ];
        let (_, _, expected) = run(&ctx, fact_builds(&ctx).await, &[]).await;
        let (plan, analyzed, actual) = run(&ctx, fact_builds(&ctx).await, &settings).await;
        assert_eq!(actual, expected, "{plan}");
        assert!(analyzed.contains("transfer_bloom_bytes=0"), "{analyzed}");
    }

    #[tokio::test]
    async fn a_leaf_covered_by_a_join_filter_waits_for_its_eager_children() {
        let ctx = context(star(), 4, false).await;
        // `e` builds and probes `f` (lazy, its keys reach `f` through the join's filter); `d`
        // probes the join of `e` and `f` and passes its keys to `f` itself.
        let e = table(&ctx, "e").await.filter(eq("e_kind", 2)).unwrap();
        let d = table(&ctx, "d").await.filter(eq("d_kind", 1)).unwrap();
        let df = e
            .join(
                table(&ctx, "f").await,
                JoinType::Inner,
                &["e_id"],
                &["f_e"],
                None,
            )
            .unwrap()
            .join(d, JoinType::Inner, &["f_d"], &["d_id"], None)
            .unwrap()
            .select_columns(&["f_id", "e_kind", "d_kind"])
            .unwrap();
        let plan = same_answer(&ctx, df).await;
        assert!(plan.contains("role=eager"), "{plan}");
        assert!(!plan.contains("(e), role=eager"), "{plan}");
    }

    #[tokio::test]
    async fn trees_inside_leaves_transfer_on_their_own() {
        let ctx = context(star(), 4, false).await;
        let d = table(&ctx, "d").await.filter(eq("d_kind", 1)).unwrap();
        let e = table(&ctx, "e").await.filter(eq("e_kind", 2)).unwrap();
        // The left join's preserved side is a tree of its own, inside a leaf of the outer tree.
        let inner = table(&ctx, "f")
            .await
            .join(d, JoinType::Inner, &["f_d"], &["d_id"], None)
            .unwrap()
            .join(
                table(&ctx, "e").await,
                JoinType::Left,
                &["f_e"],
                &["e_id"],
                None,
            )
            .unwrap()
            .select_columns(&["f_id", "f_e"])
            .unwrap();
        let df = inner
            .join(e, JoinType::Inner, &["f_e"], &["e_id"], None)
            .unwrap();
        same_answer(&ctx, df).await;
    }

    /// Operators make the streams of their inputs' partitions as their tasks start, so one
    /// partition of a tree may be read to its end before the next makes its stream: the run lasts
    /// until every partition has made its stream, and the rows are those of a run that reads them
    /// all at once.
    #[tokio::test]
    async fn partitions_of_a_tree_read_one_after_another_answer_alike() {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::physical_plan::ExecutionPlanProperties;
        use datafusion::physical_plan::common::collect as collect_stream;

        let ctx = context(star(), 4, true).await;
        let plan = fact_builds(&ctx)
            .await
            .create_physical_plan()
            .await
            .unwrap();
        let mut config = ctx.state().config_options().as_ref().clone();
        for (key, value) in ON {
            config.set(key, value).unwrap();
        }
        let plan = PredicateTransfer.optimize(plan, &config).unwrap();
        let plan = FilterPushdown::new_post_optimization()
            .optimize(plan, &config)
            .unwrap();
        let mut top = None;
        plan.apply(|node| {
            if node.downcast_ref::<PredicateTransferExec>().is_some() {
                top = Some(Arc::clone(node));
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        let top = top.unwrap();
        let partitions = top.output_partitioning().partition_count();
        assert!(partitions > 1, "{partitions} partitions");
        let mut batches = vec![];
        for partition in 0..partitions {
            let stream = top.execute(partition, ctx.task_ctx()).unwrap();
            batches.extend(collect_stream(stream).await.unwrap());
        }
        let at_once = collect(reset_plan_states(top).unwrap(), ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(sorted_rows(&batches), sorted_rows(&at_once));
    }

    #[tokio::test]
    async fn a_leaf_with_a_volatile_expression_takes_no_part() {
        let ctx = context(star(), 4, false).await;
        let d = table(&ctx, "d").await.filter(eq("d_kind", 1)).unwrap();
        let f = table(&ctx, "f")
            .await
            .with_column(
                "f_r",
                datafusion::functions::math::expr_fn::random().lt(lit(2.0)),
            )
            .unwrap();
        let df = f
            .join(d, JoinType::Inner, &["f_d"], &["d_id"], None)
            .unwrap()
            .select_columns(&["f_id", "f_r"])
            .unwrap();
        let plan = same_answer(&ctx, df).await;
        assert!(!plan.contains("PredicateTransferExec"), "{plan}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_trees_beside_each_other_answer_alike() {
        for _ in 0..20 {
            let ctx = context(star(), 4, true).await;
            let count =
                |name: &str| datafusion::functions_aggregate::count::count(lit(1)).alias(name);
            let left = fact_builds(&ctx)
                .await
                .aggregate(vec![], vec![count("left_count")])
                .unwrap();
            let right = fact_builds(&ctx)
                .await
                .aggregate(vec![], vec![count("right_count")])
                .unwrap();
            let df = left.join(right, JoinType::Inner, &[], &[], None).unwrap();
            same_answer(&ctx, df).await;
        }
    }
}
