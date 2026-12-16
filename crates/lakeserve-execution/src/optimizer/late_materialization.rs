//! Late materialization of the rows of a top-N.
//!
//! A top-N keeps a few rows, yet each row that reaches it has had every column decoded in its
//! scan, and carried through the joins, exchanges and sorts on its way. This rule narrows each
//! Parquet scan under a top-N, through the projections, filters, joins, repartitions, merges
//! and limits between them, to the columns that some node reads, with the id of each row in the
//! place of one of the others ([`row_id_expr`]), and reads the columns it left out of the rows
//! that the top-N keeps with a [`RowFetchExec`] above it.
//!
//! The columns a scan leaves out keep their places, as NULL placeholders, so that no node
//! between the scan and the top-N reads its input's columns at other positions: each is rebuilt
//! as it was over its new input. A column is left out only where every node above passes it on
//! as it is, so that none reads a placeholder; a scan is narrowed only where reading the columns
//! for the rows kept costs a fraction of reading them in the scan ([`worth_fetching`]).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinSide, Result, ScalarValue, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::{Column, lit};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::joins::utils::build_join_schema;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};
use lakeserve_common_datafusion::scan::{ParquetScanMetadata, RowGroupStatistics, parquet_scan};

use crate::options::LakeserveOptions;
use crate::reuse_rows::recompute;
use crate::row_fetch::{RowFetchExec, file_bits, file_hashes, row_id_expr};

/// Reads the columns that the nodes under a top-N pass on without reading only for the rows it
/// keeps.
///
/// Runs before the filter pushdown that hands the scans the dynamic filters of the top-N and of
/// the joins, so that the narrowed scans get them.
#[derive(Debug, Default)]
pub struct LateMaterialization;

impl PhysicalOptimizerRule for LateMaterialization {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let reuse = &LakeserveOptions::of(config)?.reuse;
        // A row id uses input_file_name(), which deliberately has no fingerprint. Keep
        // the existing plan for a mixed projection until the result lookup is done.
        let scans = if reuse.enabled && (reuse.rows || reuse.subplans) {
            Scans::Plain
        } else {
            Scans::All
        };
        rewrite(plan, config, scans)
    }

    fn name(&self) -> &str {
        "LateMaterialization"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scans {
    Plain,
    Mixed,
    All,
}

/// After a miss the original plan already has the key by which to keep the result.
/// The narrow scan still receives the dynamic predicates pushed into the original
/// scan. Only its output projection changes.
pub(crate) fn fetch_on_miss(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    rewrite(plan, config, Scans::Mixed)
}

fn rewrite(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    scans: Scans,
) -> Result<Arc<dyn ExecutionPlan>> {
    let options = LakeserveOptions::of(config)?;
    let (max_rows, min_bytes) = (
        options.optimizer.late_materialization_max_rows,
        options.optimizer.late_materialization_min_bytes,
    );
    let reuse = &options.reuse;
    let window = (reuse.enabled && reuse.subplans && reuse.pagination_window > 0)
        .then_some(reuse.pagination_window);
    if max_rows == 0 {
        return Ok(plan);
    }
    let shared = std::cell::OnceCell::new();
    plan.transform_down(|node| {
        // On a result miss only revisit the top of the query, never a nested
        // subplan that would lose its own key, or a scan already narrowed.
        if scans == Scans::Mixed
            && !node.is::<ProjectionExec>()
            && !node.is::<GlobalLimitExec>()
            && !node.is::<SortPreservingMergeExec>()
            && !node.is::<SortExec>()
        {
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
        // A page that the session cuts from a window keeps the window's rows whole, which
        // later pages take.
        if let Some(window) = window
            && is_window_page(&node, window)
        {
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
        let rewritten = match kept_rows(&node) {
            // A plan that cannot be rewritten runs as it is.
            Some(rows) if rows <= max_rows => fetched_late(
                &node,
                rows,
                min_bytes,
                shared.get_or_init(|| Arc::new(config.clone())),
                scans,
            )
            .unwrap_or_else(|error| {
                log::warn!("not reading the rows of a top-N late: {error}");
                None
            }),
            _ => None,
        };
        Ok(match rewritten {
            // The scans below read what the top-N needs.
            Some(plan) => Transformed::new(plan, true, TreeNodeRecursion::Jump),
            None => Transformed::no(node),
        })
    })
    .map(|transformed| transformed.data)
}

/// The most rows that `node` returns, if the columns its rows leave out are read above it: a
/// merge of the sorted partitions of a top-N, a top-N of one partition, or a limit that skips
/// some of the rows of a top-N under nodes that pass them on, so that only those it returns
/// are read.
fn kept_rows(node: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if node.output_partitioning().partition_count() != 1 {
        return None;
    }
    if let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>() {
        // The sorted partitions of a top-N, under nodes that pass on their rows.
        let mut below = Arc::clone(merge.input());
        while below.is::<ProjectionExec>() {
            below = Arc::clone(below.children()[0]);
        }
        return below
            .downcast_ref::<SortExec>()
            .filter(|sort| sort.fetch().is_some() && sort.preserve_partitioning())
            .and(merge.fetch());
    }
    if let Some(sort) = node.downcast_ref::<SortExec>() {
        return sort.fetch().filter(|_| !sort.preserve_partitioning());
    }
    let limit = node.downcast_ref::<GlobalLimitExec>()?;
    let rows = limit.fetch().filter(|_| limit.skip() > 0)?;
    // The top-N: a sort with a fetch, under nodes that keep its rows.
    let mut below = Arc::clone(limit.input());
    loop {
        if below
            .downcast_ref::<SortExec>()
            .is_some_and(|sort| sort.fetch().is_some())
        {
            return Some(rows);
        }
        let keeps = below.is::<LocalLimitExec>()
            || below.is::<SortPreservingMergeExec>()
            || below.is::<ProjectionExec>()
            || below.is::<CoalescePartitionsExec>();
        let children = below.children();
        let ([input], true) = (children.as_slice(), keeps) else {
            return None;
        };
        below = Arc::clone(input);
    }
}

/// Whether `node` is a page past an offset that lies in one window of `window` rows, which the
/// session cuts from the window's rows and keeps them for its other pages
/// ([`crate::pagination`]).
fn is_window_page(node: &Arc<dyn ExecutionPlan>, window: usize) -> bool {
    node.downcast_ref::<GlobalLimitExec>().is_some_and(|limit| {
        let (skip, rows) = (limit.skip(), limit.fetch().unwrap_or(usize::MAX));
        skip > 0 && (skip / window + 1).saturating_mul(window) >= skip.saturating_add(rows)
    })
}

/// What the nodes above a column need of it.
#[derive(Debug, Clone, Default, PartialEq)]
enum Demand {
    /// Nothing: no node reads it, and none passes it on to the top.
    #[default]
    None,
    /// The top returns it at these positions, and no node reads it on the way.
    Passed(BTreeSet<usize>),
    /// A node reads it.
    Read,
}

impl Demand {
    fn add(&mut self, other: &Demand) {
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

/// The order of a top-N by its first key, a column of the nodes under it, all of whose rows
/// reach it.
#[derive(Debug, Clone, Copy)]
struct OrderKey {
    column: usize,
    options: SortOptions,
    /// The rows that the top-N keeps.
    rows: usize,
}

/// A Parquet scan under a top-N and what the nodes above need of its columns.
struct ScanDemand {
    scan: Arc<dyn ExecutionPlan>,
    demand: Vec<Demand>,
    /// The order of the top-N, if by a column of the scan whose every row reaches it.
    key: Option<OrderKey>,
    /// How many times the plan reaches it.
    seen: usize,
}

/// The scans under the nodes walked, by their address.
#[derive(Default)]
struct Walk {
    scans: Vec<ScanDemand>,
}

impl Walk {
    /// Walks `node`, whose output columns the nodes above need as `demand`, and by whose column
    /// `key` the top-N orders, if it does, down to its scans. A node that is not one of those
    /// that pass on rows as they are stops the walk: its columns are its own, and the scans
    /// under it are left as they are.
    fn node(
        &mut self,
        node: &Arc<dyn ExecutionPlan>,
        demand: Vec<Demand>,
        key: Option<OrderKey>,
    ) -> Result<()> {
        if parquet_scan(node).is_some() {
            let address = Arc::as_ptr(node) as *const () as usize;
            match self
                .scans
                .iter_mut()
                .find(|scan| Arc::as_ptr(&scan.scan) as *const () as usize == address)
            {
                Some(scan) => {
                    scan.seen += 1;
                    scan.key = None;
                    for (column, demand) in scan.demand.iter_mut().zip(&demand) {
                        column.add(demand);
                    }
                }
                None => self.scans.push(ScanDemand {
                    scan: Arc::clone(node),
                    demand,
                    key,
                    seen: 1,
                }),
            }
            return Ok(());
        }
        let width = |plan: &Arc<dyn ExecutionPlan>| plan.schema().fields().len();
        let read = |columns: &mut [Demand],
                    expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>| {
            for column in collect_columns(expr) {
                if let Some(demand) = columns.get_mut(column.index()) {
                    *demand = Demand::Read;
                }
            }
        };
        if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            let mut input = vec![Demand::None; width(projection.input())];
            for (expr, demand) in projection.expr().iter().zip(&demand) {
                match expr.expr.downcast_ref::<Column>() {
                    Some(column) => input[column.index()].add(demand),
                    None => read(&mut input, &expr.expr),
                }
            }
            let key = key.and_then(|key| {
                let column = projection.expr()[key.column]
                    .expr
                    .downcast_ref::<Column>()?;
                Some(OrderKey {
                    column: column.index(),
                    ..key
                })
            });
            return self.node(projection.input(), input, key);
        }
        if let Some(filter) = node.downcast_ref::<FilterExec>() {
            let mut input = vec![Demand::None; width(filter.input())];
            match filter.projection() {
                Some(projection) => {
                    for (&column, demand) in projection.iter().zip(&demand) {
                        input[column].add(demand);
                    }
                }
                None => {
                    for (column, demand) in input.iter_mut().zip(&demand) {
                        column.add(demand);
                    }
                }
            }
            read(&mut input, filter.predicate());
            // Its rows do not all reach the top-N.
            return self.node(filter.input(), input, None);
        }
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            let (left, right) = (join.left(), join.right());
            let (_, origins) = build_join_schema(&left.schema(), &right.schema(), join.join_type());
            let mut sides = [
                vec![Demand::None; width(left)],
                vec![Demand::None; width(right)],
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
            let [left_demand, right_demand] = sides;
            self.node(left, left_demand, None)?;
            return self.node(right, right_demand, None);
        }
        let mut input = demand;
        let mut key = key;
        let reads: Vec<Arc<dyn datafusion::physical_expr::PhysicalExpr>> =
            if let Some(repartition) = node.downcast_ref::<RepartitionExec>() {
                let mut exprs = match repartition.partitioning() {
                    Partitioning::Hash(exprs, _) => exprs.clone(),
                    Partitioning::RoundRobinBatch(_) => vec![],
                    _ => return Ok(()),
                };
                if repartition.preserve_order()
                    && let Some(ordering) = repartition.input().output_ordering()
                {
                    exprs.extend(ordering.iter().map(|sort| Arc::clone(&sort.expr)));
                }
                exprs
            } else if let Some(sort) = node.downcast_ref::<SortExec>() {
                if let Some(rows) = sort.fetch() {
                    let first = sort.expr().first();
                    key = first.expr.downcast_ref::<Column>().map(|column| OrderKey {
                        column: column.index(),
                        options: first.options,
                        rows,
                    });
                }
                sort.expr()
                    .iter()
                    .map(|sort| Arc::clone(&sort.expr))
                    .collect()
            } else if let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>() {
                merge
                    .expr()
                    .iter()
                    .map(|sort| Arc::clone(&sort.expr))
                    .collect()
            } else if node.is::<CoalescePartitionsExec>() {
                vec![]
            } else if node.is::<GlobalLimitExec>() || node.is::<LocalLimitExec>() {
                // Under a top-N, a limit cuts the rows that reach it.
                key = None;
                vec![]
            } else {
                return Ok(());
            };
        for expr in &reads {
            read(&mut input, expr);
        }
        let children = node.children();
        let [child] = children.as_slice() else {
            return Ok(());
        };
        self.node(child, input, key)
    }
}

/// `top`, which returns at most `rows` rows of a top-N under it, with the scans under it that
/// are worth narrowing narrowed and the columns they leave out read after it; `None` if none is.
fn fetched_late(
    top: &Arc<dyn ExecutionPlan>,
    rows: usize,
    min_bytes: u64,
    config: &Arc<ConfigOptions>,
    scans: Scans,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let schema = top.schema();
    let demand = (0..schema.fields().len())
        .map(|position| Demand::Passed(BTreeSet::from([position])))
        .collect();
    let mut walk = Walk::default();
    walk.node(top, demand, None)?;
    // A scan that the plan reaches twice, by the walk or under a node it stopped at, reads rows
    // for each: it is left as it is.
    let mut reached = HashMap::<usize, usize>::new();
    top.apply(|node| {
        *reached
            .entry(Arc::as_ptr(node) as *const () as usize)
            .or_default() += 1;
        Ok(TreeNodeRecursion::Continue)
    })?;
    let once = |scan: &&ScanDemand| {
        scan.seen == 1 && reached.get(&(Arc::as_ptr(&scan.scan) as *const () as usize)) == Some(&1)
    };
    let mut narrowed = vec![];
    for scan in walk.scans.iter().filter(once) {
        if let Some(scan) = NarrowedScan::of(
            &scan.scan,
            &scan.demand,
            scan.key,
            rows,
            min_bytes,
            config,
            scans,
        )? {
            narrowed.push(scan);
        }
    }
    if narrowed.is_empty() {
        return Ok(None);
    }
    let replaced: HashMap<usize, Arc<dyn ExecutionPlan>> = narrowed
        .iter()
        .map(|scan| (scan.address, Arc::clone(&scan.scan)))
        .collect();
    let Some(mut plan) = rebuilt(top, &replaced)? else {
        return Ok(None);
    };
    for scan in narrowed {
        let input_schema = plan.schema();
        let fills = scan.fills;
        let fields = (0..input_schema.fields().len())
            .map(
                |position| match fills.iter().any(|(filled, _)| *filled == position) {
                    true => Arc::clone(&schema.fields()[position]),
                    false => Arc::clone(&input_schema.fields()[position]),
                },
            )
            .collect::<Vec<_>>();
        let output = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        plan = Arc::new(RowFetchExec::try_new(
            plan,
            scan.source,
            scan.row_id,
            scan.file_bits,
            fills,
            output,
        )?);
    }
    if plan.schema() != schema {
        log::debug!("not fetching the rows of a top-N late: its schema would change");
        return Ok(None);
    }
    // Over a merge of sorted partitions, the fetch is merged again: where the partitions run on
    // workers that the merge gathers, each fetches the rows of its own top-N, of files it reads.
    if let Some(merge) = top.downcast_ref::<SortPreservingMergeExec>() {
        plan = Arc::new(
            SortPreservingMergeExec::new(merge.expr().clone(), plan).with_fetch(merge.fetch()),
        );
    }
    Ok(Some(plan))
}

/// `node` with the scans of `replaced` in place of those at their addresses, and each node above
/// one rebuilt over its new inputs, whose columns may have other types; `None` if it holds none
/// of them.
fn rebuilt(
    node: &Arc<dyn ExecutionPlan>,
    replaced: &HashMap<usize, Arc<dyn ExecutionPlan>>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(scan) = replaced.get(&(Arc::as_ptr(node) as *const () as usize)) {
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
        let projection =
            ProjectionExec::try_new(projection.expr().iter().cloned(), Arc::clone(input))?;
        return Ok(Some(Arc::new(projection)));
    }
    Ok(Some(
        Arc::clone(node).replace_children(children, recompute())?,
    ))
}

/// A Parquet scan with the columns that no node reads left out, and how to read them.
struct NarrowedScan {
    /// The address of the scan it replaces.
    address: usize,
    /// The scan, with a row id in place of one column and NULL in the others left out.
    scan: Arc<dyn ExecutionPlan>,
    /// The columns to fetch, once per table column, then the row id. Reads each file once
    /// and whole, without its filter: the rows to fetch passed it.
    source: Arc<dyn ExecutionPlan>,
    /// Where the top returns the row id, and which source column fills each output position.
    row_id: usize,
    fills: Vec<(usize, usize)>,
    file_bits: u32,
}

impl NarrowedScan {
    /// Narrows a Parquet scan if it passes through columns worth fetching for just the
    /// `rows` rows of the top-N.
    fn of(
        scan: &Arc<dyn ExecutionPlan>,
        demand: &[Demand],
        key: Option<OrderKey>,
        rows: usize,
        min_bytes: u64,
        config: &Arc<ConfigOptions>,
        scans: Scans,
    ) -> Result<Option<Self>> {
        let Some((file_scan, parquet)) = parquet_scan(scan) else {
            return Ok(None);
        };
        if file_scan.limit.is_some() {
            log::debug!("not fetching a scan's rows late: it has a limit");
            return Ok(None);
        }
        let Some(projection) = parquet.projection() else {
            return Ok(None);
        };
        let mixed = projection.iter().any(|p| !p.expr.is::<Column>());
        if (scans == Scans::Plain && mixed) || (scans == Scans::Mixed && !mixed) {
            return Ok(None);
        }
        // Filters and orderings refer to table columns. Keep those columns under every
        // alias, along with the inputs of expressions evaluated in the scan or above it.
        // Only a plain column can be replaced: a cast, for instance, may fail on a row
        // that does not make the top-N.
        let mut kept = HashSet::new();
        let mut keep = |expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>| {
            kept.extend(collect_columns(expr).iter().map(Column::index));
        };
        if let Some(filter) = parquet.filter() {
            keep(&filter);
        }
        for ordering in &file_scan.output_ordering {
            for sort in ordering.iter() {
                keep(&sort.expr);
            }
        }
        for (projected, need) in projection.iter().zip(demand) {
            if *need == Demand::Read || !projected.expr.is::<Column>() {
                keep(&projected.expr);
            }
        }
        let table_schema = parquet.table_schema().table_schema();
        let mut left_out = vec![];
        let mut fetched = vec![];
        let mut names = vec![];
        let mut fills = vec![];
        let mut by_column = HashMap::new();
        for (position, projected) in projection.iter().enumerate() {
            let Some(column) = projected.expr.downcast_ref::<Column>() else {
                continue;
            };
            let index = column.index();
            if kept.contains(&index) {
                continue;
            }
            left_out.push(position);
            if let Demand::Passed(outputs) = &demand[position] {
                // Several outputs may name the same column. Cost and fetch it once.
                let source = *by_column.entry(index).or_insert_with(|| {
                    names.push(table_schema.field(index).name().as_str());
                    fetched.push(position);
                    fetched.len() - 1
                });
                fills.extend(outputs.iter().map(|&output| (output, source)));
            }
        }
        let (Some(&slot), Some(&(row_id, _))) = (fetched.first(), fills.first()) else {
            log::debug!(
                "not fetching a scan's rows late: the top reads or drops every column it could leave out"
            );
            return Ok(None);
        };
        // The file bounds apply only to a plain order key on an unfiltered scan.
        let key = key.filter(|_| parquet.filter().is_none()).and_then(|key| {
            let column = projection.as_ref()[key.column]
                .expr
                .downcast_ref::<Column>()?;
            Some(OrderKey {
                column: column.index(),
                ..key
            })
        });
        if min_bytes > 0 && !worth_fetching(file_scan, &names, key, rows, min_bytes) {
            log::debug!(
                "not fetching a scan's rows late: reading {names:?} for {rows} rows is not worth it"
            );
            return Ok(None);
        }
        let mut seen = HashSet::new();
        let files: Vec<&str> = file_scan
            .file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .map(|file| file.object_meta.location.as_ref())
            .filter(|location| seen.insert(*location))
            .collect();
        let max_rows = file_scan
            .file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .map(|file| {
                file.extensions
                    .get::<ParquetScanMetadata>()
                    .map(|metadata| metadata.row_groups.iter().map(|group| group.num_rows).sum())
                    .or_else(|| {
                        // The exact rows of a whole file: a part of one may name its own.
                        let statistics =
                            file.statistics.as_ref().filter(|_| file.range.is_none())?;
                        match statistics.num_rows {
                            Precision::Exact(rows) => u64::try_from(rows).ok(),
                            _ => None,
                        }
                    })
            })
            .try_fold(0, |most: u64, rows| rows.map(|rows| most.max(rows)));
        let Some(file_bits) = file_bits(&file_hashes(files.iter().copied())?, max_rows) else {
            log::debug!("not fetching a scan's rows late: no key tells its files apart");
            return Ok(None);
        };
        let schema = scan.schema();
        let column = |position: usize| {
            let name = schema.field(position).name();
            ProjectionExpr::new(Arc::new(Column::new(name, position)), name.clone())
        };
        let narrow_columns = (0..demand.len()).map(|position| {
            let name = schema.field(position).name().clone();
            if position == slot {
                ProjectionExpr::new(row_id_expr(file_bits, config), name)
            } else if left_out.contains(&position) {
                ProjectionExpr::new(lit(ScalarValue::Null), name)
            } else {
                column(position)
            }
        });
        let Some(narrow) = scan
            .downcast_ref::<DataSourceExec>()
            .map(|scan| scan.data_source())
            .and_then(|source| {
                source
                    .try_swapping_with_projection(&ProjectionExprs::new(narrow_columns))
                    .transpose()
            })
            .transpose()?
        else {
            log::debug!("not fetching a scan's rows late: it takes no projection");
            return Ok(None);
        };
        let narrow: Arc<dyn ExecutionPlan> = Arc::new(DataSourceExec::new(narrow));
        if narrow.output_partitioning().partition_count()
            != scan.output_partitioning().partition_count()
            || !is_placeholder_schema(&narrow.schema(), &schema, slot, &left_out)
        {
            log::debug!("not fetching a scan's rows late: its narrowed scan differs");
            return Ok(None);
        }
        let source_columns = fetched
            .iter()
            .copied()
            .map(column)
            .chain([ProjectionExpr::new(
                row_id_expr(file_bits, config),
                "__row_id".to_string(),
            )]);
        let Some(source) =
            unfiltered_scan(file_scan, parquet, ProjectionExprs::new(source_columns))?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            address: Arc::as_ptr(scan) as *const () as usize,
            scan: narrow,
            source,
            row_id,
            fills,
            file_bits,
        }))
    }
}

/// Whether `narrow` is `schema` with an `Int64` row id in column `slot` and the other columns
/// `left_out` NULL placeholders.
fn is_placeholder_schema(
    narrow: &Schema,
    schema: &Schema,
    slot: usize,
    left_out: &[usize],
) -> bool {
    narrow.fields().len() == schema.fields().len()
        && (0..schema.fields().len()).all(|position| {
            let expected = if position == slot {
                &DataType::Int64
            } else if left_out.contains(&position) {
                &DataType::Null
            } else {
                schema.field(position).data_type()
            };
            narrow.field(position).data_type() == expected
        })
}

/// How many times fewer bytes reading the columns of the rows kept must take than reading them
/// in the scan.
const FETCH_SHARE: u64 = 4;

/// The most rows of a page of a column, as writers cut them: Parquet's default.
const PAGE_ROWS: u64 = 20_000;

/// The most bytes of a page of a column, as writers cut them: Parquet's default, which bounds
/// a page before compression.
const PAGE_BYTES: u64 = 1 << 20;

/// The bytes that a request to the store costs as much time as reading, beyond its own.
const REQUEST_BYTES: u64 = 64 << 10;

/// The rows a top-N keeps that are worth reading late without the sizes of their columns.
const ROWS_WITHOUT_SIZES: usize = 100;

/// Whether the columns `names` of the scan `file_scan` are worth reading for the `rows` rows
/// that a top-N keeps only, rather than for every row in the scan it reads.
///
/// The scan reads the columns of each row group it reads; the fetch reads, for each row, the
/// page of each column that holds it and the column's dictionary in the row group, or the
/// column's whole chunk in a file without an offset index, at most each once, and pays a
/// request for each ([`REQUEST_BYTES`]). Late reading is worth it where it reads a fraction
/// ([`FETCH_SHARE`]) of the scan's bytes of the columns, and saves a round trip's worth of
/// them at least (`min_bytes`). A scan whose files planning did not size reads its columns
/// late for few rows ([`ROWS_WITHOUT_SIZES`]).
///
/// A top-N in the order of a column of the scan (`key`, a column of its table) reads only the
/// files that may hold its rows once it holds as many, by the bounds of the column in each
/// file ([`candidate_files`]): the filter it derives from its rows prunes the others. Where the
/// files are clustered by the column, those are few.
fn worth_fetching(
    file_scan: &FileScanConfig,
    names: &[&str],
    key: Option<OrderKey>,
    rows: usize,
    min_bytes: u64,
) -> bool {
    let candidates = key.and_then(|key| candidate_files(file_scan, &key));
    // The bytes of the columns in the row groups the scan holds, and in those that it reads;
    // the row groups, the bytes of their dictionaries, and the units that a read of one row
    // reads of each column besides: a page, or the whole chunk without an offset index.
    let (mut scanned, mut read) = (0u64, 0u64);
    let (mut groups, mut dictionaries, mut units) = (0u64, 0u64, 0u64);
    for group in &file_scan.file_groups {
        for (position, file) in group.iter().enumerate() {
            let Some(metadata) = file.extensions.get::<ParquetScanMetadata>() else {
                return rows <= ROWS_WITHOUT_SIZES;
            };
            // Each partition reads its first file before the top-N holds any rows.
            let reads = position == 0
                || candidates
                    .as_ref()
                    .is_none_or(|files| files.contains(file.object_meta.location.as_ref()));
            let range = match &file.range {
                Some(range) => range.start.max(0) as u64..range.end.max(0) as u64,
                None => 0..file.object_meta.size,
            };
            for (index, group) in metadata.row_groups.iter().enumerate() {
                // A row group belongs to the range its first page is in.
                if !u64::try_from(group.offset).is_ok_and(|offset| range.contains(&offset)) {
                    continue;
                }
                let bytes = metadata.read_bytes(index, Some(names));
                scanned += bytes;
                if reads {
                    read += bytes;
                }
                groups += 1;
                units += match metadata.dictionary_bytes(index, names) {
                    Some(dictionary) => {
                        dictionaries += dictionary;
                        let pages = bytes.saturating_sub(dictionary);
                        group
                            .num_rows
                            .div_ceil(PAGE_ROWS)
                            .max(pages.div_ceil(PAGE_BYTES * names.len().max(1) as u64))
                            .max(1)
                    }
                    None => 1,
                };
            }
        }
    }
    // The rows kept, at worst each in a row group and a unit of its own: the dictionaries of
    // the row groups, the units, and a request for each column of each.
    let rows = rows as u64;
    let fetched = match (groups, units) {
        (0, _) | (_, 0) => 0,
        (groups, units) => {
            let pages = scanned - dictionaries;
            dictionaries / groups * rows.min(groups)
                + pages / units * rows.min(units)
                + REQUEST_BYTES * names.len() as u64 * rows.min(units)
        }
    };
    read >= min_bytes && fetched.saturating_mul(FETCH_SHARE) <= read
}

/// The lower and upper bounds of a column in a file, and the rows of the file.
type FileBounds = (ScalarValue, ScalarValue, u64);

/// The bound of `file` that no value of it is later than in an order, descending or not.
fn last(file: &FileBounds, descending: bool) -> &ScalarValue {
    if descending { &file.0 } else { &file.1 }
}

/// The bound of `file` that no value of it is earlier than in an order, descending or not.
fn first(file: &FileBounds, descending: bool) -> &ScalarValue {
    if descending { &file.1 } else { &file.0 }
}

/// The files of `file_scan` that may hold the first rows of the order `key`, by the bounds of
/// its column in each: those whose bounds reach past the last of them in the files that hold
/// as many rows wholly before it. `None` if a file has no bounds or rows of the column, or if
/// the files hold fewer rows.
fn candidate_files<'a>(file_scan: &'a FileScanConfig, key: &OrderKey) -> Option<HashSet<&'a str>> {
    // The bounds and the rows of each file, at least: the parts of a file that planning splits
    // it into may each name their own.
    let mut files = HashMap::<&str, FileBounds>::new();
    for file in file_scan.file_groups.iter().flat_map(FileGroup::iter) {
        let statistics = match &file.statistics {
            Some(statistics) => Arc::clone(statistics),
            None => Arc::clone(&file.extensions.get::<RowGroupStatistics>()?.0),
        };
        let column = statistics.column_statistics.get(key.column)?;
        // NULLs come first or last, and do not count as rows of the bounds.
        let nulls = *column.null_count.get_value()?;
        if key.options.nulls_first && nulls > 0 {
            return None;
        }
        let (min, max) = (
            column.min_value.get_value()?.clone(),
            column.max_value.get_value()?.clone(),
        );
        let rows = u64::try_from(statistics.num_rows.get_value()?.saturating_sub(nulls)).ok()?;
        if min.is_null() || max.is_null() {
            return None;
        }
        let entry = files
            .entry(file.object_meta.location.as_ref())
            .or_insert_with(|| (min.clone(), max.clone(), rows));
        if min.partial_cmp(&entry.0)?.is_lt() {
            entry.0 = min;
        }
        if max.partial_cmp(&entry.1)?.is_gt() {
            entry.1 = max;
        }
        entry.2 = entry.2.max(rows);
    }
    // In the order of the top-N, the value of each row of a file is at least as early as its
    // last (its lower bound descending, its upper one ascending), and none is earlier than its
    // first.
    let descending = key.options.descending;
    let earlier = |a: &ScalarValue, b: &ScalarValue| {
        a.partial_cmp(b).map(|order| {
            if descending {
                order.is_gt()
            } else {
                order.is_lt()
            }
        })
    };
    let mut by_last: Vec<_> = files.values().collect();
    for file in &by_last {
        // Values that do not compare cannot be ordered.
        last(file, descending).partial_cmp(last(by_last[0], descending))?;
    }
    by_last.sort_by(|a, b| {
        let order = last(a, descending)
            .partial_cmp(last(b, descending))
            .unwrap_or(std::cmp::Ordering::Equal);
        if descending { order.reverse() } else { order }
    });
    // The top-N holds rows no later than the last value of the files whose rows are as many.
    let mut held = 0u64;
    let bound = by_last.iter().find_map(|file| {
        held += file.2;
        (held >= key.rows as u64).then(|| last(file, descending))
    })?;
    let mut candidates = HashSet::new();
    for (location, file) in &files {
        if !earlier(bound, first(file, descending))? {
            candidates.insert(*location);
        }
    }
    Some(candidates)
}

/// The scan of `columns` of the output of the scan `file_scan` with the source `parquet`, of
/// each of its files once and whole, without its filter.
fn unfiltered_scan(
    file_scan: &FileScanConfig,
    parquet: &ParquetSource,
    columns: ProjectionExprs,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let mut source = ParquetSource::new(parquet.table_schema().clone())
        .with_table_parquet_options(parquet.table_parquet_options().clone())
        .with_statistics_bounds(parquet.statistics_bounds());
    if let Some(reader_factory) = parquet.parquet_file_reader_factory() {
        source = source.with_parquet_file_reader_factory(Arc::clone(reader_factory));
    }
    let mut source: Arc<dyn FileSource> = Arc::new(source);
    for projection in parquet.projection().into_iter().chain([&columns]) {
        let Some(projected) = source.try_pushdown_projection(projection)? else {
            return Ok(None);
        };
        source = projected;
    }
    let mut seen = HashSet::new();
    let files = file_scan
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .filter(|file| seen.insert(&file.object_meta.location))
        .map(|file| {
            let mut file = file.clone();
            file.range = None;
            file.statistics = None;
            file
        })
        .collect::<Vec<_>>();
    let statistics = Statistics::new_unknown(source.table_schema().table_schema());
    let config = FileScanConfigBuilder::from(file_scan.clone())
        .with_source(source)
        .with_file_groups(vec![FileGroup::new(files)])
        .with_statistics(statistics)
        .with_output_partitioning(None)
        .with_preserve_order(false)
        .build();
    Ok(Some(DataSourceExec::from_data_source(config)))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::Field;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::execution::TaskContext;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr};
    use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};

    use super::*;
    use crate::options::default_session_options;

    /// The value of a column in a file at a row, if not NULL.
    type Values = fn(i32, i32) -> Option<i32>;

    const ROWS: i32 = 5_000;

    /// A store of Parquet files and a context that reads them.
    struct Tables {
        store: Arc<InMemory>,
        context: Arc<TaskContext>,
    }

    impl Tables {
        fn new() -> Self {
            let store = Arc::new(InMemory::new());
            let context = Arc::new(TaskContext::default());
            context
                .runtime_env()
                .register_object_store(url().as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
            Self { store, context }
        }

        /// A table of files named `names`, each of the Int32 columns `columns` given their
        /// file's number and row index.
        async fn table(&self, names: &[&str], columns: &[(&str, Values)]) -> Table {
            let mut files = vec![];
            for (number, name) in names.iter().enumerate() {
                let batch = RecordBatch::try_from_iter(columns.iter().map(|(column, value)| {
                    let values: ArrayRef = Arc::new(Int32Array::from_iter(
                        (0..ROWS).map(|row| value(number as i32, row)),
                    ));
                    (*column, values)
                }))
                .unwrap();
                let properties = WriterProperties::builder()
                    .set_max_row_group_row_count(Some(2_000))
                    .set_data_page_row_count_limit(100)
                    .set_write_batch_size(100)
                    .build();
                let mut bytes = vec![];
                let mut writer =
                    ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
                writer.write(&batch).unwrap();
                writer.close().unwrap();
                files.push(PartitionedFile::new(name.to_string(), bytes.len() as u64));
                self.store
                    .put(&Path::from(*name), bytes.into())
                    .await
                    .unwrap();
            }
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|(name, _)| Field::new(*name, DataType::Int32, true))
                    .collect::<Vec<_>>(),
            ));
            Table { files, schema }
        }
    }

    /// Files of a table.
    struct Table {
        files: Vec<PartitionedFile>,
        schema: Arc<Schema>,
    }

    impl Table {
        /// A scan of the table, a partition per file, filtered by `filter` over its columns if
        /// any.
        fn scan(&self, filter: Option<Arc<dyn PhysicalExpr>>) -> Arc<dyn ExecutionPlan> {
            let mut source = ParquetSource::new(Arc::clone(&self.schema));
            if let Some(filter) = filter {
                source = source.with_predicate(filter).with_pushdown_filters(true);
            }
            let groups = self
                .files
                .iter()
                .map(|file| FileGroup::new(vec![file.clone()]))
                .collect();
            let config = FileScanConfigBuilder::new(url(), Arc::new(source))
                .with_file_groups(groups)
                .build();
            DataSourceExec::from_data_source(config)
        }
    }

    fn url() -> ObjectStoreUrl {
        ObjectStoreUrl::parse("memory://").unwrap()
    }

    fn column(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(name, plan.schema().index_of(name).unwrap()))
    }

    /// The first `fetch` rows of `plan` by descending `by`, then ascending `then`.
    fn top(
        plan: Arc<dyn ExecutionPlan>,
        by: &str,
        then: &str,
        fetch: Option<usize>,
    ) -> Arc<dyn ExecutionPlan> {
        let descending = datafusion::arrow::compute::SortOptions::new(true, false);
        let ordering = LexOrdering::new([
            PhysicalSortExpr::new(column(&plan, by), descending),
            PhysicalSortExpr::new_default(column(&plan, then)),
        ])
        .unwrap();
        let partitions = plan.output_partitioning().partition_count();
        let sort = SortExec::new(ordering.clone(), plan)
            .with_fetch(fetch)
            .with_preserve_partitioning(partitions > 1);
        if partitions > 1 {
            Arc::new(SortPreservingMergeExec::new(ordering, Arc::new(sort)).with_fetch(fetch))
        } else {
            Arc::new(sort)
        }
    }

    /// The inner or outer hash join of `left` and `right` on `key`, each partition its own.
    fn join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        key: &str,
        join_type: JoinType,
    ) -> Arc<dyn ExecutionPlan> {
        let on = vec![(column(&left, key), column(&right, key))];
        let partitions = left.output_partitioning().partition_count();
        let hash = |plan: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            let key = column(&plan, "k");
            Arc::new(
                RepartitionExec::try_new(plan, Partitioning::Hash(vec![key], partitions)).unwrap(),
            )
        };
        Arc::new(
            HashJoinExecBuilder::new(hash(left), hash(right), on, join_type)
                .with_partition_mode(PartitionMode::Partitioned)
                .with_null_equality(NullEquality::NullEqualsNothing)
                .build()
                .unwrap(),
        )
    }

    fn optimize(plan: &Arc<dyn ExecutionPlan>, max_rows: usize) -> Arc<dyn ExecutionPlan> {
        let mut options = default_session_options();
        options
            .set(
                "lakeserve.optimizer.late_materialization_max_rows",
                &max_rows.to_string(),
            )
            .unwrap();
        let planned = LateMaterialization
            .optimize(Arc::clone(plan), &options)
            .unwrap();
        fetch_on_miss(planned, &options).unwrap()
    }

    fn nodes(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
        let mut names = vec![];
        plan.apply(|node| {
            names.push(node.name().to_string());
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        names
    }

    fn scans(plan: &Arc<dyn ExecutionPlan>) -> Vec<Vec<(String, DataType)>> {
        let mut scans = vec![];
        plan.apply(|node| {
            if parquet_scan(node).is_some() {
                scans.push(
                    node.schema()
                        .fields()
                        .iter()
                        .map(|field| (field.name().clone(), field.data_type().clone()))
                        .collect(),
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        scans
    }

    /// The rows of `plan()` and of `plan()` optimized, each a plan of its own: a plan runs once.
    async fn same_rows(
        plan: impl Fn() -> Arc<dyn ExecutionPlan>,
        max_rows: usize,
        context: &Arc<TaskContext>,
    ) -> String {
        let expected = rows(&plan(), context).await;
        assert_eq!(rows(&optimize(&plan(), max_rows), context).await, expected);
        expected
    }

    async fn rows(plan: &Arc<dyn ExecutionPlan>, context: &Arc<TaskContext>) -> String {
        let batches = collect(Arc::clone(plan), Arc::clone(context))
            .await
            .unwrap();
        pretty_format_batches(&batches).unwrap().to_string()
    }

    /// Columns `a`, `b` and `c` of the row's index, shifted apart by file: `a` ascending, `b`
    /// descending, `c` a multiple of `a`.
    const ABC: [(&str, Values); 3] = [
        ("a", |file, row| Some(2 * row + file)),
        ("b", |file, row| Some(ROWS - row + file)),
        ("c", |file, row| Some(3 * (2 * row + file))),
    ];

    fn b_under(value: i32) -> Option<Arc<dyn PhysicalExpr>> {
        Some(Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b", 1)),
            Operator::Lt,
            lit(value),
        )))
    }

    #[tokio::test]
    async fn top_n_of_partitions_reads_other_columns_late() {
        let tables = Tables::new();
        let table = tables.table(&["x.parquet", "y.parquet"], &ABC).await;
        let plan = || top(table.scan(b_under(3000)), "a", "b", Some(5));
        let optimized = optimize(&plan(), 100);
        assert_eq!(
            nodes(&optimized),
            [
                "SortPreservingMergeExec",
                "RowFetchExec",
                "SortPreservingMergeExec",
                "SortExec(TopK)",
                "DataSourceExec"
            ]
        );
        // The scan reads the column ordered by and the column filtered on, and the row id in
        // place of the other.
        assert_eq!(
            scans(&optimized)[0],
            [
                ("a".to_string(), DataType::Int32),
                ("b".to_string(), DataType::Int32),
                ("c".to_string(), DataType::Int64),
            ]
        );
        assert_eq!(optimized.schema(), plan().schema());
        let expected = same_rows(plan, 100, &tables.context).await;
        assert!(expected.contains("| 9999 | 2 "), "{expected}");
    }

    #[tokio::test]
    async fn top_n_of_one_partition_reads_other_columns_late() {
        let tables = Tables::new();
        let table = tables.table(&["x.parquet"], &ABC).await;
        let plan = || top(table.scan(None), "c", "a", Some(3));
        let optimized = optimize(&plan(), 100);
        assert_eq!(
            nodes(&optimized),
            ["RowFetchExec", "SortExec(TopK)", "DataSourceExec"]
        );
        // `b` holds the row id: `c` and `a` are ordered by.
        assert_eq!(scans(&optimized)[0][1].1, DataType::Int64);
        same_rows(plan, 100, &tables.context).await;
    }

    fn projected_scan(
        scan: &Arc<dyn ExecutionPlan>,
        exprs: impl IntoIterator<Item = ProjectionExpr>,
    ) -> Arc<dyn ExecutionPlan> {
        let source = scan.downcast_ref::<DataSourceExec>().unwrap().data_source();
        let projected = source
            .try_swapping_with_projection(&ProjectionExprs::new(exprs))
            .unwrap()
            .unwrap();
        Arc::new(DataSourceExec::new(projected))
    }

    #[tokio::test]
    async fn a_cast_in_the_scan_leaves_unrelated_columns_for_the_fetch() {
        let tables = Tables::new();
        let table = tables.table(&["x.parquet", "y.parquet"], &ABC).await;
        let plan = || -> Arc<dyn ExecutionPlan> {
            let scan = table.scan(b_under(3000));
            let cast = CastExpr::new(column(&scan, "b"), DataType::Float64, None);
            let projected = projected_scan(
                &scan,
                [
                    ProjectionExpr::new(column(&scan, "c"), "payload"),
                    ProjectionExpr::new(Arc::new(cast), "converted"),
                    ProjectionExpr::new(column(&scan, "a"), "key"),
                    ProjectionExpr::new(column(&scan, "c"), "again"),
                    ProjectionExpr::new(column(&scan, "b"), "filtered"),
                ],
            );
            let sorted = top(projected, "key", "filtered", Some(25));
            Arc::new(GlobalLimitExec::new(sorted, 20, Some(5)))
        };
        let original = plan();
        let mut options = default_session_options();
        let before = LateMaterialization
            .optimize(Arc::clone(&original), &options)
            .unwrap();
        assert!(Arc::ptr_eq(&before, &original));
        let optimized = fetch_on_miss(before, &options).unwrap();
        options.set("lakeserve.reuse.enabled", "false").unwrap();
        let immediate = LateMaterialization.optimize(plan(), &options).unwrap();
        assert!(immediate.is::<RowFetchExec>());
        assert_eq!(
            rows(&immediate, &tables.context).await,
            rows(&optimized, &tables.context).await
        );
        let fetch = optimized.downcast_ref::<RowFetchExec>().unwrap();
        assert_eq!(fetch.fills(), &[(0, 0), (3, 0)]);
        assert_eq!(fetch.source().schema().fields().len(), 2);
        assert_eq!(
            scans(&optimized)[0],
            [
                ("payload".to_string(), DataType::Int64),
                ("converted".to_string(), DataType::Float64),
                ("key".to_string(), DataType::Int32),
                ("again".to_string(), DataType::Null),
                ("filtered".to_string(), DataType::Int32),
            ]
        );
        assert_eq!(optimized.schema(), plan().schema());
        same_rows(plan, 100, &tables.context).await;
    }

    #[tokio::test]
    async fn a_cast_still_fails_on_rows_outside_the_top_n() {
        let tables = Tables::new();
        let table = tables.table(&["x.parquet"], &ABC).await;
        let plan = || {
            let scan = table.scan(None);
            // The three largest values of a have b = 1, 2, 3. Only earlier rows overflow.
            let cast = CastExpr::new(column(&scan, "b"), DataType::Int8, None);
            let projected = projected_scan(
                &scan,
                [
                    ProjectionExpr::new(column(&scan, "c"), "payload"),
                    ProjectionExpr::new(Arc::new(cast), "converted"),
                    ProjectionExpr::new(column(&scan, "a"), "a"),
                    ProjectionExpr::new(lit(1i32), "one"),
                ],
            );
            top(projected, "a", "one", Some(3))
        };
        let optimized = optimize(&plan(), 100);
        assert!(optimized.is::<RowFetchExec>());
        for query in [plan(), optimized] {
            let error = collect(query, Arc::clone(&tables.context))
                .await
                .unwrap_err();
            assert!(error.to_string().contains("Int8"), "{error}");
        }
    }

    #[tokio::test]
    async fn an_expression_keeps_its_inputs_under_every_alias() {
        let tables = Tables::new();
        let table = tables.table(&["x.parquet"], &ABC).await;
        let plan = |with_payload| {
            let scan = table.scan(None);
            let sum = BinaryExpr::new(column(&scan, "a"), Operator::Plus, column(&scan, "b"));
            let mut projection = vec![
                ProjectionExpr::new(column(&scan, "b"), "alias"),
                ProjectionExpr::new(Arc::new(sum), "sum"),
                ProjectionExpr::new(column(&scan, "b"), "b"),
                ProjectionExpr::new(column(&scan, "a"), "a"),
            ];
            if with_payload {
                projection.push(ProjectionExpr::new(column(&scan, "c"), "c"));
            }
            top(projected_scan(&scan, projection), "sum", "a", Some(3))
        };
        let optimized = optimize(&plan(true), 100);
        let fetch = optimized.downcast_ref::<RowFetchExec>().unwrap();
        assert_eq!(fetch.fills(), &[(4, 0)]);
        same_rows(|| plan(true), 100, &tables.context).await;
        let kept = plan(false);
        assert!(Arc::ptr_eq(&optimize(&kept, 100), &kept));
    }

    #[tokio::test]
    async fn other_plans_read_every_column_in_the_scan() {
        let tables = Tables::new();
        let table = tables.table(&["x.parquet", "y.parquet"], &ABC).await;
        let scan = table.scan(b_under(3000));
        let unchanged =
            |plan: Arc<dyn ExecutionPlan>, max_rows| Arc::ptr_eq(&optimize(&plan, max_rows), &plan);
        // More rows than the setting, or the setting off.
        assert!(unchanged(top(Arc::clone(&scan), "a", "b", Some(5)), 4));
        assert!(unchanged(top(Arc::clone(&scan), "a", "b", Some(5)), 0));
        // A sort of every row.
        assert!(unchanged(top(Arc::clone(&scan), "a", "b", None), 100));
        // A scan of the columns ordered by and filtered on only.
        let two = ["a", "b"].map(|name| {
            let index = scan.schema().index_of(name).unwrap();
            ProjectionExpr::new(Arc::new(Column::new(name, index)), name)
        });
        let narrow = projected_scan(&scan, two);
        assert!(unchanged(top(narrow, "a", "b", Some(5)), 100));
    }

    /// Columns of a table joined to [`ABC`] on `k`: `k` of every other `a`, and `v`, `w`.
    const KVW: [(&str, Values); 3] = [
        ("k", |file, row| Some(4 * row + file)),
        ("v", |_, row| Some(row % 7)),
        ("w", |file, row| Some(-(4 * row + file))),
    ];

    /// `ABC` renamed for a join on `k` = `a`.
    const KBC: [(&str, Values); 3] = [
        ("k", |file, row| Some(2 * row + file)),
        ("b", |file, row| Some(ROWS - row + file)),
        ("c", |file, row| Some(3 * (2 * row + file))),
    ];

    #[tokio::test]
    async fn top_n_of_a_join_reads_the_columns_of_both_sides_late() {
        let tables = Tables::new();
        let left = tables.table(&["l1.parquet", "l2.parquet"], &KBC).await;
        let right = tables.table(&["r1.parquet", "r2.parquet"], &KVW).await;
        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
        ] {
            // By `b` of the left side and `v` of the right side, NULL for rows without a match:
            // `c` and `w` are left out, and both keys stay for the join.
            let plan = || {
                let joined = join(left.scan(None), right.scan(None), "k", join_type);
                // A projection between them reorders the columns.
                let schema = joined.schema();
                let reordered = (0..schema.fields().len()).rev().map(|index| {
                    let name = schema.field(index).name();
                    ProjectionExpr::new(Arc::new(Column::new(name, index)), name.clone())
                });
                let reordered: Arc<dyn ExecutionPlan> =
                    Arc::new(ProjectionExec::try_new(reordered, joined).unwrap());
                top(reordered, "b", "v", Some(7))
            };
            let optimized = optimize(&plan(), 100);
            let names = nodes(&optimized);
            assert_eq!(
                names.iter().filter(|name| *name == "RowFetchExec").count(),
                2,
                "{join_type}: {names:?}"
            );
            for scan in scans(&optimized) {
                let types: Vec<_> = scan
                    .iter()
                    .map(|(_, data_type)| data_type.clone())
                    .collect();
                assert_eq!(types, [DataType::Int32, DataType::Int32, DataType::Int64]);
            }
            // The columns of the row ids were Int32: the projection above them takes their type.
            assert_eq!(optimized.schema(), plan().schema());
            assert_eq!(optimized.schema(), plan().schema());
            same_rows(plan, 100, &tables.context).await;
        }
    }

    #[tokio::test]
    async fn rows_without_a_match_read_null_columns() {
        let tables = Tables::new();
        let left = tables.table(&["l1.parquet"], &KBC).await;
        let right = tables.table(&["r1.parquet"], &KVW).await;
        // The left rows of odd keys have no match: ordered first by `b`, they come with NULLs
        // of the right side's `w`, which is read late.
        let plan = || {
            let joined = join(left.scan(None), right.scan(None), "k", JoinType::Left);
            top(joined, "b", "k", Some(4))
        };
        let optimized = optimize(&plan(), 100);
        assert!(nodes(&optimized).contains(&"RowFetchExec".to_string()));
        let batches = collect(Arc::clone(&optimized), Arc::clone(&tables.context))
            .await
            .unwrap();
        let w = optimized.schema().index_of("w").unwrap();
        assert!(batches.iter().any(|batch| batch.column(w).null_count() > 0));
        same_rows(plan, 100, &tables.context).await;
    }

    #[tokio::test]
    async fn a_column_read_above_the_scan_stays_in_it() {
        let tables = Tables::new();
        let left = tables.table(&["l1.parquet"], &KBC).await;
        let right = tables.table(&["r1.parquet"], &KVW).await;
        // A filter on `w` of the right side reads it: only `c` of the left is left out.
        let plan = || {
            let joined = join(left.scan(None), right.scan(None), "k", JoinType::Inner);
            let w = column(&joined, "w");
            let filtered: Arc<dyn ExecutionPlan> = Arc::new(
                FilterExec::try_new(
                    Arc::new(BinaryExpr::new(w, Operator::Lt, lit(-100))),
                    joined,
                )
                .unwrap(),
            );
            top(filtered, "b", "v", Some(5))
        };
        let optimized = optimize(&plan(), 100);
        let names = nodes(&optimized);
        assert_eq!(
            names.iter().filter(|name| *name == "RowFetchExec").count(),
            1,
            "{names:?}"
        );
        let scans = scans(&optimized);
        assert_eq!(scans[0][2].1, DataType::Int64);
        assert_eq!(scans[1][2].1, DataType::Int32);
        same_rows(plan, 100, &tables.context).await;
    }

    #[tokio::test]
    async fn a_page_past_an_offset_reads_its_own_rows_late() {
        let tables = Tables::new();
        let table = tables.table(&["x.parquet", "y.parquet"], &ABC).await;
        let plan = || -> Arc<dyn ExecutionPlan> {
            let topn = top(table.scan(None), "b", "a", Some(25));
            Arc::new(GlobalLimitExec::new(topn, 20, Some(5)))
        };
        let optimized = optimize(&plan(), 100);
        assert_eq!(
            nodes(&optimized)[..3],
            ["RowFetchExec", "GlobalLimitExec", "SortPreservingMergeExec"]
        );
        same_rows(plan, 100, &tables.context).await;
    }

    #[test]
    fn file_keys_tell_files_apart_in_few_bits() {
        let names: Vec<String> = (0..1000)
            .map(|file| format!("data/{file}.parquet"))
            .collect();
        let hashes = file_hashes(names.iter().map(String::as_str)).unwrap();
        let bits = file_bits(&hashes, None).unwrap();
        assert!((16..=32).contains(&bits), "{bits}");
        // Rows past 2^50 in a file leave too few bits for a key.
        assert_eq!(file_bits(&hashes, Some(1 << 50)), None);
        assert_eq!(file_bits(&hashes[..1], Some(10)), Some(16));
    }

    #[test]
    fn a_top_n_reads_the_files_its_rows_may_be_in_by_the_bounds_of_its_key() {
        use datafusion::common::ColumnStatistics;
        let schema = Arc::new(Schema::new(vec![Field::new("t", DataType::Int32, true)]));
        let file = |name: &str, (min, max): (i32, i32), nulls: usize| {
            let mut statistics = Statistics::new_unknown(&schema);
            statistics.num_rows = Precision::Exact(1_000);
            statistics.column_statistics = vec![
                ColumnStatistics::new_unknown()
                    .with_min_value(Precision::Exact(ScalarValue::Int32(Some(min))))
                    .with_max_value(Precision::Exact(ScalarValue::Int32(Some(max))))
                    .with_null_count(Precision::Exact(nulls)),
            ];
            PartitionedFile::new(name.to_string(), 100).with_statistics(Arc::new(statistics))
        };
        let candidates = |files: Vec<PartitionedFile>, descending: bool, rows: usize| {
            let config = FileScanConfigBuilder::new(
                url(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file_groups(vec![FileGroup::new(files)])
            .build();
            let key = OrderKey {
                column: 0,
                options: SortOptions {
                    descending,
                    nulls_first: descending,
                },
                rows,
            };
            candidate_files(&config, &key).map(|files| {
                let mut files: Vec<String> = files.into_iter().map(str::to_string).collect();
                files.sort();
                files
            })
        };
        // Files of a day each: the latest rows are in the last, or the last two.
        let clustered = || {
            (0..10)
                .map(|day| file(&format!("d{day}"), (day * 10, day * 10 + 9), 0))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            candidates(clustered(), true, 1_500),
            Some(vec!["d8".to_string(), "d9".to_string()])
        );
        assert_eq!(
            candidates(clustered(), true, 100),
            Some(vec!["d9".to_string()])
        );
        assert_eq!(
            candidates(clustered(), false, 100),
            Some(vec!["d0".to_string()])
        );
        // Files that each hold the whole range may each hold them.
        let spread: Vec<_> = (0..4)
            .map(|n| file(&format!("s{n}"), (0, 100), 0))
            .collect();
        assert_eq!(
            candidates(spread, true, 100).map(|files| files.len()),
            Some(4)
        );
        // So do all of them, if fewer rows than the top-N keeps.
        assert_eq!(candidates(clustered(), true, 20_000), None);
        // NULLs come first descending, but the bounds do not tell of them.
        let nulls = vec![file("a", (0, 10), 1), file("b", (10, 20), 0)];
        assert_eq!(candidates(nulls, true, 100), None);
        // A file that ends where the next starts may hold rows that tie with its first.
        let touching = vec![
            file("a", (0, 10), 0),
            file("b", (10, 20), 0),
            file("c", (0, 5), 0),
        ];
        assert_eq!(
            candidates(touching, true, 100),
            Some(vec!["a".to_string(), "b".to_string()])
        );
    }
}
