//! Common table expressions that a query reads more than once, computed once.
//!
//! A query that reads a common table expression (CTE) in several places is planned with a copy of
//! its body at each: each copy is optimized with the filters of its own reference, so two copies
//! that read different rows of the CTE are different plans, and each runs the scans and joins of
//! the body again. TPC-DS q75 totals the sales of every year by item, and compares the totals of
//! two years: two copies, each reading every channel's sales for its year. [`shared_subplans`]
//! computes copies once only when they are the same plan.
//!
//! As DuckDB materializes a CTE that a query reads more than once and that aggregates, a CTE whose
//! body ends in an aggregation, a deduplication or windows over one ([`worth_materializing`]) and
//! that the query reads at least twice is planned once, as the body of a [`MaterializedCte`], and
//! each reference reads its rows as a [`MaterializedCteScan`] ([`declare`]). Such a body holds its
//! groups in memory before it returns any row, so keeping its rows for the references costs
//! about as much memory as computing it once does.
//!
//! A scan is a leaf, so the filters of its reference stop above it. A pass of the rules that push
//! filters down takes them there, and [`revise`] then gives the body the filter that every
//! reference reads within, before the query is analyzed and optimized
//! ([`ReviseMaterializedCtes`], the first rule of a session's analyzer): the disjunction of the filters of the
//! references, and for each column, or set of columns, that every reference filters on, the
//! disjunction of those filters alone, which the optimizer can push down where the whole
//! disjunction cannot (below an aggregation that groups by the column, into the scans of a join
//! that it reads). Each reference keeps its own filter. TPC-DS q75 then reads the sales of the
//! two years once.
//!
//! [`revise`] puts the body back in place of the scans of a CTE that the query reads only once,
//! and of one whose references all read the same rows: its copies are the same plan, which
//! [`shared_subplans`] computes once where that is worth it, and which keeps the dynamic filters
//! that the joins above each copy hand its scans. So it does for one whose references filter on a
//! value that the body computes rather than on a column that it groups by: through the joins
//! between them, their copies may read far less than the body would (see [`revise`]).
//!
//! [`shared_subplans`]: https://github.com/contrastdata/lakeserve/blob/main/crates/lakeserve-execution/src/shared_subplans.rs

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, Result};
use datafusion::logical_expr::expr_rewriter::replace_col;
use datafusion::logical_expr::utils::{conjunction, disjunction, split_conjunction};
use datafusion::logical_expr::{
    Distinct, Expr, Filter, LogicalPlan, MaterializedCte, MaterializedCteId, MaterializedCtePlan,
};
use datafusion::optimizer::analyzer::{Analyzer, AnalyzerRule};
use datafusion::optimizer::push_down_filter::PushDownFilter;
use datafusion::optimizer::{Optimizer, OptimizerContext};

use crate::simplify_expressions::SimplifyExpressions;

/// Whether the body of a CTE that a query reads more than once is computed once: it ends, under
/// projections, filters, sorts, limits and windows, in an aggregation or a deduplication, or in a
/// union of such inputs. It refers to no column of an outer query.
pub fn worth_materializing(body: &LogicalPlan) -> bool {
    fn ends_in_groups(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::Aggregate(_) | LogicalPlan::Distinct(_) => true,
            LogicalPlan::Projection(projection) => ends_in_groups(&projection.input),
            LogicalPlan::Filter(filter) => ends_in_groups(&filter.input),
            LogicalPlan::SubqueryAlias(alias) => ends_in_groups(&alias.input),
            LogicalPlan::Sort(sort) => ends_in_groups(&sort.input),
            LogicalPlan::Limit(limit) => ends_in_groups(&limit.input),
            LogicalPlan::Window(window) => ends_in_groups(&window.input),
            LogicalPlan::Repartition(repartition) => ends_in_groups(&repartition.input),
            LogicalPlan::Union(union) => {
                !union.inputs.is_empty() && union.inputs.iter().all(|input| ends_in_groups(input))
            }
            _ => false,
        }
    }
    ends_in_groups(body) && body.all_out_ref_exprs().is_empty()
}

/// `plan`, the query that declared the CTE `id` with `body` and reads it with scans of `id`: with
/// its scans reading the rows of one computation of `body` if it has two or more, and otherwise
/// with `body` in place of its scan.
pub fn declare(
    plan: LogicalPlan,
    id: MaterializedCteId,
    name: &str,
    body: Arc<LogicalPlan>,
) -> Result<LogicalPlan> {
    match count_scans(&plan, id)? {
        0 => Ok(plan),
        1 => inline(plan, id, &body),
        _ => Ok(LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
            MaterializedCte::try_new(id, name, body, Arc::new(plan))?,
        ))),
    }
}

/// Whether `plan` declares a CTE that it computes once, in its subqueries included.
pub fn declares_ctes(plan: &LogicalPlan) -> Result<bool> {
    let mut declares = false;
    plan.apply_with_subqueries(|node| {
        declares = matches!(
            node,
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_))
        );
        Ok(match declares {
            true => TreeNodeRecursion::Stop,
            false => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(declares)
}

/// The scans of the CTE `id` in `plan`, its subqueries included.
fn count_scans(plan: &LogicalPlan, id: MaterializedCteId) -> Result<usize> {
    let mut count = 0;
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) = node
            && scan.id == id
        {
            count += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(count)
}

/// `plan` with `body` in place of each scan of the CTE `id`. A scan has the schema of the body.
fn inline(
    plan: LogicalPlan,
    id: MaterializedCteId,
    body: &Arc<LogicalPlan>,
) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) if scan.id == id => {
            Ok(Transformed::yes(body.as_ref().clone()))
        }
        node => Ok(Transformed::no(node)),
    })
    .map(|t| t.data)
}

/// What the references to one CTE read in an optimized plan.
#[derive(Default)]
struct Reads {
    /// The conjuncts of the filter directly above each scan that has one, on the scan's columns.
    filtered: Vec<Vec<Expr>>,
    /// Whether a filter above a scan has a conjunct on a column that the scan does not return as
    /// it is.
    unmapped: bool,
    /// The scans.
    scans: usize,
    /// The columns of the body that it groups its rows by (see [`group_columns`]).
    groups: HashSet<Column>,
}

/// The CTE that `plan` reads the rows of a scan of as they are, through projections of its
/// columns and aliases, with the scan's column of each column of `plan` that is one.
fn scan_columns(plan: &LogicalPlan) -> Option<(MaterializedCteId, HashMap<Column, Column>)> {
    match plan {
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) => Some((
            scan.id,
            scan.schema
                .columns()
                .into_iter()
                .map(|column| (column.clone(), column))
                .collect(),
        )),
        LogicalPlan::Projection(projection) => {
            let (id, input) = scan_columns(&projection.input)?;
            let columns = projection
                .expr
                .iter()
                .zip(projection.schema.columns())
                .filter_map(|(expr, output)| match expr.clone().unalias() {
                    Expr::Column(column) => Some((output, input.get(&column)?.clone())),
                    _ => None,
                })
                .collect();
            Some((id, columns))
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let (id, input) = scan_columns(&alias.input)?;
            let columns = alias
                .schema
                .columns()
                .into_iter()
                .zip(alias.input.schema().columns())
                .filter_map(|(output, column)| Some((output, input.get(&column)?.clone())))
                .collect();
            Some((id, columns))
        }
        _ => None,
    }
}

/// What [`revise`] does with a CTE.
enum Revision {
    /// Put its body back in place of its scans.
    Inline,
    /// Compute it once, with this filter of the rows its references read.
    Filter(Expr),
}

/// `original`, a plan that [`declare`] planned CTEs of, revised by what the references to its CTEs
/// read in `optimized`, a plan that rules which push filters down made of it or of its analysis,
/// if that changes anything; the caller analyzes and optimizes the revision.
///
/// The body of a CTE that `optimized` reads only once, or whose references read the same rows
/// (the same filters, or none), is put back in place of its scans, as is that of one whose
/// references filter on a value that the body computes (see `revision`). Otherwise, if every
/// reference filters what it reads, the body gets the filter that every reference reads within
/// (see the module's documentation).
pub fn revise(original: &LogicalPlan, optimized: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    let mut reads = HashMap::<MaterializedCteId, Reads>::new();
    optimized.apply_with_subqueries(|node| {
        match node {
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) => {
                reads.entry(scan.id).or_default().scans += 1;
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                reads.entry(cte.id).or_default().groups = group_columns(&cte.cte);
            }
            LogicalPlan::Filter(filter) => {
                if let Some((id, columns)) = scan_columns(&filter.input) {
                    let read = reads.entry(id).or_default();
                    let renamed = columns.iter().collect();
                    let mut conjuncts = vec![];
                    for conjunct in split_conjunction(&filter.predicate) {
                        if conjunct
                            .column_refs()
                            .iter()
                            .all(|column| columns.contains_key(*column))
                        {
                            conjuncts.push(replace_col(conjunct.clone(), &renamed)?);
                        } else {
                            read.unmapped = true;
                        }
                    }
                    read.filtered.push(conjuncts);
                }
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let mut revisions = HashMap::new();
    original.apply_with_subqueries(|node| {
        if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = node {
            let revision = match reads.get(&cte.id) {
                None => Some(Revision::Inline),
                Some(reads) => revision(reads),
            };
            if let Some(revision) = revision {
                revisions.insert(cte.id, revision);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if revisions.is_empty() {
        return Ok(None);
    }
    // Bottom up: a CTE put back in place of its scans returns the plan in its scope, which may be
    // a CTE declared after it, and which a rewrite from the top would not revise.
    let revised = original
        .clone()
        .transform_up_with_subqueries(|node| match node {
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                match revisions.get(&cte.id) {
                    None => Ok(Transformed::no(LogicalPlan::MaterializedCte(
                        MaterializedCtePlan::Cte(cte),
                    ))),
                    Some(Revision::Inline) => {
                        let continuation = Arc::unwrap_or_clone(cte.continuation);
                        Ok(Transformed::yes(inline(continuation, cte.id, &cte.cte)?))
                    }
                    Some(Revision::Filter(predicate)) => {
                        let body = LogicalPlan::Filter(Filter::try_new(
                            predicate.clone(),
                            Arc::clone(&cte.cte),
                        )?);
                        Ok(Transformed::yes(LogicalPlan::MaterializedCte(
                            MaterializedCtePlan::Cte(MaterializedCte {
                                cte: Arc::new(body),
                                ..cte
                            }),
                        )))
                    }
                }
            }
            node => Ok(Transformed::no(node)),
        })?;
    Ok(Some(revised.data))
}

/// The analyzer rule that revises the CTEs that a plan computes once ([`revise`]), first among
/// the rules of a session's analyzer, so that every plan the session optimizes is revised, however
/// it is planned. It analyzes a copy of the plan with `rules`, the rules that follow it, and takes
/// the filters of the copy to the scans of its CTEs with the rules that simplify and push down
/// filters. The rules that follow analyze the revision: a body put back in place of its scans is
/// analyzed in each place, as in a plan that never declared it.
#[derive(Debug)]
pub struct ReviseMaterializedCtes {
    rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
}

impl ReviseMaterializedCtes {
    /// The name of the rule, by which a session's analyzer is known to hold it.
    pub const NAME: &str = "materialized_ctes";

    /// The rule before the analyzer rules `rules`.
    pub fn new(rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>) -> Self {
        Self { rules }
    }
}

impl AnalyzerRule for ReviseMaterializedCtes {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        if !declares_ctes(&plan)? {
            return Ok(plan);
        }
        let analyzed = Analyzer::with_rules(self.rules.clone()).execute_and_check(
            plan.clone(),
            config,
            |_, _| {},
        )?;
        // One pass: the filter pushdown takes each filter as far down as it goes as it descends,
        // and a second pass would only find the plan unchanged.
        let probe_config =
            OptimizerContext::new_with_config_options(Arc::new(config.clone())).with_max_passes(1);
        let probe = Optimizer::with_rules(vec![
            Arc::new(SimplifyExpressions::default()),
            Arc::new(PushDownFilter::new()),
        ])
        .optimize(analyzed, &probe_config, |_, _| {})?;
        Ok(revise(&plan, &probe)?.unwrap_or(plan))
    }
}

/// What to do with a CTE whose references read `reads`, if anything.
///
/// A body computed once reads what any of its references read, without what each reference
/// selects of its rows by the joins above it: the joins hand the scans of a copy of the body the
/// keys their other side has (dynamic filters), which the body has none of when it runs, before
/// them. A reference that filters on a value that the body computes, such as a total, rather than
/// on a column that the body groups by, may select few of its groups, and through a join on them
/// the other references too: TPC-DS q4 compares the totals of the customers whose total of a
/// year is positive, six references that leave each other few customers to total. Their copies
/// then read less than the body would, and are kept. A filter on the columns that the body groups
/// by goes into the body, below its aggregation, as the disjunction of the references' filters.
fn revision(reads: &Reads) -> Option<Revision> {
    if reads.scans < 2 {
        return Some(Revision::Inline);
    }
    let unfiltered = reads.scans - reads.filtered.len();
    let same = match reads.filtered.split_first() {
        None => true,
        Some((first, rest)) => {
            unfiltered == 0 && rest.iter().all(|read| same_conjuncts(first, read))
        }
    };
    if same {
        return Some(Revision::Inline);
    }
    let on_groups = !reads.unmapped
        && reads.filtered.iter().flatten().all(|conjunct| {
            conjunct
                .column_refs()
                .iter()
                .all(|column| reads.groups.contains(*column))
        });
    if !on_groups {
        return Some(Revision::Inline);
    }
    if unfiltered > 0 {
        return None;
    }
    within(&reads.filtered).map(Revision::Filter)
}

/// The output columns of `body` that hold a value of the columns it groups its rows by, through
/// projections of them, filters, sorts and windows that partition by them, and in each input of
/// a union, or a constant: a filter on them alone filters the input of the aggregation.
fn group_columns(body: &LogicalPlan) -> HashSet<Column> {
    let input_groups = |input: &LogicalPlan| group_columns(input);
    match body {
        LogicalPlan::Aggregate(aggregate) => aggregate
            .schema
            .columns()
            .into_iter()
            .take(aggregate.group_expr.len())
            .collect(),
        LogicalPlan::Distinct(Distinct::All(_)) => body.schema().columns().into_iter().collect(),
        LogicalPlan::SubqueryAlias(alias) => {
            let groups = input_groups(&alias.input);
            alias
                .schema
                .columns()
                .into_iter()
                .zip(alias.input.schema().columns())
                .filter(|(_, column)| groups.contains(column))
                .map(|(output, _)| output)
                .collect()
        }
        LogicalPlan::Projection(projection) => {
            let groups = input_groups(&projection.input);
            projection
                .expr
                .iter()
                .zip(projection.schema.columns())
                .filter(|(expr, _)| {
                    !expr.is_volatile()
                        && expr
                            .column_refs()
                            .iter()
                            .all(|column| groups.contains(*column))
                })
                .map(|(_, output)| output)
                .collect()
        }
        LogicalPlan::Filter(filter) => input_groups(&filter.input),
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => input_groups(&sort.input),
        LogicalPlan::Repartition(repartition) => input_groups(&repartition.input),
        LogicalPlan::Window(window) => {
            let mut groups = input_groups(&window.input);
            for expr in &window.window_expr {
                let partitions = match expr.clone().unalias() {
                    Expr::WindowFunction(function) => function
                        .params
                        .partition_by
                        .iter()
                        .flat_map(|e| e.column_refs().into_iter().cloned())
                        .collect::<HashSet<_>>(),
                    _ => HashSet::new(),
                };
                groups.retain(|column| partitions.contains(column));
            }
            groups
        }
        LogicalPlan::Union(union) => {
            let inputs = union
                .inputs
                .iter()
                .map(|input| input_groups(input))
                .collect::<Vec<_>>();
            union
                .schema
                .columns()
                .into_iter()
                .enumerate()
                .filter(|(i, _)| {
                    union.inputs.iter().zip(&inputs).all(|(input, groups)| {
                        input
                            .schema()
                            .columns()
                            .get(*i)
                            .is_some_and(|column| groups.contains(column))
                    })
                })
                .map(|(_, column)| column)
                .collect()
        }
        _ => HashSet::new(),
    }
}

fn same_conjuncts(a: &[Expr], b: &[Expr]) -> bool {
    a.len() == b.len() && a.iter().all(|e| b.contains(e)) && b.iter().all(|e| a.contains(e))
}

/// The filter that each of `reads`, the conjuncts of the filters of the references to a CTE,
/// reads within: the disjunction of the reads, and for each set of columns that a conjunct of
/// the first read filters on and that every read has conjuncts on, the disjunction of the reads'
/// conjuncts on those columns. Only deterministic conjuncts without subqueries count, which makes
/// a read wider, not narrower. `None` if a read has none.
pub(super) fn within(reads: &[Vec<Expr>]) -> Option<Expr> {
    let reads = reads
        .iter()
        .map(|read| {
            read.iter()
                .filter(|conjunct| usable(conjunct))
                .map(|conjunct| (columns(conjunct), conjunct))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    if reads.iter().any(Vec::is_empty) {
        return None;
    }
    let mut parts = vec![];
    let mut seen = vec![];
    for (set, _) in reads.first()? {
        if set.is_empty() || seen.contains(set) {
            continue;
        }
        seen.push(set.clone());
        let on_set = reads
            .iter()
            .map(|read| {
                conjunction(
                    read.iter()
                        .filter(|(columns, _)| columns.is_subset(set))
                        .map(|(_, conjunct)| (*conjunct).clone()),
                )
            })
            .collect::<Option<Vec<_>>>();
        if let Some(on_set) = on_set {
            parts.push(any_of(on_set)?);
        }
    }
    let whole = reads
        .iter()
        .map(|read| conjunction(read.iter().map(|(_, conjunct)| (*conjunct).clone())))
        .collect::<Option<Vec<_>>>()?;
    let whole = any_of(whole)?;
    if !parts.contains(&whole) {
        parts.push(whole);
    }
    conjunction(parts)
}

/// The disjunction of `exprs`, each once.
fn any_of(exprs: Vec<Expr>) -> Option<Expr> {
    let mut distinct: Vec<Expr> = Vec::with_capacity(exprs.len());
    for expr in exprs {
        if !distinct.contains(&expr) {
            distinct.push(expr);
        }
    }
    disjunction(distinct)
}

/// Whether a conjunct of a reference's filter may go into the filter of the body: it returns the
/// same value whenever it is evaluated and reads no other plan.
fn usable(conjunct: &Expr) -> bool {
    !conjunct.is_volatile()
        && !conjunct
            .exists(|e| {
                Ok(matches!(
                    e,
                    Expr::ScalarSubquery(_)
                        | Expr::InSubquery(_)
                        | Expr::Exists(_)
                        | Expr::SetComparison(_)
                        | Expr::OuterReferenceColumn(..)
                ))
            })
            .unwrap_or(true)
}

/// The columns that `expr` reads.
fn columns(expr: &Expr) -> BTreeSet<Column> {
    expr.column_refs().into_iter().cloned().collect()
}

#[cfg(test)]
mod tests;
