//! The keys of what the history keeps: a scan of an Iceberg table with its filters, and a set
//! of such scans joined on equalities of their columns.
//!
//! A key names what a plan computes, not how: the scans of a join and the classes of columns
//! its equalities make equal, in an order of their own, so that every order of the same joins
//! has the same key, and an equality implied by others adds nothing to it. Planning builds the
//! keys of the sets of relations it considers from its query graph; the history builds those of
//! the joins a query ran from its plan; both through [`join_key`].
//!
//! A scan's key holds its table but not its snapshot: what one snapshot showed can serve a scan
//! of a later one of about as many rows (see the store).

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::split_conjunction;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};

use crate::history::observe::KeyContext;
use crate::scan::{ScanTable, scan_table};

/// The key of a scan or of a set of scans joined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct JoinKey(pub u64);

/// A column of a scan: the scan's key and the column's name in the table.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ColumnRef {
    pub scan: JoinKey,
    pub column: Arc<str>,
}

/// A plan that is a scan of an Iceberg snapshot below operators that keep its rows: what it
/// reads, and which of the table's columns each of its output columns is.
#[derive(Debug, Clone)]
pub struct ScanDescription {
    pub key: JoinKey,
    pub table: ScanTable,
    /// The table column of each output column, by index; `None` for one computed above it.
    pub columns: Vec<Option<Arc<str>>>,
}

impl ScanDescription {
    /// The output column `index` as a column of the table, if it is one.
    pub fn column(&self, index: usize) -> Option<ColumnRef> {
        let column = self.columns.get(index)?.as_ref()?;
        Some(ColumnRef {
            scan: self.key,
            column: Arc::clone(column),
        })
    }
}

/// The conditions of joins: equalities of columns, and the other conjuncts as text over the
/// columns of the scans (see [`Conditions::add`]).
#[derive(Debug, Clone, Default)]
pub struct Conditions {
    pub equalities: Vec<(ColumnRef, ColumnRef)>,
    pub residuals: Vec<String>,
}

impl Conditions {
    /// Adds the conjuncts of `condition`, whose columns `column` names as scan columns: an
    /// equality of two columns as an equality, any other conjunct as its text with each column
    /// written as its scan's key and name. `None` if a column is not a scan's.
    pub fn add(
        &mut self,
        condition: &Arc<dyn PhysicalExpr>,
        column: impl Fn(&Column) -> Option<ColumnRef>,
    ) -> Option<()> {
        self.add_in(condition, column, None)
    }

    /// [`Self::add`], with what the plan's keys see beyond it (see [`KeyContext`]).
    pub(crate) fn add_in(
        &mut self,
        condition: &Arc<dyn PhysicalExpr>,
        column: impl Fn(&Column) -> Option<ColumnRef>,
        context: Option<&dyn KeyContext>,
    ) -> Option<()> {
        for conjunct in split_conjunction(condition) {
            if let Some(binary) = conjunct.downcast_ref::<BinaryExpr>()
                && binary.op() == &Operator::Eq
                && let (Some(left), Some(right)) = (
                    binary.left().downcast_ref::<Column>(),
                    binary.right().downcast_ref::<Column>(),
                )
            {
                self.equalities.push((column(left)?, column(right)?));
                continue;
            }
            self.residuals.push(render_in(conjunct, &column, context)?);
        }
        Some(())
    }

    pub fn extend(&mut self, other: Conditions) {
        self.equalities.extend(other.equalities);
        self.residuals.extend(other.residuals);
    }
}

/// `expr` as text with each column written as the scan column `column` says it is, by the scan's
/// key and the column's name; `None` if a column is not a scan's.
pub fn render(
    expr: &Arc<dyn PhysicalExpr>,
    column: &impl Fn(&Column) -> Option<ColumnRef>,
) -> Option<String> {
    render_in(expr, column, None)
}

/// [`render`], with what the plan's keys see beyond it (see [`KeyContext`]).
pub(crate) fn render_in(
    expr: &Arc<dyn PhysicalExpr>,
    column: &impl Fn(&Column) -> Option<ColumnRef>,
    context: Option<&dyn KeyContext>,
) -> Option<String> {
    let mut valid = true;
    let rewritten = Arc::clone(expr)
        .transform_up(|expr| {
            Ok(match expr.downcast_ref::<Column>().map(column) {
                Some(Some(c)) => Transformed::yes(Arc::new(Column::new(
                    &format!("{:x}.{}", c.scan.0, c.column),
                    0,
                )) as Arc<dyn PhysicalExpr>),
                Some(None) => {
                    valid = false;
                    Transformed::no(expr)
                }
                None => Transformed::no(expr),
            })
        })
        .ok()?
        .data;
    valid.then(|| text(&rewritten, context))
}

/// `expr` as the text of a key: without the column indexes, which projections change, and with
/// each scalar subquery written by its place in the query rather than its value. Planning sees a
/// subquery before it has run and the history after, so a key that held the value would never
/// be found: the place is the same in both, and the rest of the key, the relation the condition
/// filters, tells one query's subquery from another's. A worker reads the value as a literal,
/// which `context` tells from others (see [`KeyContext::subquery`]).
fn text(expr: &Arc<dyn PhysicalExpr>, context: Option<&dyn KeyContext>) -> String {
    let stable = Arc::clone(expr)
        .transform_up(|expr| {
            let index = match expr.downcast_ref::<ScalarSubqueryExpr>() {
                Some(subquery) => Some(subquery.index().as_usize()),
                None => context.and_then(|context| context.subquery(&expr)),
            };
            Ok(match index {
                Some(index) => Transformed::yes(Arc::new(Column::new(
                    &format!("scalar_subquery#{index}"),
                    0,
                )) as Arc<dyn PhysicalExpr>),
                None => Transformed::no(expr),
            })
        })
        .map(|transformed| transformed.data)
        .unwrap_or_else(|_| Arc::clone(expr));
    without_column_indexes(&stable.to_string())
}

/// The key of the scans `scans` joined on `conditions`; a single scan with none is the scan
/// itself.
pub fn join_key(scans: &[JoinKey], conditions: &Conditions) -> JoinKey {
    let mut scans = scans.to_vec();
    scans.sort_unstable();
    if scans.len() == 1 && conditions.equalities.is_empty() && conditions.residuals.is_empty() {
        return scans[0];
    }
    let mut residuals = conditions.residuals.clone();
    residuals.sort_unstable();
    residuals.dedup();
    let mut hasher = DefaultHasher::new();
    "join".hash(&mut hasher);
    scans.hash(&mut hasher);
    equivalence_classes(&conditions.equalities).hash(&mut hasher);
    residuals.hash(&mut hasher);
    JoinKey(hasher.finish())
}

/// The classes of columns that `equalities` make equal, each sorted, in order.
fn equivalence_classes(equalities: &[(ColumnRef, ColumnRef)]) -> Vec<Vec<ColumnRef>> {
    let mut index = BTreeMap::<&ColumnRef, usize>::new();
    for (left, right) in equalities {
        for column in [left, right] {
            let next = index.len();
            index.entry(column).or_insert(next);
        }
    }
    let mut parent = (0..index.len()).collect::<Vec<_>>();
    fn root(parent: &mut [usize], mut i: usize) -> usize {
        while parent[i] != i {
            parent[i] = parent[parent[i]];
            i = parent[i];
        }
        i
    }
    for (left, right) in equalities {
        let (l, r) = (
            root(&mut parent, index[left]),
            root(&mut parent, index[right]),
        );
        if l != r {
            parent[l.max(r)] = l.min(r);
        }
    }
    let mut classes = BTreeMap::<usize, Vec<ColumnRef>>::new();
    for (column, i) in &index {
        let class = root(&mut parent, *i);
        classes.entry(class).or_default().push((*column).clone());
    }
    let mut classes = classes
        .into_values()
        .filter(|class| class.len() > 1)
        .collect::<Vec<_>>();
    for class in &mut classes {
        class.sort();
    }
    classes.sort();
    classes
}

/// `plan` as a scan of an Iceberg snapshot, if it is one: a scan of files of one table
/// version without a limit, below filters, projections and operators that move its rows without
/// changing them. Its key holds the table and the scan's filters, those above it and those it
/// applies itself alike, but no dynamic filter: those other operators hand it while they run.
pub fn describe_scan(plan: &dyn ExecutionPlan) -> Option<ScanDescription> {
    describe_scan_in(plan, None)
}

/// [`describe_scan`], with what the plan's keys see beyond it (see [`KeyContext`]).
pub(crate) fn describe_scan_in(
    plan: &dyn ExecutionPlan,
    context: Option<&dyn KeyContext>,
) -> Option<ScanDescription> {
    let mut conjuncts = vec![];
    // For each output column of `plan`, its index in the output of `node`.
    let mut columns = (0..plan.schema().fields().len())
        .map(Some)
        .collect::<Vec<_>>();
    let mut node = unwrapped(plan);
    loop {
        if let Some(scan) = node.downcast_ref::<DataSourceExec>() {
            let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
            if config.limit.is_some() {
                return None;
            }
            if let Some(predicate) = config.file_source().filter() {
                add_conjuncts(&predicate, &mut conjuncts, context);
            }
            let Some(table) = scan_table(config).cloned() else {
                log::trace!(
                    "history: a scan of {} files, {} with a table version, has no key",
                    config
                        .file_groups
                        .iter()
                        .map(|group| group.len())
                        .sum::<usize>(),
                    config
                        .file_groups
                        .iter()
                        .flat_map(|group| group.iter())
                        .filter(|file| file.extensions.get::<ScanTable>().is_some())
                        .count()
                );
                return None;
            };
            // A projection pushed into the scan names its output columns as it pleases: a column
            // is the table's column its expression reads, whatever its alias.
            let table_schema = config.file_source().table_schema().table_schema();
            let projection = config.file_source().projection();
            let schema = node.schema();
            let columns = columns
                .into_iter()
                .map(|index| {
                    let index = index?;
                    let name = match projection {
                        Some(projection) => {
                            let expr = &projection.iter().nth(index)?.expr;
                            let column = expr.downcast_ref::<Column>()?;
                            table_schema.fields().get(column.index())?.name().as_str()
                        }
                        None => schema.field(index).name().as_str(),
                    };
                    Some(Arc::from(name))
                })
                .collect();
            conjuncts.sort_unstable();
            conjuncts.dedup();
            let mut hasher = DefaultHasher::new();
            "scan".hash(&mut hasher);
            table.table.hash(&mut hasher);
            conjuncts.hash(&mut hasher);
            return Some(ScanDescription {
                key: JoinKey(hasher.finish()),
                table,
                columns,
            });
        }
        if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            let exprs = projection.expr();
            columns = columns
                .into_iter()
                .map(|index| {
                    let expr = &exprs.get(index?)?.expr;
                    expr.downcast_ref::<Column>().map(Column::index)
                })
                .collect();
            node = unwrapped(projection.input().as_ref());
            continue;
        }
        if let Some(filter) = node.downcast_ref::<FilterExec>() {
            add_conjuncts(filter.predicate(), &mut conjuncts, context);
            if let Some(projection) = filter.projection() {
                columns = columns
                    .into_iter()
                    .map(|index| projection.get(index?).copied())
                    .collect();
            }
            node = unwrapped(filter.input().as_ref());
            continue;
        }
        node = unwrapped(row_preserving_input(node)?);
    }
}

/// The operator that `plan` delegates to, if it wraps one, as tracing wraps each operator of a
/// plan that runs; else `plan`.
pub(crate) fn unwrapped(plan: &dyn ExecutionPlan) -> &dyn ExecutionPlan {
    let mut plan = plan;
    while let Some(inner) = plan.downcast_delegate() {
        plan = inner;
    }
    plan
}

/// The input of `plan` if it preserves row counts and logical column identities.
/// Dictionary endpoints only change the representation of a label. Neither
/// the numbering nor the change of physical type belongs in a history key.
pub(crate) fn row_preserving_input(plan: &dyn ExecutionPlan) -> Option<&dyn ExecutionPlan> {
    let plan = unwrapped(plan);
    if let Some(exec) = plan.downcast_ref::<RepartitionExec>() {
        return Some(exec.input().as_ref());
    }
    if let Some(exec) = plan.downcast_ref::<CoalescePartitionsExec>() {
        return exec.fetch().is_none().then(|| exec.input().as_ref());
    }
    if let Some(exec) = plan.downcast_ref::<CooperativeExec>() {
        return Some(exec.input().as_ref());
    }
    if let Some(exec) = plan.downcast_ref::<SortExec>() {
        return exec.fetch().is_none().then(|| exec.input().as_ref());
    }
    // Operators known by name only: their types are deprecated or private, or of a crate that
    // depends on this one, as the distributed runtime filter's build of a join's build side and
    // the join that runs a partitioned join with its partitions' rows shared out.
    if matches!(
        plan.name(),
        "BufferExec"
            | "CoalesceBatchesExec"
            | "RuntimeFilterBuildExec"
            | "StealJoinExec"
            | "DictionaryEncodeExec"
            | "DictionaryDecodeExec"
    ) && plan.fetch().is_none()
    {
        let children = plan.children();
        return (children.len() == 1).then(|| children[0].as_ref());
    }
    None
}

/// Adds the conjuncts of `predicate` that hold no dynamic filter to `conjuncts`, as text without
/// the column indexes, which projections of the scan change.
fn add_conjuncts(
    predicate: &Arc<dyn PhysicalExpr>,
    conjuncts: &mut Vec<String>,
    context: Option<&dyn KeyContext>,
) {
    for conjunct in split_conjunction(predicate) {
        if is_dynamic(conjunct) {
            continue;
        }
        let text = text(conjunct, context);
        if text != "true" {
            conjuncts.push(text);
        }
    }
}

/// Whether `expr` holds a dynamic filter.
fn is_dynamic(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut dynamic = false;
    let _ = expr.apply(|node| {
        if node.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() {
            dynamic = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    dynamic
}

/// `text` without the `@index` that follows each column name in a physical expression.
fn without_column_indexes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '@' && chars.peek().is_some_and(char::is_ascii_digit) {
            while chars.peek().is_some_and(char::is_ascii_digit) {
                chars.next();
            }
            continue;
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn column(scan: u64, column: &str) -> ColumnRef {
        ColumnRef {
            scan: JoinKey(scan),
            column: Arc::from(column),
        }
    }

    fn on(equalities: &[(ColumnRef, ColumnRef)]) -> Conditions {
        Conditions {
            equalities: equalities.to_vec(),
            residuals: vec![],
        }
    }

    #[test]
    fn join_order_and_implied_equalities_leave_the_key_unchanged() {
        let (a, b, c) = (column(1, "x"), column(2, "x"), column(3, "x"));
        let scans = [JoinKey(1), JoinKey(2), JoinKey(3)];
        let stated = join_key(
            &scans,
            &on(&[(a.clone(), b.clone()), (b.clone(), c.clone())]),
        );
        let reordered = join_key(
            &[JoinKey(3), JoinKey(1), JoinKey(2)],
            &on(&[(c.clone(), b.clone()), (a.clone(), c.clone())]),
        );
        let with_implied = join_key(
            &scans,
            &on(&[(a.clone(), b.clone()), (b.clone(), c.clone()), (a, c)]),
        );
        assert_eq!(stated, reordered);
        assert_eq!(stated, with_implied);
    }

    #[test]
    fn different_equalities_or_scans_change_the_key() {
        let scans = [JoinKey(1), JoinKey(2)];
        let on_x = join_key(&scans, &on(&[(column(1, "x"), column(2, "x"))]));
        let on_y = join_key(&scans, &on(&[(column(1, "y"), column(2, "x"))]));
        let other = join_key(
            &[JoinKey(1), JoinKey(4)],
            &on(&[(column(1, "x"), column(4, "x"))]),
        );
        let filtered = join_key(
            &scans,
            &Conditions {
                residuals: vec!["1.y > 2.y".to_string()],
                ..on(&[(column(1, "x"), column(2, "x"))])
            },
        );
        assert_ne!(on_x, on_y);
        assert_ne!(on_x, other);
        assert_ne!(on_x, filtered);
    }

    #[test]
    fn a_single_scan_is_its_own_key() {
        assert_eq!(join_key(&[JoinKey(7)], &Conditions::default()), JoinKey(7));
    }

    #[test]
    fn conditions_split_into_equalities_and_residual_text() {
        use datafusion::physical_expr::expressions::lit;

        let column_of = |c: &Column| {
            let (scan, name) = c.name().split_once('.')?;
            Some(ColumnRef {
                scan: JoinKey(scan.parse().ok()?),
                column: Arc::from(name),
            })
        };
        let a = Arc::new(Column::new("1.x", 3)) as Arc<dyn PhysicalExpr>;
        let b = Arc::new(Column::new("2.x", 0)) as Arc<dyn PhysicalExpr>;
        let condition: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::clone(&a),
                Operator::Eq,
                Arc::clone(&b),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(a, Operator::Gt, lit(5))),
        ));
        let mut conditions = Conditions::default();
        conditions.add(&condition, column_of).unwrap();
        assert_eq!(conditions.equalities.len(), 1);
        assert_eq!(conditions.residuals, vec!["1.x > 5"]);
        let unknown = Arc::new(Column::new("y", 0)) as Arc<dyn PhysicalExpr>;
        assert!(Conditions::default().add(&unknown, column_of).is_none());
    }

    #[test]
    fn column_indexes_are_left_out_of_filters() {
        assert_eq!(
            without_column_indexes("l_shipdate@10 > 1995-03-15 AND a@0 = b@12"),
            "l_shipdate > 1995-03-15 AND a = b"
        );
        assert_eq!(without_column_indexes("x = 'a@b'"), "x = 'a@b'");
    }

    #[test]
    fn a_scalar_subquery_is_keyed_the_same_before_and_after_it_runs() {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::physical_planning_context::{
            ScalarSubqueryResults, SubqueryIndex,
        };

        let results = ScalarSubqueryResults::new(2);
        let index = SubqueryIndex::new(1);
        let condition: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("x", 4)),
            Operator::Gt,
            Arc::new(ScalarSubqueryExpr::new(
                DataType::Int64,
                true,
                index,
                results.clone(),
            )),
        ));
        let planned = text(&condition, None);
        assert_eq!(planned, "x > scalar_subquery#1");
        results.set(index, ScalarValue::Int64(Some(7))).unwrap();
        assert_eq!(text(&condition, None), planned);
    }
}
