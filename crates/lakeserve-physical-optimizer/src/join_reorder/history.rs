//! What the join reorder takes from the history of row counts: for each set of relations it
//! considers, the rows that earlier queries observed when they joined the same scans on the same
//! columns, in whatever order (see `lakeserve_common_datafusion::history`).

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::{JoinType, NullEquality};
use lakeserve_common_datafusion::history::{
    CardinalityHistory, Conditions, Description, Feedback, JoinKey, describe, join_key,
};
use lakeserve_common_datafusion::scan::ScanTable;

use crate::join_reorder::graph::{JoinEdge, QueryGraph};
use crate::join_reorder::join_set::{JoinSet, JoinSetMap, JoinSetSet};

/// The keys of a query graph's relations and edges, and what the history knows of its sets.
pub(crate) struct HistoryLookup {
    history: Arc<CardinalityHistory>,
    /// Each relation as a leaf the history keys (a scan, an aggregation, a filter), by relation
    /// id; `None` if it is not one.
    scans: Vec<Option<Description>>,
    /// The conditions of each edge over scan columns, by edge index; `None` if the edge is not
    /// an inner join or a condition refers to a column that is not a scan's.
    edges: Vec<Option<Conditions>>,
    feedback: JoinSetMap<Option<Feedback>>,
    /// Whether `feedback` holds every set of two or more relations the history knows, found
    /// before planning from the joins it holds of the graph's leaves.
    complete: bool,
    /// The same leaf key names several relations in the graph.
    pub(super) repeated_scans: bool,
}

impl HistoryLookup {
    pub(crate) fn new(history: Arc<CardinalityHistory>, graph: &QueryGraph) -> Self {
        let scans = graph
            .relations
            .iter()
            .map(|relation| describe(relation.plan.as_ref()).filter(|d| d.leaf().is_some()))
            .collect::<Vec<_>>();
        let edges = graph
            .edges
            .iter()
            .map(|edge| edge_conditions(edge, &scans))
            .collect();
        let mut lookup = Self {
            history,
            scans,
            edges,
            feedback: JoinSetMap::default(),
            complete: false,
            repeated_scans: false,
        };
        lookup.find_joins(graph);
        lookup
    }

    /// Finds the sets of the graph whose joins the history holds, from the joins it holds of
    /// the graph's leaves, so that planning looks up no other set. A join is a set's if it
    /// joins the set's leaves on the conditions the graph joins them on, as its key tells.
    /// If several relations read the same leaf, try every matching set. The join conditions
    /// distinguish, for example, a date joined on the sale date from one joined on the ship date.
    fn find_joins(&mut self, graph: &QueryGraph) {
        let mut relations = HashMap::<JoinKey, JoinSet>::new();
        for (relation, scan) in self.scans.iter().enumerate() {
            if let Some(leaf) = scan.as_ref().and_then(|scan| scan.leaf()) {
                let Ok(singleton) = JoinSet::new_singleton(relation) else {
                    return;
                };
                let scans = relations.entry(leaf.key).or_default();
                self.repeated_scans |= !scans.is_empty();
                *scans |= singleton;
            }
        }
        let leaves = relations.keys().copied().collect::<Vec<_>>();
        for (key, joined) in self.history.joins_of(&leaves) {
            let Some(sets) = matching_sets(&joined, &relations) else {
                // Too many possible matches. Keep looking up sets during enumeration and
                // never memoize a join order from a partial list of observations.
                return;
            };
            for set in sets {
                if let Some((set_key, tables)) = self.key(set, graph)
                    && set_key == key
                {
                    let feedback = self.history.lookup(key, &tables);
                    self.feedback.insert(set, feedback);
                }
            }
        }
        self.complete = true;
    }

    /// The sets of two or more relations whose rows the history knows, if it found them all
    /// before planning.
    pub(crate) fn observed_joins(&self) -> Option<Vec<(JoinSet, Feedback)>> {
        self.complete.then(|| {
            self.feedback
                .iter()
                .filter(|(set, _)| set.cardinality() >= 2)
                .filter_map(|(set, feedback)| feedback.map(|feedback| (*set, feedback)))
                .collect()
        })
    }

    /// Whether any relation is a scan the history may know, so that looking sets up may help.
    pub(crate) fn knows_scans(&self) -> bool {
        self.scans.iter().any(Option::is_some)
    }

    /// How many relations are scans the history may know.
    pub(crate) fn scan_count(&self) -> usize {
        self.scans.iter().filter(|scan| scan.is_some()).count()
    }

    /// What the history knows of the rows of `set` joined.
    pub(crate) fn feedback(&mut self, set: JoinSet, graph: &QueryGraph) -> Option<Feedback> {
        if let Some(feedback) = self.feedback.get(&set) {
            return *feedback;
        }
        if self.complete && set.cardinality() >= 2 {
            return None;
        }
        let feedback = self.look_up(set, graph);
        self.feedback.insert(set, feedback);
        feedback
    }

    /// `estimate` of the rows of `set` corrected by what the history knows.
    pub(crate) fn adjust(&mut self, set: JoinSet, graph: &QueryGraph, estimate: f64) -> f64 {
        match self.feedback(set, graph) {
            Some(feedback) => feedback.apply(estimate),
            None => estimate,
        }
    }

    fn look_up(&self, set: JoinSet, graph: &QueryGraph) -> Option<Feedback> {
        let (key, tables) = self.key(set, graph)?;
        self.history.lookup(key, &tables)
    }

    /// The key of `set` and the table versions it reads, if it has one.
    fn key(&self, set: JoinSet, graph: &QueryGraph) -> Option<(JoinKey, Vec<ScanTable>)> {
        let mut keys = vec![];
        let mut tables: Vec<ScanTable> = vec![];
        for relation in set.iter() {
            let leaf = self.scans.get(relation)?.as_ref()?.leaf()?;
            keys.push(leaf.key);
            for table in &leaf.tables {
                if !tables.contains(table) {
                    tables.push(table.clone());
                }
            }
        }
        let mut conditions = Conditions::default();
        for (index, edge) in graph.edges.iter().enumerate() {
            if edge.join_set.is_subset(&set) {
                conditions.extend(self.edges.get(index)?.as_ref()?.clone());
            }
        }
        Some((join_key(&keys, &conditions), tables))
    }
}

/// The sets with exactly the sorted leaf keys of an observed join. A leaf used as often
/// as it occurs in the graph fixes all its relations. Only a subset needs a choice.
fn matching_sets(
    joined: &[JoinKey],
    relations: &HashMap<JoinKey, JoinSet>,
) -> Option<Vec<JoinSet>> {
    // Choosing k of n identical scans can cost more than planning the region itself.
    const MAX_CHOICES: usize = 64;
    let mut fixed = JoinSet::new();
    let mut choices = vec![JoinSet::new()];
    for group in joined.chunk_by(|a, b| a == b) {
        let scans = *relations.get(&group[0])?;
        let count = scans.cardinality() as usize;
        if group.len() > count {
            return Some(vec![]);
        }
        if group.len() == count {
            fixed |= scans;
            continue;
        }
        for _ in group {
            let mut next = JoinSetSet::default();
            for set in choices {
                for relation in scans - set {
                    next.insert(set | JoinSet::new_singleton(relation).ok()?);
                    if next.len() > MAX_CHOICES {
                        return None;
                    }
                }
            }
            choices = next.into_iter().collect();
        }
    }
    for set in &mut choices {
        *set |= fixed;
    }
    Some(choices)
}

/// The conditions of `edge` over the columns of the scans `scans`, which its condition names
/// `R{relation}.C{column}`.
fn edge_conditions(edge: &JoinEdge, scans: &[Option<Description>]) -> Option<Conditions> {
    if edge.join_type != JoinType::Inner || edge.null_equality != NullEquality::NullEqualsNothing {
        return None;
    }
    let mut conditions = Conditions::default();
    conditions.add(&edge.filter, |column| {
        let (relation, index) = column.name().strip_prefix('R')?.split_once(".C")?;
        let scan = scans.get(relation.parse::<usize>().ok()?)?.as_ref()?;
        scan.column(index.parse().ok()?)
    })?;
    Some(conditions)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{JoinType, NullEquality, ScalarValue};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::TaskContext;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion::physical_plan::execution_plan::reset_plan_states;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr, collect};
    use lakeserve_common_datafusion::history::{
        CardinalityHistory, Feedback, HistoryOptions, Observation, observe,
    };
    use lakeserve_common_datafusion::scan::ScanTable;

    use super::*;
    use crate::join_reorder::JoinReorderOptions;
    use crate::join_reorder::builder::GraphBuilder;
    use crate::join_reorder::enumerator::PlanEnumerator;
    use crate::statistics_registry_with_history;

    /// A column of a test table: its name, and its value in each row.
    type Values<'a> = (&'a str, fn(i64) -> i64);

    /// Rows of the fact table: `k1` takes 100 values, `k2` 10.
    const FACT_ROWS: i64 = 2_000;

    pub(super) struct Tables {
        pub(super) context: Arc<TaskContext>,
        url: ObjectStoreUrl,
        store: Arc<InMemory>,
    }

    impl Tables {
        pub(super) fn new() -> Self {
            let url = ObjectStoreUrl::parse("memory://").unwrap();
            let store = Arc::new(InMemory::new());
            let context = Arc::new(TaskContext::default());
            context
                .runtime_env()
                .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
            Self {
                context,
                url,
                store,
            }
        }

        /// A scan of table `name` at `snapshot` of `rows` rows, with columns `columns`, each
        /// named and with its values by row.
        pub(super) async fn scan(
            &self,
            name: &str,
            snapshot: i64,
            rows: i64,
            columns: &[Values<'_>],
        ) -> Arc<dyn ExecutionPlan> {
            let batch = RecordBatch::try_from_iter(columns.iter().map(|(column, values)| {
                let array: ArrayRef =
                    Arc::new(Int64Array::from_iter_values((0..rows).map(*values)));
                (*column, array)
            }))
            .unwrap();
            let mut bytes = vec![];
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let path = format!("{name}-{snapshot}.parquet");
            let size = bytes.len() as u64;
            self.store
                .put(&Path::from(path.as_str()), bytes.into())
                .await
                .unwrap();
            let mut file = PartitionedFile::new(path, size);
            file.extensions.insert(ScanTable {
                table: Arc::from(name),
                snapshot,
                rows: Some(rows as u64),
            });
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|(column, _)| Field::new(*column, DataType::Int64, false))
                    .collect::<Vec<_>>(),
            ));
            let config =
                FileScanConfigBuilder::new(self.url.clone(), Arc::new(ParquetSource::new(schema)))
                    .with_file_groups(vec![FileGroup::new(vec![file])])
                    .build();
            DataSourceExec::from_data_source(config)
        }
    }

    fn column(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(name, plan.schema().index_of(name).unwrap()))
    }

    pub(super) fn join(
        build: Arc<dyn ExecutionPlan>,
        probe: Arc<dyn ExecutionPlan>,
        on: (&str, &str),
    ) -> Arc<dyn ExecutionPlan> {
        let on = vec![(column(&build, on.0), column(&probe, on.1))];
        Arc::new(
            HashJoinExec::try_new(
                build,
                probe,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    pub(super) fn below(
        plan: Arc<dyn ExecutionPlan>,
        column_name: &str,
        value: i64,
    ) -> Arc<dyn ExecutionPlan> {
        let predicate = Arc::new(BinaryExpr::new(
            column(&plan, column_name),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int64(Some(value)))),
        ));
        Arc::new(FilterExec::try_new(predicate, plan).unwrap())
    }

    pub(super) fn history() -> Arc<CardinalityHistory> {
        history_with_margin(0.0)
    }

    fn history_with_margin(switch_margin: f64) -> Arc<CardinalityHistory> {
        Arc::new(CardinalityHistory::new(HistoryOptions {
            size_limit: 1 << 20,
            max_drift: 0.2,
            switch_margin,
            join_reorder: true,
            validate_plans: false,
        }))
    }

    /// The fact table joined to two dimensions, at `snapshot` of the fact table: `d1` filtered to
    /// 5 of its 100 keys, built first, then `d2`.
    pub(super) async fn star(
        tables: &Tables,
        snapshot: i64,
        fact_rows: i64,
    ) -> Arc<dyn ExecutionPlan> {
        let f = tables
            .scan(
                "f",
                snapshot,
                fact_rows,
                &[("k1", |i| i % 100), ("k2", |i| i % 10)],
            )
            .await;
        let d1 = below(tables.scan("d1", 1, 100, &[("a", |i| i)]).await, "a", 5);
        let d2 = tables.scan("d2", 1, 10, &[("b", |i| i)]).await;
        let lower = join(d1, f, ("a", "k1"));
        join(d2, lower, ("b", "k2"))
    }

    fn rows_of(observations: &[Observation], exact: bool) -> Vec<u64> {
        let mut rows = observations
            .iter()
            .filter(|observation| observation.exact == exact)
            .map(|observation| observation.rows)
            .collect::<Vec<_>>();
        rows.sort_unstable();
        rows
    }

    #[tokio::test]
    async fn what_a_query_observes_serves_the_sets_planning_considers() {
        let tables = Tables::new();
        let plan = star(&tables, 1, FACT_ROWS).await;
        let output = collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        let joined = output.iter().map(RecordBatch::num_rows).sum::<usize>() as u64;
        // Five of the hundred keys of `k1`; every row matches `d2`.
        assert_eq!(joined, 100);
        let observations = observe(&plan);
        // The dimensions are build sides, read whole, and so is the root. The root's dynamic
        // filter on `k2` reaches the fact table's scan, and so its join with `d1`, but not `d1`.
        assert_eq!(rows_of(&observations, true), vec![5, 10, 100]);
        assert_eq!(rows_of(&observations, false), vec![100, 2_000]);
        let history = history();
        history.record(observations);

        // Planning a later query over the same snapshots finds its sets, in whatever order the
        // query graph holds them.
        let mut builder = GraphBuilder::new(JoinReorderOptions::default());
        let (graph, _) = builder.build(Arc::clone(&plan)).unwrap().unwrap();
        let mut lookup = HistoryLookup::new(Arc::clone(&history), &graph);
        let all = graph
            .relations
            .iter()
            .fold(JoinSet::new(), |set, relation| {
                set | JoinSet::new_singleton(relation.relation_id).unwrap()
            });
        assert_eq!(lookup.feedback(all, &graph), Some(Feedback::Exact(100.0)));
        let relation = |rows: f64| {
            graph
                .relations
                .iter()
                .position(|relation| lookup_rows(&history, relation.plan.as_ref()) == Some(rows))
                .unwrap()
        };
        // The fact table joined to `d1` was below a probe side: at least what it output.
        let (fact, d1) = (relation(2_000.0), relation(5.0));
        let pair = JoinSet::new_singleton(fact).unwrap() | JoinSet::new_singleton(d1).unwrap();
        assert_eq!(
            lookup.feedback(pair, &graph),
            Some(Feedback::AtLeast(100.0))
        );

        // The statistics registry gives the joins the rows observed too.
        let registry = statistics_registry_with_history(Some(Arc::clone(&history)));
        let statistics = StatisticsContext::new_with_registry(registry.clone())
            .compute(plan.as_ref(), &StatisticsArgs::new())
            .unwrap();
        assert_eq!(statistics.num_rows.get_value(), Some(&100));
    }

    #[tokio::test]
    async fn the_joins_found_before_planning_are_those_every_set_would_find() {
        let tables = Tables::new();
        let plan = star(&tables, 1, FACT_ROWS).await;
        collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        let history = history();
        history.record(observe(&plan));
        let mut builder = GraphBuilder::new(JoinReorderOptions::default());
        let (graph, _) = builder.build(Arc::clone(&plan)).unwrap().unwrap();
        check_observed_joins(&history, &graph, 2);
    }

    #[tokio::test]
    async fn the_comparison_order_is_reusable_with_the_same_scan_estimates() {
        use crate::join_reorder::JoinReorder;

        let tables = Tables::new();
        let plan = star(&tables, 23, FACT_ROWS).await;
        collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        // Force a comparison that costs the baseline using the observed estimates.
        let history = history_with_margin(1.25);
        history.record(observe(&plan));
        let (graph, _) = GraphBuilder::new(JoinReorderOptions::default())
            .build(plan)
            .unwrap()
            .unwrap();

        // Exercise both a completed enumeration and a search cut short before its first pair.
        for emit_threshold in [10_000, 0] {
            let options = JoinReorderOptions {
                history: Some(Arc::clone(&history)),
                emit_threshold,
                ..JoinReorderOptions::default()
            };
            let reorder = JoinReorder::new(options.clone());
            let search = || PlanEnumerator::new(graph.clone(), options.clone());
            let observed = search();
            assert!(observed.uses_history());
            let key = observed.memo_key().unwrap();
            let mut baseline = observed.without_observed_joins();
            let plain = baseline.memo_key().unwrap();
            assert_ne!(key, plain);
            assert_eq!(key.without_observed_joins(), plain);
            assert!(baseline.recall(plain).is_none());

            let (first, chosen) = reorder.solve_region(observed, Some(key), &options).unwrap();
            let mut restored = baseline.without_observed_joins();
            let cached = restored.recall(plain).unwrap();
            let standalone = reorder.enumerate_region(&mut baseline).unwrap();
            assert_eq!(cached.cost, standalone.cost);
            assert_eq!(
                PlanEnumerator::joins_of(&cached, &restored.dp_table),
                PlanEnumerator::joins_of(&standalone, &baseline.dp_table)
            );
            assert!(
                restored
                    .dp_table
                    .values()
                    .all(|plan| plan.statistics.is_none())
            );

            // Restoring the baseline to compare it again must give the same choice and cost.
            let (next, again) = reorder.solve_region(search(), Some(key), &options).unwrap();
            assert_eq!(chosen.cost, again.cost);
            assert_eq!(
                PlanEnumerator::joins_of(&chosen, &first.dp_table),
                PlanEnumerator::joins_of(&again, &next.dp_table)
            );

            // Feedback on scans is part of the graph even when feedback on joins is hidden.
            let mut changed = graph.clone();
            changed.relations[0].initial_cardinality += 1.0;
            let changed = PlanEnumerator::new(changed, options).memo_key().unwrap();
            assert_ne!(changed.without_observed_joins(), plain);
        }
    }

    #[tokio::test]
    async fn repeated_scans_are_matched_by_their_join_conditions_and_memoized() {
        let tables = Tables::new();
        let fact = tables
            .scan("fact", 1, 100, &[("sale", |i| i), ("ship", |i| i % 10)])
            .await;
        let dates = || async { tables.scan("dates", 1, 10, &[("day", |i| i)]).await };
        let lower = join(dates().await, fact, ("day", "sale"));
        let plan = join(dates().await, lower, ("day", "ship"));
        let history = history();
        let options = JoinReorderOptions {
            history: Some(Arc::clone(&history)),
            ..JoinReorderOptions::default()
        };
        let mut builder = GraphBuilder::new(options.clone());
        let (graph, _) = builder.build(Arc::clone(&plan)).unwrap().unwrap();
        let memo_key = || PlanEnumerator::new(graph.clone(), options.clone()).memo_key();
        let cold = memo_key().unwrap();
        let output = collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
        history.record(observe(&plan));

        // The join on sale and the full join were observed. The pair on ship was not.
        check_observed_joins(&history, &graph, 2);
        let warm = memo_key().unwrap();
        assert_ne!(warm, cold);
        assert_eq!(memo_key(), Some(warm));
        history.clear();
        assert_eq!(memo_key(), Some(cold));
    }

    #[test]
    fn repeated_leaves_choose_distinct_relations() {
        let key = JoinKey(1);
        let other = JoinKey(2);
        let relations = HashMap::from([
            (key, JoinSet::from_iter(0..3).unwrap()),
            (other, JoinSet::from_iter(3..5).unwrap()),
        ]);
        let sets = matching_sets(&[key, key, other], &relations).unwrap();
        assert_eq!(sets.len(), 6);
        assert!(sets.iter().all(|set| set.cardinality() == 3));
        assert!(matching_sets(&[key; 4], &relations).unwrap().is_empty());
    }

    #[tokio::test]
    async fn too_many_matches_keep_on_demand_lookup_and_skip_the_memo() {
        let tables = Tables::new();
        let copies = async |n| {
            let scan = || async { tables.scan("d", 1, 10, &[("day", |i| i)]).await };
            let mut plan = scan().await;
            for _ in 1..n {
                plan = join(scan().await, plan, ("day", "day"));
            }
            plan
        };
        let plan = copies(3).await;
        collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        let history = history();
        history.record(observe(&plan));
        // The observed triple matches 120 sets in the larger graph.
        let mut builder = GraphBuilder::new(JoinReorderOptions::default());
        let (graph, _) = builder.build(copies(10).await).unwrap().unwrap();
        let mut lookup = HistoryLookup::new(Arc::clone(&history), &graph);
        assert!(lookup.observed_joins().is_none());
        let triple = JoinSet::from_iter(0..3).unwrap();
        assert_eq!(lookup.feedback(triple, &graph), Some(Feedback::Exact(10.0)));
        let options = JoinReorderOptions {
            history: Some(history),
            ..JoinReorderOptions::default()
        };
        assert!(
            PlanEnumerator::new(graph, options.clone())
                .memo_key()
                .is_none()
        );
    }

    fn check_observed_joins(history: &Arc<CardinalityHistory>, graph: &QueryGraph, count: usize) {
        let lookup = HistoryLookup::new(Arc::clone(history), graph);
        let mut found = lookup.observed_joins().unwrap();
        found.sort_by_key(|(set, _)| set.bits());
        // Every set of two or more relations, looked up one by one.
        let mut looked_up = (1..(1u64 << graph.relations.len()))
            .filter_map(|bits| {
                let set = JoinSet::from_iter(
                    (0..graph.relations.len()).filter(|relation| bits & (1 << relation) != 0),
                )
                .unwrap();
                if set.cardinality() < 2 {
                    return None;
                }
                let (key, tables) = lookup.key(set, graph)?;
                history.lookup(key, &tables).map(|feedback| (set, feedback))
            })
            .collect::<Vec<_>>();
        looked_up.sort_by_key(|(set, _)| set.bits());
        assert_eq!(found.len(), count);
        assert_eq!(found, looked_up);
    }

    #[tokio::test]
    async fn a_graph_of_whose_joins_nothing_is_known_plans_without_the_history() {
        let tables = Tables::new();
        let plan = star(&tables, 1, FACT_ROWS).await;
        collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        // Only what the scans output.
        let history = history();
        history.record(
            observe(&plan)
                .into_iter()
                .filter(|observation| observation.leaves.len() == 1),
        );
        let mut builder = GraphBuilder::new(JoinReorderOptions::default());
        let (graph, _) = builder.build(Arc::clone(&plan)).unwrap().unwrap();
        assert_eq!(
            HistoryLookup::new(Arc::clone(&history), &graph).observed_joins(),
            Some(vec![])
        );
        let options = JoinReorderOptions {
            history: Some(history),
            ..JoinReorderOptions::default()
        };
        assert!(!PlanEnumerator::new(graph, options).uses_history());
    }

    fn lookup_rows(history: &CardinalityHistory, plan: &dyn ExecutionPlan) -> Option<f64> {
        let scan = lakeserve_common_datafusion::history::describe_scan(plan)?;
        match history.lookup(scan.key, &[scan.table])? {
            Feedback::Exact(rows) | Feedback::AtLeast(rows) => Some(rows),
        }
    }

    #[tokio::test]
    async fn a_later_snapshot_scales_what_an_earlier_one_showed() {
        let tables = Tables::new();
        let plan = star(&tables, 1, FACT_ROWS).await;
        collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        let history = history();
        history.record(observe(&plan));
        // A tenth more fact rows in a later snapshot: the join is expected a tenth larger.
        let grown = star(&tables, 2, FACT_ROWS * 11 / 10).await;
        let registry = statistics_registry_with_history(Some(Arc::clone(&history)));
        let statistics = StatisticsContext::new_with_registry(registry.clone())
            .compute(grown.as_ref(), &StatisticsArgs::new())
            .unwrap();
        assert_eq!(statistics.num_rows.get_value(), Some(&110));
        // Twice as many is past the drift: the estimate stands.
        let doubled = star(&tables, 3, FACT_ROWS * 2).await;
        let statistics = StatisticsContext::new_with_registry(registry.clone())
            .compute(doubled.as_ref(), &StatisticsArgs::new())
            .unwrap();
        assert_ne!(statistics.num_rows.get_value(), Some(&200));
    }

    #[tokio::test]
    async fn a_plan_that_has_not_run_teaches_nothing() {
        let tables = Tables::new();
        let plan = star(&tables, 1, FACT_ROWS).await;
        // Not run: no operator counted rows.
        assert!(observe(&plan).is_empty());
    }

    /// The rows observed of the scans of `copy` joined to `d`, each a scan of the same 100 rows,
    /// once the join has run; and of all the plan's operators.
    async fn observed_scans(
        tables: &Tables,
        d: Arc<dyn ExecutionPlan>,
        copy: Arc<dyn ExecutionPlan>,
    ) -> (Vec<u64>, Vec<u64>) {
        let plan = join(copy, d, ("a", "a"));
        collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        let observations = observe(&plan);
        let rows = |leaf: bool| {
            observations
                .iter()
                .filter(|observation| !leaf || observation.leaves.len() == 1)
                .map(|observation| observation.rows)
                .collect::<Vec<_>>()
        };
        (rows(true), rows(false))
    }

    #[tokio::test]
    async fn a_copy_that_counts_with_its_scan_is_not_observed() {
        let tables = Tables::new();
        // Two scans of their own count 100 rows each.
        let d = tables.scan("d", 1, 100, &[("a", |i| i)]).await;
        let other = tables.scan("d", 1, 100, &[("a", |i| i)]).await;
        let (scans, _) = observed_scans(&tables, d, other).await;
        assert_eq!(scans, vec![100, 100]);
        // A copy with state of its own, as the join reorder copies the scan of a dimension's
        // keys, keeps the scan's counters: each counts the 200 rows of both, which neither
        // output. Neither is observed; the join over them counts its own.
        let d = tables.scan("d", 1, 100, &[("a", |i| i)]).await;
        let copy = reset_plan_states(Arc::clone(&d)).unwrap();
        let (scans, all) = observed_scans(&tables, d, copy).await;
        assert!(scans.is_empty(), "{scans:?}");
        assert!(!all.contains(&200), "{all:?}");
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod reduction_tests {
    use std::sync::Arc;

    use datafusion::arrow::array::RecordBatch;
    use datafusion::common::Result;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::datasource::physical_plan::{
        FileScanConfig, FileScanConfigBuilder, ParquetSource,
    };
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{
        BinaryExpr, Column, DynamicFilterPhysicalExpr, lit,
    };
    use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, collect,
    };
    use lakeserve_common_datafusion::history::{Observation, observe};

    use super::tests::{Tables, star};

    fn sorted_on_b(plan: Arc<dyn ExecutionPlan>, fetch: Option<usize>) -> Arc<dyn ExecutionPlan> {
        let index = plan.schema().index_of("b").unwrap();
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new(
            "b", index,
        )))])
        .unwrap();
        Arc::new(SortExec::new(ordering, plan).with_fetch(fetch))
    }

    fn exact(observations: &[Observation]) -> Vec<u64> {
        let mut rows = observations
            .iter()
            .filter(|o| o.exact)
            .map(|o| o.rows)
            .collect::<Vec<_>>();
        rows.sort_unstable();
        rows
    }

    #[tokio::test]
    async fn a_limit_above_a_sort_leaves_what_the_sort_read_exact() {
        let tables = Tables::new();
        let plan = star(&tables, 1, 2_000).await;
        let limited: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(
            sorted_on_b(Arc::clone(&plan), None),
            0,
            Some(3),
        ));
        let output = collect(Arc::clone(&limited), Arc::clone(&tables.context))
            .await
            .unwrap();
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert_eq!(exact(&observe(&limited)), vec![5, 10, 100]);
    }

    /// A scan of 2,000 rows of `k1` whose predicate is a join's dynamic filter on `k1` that no
    /// node of the plan produces, as a producer stage of a distributed query reads it, and that
    /// filter.
    pub(super) async fn scan_reading_a_join_filter(
        tables: &Tables,
    ) -> (Arc<dyn ExecutionPlan>, Arc<DynamicFilterPhysicalExpr>) {
        let scan = tables.scan("f", 1, 2_000, &[("k1", |i| i % 100)]).await;
        let config = scan
            .downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap()
            .clone();
        let k1: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![k1], lit(true)));
        let source = config
            .file_source()
            .downcast_ref::<ParquetSource>()
            .unwrap()
            .clone()
            .with_predicate(Arc::clone(&filter) as _);
        let config = FileScanConfigBuilder::from(config)
            .with_source(Arc::new(source))
            .build();
        (DataSourceExec::from_data_source(config), filter)
    }

    /// A node of `name` that outputs its input's rows as they are, as the distributed runtime's
    /// operators that history knows by name only.
    #[derive(Debug)]
    struct Named(&'static str, Arc<dyn ExecutionPlan>);

    impl DisplayAs for Named {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl ExecutionPlan for Named {
        fn name(&self) -> &str {
            self.0
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            self.1.properties()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.1]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self(self.0, children.swap_remove(0))))
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.1.execute(partition, context)
        }
    }

    #[tokio::test]
    async fn a_join_whose_outputs_steal_is_observed_as_the_join_it_runs() {
        let tables = Tables::new();
        for (name, expected) in [
            // Read whole, as the join it runs: the observations of the join alone.
            ("StealJoinExec", vec![5, 10, 100]),
            // An operator that history does not know may stop reading early.
            ("UnknownExec", vec![]),
        ] {
            let plan: Arc<dyn ExecutionPlan> = Arc::new(Named(name, star(&tables, 1, 2_000).await));
            collect(Arc::clone(&plan), Arc::clone(&tables.context))
                .await
                .unwrap();
            assert_eq!(exact(&observe(&plan)), expected, "{name}");
        }
    }

    #[tokio::test]
    async fn a_scan_that_another_stage_filtered_is_a_lower_bound() {
        let tables = Tables::new();
        // Filled with `k1 < 5` by a join elsewhere, the scan may have returned fewer rows.
        let (scan, filter) = scan_reading_a_join_filter(&tables).await;
        let k1 = Arc::clone(&filter.original_children()[0]);
        let below = BinaryExpr::new(k1, Operator::Lt, lit(5i64));
        filter.update_original(Arc::new(below)).unwrap();
        filter.mark_complete();
        collect(Arc::clone(&scan), Arc::clone(&tables.context))
            .await
            .unwrap();
        assert_eq!(exact(&observe(&scan)), Vec::<u64>::new());
        // Completed as it started, `true`, it returned every row.
        let (scan, filter) = scan_reading_a_join_filter(&tables).await;
        filter.mark_complete();
        collect(Arc::clone(&scan), Arc::clone(&tables.context))
            .await
            .unwrap();
        assert_eq!(exact(&observe(&scan)), vec![2_000]);
    }

    #[tokio::test]
    async fn a_top_k_filter_reaches_the_scans_of_its_keys() {
        let tables = Tables::new();
        let plan = star(&tables, 1, 2_000).await;
        // The top-k's filter on `b` reaches the scan of `d2`, and so the root, which joins it;
        // `d1` stays exact.
        let top = sorted_on_b(plan, Some(3));
        collect(Arc::clone(&top), Arc::clone(&tables.context))
            .await
            .unwrap();
        assert_eq!(exact(&observe(&top)), vec![5]);
    }
}

/// A join's, a top-k sort's and an aggregation's own dynamic filters, pushed into the scans below
/// them as the physical optimizer pushes them, reduce only the operators between those scans and
/// them: they and the operators over them record what they computed.
#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod own_filter_tests {
    use std::sync::Arc;

    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::common::{JoinType, NullEquality, ScalarValue};
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::physical_plan::{
        FileScanConfig, FileScanConfigBuilder, ParquetSource,
    };
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::functions_aggregate::min_max::min_udaf;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{
        BinaryExpr, Column, DynamicFilterPhysicalExpr, Literal, lit,
    };
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
    use datafusion::physical_optimizer::join_selection::JoinSelection;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr, collect};
    use datafusion::prelude::SessionConfig;
    use lakeserve_common_datafusion::history::{Feedback, Observation, describe, observe};

    use super::reduction_tests::scan_reading_a_join_filter;
    use super::tests::{Tables, below, history, join};
    use crate::statistics_registry_with_history;

    fn column(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(name, plan.schema().index_of(name).unwrap()))
    }

    /// `plan` with the dynamic filters of its operators pushed into its scans, as the physical
    /// optimizer pushes them, and its scans testing each row against them.
    fn with_dynamic_filters(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let mut config = ConfigOptions::new();
        config.execution.parquet.pushdown_filters = true;
        FilterPushdown::new_post_optimization()
            .optimize(plan, &config)
            .unwrap()
    }

    async fn run(tables: &Tables, plan: &Arc<dyn ExecutionPlan>) {
        collect(Arc::clone(plan), Arc::clone(&tables.context))
            .await
            .unwrap();
    }

    /// The dynamic filters in the predicates of the scans of `plan` that were filled.
    fn filled_in_scans(plan: &Arc<dyn ExecutionPlan>) -> usize {
        let mut filled = 0;
        plan.apply(|node| {
            if let Some(scan) = node.downcast_ref::<DataSourceExec>()
                && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
                && let Some(predicate) = config.file_source().filter()
            {
                predicate.apply(|expr| {
                    if let Some(filter) = expr.downcast_ref::<DynamicFilterPhysicalExpr>()
                        && filter.current().unwrap().to_string() != "true"
                    {
                        filled += 1;
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        filled
    }

    /// The rows of the exact observations and those of the lower bounds, each sorted.
    fn split(observations: &[Observation]) -> (Vec<u64>, Vec<u64>) {
        let rows = |exact: bool| {
            let mut rows = observations
                .iter()
                .filter(|o| o.exact == exact)
                .map(|o| o.rows)
                .collect::<Vec<_>>();
            rows.sort_unstable();
            rows
        };
        (rows(true), rows(false))
    }

    /// The rows of `plan` counted by `group`: an aggregation that the history keys as a leaf.
    fn counted(plan: Arc<dyn ExecutionPlan>, group: &str) -> Arc<dyn ExecutionPlan> {
        let count = AggregateExprBuilder::new(count_udaf(), vec![column(&plan, group)])
            .schema(plan.schema())
            .alias("n")
            .build()
            .unwrap();
        let groups = PhysicalGroupBy::new_single(vec![(column(&plan, group), group.to_string())]);
        let schema = plan.schema();
        Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                groups,
                vec![Arc::new(count)],
                vec![None],
                plan,
                schema,
            )
            .unwrap(),
        )
    }

    /// `scan` with `predicate` as its scan's own, testing each row.
    fn reading(
        scan: &Arc<dyn ExecutionPlan>,
        predicate: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn ExecutionPlan> {
        let config = scan
            .downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap()
            .clone();
        let source = config
            .file_source()
            .downcast_ref::<ParquetSource>()
            .unwrap()
            .clone()
            .with_predicate(predicate)
            .with_pushdown_filters(true);
        let config = FileScanConfigBuilder::from(config)
            .with_source(Arc::new(source))
            .build();
        DataSourceExec::from_data_source(config)
    }

    /// An inner join on `on` that collects `build` and holds `filter` as its dynamic filter.
    #[expect(deprecated)]
    fn join_filling(
        build: Arc<dyn ExecutionPlan>,
        probe: Arc<dyn ExecutionPlan>,
        on: (&str, &str),
        filter: Arc<DynamicFilterPhysicalExpr>,
    ) -> Arc<dyn ExecutionPlan> {
        let on = vec![(column(&build, on.0), column(&probe, on.1))];
        Arc::new(
            HashJoinExec::try_new(
                build,
                probe,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap()
            .with_dynamic_filter_expr(filter)
            .unwrap(),
        )
    }

    /// The 5 rows of `d1` below 5, joined to the 2,000 of `f` on `k1`, 20 rows of each of its 100
    /// values: 100 rows.
    async fn filtered_join(tables: &Tables) -> Arc<dyn ExecutionPlan> {
        let d1 = below(tables.scan("d1", 1, 100, &[("a", |i| i)]).await, "a", 5);
        let f = tables.scan("f", 1, 2_000, &[("k1", |i| i % 100)]).await;
        join(d1, f, ("a", "k1"))
    }

    #[tokio::test]
    async fn a_join_whose_filter_reached_its_probe_scan_and_what_is_over_it_are_exact() {
        let tables = Tables::new();
        // The join's 100 rows counted by `k1`, 5 groups, built from by a join with `g`, 10 rows
        // of each of its 100 values of `c`: 50 rows.
        let g = tables.scan("g", 1, 1_000, &[("c", |i| i % 100)]).await;
        let counts = counted(filtered_join(&tables).await, "k1");
        let plan = with_dynamic_filters(join(counts, g, ("k1", "c")));
        run(&tables, &plan).await;
        // Each join's filter reached its probe side's scan, which read only the rows that match.
        assert_eq!(filled_in_scans(&plan), 2);
        let (exact, lower_bounds) = split(&observe(&plan));
        // `d1`, the aggregation, the root and the join below it.
        assert_eq!(exact, vec![5, 5, 50, 100]);
        // The scans of `g` and `f`.
        assert_eq!(lower_bounds, vec![50, 100]);
    }

    #[tokio::test]
    async fn the_operators_over_a_scan_that_another_stage_filtered_are_lower_bounds() {
        let tables = Tables::new();
        // Filled with `k1 < 5` by a join elsewhere, as a producer stage's scan reads it.
        let (scan, filter) = scan_reading_a_join_filter(&tables).await;
        let k1 = Arc::clone(&filter.original_children()[0]);
        filter
            .update_original(Arc::new(BinaryExpr::new(k1, Operator::Lt, lit(5i64))))
            .unwrap();
        filter.mark_complete();
        let d1 = below(tables.scan("d1", 1, 100, &[("a", |i| i)]).await, "a", 5);
        // The join's own filter reaches the scan too.
        let plan = with_dynamic_filters(counted(join(d1, scan, ("a", "k1")), "k1"));
        run(&tables, &plan).await;
        assert_eq!(filled_in_scans(&plan), 2);
        let (exact, lower_bounds) = split(&observe(&plan));
        assert_eq!(exact, vec![5]);
        // The aggregation, the join and the scan.
        assert_eq!(lower_bounds, vec![5, 100, 100]);
    }

    #[tokio::test]
    async fn a_join_filter_that_its_build_side_applies_too_reduces_the_join() {
        let tables = Tables::new();
        let f = tables.scan("f", 1, 2_000, &[("k1", |i| i % 100)]).await;
        let d = tables.scan("d1", 1, 100, &[("a", |i| i)]).await;
        let probe_filter = |f: &Arc<dyn ExecutionPlan>| {
            Arc::new(DynamicFilterPhysicalExpr::new(
                vec![column(f, "k1")],
                lit(true),
            ))
        };
        // The join's filter in its probe side's scan alone: the join's 2,000 rows are exact.
        let filter = probe_filter(&f);
        let probe = reading(&f, Arc::clone(&filter) as _);
        let plan = join_filling(Arc::clone(&d), probe, ("a", "k1"), filter);
        run(&tables, &plan).await;
        assert_eq!(filled_in_scans(&plan), 1);
        assert_eq!(split(&observe(&plan)), (vec![100, 2_000], vec![2_000]));
        // The same filter, remapped, in its build side's scan too: what the join computes does not
        // account for that.
        let filter = probe_filter(&f);
        let probe = reading(&f, Arc::clone(&filter) as _);
        let remapped = (Arc::clone(&filter) as Arc<dyn PhysicalExpr>)
            .with_new_children(vec![column(&d, "a")])
            .unwrap();
        let build = reading(&d, remapped);
        let plan = join_filling(build, probe, ("a", "k1"), filter);
        run(&tables, &plan).await;
        assert_eq!(filled_in_scans(&plan), 2);
        assert_eq!(split(&observe(&plan)).0, Vec::<u64>::new());
    }

    #[tokio::test]
    async fn a_filter_of_the_join_s_id_with_a_state_of_its_own_is_not_the_join_s() {
        let tables = Tables::new();
        let f = tables.scan("f", 1, 2_000, &[("k1", |i| i % 100)]).await;
        let d = tables.scan("d1", 1, 100, &[("a", |i| i)]).await;
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![column(&f, "k1")],
            lit(true),
        ));
        // The scan's filter decoded on its own, as a plan sent elsewhere decodes it: the id of the
        // join's filter, and a state that the join does not fill.
        let encoded =
            datafusion_proto::bytes::physical_plan_to_bytes(reading(&f, Arc::clone(&filter) as _))
                .unwrap();
        let decoded =
            datafusion_proto::bytes::physical_plan_from_bytes(&encoded, &tables.context).unwrap();
        let instance = decoded
            .downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap()
            .file_source()
            .filter()
            .unwrap();
        assert_eq!(instance.expression_id(), filter.expression_id());
        // Filled with `k1 < 50` by something else.
        let other = instance
            .downcast_ref::<DynamicFilterPhysicalExpr>()
            .unwrap();
        let k1 = Arc::clone(&other.original_children()[0]);
        other
            .update_original(Arc::new(BinaryExpr::new(
                k1,
                Operator::Lt,
                Arc::new(Literal::new(ScalarValue::Int64(Some(50)))),
            )))
            .unwrap();
        other.mark_complete();
        let plan = join_filling(d, reading(&f, Arc::clone(&instance)), ("a", "k1"), filter);
        run(&tables, &plan).await;
        let (exact, lower_bounds) = split(&observe(&plan));
        // `d1` alone: the join's 1,000 rows and the scan's are lower bounds.
        assert_eq!(exact, vec![100]);
        assert_eq!(lower_bounds, vec![1_000, 1_000]);
    }

    #[tokio::test]
    async fn a_scan_that_holds_a_join_filter_elsewhere_too_reduces_the_join() {
        let tables = Tables::new();
        let joined = with_dynamic_filters(filtered_join(&tables).await);
        // The join's probe side, its filter pushed into it, also built from by a join above.
        let scan = Arc::clone(joined.children()[1]);
        let plan = join(scan, joined, ("k1", "k1"));
        run(&tables, &plan).await;
        let (exact, _) = split(&observe(&plan));
        assert_eq!(exact, vec![5]);
    }

    #[tokio::test]
    async fn a_top_k_filter_reduces_what_is_between_its_scan_and_the_sort() {
        let tables = Tables::new();
        let joined = filtered_join(&tables).await;
        let ordering =
            LexOrdering::new([PhysicalSortExpr::new_default(column(&joined, "k1"))]).unwrap();
        let plan = with_dynamic_filters(Arc::new(
            SortExec::new(ordering, joined).with_fetch(Some(3)),
        ));
        run(&tables, &plan).await;
        // The sort's filter and the join's reached the scan of `f`, and the sort's that of `d1`
        // through the join's keys, as DataFusion 56 pushes it.
        assert_eq!(filled_in_scans(&plan), 3);
        let (exact, lower_bounds) = split(&observe(&plan));
        // `d1` is below the sort's filter too: its 5 rows are a lower bound, as are the join's
        // and the scan of `f`.
        assert!(exact.is_empty(), "{exact:?}");
        assert_eq!(lower_bounds, vec![5, 100, 100]);
    }

    #[tokio::test]
    async fn a_min_records_its_row_exact_whatever_its_filter_dropped_below_it() {
        let tables = Tables::new();
        let joined = filtered_join(&tables).await;
        let schema = joined.schema();
        let min = Arc::new(
            AggregateExprBuilder::new(min_udaf(), vec![column(&joined, "k1")])
                .schema(Arc::clone(&schema))
                .alias("min_k1")
                .build()
                .unwrap(),
        );
        let groups = PhysicalGroupBy::new_single(vec![]);
        let partial = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                groups.clone(),
                vec![Arc::clone(&min)],
                vec![None],
                joined,
                Arc::clone(&schema),
            )
            .unwrap(),
        );
        let plan = with_dynamic_filters(Arc::new(
            AggregateExec::try_new(
                AggregateMode::Final,
                groups.as_final(),
                vec![min],
                vec![None],
                partial,
                schema,
            )
            .unwrap(),
        ));
        run(&tables, &plan).await;
        // The aggregation's filter reaches the scans of `f` and, through the join's keys, of `d1`,
        // as DataFusion 56 pushes it; the join's that of `f`.
        assert_eq!(filled_in_scans(&plan), 3);
        let (exact, lower_bounds) = split(&observe(&plan));
        // The minimum; `d1`, the join and the scan of `f` are below the aggregation's filter.
        assert_eq!(exact, vec![1]);
        assert_eq!(lower_bounds, vec![5, 100, 100]);
    }

    /// The 5 groups of `k1` of `d1` below 5 joined to the 100,000 rows of `f`, joined to the 1,000
    /// groups of `c` of `g`: a join of a small aggregation, which planning cannot tell is small,
    /// with a large one whose scan its filter reaches.
    async fn two_aggregations(tables: &Tables) -> Arc<dyn ExecutionPlan> {
        let d1 = below(tables.scan("d1", 1, 100, &[("a", |i| i)]).await, "a", 5);
        let f = tables.scan("f", 1, 100_000, &[("k1", |i| i % 100)]).await;
        let small = counted(join(d1, f, ("a", "k1")), "k1");
        let g = tables.scan("g", 1, 1_000, &[("c", |i| i)]).await;
        join(small, counted(g, "c"), ("k1", "c"))
    }

    #[tokio::test]
    async fn a_build_side_read_whole_stays_the_build_side_once_observed() {
        let tables = Tables::new();
        let plan = with_dynamic_filters(two_aggregations(&tables).await);
        run(&tables, &plan).await;
        let history = history();
        history.record(observe(&plan));
        // Planned again, the join keeps the small aggregation as its build side.
        let small = two_aggregations(&tables).await;
        let description = describe(small.children()[0].as_ref()).unwrap();
        let mut config = SessionConfig::new();
        config.options_mut().optimizer.use_statistics_registry = true;
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_statistics_registry(statistics_registry_with_history(Some(Arc::clone(&history))))
            .build();
        let planned = JoinSelection::new()
            .optimize_with_context(two_aggregations(&tables).await, &state)
            .unwrap();
        let mut build = None;
        planned
            .apply(|node| {
                if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                    build = describe(join.left().as_ref()).map(|build| build.key());
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(build, Some(description.key()));
        // Read whole as the build side, it is known exactly.
        assert_eq!(
            history.lookup(description.key(), &description.tables()),
            Some(Feedback::Exact(5.0))
        );
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod aggregate_tests {
    use std::sync::Arc;

    use datafusion::functions_aggregate::min_max::min_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use lakeserve_common_datafusion::history::observe;

    use super::tests::{Tables, star};

    #[tokio::test]
    async fn a_min_without_groups_reaches_the_scan_of_its_argument() {
        let tables = Tables::new();
        let plan = star(&tables, 1, 2_000).await;
        let schema = plan.schema();
        let k1 = Arc::new(Column::new("k1", schema.index_of("k1").unwrap()));
        let min = AggregateExprBuilder::new(min_udaf(), vec![k1])
            .schema(Arc::clone(&schema))
            .alias("min_k1")
            .build()
            .unwrap();
        let aggregate: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![]),
                vec![Arc::new(min)],
                vec![None],
                plan,
                schema,
            )
            .unwrap(),
        );
        collect(Arc::clone(&aggregate), Arc::clone(&tables.context))
            .await
            .unwrap();
        // The extreme so far filters the scan of `k1`, the fact table, and so every join over it;
        // the dimensions stay exact, and so does the aggregation's one row.
        let mut exact = observe(&aggregate)
            .into_iter()
            .filter(|o| o.exact)
            .map(|o| o.rows)
            .collect::<Vec<_>>();
        exact.sort_unstable();
        assert_eq!(exact, vec![1, 5, 10]);
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod leaf_tests {
    use std::sync::Arc;

    use datafusion::arrow::array::RecordBatch;
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr, collect};
    use lakeserve_common_datafusion::history::{
        CardinalityHistory, Feedback, HistoryOptions, observe,
    };

    use super::HistoryLookup;
    use super::tests::{Tables, below, history, join};
    use crate::join_reorder::JoinReorderOptions;
    use crate::join_reorder::builder::GraphBuilder;
    use crate::join_reorder::join_set::JoinSet;
    use crate::statistics_registry_with_history;

    fn column(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(name, plan.schema().index_of(name).unwrap()))
    }

    #[tokio::test]
    async fn a_join_with_an_aggregation_is_keyed_through_it() {
        let tables = Tables::new();
        let f = tables
            .scan("f", 1, 2_000, &[("k1", |i| i % 100), ("k2", |i| i % 10)])
            .await;
        let d2 = tables.scan("d2", 1, 10, &[("b", |i| i)]).await;
        let d3 = tables.scan("d3", 1, 100, &[("c", |i| i)]).await;
        // The rows of `f` counted by `k1`, joined to `d3` on it, and that to `d2`.
        let count = AggregateExprBuilder::new(count_udaf(), vec![column(&f, "k2")])
            .schema(f.schema())
            .alias("n")
            .build()
            .unwrap();
        let k1 = Arc::new(Column::new("k1", 0)) as Arc<dyn PhysicalExpr>;
        let aggregate: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![(k1, "k1".to_string())]),
                vec![Arc::new(count)],
                vec![None],
                Arc::clone(&f),
                f.schema(),
            )
            .unwrap(),
        );
        let join =
            |build: Arc<dyn ExecutionPlan>, probe: Arc<dyn ExecutionPlan>, on: (&str, &str)| {
                let on = vec![(column(&build, on.0), column(&probe, on.1))];
                Arc::new(
                    HashJoinExec::try_new(
                        build,
                        probe,
                        on,
                        None,
                        &JoinType::Inner,
                        None,
                        PartitionMode::CollectLeft,
                        NullEquality::NullEqualsNothing,
                        false,
                    )
                    .unwrap(),
                ) as Arc<dyn ExecutionPlan>
            };
        let lower = join(d3, aggregate, ("c", "k1"));
        let plan = join(d2, lower, ("b", "c"));
        collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        let history = Arc::new(CardinalityHistory::new(HistoryOptions {
            size_limit: 1 << 20,
            max_drift: 0.2,
            switch_margin: 0.0,
            join_reorder: true,
            validate_plans: false,
        }));
        let observations = observe(&plan);
        // The aggregation's 100 groups are a leaf of their own, below a probe side: a lower bound.
        assert!(
            observations
                .iter()
                .any(|o| o.rows == 100 && o.tables.len() == 1)
        );
        history.record(observations);
        let mut builder = GraphBuilder::new(JoinReorderOptions::default());
        let (graph, _) = builder.build(Arc::clone(&plan)).unwrap().unwrap();
        assert_eq!(graph.relations.len(), 3);
        let mut lookup = HistoryLookup::new(Arc::clone(&history), &graph);
        let all = graph
            .relations
            .iter()
            .fold(JoinSet::new(), |set, relation| {
                set | JoinSet::new_singleton(relation.relation_id).unwrap()
            });
        // The root joins 10 of the 100 groups.
        assert_eq!(lookup.feedback(all, &graph), Some(Feedback::Exact(10.0)));
    }

    #[tokio::test]
    async fn a_semi_join_is_a_leaf_of_its_own() {
        let tables = Tables::new();
        let f = tables.scan("f", 1, 2_000, &[("k1", |i| i % 100)]).await;
        let d = tables.scan("d", 1, 10, &[("c", |i| i)]).await;
        let d2 = tables.scan("d2", 1, 100, &[("b", |i| i)]).await;
        let join = |build: Arc<dyn ExecutionPlan>,
                    probe: Arc<dyn ExecutionPlan>,
                    on: (&str, &str),
                    join_type: JoinType| {
            let on = vec![(column(&build, on.0), column(&probe, on.1))];
            Arc::new(
                HashJoinExec::try_new(
                    build,
                    probe,
                    on,
                    None,
                    &join_type,
                    None,
                    PartitionMode::CollectLeft,
                    NullEquality::NullEqualsNothing,
                    false,
                )
                .unwrap(),
            ) as Arc<dyn ExecutionPlan>
        };
        // The 200 rows of `f` whose `k1` is in `d`, joined to `d2`.
        let semi = join(f, d, ("k1", "c"), JoinType::LeftSemi);
        let plan = join(semi, d2, ("k1", "b"), JoinType::Inner);
        collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        let observations = observe(&plan);
        assert!(
            observations
                .iter()
                .any(|o| o.rows == 200 && o.exact && o.tables.len() == 2)
        );
        let history = Arc::new(CardinalityHistory::new(HistoryOptions {
            size_limit: 1 << 20,
            max_drift: 0.2,
            switch_margin: 0.0,
            join_reorder: true,
            validate_plans: false,
        }));
        history.record(observations);
        let mut builder = GraphBuilder::new(JoinReorderOptions::default());
        let (graph, _) = builder.build(Arc::clone(&plan)).unwrap().unwrap();
        assert_eq!(graph.relations.len(), 2);
        let mut lookup = HistoryLookup::new(Arc::clone(&history), &graph);
        // The semi join is the relation the history saw output 200 rows.
        assert!(graph.relations.iter().any(|relation| {
            lookup.feedback(
                JoinSet::new_singleton(relation.relation_id).unwrap(),
                &graph,
            ) == Some(Feedback::Exact(200.0))
        }));
    }

    fn semi_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: (&str, &str),
        join_type: JoinType,
    ) -> Arc<dyn ExecutionPlan> {
        let on = vec![(column(&left, on.0), column(&right, on.1))];
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &join_type,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn the_share_a_semi_join_kept_of_some_rows_estimates_it_over_others() {
        let tables = Tables::new();
        let fact = || async {
            tables
                .scan("f", 1, 2_000, &[("k1", |i| i % 100), ("k2", |i| i % 10)])
                .await
        };
        // The subquery's side: 5 of the 100 keys of `k1`.
        let keys = || async { below(tables.scan("d1", 1, 100, &[("a", |i| i)]).await, "a", 5) };
        // The fact table kept as the build side, the subquery's side probed under its filter.
        let plan = semi_join(fact().await, keys().await, ("k1", "a"), JoinType::LeftSemi);
        let output = collect(Arc::clone(&plan), Arc::clone(&tables.context))
            .await
            .unwrap();
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 100);
        let observations = observe(&plan);
        let history = history();
        history.record(observations);

        // The fact table's rows that another join filtered, which a query ran, but never with the
        // semi join: it keeps the same share of them, in either orientation.
        let d2 = below(tables.scan("d2", 1, 10, &[("b", |i| i)]).await, "b", 5);
        let kept = join(d2, fact().await, ("b", "k2"));
        collect(Arc::clone(&kept), Arc::clone(&tables.context))
            .await
            .unwrap();
        history.record(observe(&kept));
        let registry = statistics_registry_with_history(Some(Arc::clone(&history)));
        let rows = |plan: &Arc<dyn ExecutionPlan>| {
            StatisticsContext::new_with_registry(registry.clone())
                .compute(plan.as_ref(), &StatisticsArgs::new())
                .unwrap()
                .num_rows
                .get_value()
                .copied()
        };
        assert_eq!(rows(&kept), Some(1_000));
        let left = semi_join(
            Arc::clone(&kept),
            keys().await,
            ("k1", "a"),
            JoinType::LeftSemi,
        );
        assert_eq!(rows(&left), Some(50));
        let right = semi_join(
            keys().await,
            Arc::clone(&kept),
            ("a", "k1"),
            JoinType::RightSemi,
        );
        assert_eq!(rows(&right), Some(50));
        // A join on another column keeps a share of its own.
        let other = semi_join(kept, keys().await, ("k2", "a"), JoinType::LeftSemi);
        assert_ne!(rows(&other), Some(50));
    }

    #[tokio::test]
    async fn a_projection_pushed_into_a_scan_keeps_its_columns_table_names() {
        use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};

        let tables = Tables::new();
        let scan = tables
            .scan("f", 1, 10, &[("k1", |i| i), ("k2", |i| i)])
            .await;
        let projection = ProjectionExec::try_new(
            vec![ProjectionExpr::new(column(&scan, "k2"), "#7")],
            Arc::clone(&scan),
        )
        .unwrap();
        let pushed = scan
            .try_swapping_with_projection(&projection)
            .unwrap()
            .unwrap();
        assert!(pushed.is::<DataSourceExec>());
        assert_eq!(pushed.schema().field(0).name(), "#7");
        let described = lakeserve_common_datafusion::history::describe(pushed.as_ref()).unwrap();
        let unpushed = lakeserve_common_datafusion::history::describe(&projection).unwrap();
        assert_eq!(described.column(0).unwrap().column.as_ref(), "k2");
        assert_eq!(described.column(0), unpushed.column(0));
    }
}
