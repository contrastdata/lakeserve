//! Giving each branch of a union that no stage can hold an exchange of its own.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;

use super::qualify::{StageInputs, build_side_not_preserved, key_groups, leaf_qualifies};
use super::replace_children;
use crate::partitioned_union::PartitionedUnionExec;

/// Rewrites each hash repartition over a union that no leaf stage can hold into a repartition of
/// each branch by the same keys, under a [`PartitionedUnionExec`] that unions them partition by
/// partition, as Trino's exchange with one source per branch does. The operators between the
/// repartition and the union, which compute each partition from the same partition of the
/// union, go into every branch.
///
/// An intermediate stage reads exchanges but no files, so a union with a branch that reads
/// exchanges, such as a partitioned join or an aggregation, is in no stage: the planner gathers
/// each of its branches' inputs and the coordinator runs the union and everything above it. Once
/// rewritten, each branch feeds its exchange from a stage of its own, leaf or intermediate, and
/// the operators above the union run in the stage that reads the exchanges. The branches that a
/// leaf stage can hold together keep one exchange between them.
#[derive(Debug)]
pub(super) struct ExchangeUnionBranches {
    replicated_scan_max_size: u64,
    /// The most bytes of rows held in memory a stage's plan carries to every worker.
    rows_inline_max: usize,
}

impl ExchangeUnionBranches {
    pub(super) fn new(replicated_scan_max_size: u64, rows_inline_max: usize) -> Self {
        Self {
            replicated_scan_max_size,
            rows_inline_max,
        }
    }

    pub(super) fn rewrite(&self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| self.exchange(node))
            .map(|transformed| transformed.data)
    }

    fn exchange(
        &self,
        node: Arc<dyn ExecutionPlan>,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let Some(repartition) = node.downcast_ref::<RepartitionExec>() else {
            return Ok(Transformed::no(node));
        };
        let Partitioning::Hash(keys, partitions) = repartition.partitioning() else {
            return Ok(Transformed::no(node));
        };
        if repartition.preserve_order() {
            return Ok(Transformed::no(node));
        }
        // The operators between the repartition and the union, each with the input that leads
        // to the union.
        let mut above = vec![];
        let mut input = repartition.input();
        let union = loop {
            if let Some(union) = input.downcast_ref::<UnionExec>() {
                break union;
            }
            let Some(child) = union_side(input) else {
                return Ok(Transformed::no(node));
            };
            above.push((Arc::clone(input), child));
            input = input.children()[child];
        };
        if self.leaf_stage(repartition.input()) {
            return Ok(Transformed::no(node));
        }
        let (leaves, others): (Vec<_>, Vec<_>) = union
            .inputs()
            .iter()
            .cloned()
            .partition(|branch| self.leaf_stage(branch));
        let mut groups = others;
        match leaves.len() {
            0 => {}
            1 => groups.extend(leaves),
            _ => {
                let together = UnionExec::try_new(leaves.clone())?;
                if self.leaf_stage(&together) {
                    groups.push(together);
                } else {
                    groups.extend(leaves);
                }
            }
        }
        let branches = groups
            .into_iter()
            .map(|group| {
                let input = above
                    .iter()
                    .rev()
                    .try_fold(group, |branch, (node, child)| {
                        let mut children: Vec<_> = node.children().into_iter().cloned().collect();
                        children[*child] = branch;
                        replace_children(Arc::clone(node), children)
                    })?;
                let branch =
                    RepartitionExec::try_new(input, Partitioning::Hash(keys.clone(), *partitions))?;
                // A branch that is itself a union no stage holds gets exchanges of its own.
                Ok(self.exchange(Arc::new(branch))?.data)
            })
            .collect::<Result<Vec<_>>>()?;
        let union = PartitionedUnionExec::try_new(branches, node.schema())?;
        Ok(Transformed::yes(Arc::new(union)))
    }

    /// Whether a leaf stage can hold `plan`, as [`super::StagePlanner::leaf_scans`] decides.
    fn leaf_stage(&self, plan: &Arc<dyn ExecutionPlan>) -> bool {
        let mut leaf = StageInputs::carrying(self.rows_inline_max);
        leaf_qualifies(plan, &mut leaf)
            && leaf.has_files()
            && leaf.disjoint()
            && key_groups(&leaf.partitioned).is_some()
            && leaf.replicated_bytes <= self.replicated_scan_max_size
    }
}

/// The input of `plan` through which it computes each partition from the same partition of
/// that input, so that over a union it computes the same rows as it would in each branch: a
/// projection, a filter or a partial aggregation over its one input, or a hash join that collects
/// its build side whole and yields no build row of its own over its probe side.
fn union_side(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if plan.is::<ProjectionExec>()
        || plan.is::<FilterExec>()
        || plan.is::<CooperativeExec>()
        || plan
            .downcast_ref::<AggregateExec>()
            .is_some_and(|aggregate| *aggregate.mode() == AggregateMode::Partial)
    {
        return Some(0);
    }
    plan.downcast_ref::<HashJoinExec>()
        .filter(|join| {
            *join.partition_mode() == PartitionMode::CollectLeft
                && !join.null_aware
                && build_side_not_preserved(join.join_type())
        })
        .map(|_| 1)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::JoinType;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::TaskContext;
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalExprRef, PhysicalSortExpr};
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::{ExecutionPlanProperties, collect, displayable};

    use super::*;
    use crate::test::{files, hash_join, parquet_scan_of};

    fn a() -> PhysicalExprRef {
        Arc::new(Column::new("a", 0))
    }

    fn scan(path: &str) -> Arc<dyn ExecutionPlan> {
        parquet_scan_of(files(&[path]), None)
    }

    fn hashed(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(RepartitionExec::try_new(plan, Partitioning::Hash(vec![a()], 4)).unwrap())
    }

    /// `a` of a partitioned join of scans of `left` and `right` on it: a branch that reads
    /// exchanges, which no leaf stage holds.
    fn joined(left: &str, right: &str) -> Arc<dyn ExecutionPlan> {
        let join = hash_join(
            hashed(scan(left)),
            hashed(scan(right)),
            JoinType::Inner,
            PartitionMode::Partitioned,
        )
        .build_exec()
        .unwrap();
        Arc::new(ProjectionExec::try_new(vec![(a(), "a".to_string())], join).unwrap())
    }

    fn union(inputs: Vec<Arc<dyn ExecutionPlan>>) -> Arc<dyn ExecutionPlan> {
        UnionExec::try_new(inputs).unwrap()
    }

    /// The partial grouping by `a` of `input`, hashed by `a`: what an aggregation reads.
    fn partial_states(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let groups = PhysicalGroupBy::new_single(vec![(a(), "a".to_string())]);
        let schema = input.schema();
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            groups,
            vec![],
            vec![],
            input,
            schema,
        )
        .unwrap();
        hashed(Arc::new(partial))
    }

    /// `plan` rewritten where every worker of a stage may read 1,500 bytes whole: one of the
    /// scans' files, not two.
    fn rewrite(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        ExchangeUnionBranches::new(1500, 256 << 10)
            .rewrite(Arc::clone(plan))
            .unwrap()
    }

    /// The node names of `plan`, one line per node, indented by depth.
    fn shape(plan: &Arc<dyn ExecutionPlan>) -> String {
        fn walk(plan: &Arc<dyn ExecutionPlan>, depth: usize, out: &mut String) {
            let name = match plan.downcast_ref::<AggregateExec>() {
                Some(aggregate) => format!("{}({:?})", plan.name(), aggregate.mode()),
                None => plan.name().to_string(),
            };
            out.push_str(&format!("{}{name}\n", "  ".repeat(depth)));
            for child in plan.children() {
                walk(child, depth + 1, out);
            }
        }
        let mut out = String::new();
        walk(plan, 0, &mut out);
        out
    }

    #[test]
    fn a_union_of_partitioned_joins_under_an_aggregation_gets_an_exchange_per_branch() {
        let plan = partial_states(union(vec![joined("l1", "r1"), joined("l2", "r2")]));
        let rewritten = rewrite(&plan);
        let union = rewritten.downcast_ref::<PartitionedUnionExec>().unwrap();
        assert_eq!(union.inputs().len(), 2);
        for branch in union.inputs() {
            let repartition = branch.downcast_ref::<RepartitionExec>().unwrap();
            assert_eq!(
                repartition.partitioning(),
                &Partitioning::Hash(vec![a()], 4)
            );
            let partial = repartition.input().downcast_ref::<AggregateExec>().unwrap();
            assert_eq!(*partial.mode(), AggregateMode::Partial);
            assert!(partial.input().is::<ProjectionExec>());
        }
        // The union is hashed as the repartition was, and holds the same columns.
        assert_eq!(rewritten.output_partitioning(), plan.output_partitioning());
        assert_eq!(rewritten.schema(), plan.schema());
    }

    #[test]
    fn a_union_a_leaf_stage_holds_is_left_alone() {
        let plan = partial_states(union(vec![scan("s1"), scan("s2")]));
        assert!(Arc::ptr_eq(&rewrite(&plan), &plan));
    }

    #[test]
    fn branches_that_read_files_keep_one_exchange_between_them() {
        let plan = partial_states(union(vec![scan("s1"), joined("l", "r"), scan("s2")]));
        let rewritten = rewrite(&plan);
        assert_eq!(
            shape(&rewritten),
            "PartitionedUnionExec
  RepartitionExec
    AggregateExec(Partial)
      ProjectionExec
        HashJoinExec
          RepartitionExec
            DataSourceExec
          RepartitionExec
            DataSourceExec
  RepartitionExec
    AggregateExec(Partial)
      UnionExec
        DataSourceExec
        DataSourceExec
",
            "{}",
            displayable(rewritten.as_ref()).indent(true)
        );
    }

    #[test]
    fn a_union_under_a_join_is_exchanged_by_the_join_keys() {
        let probe = hashed(scan("p"));
        let plan = hash_join(
            hashed(union(vec![joined("l1", "r1"), joined("l2", "r2")])),
            Arc::clone(&probe),
            JoinType::Inner,
            PartitionMode::Partitioned,
        )
        .build_exec()
        .unwrap();
        let rewritten = rewrite(&plan);
        let children = rewritten.children();
        let union = children[0].downcast_ref::<PartitionedUnionExec>().unwrap();
        for branch in union.inputs() {
            let repartition = branch.downcast_ref::<RepartitionExec>().unwrap();
            assert_eq!(
                repartition.partitioning(),
                &Partitioning::Hash(vec![a()], 4)
            );
            assert!(repartition.input().is::<ProjectionExec>());
        }
        assert!(Arc::ptr_eq(children[1], &probe));
    }

    #[test]
    fn nested_unions_get_exchanges_of_their_own() {
        let inner: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![(a(), "a".to_string())],
                union(vec![joined("l1", "r1"), scan("s")]),
            )
            .unwrap(),
        );
        let plan = partial_states(union(vec![inner, joined("l2", "r2")]));
        let rewritten = rewrite(&plan);
        assert_eq!(
            shape(&rewritten),
            "PartitionedUnionExec
  PartitionedUnionExec
    RepartitionExec
      AggregateExec(Partial)
        ProjectionExec
          ProjectionExec
            HashJoinExec
              RepartitionExec
                DataSourceExec
              RepartitionExec
                DataSourceExec
    RepartitionExec
      AggregateExec(Partial)
        ProjectionExec
          DataSourceExec
  RepartitionExec
    AggregateExec(Partial)
      ProjectionExec
        HashJoinExec
          RepartitionExec
            DataSourceExec
          RepartitionExec
            DataSourceExec
",
            "{}",
            displayable(rewritten.as_ref()).indent(true)
        );
    }

    #[test]
    fn collected_joins_over_a_union_go_into_every_branch_unless_they_keep_their_build_rows() {
        let over = |join_type| {
            let join = hash_join(
                scan("dimension"),
                union(vec![joined("l", "r"), scan("s")]),
                join_type,
                PartitionMode::CollectLeft,
            )
            .build_exec()
            .unwrap();
            let join: Arc<dyn ExecutionPlan> =
                Arc::new(ProjectionExec::try_new(vec![(a(), "a".to_string())], join).unwrap());
            partial_states(join)
        };
        let inner = over(JoinType::Inner);
        let rewritten = rewrite(&inner);
        let union = rewritten.downcast_ref::<PartitionedUnionExec>().unwrap();
        for branch in union.inputs() {
            let join = branch.children()[0].children()[0].children()[0];
            let join = join.downcast_ref::<HashJoinExec>().unwrap();
            assert_eq!(join.left().name(), "DataSourceExec");
            assert!(!join.right().is::<UnionExec>());
        }
        // Each copy of a left join would return the dimension's unmatched rows.
        let left = over(JoinType::Left);
        assert!(Arc::ptr_eq(&rewrite(&left), &left));
    }

    /// `a` in one partition of `values`: a branch that reads no files, so no leaf stage holds it.
    fn rows(values: &[i64]) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values.to_vec()))],
        )
        .unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).unwrap()
    }

    /// `SELECT a, count(a) AS n FROM input GROUP BY a`, partial then final by `a`.
    fn counted(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        let count = Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![a()])
                .schema(Arc::clone(&schema))
                .alias("n")
                .build()
                .unwrap(),
        );
        let groups = PhysicalGroupBy::new_single(vec![(a(), "a".to_string())]);
        let partial: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                groups.clone(),
                vec![Arc::clone(&count)],
                vec![None],
                input,
                Arc::clone(&schema),
            )
            .unwrap(),
        );
        Arc::new(
            AggregateExec::try_new(
                AggregateMode::FinalPartitioned,
                groups.as_final(),
                vec![count],
                vec![None],
                hashed(partial),
                schema,
            )
            .unwrap(),
        )
    }

    /// The rows of `plan` as `a=n`, sorted.
    async fn counts(plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
        let batches = collect(plan, Arc::new(TaskContext::default()))
            .await
            .unwrap();
        let mut rows: Vec<String> = batches
            .iter()
            .flat_map(|batch| {
                let a = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let n = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| format!("{}={}", a.value(row), n.value(row)))
                    .collect::<Vec<_>>()
            })
            .collect();
        rows.sort();
        rows
    }

    #[tokio::test]
    async fn exchanged_branches_aggregate_to_the_same_rows() {
        let plan = counted(union(vec![
            rows(&[1, 2, 2, 3]),
            rows(&[2, 3, 3, 4]),
            rows(&[4, 4, 5]),
        ]));
        let rewritten = rewrite(&plan);
        assert!(rewritten.children()[0].is::<PartitionedUnionExec>());
        assert_eq!(counts(rewritten).await, ["1=1", "2=3", "3=3", "4=3", "5=1"]);
        assert_eq!(
            counts(Arc::clone(&plan)).await,
            ["1=1", "2=3", "3=3", "4=3", "5=1"]
        );
    }

    #[test]
    fn operators_that_do_not_compute_partitions_alone_stop_the_rewrite() {
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(a())]).unwrap();
        let sorted: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(
            ordering,
            union(vec![joined("l1", "r1"), joined("l2", "r2")]),
        ));
        let plan = hashed(sorted);
        assert!(Arc::ptr_eq(&rewrite(&plan), &plan));
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod placement_tests {
    use datafusion::common::stats::Precision;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::common::{JoinType, Statistics};
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::PhysicalExprRef;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use lakeserve_execution::options::DistributedOptions;
    use lakeserve_mesh::{Coordinator, Secret, WorkerInfo};
    use tokio::runtime::Handle;

    use super::*;
    use crate::cluster::Cluster;
    use crate::gather::GatherExec;
    use crate::options::OptionChanges;
    use crate::planner::{StagePlanner, coordinator_residue};
    use crate::query::Query;
    use crate::test::{hash_join, worker};

    fn a() -> PhysicalExprRef {
        Arc::new(Column::new("a", 0))
    }

    /// A scan of an `a` column of a file at `path` of `bytes`, as its statistics also say.
    fn scan(path: &str, bytes: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "a",
                datafusion::arrow::datatypes::DataType::Int64,
                true,
            ),
        ]));
        let mut group = FileGroup::new(vec![PartitionedFile::new(path, bytes as u64)]);
        {
            let mut statistics = Statistics::new_unknown(&schema);
            statistics.num_rows = Precision::Exact(bytes / 8);
            statistics.total_byte_size = Precision::Exact(bytes);
            group = group.with_statistics(Arc::new(statistics));
        }
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file_group(group)
        .build();
        DataSourceExec::from_data_source(config)
    }

    fn hashed(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(RepartitionExec::try_new(plan, Partitioning::Hash(vec![a()], 4)).unwrap())
    }

    /// `SELECT a FROM l JOIN r USING (a)` as a partitioned join.
    fn joined(left: &str, right: &str, bytes: usize) -> Arc<dyn ExecutionPlan> {
        let join = hash_join(
            hashed(scan(left, bytes)),
            hashed(scan(right, bytes)),
            JoinType::Inner,
            PartitionMode::Partitioned,
        )
        .build_exec()
        .unwrap();
        Arc::new(ProjectionExec::try_new(vec![(a(), "a".to_string())], join).unwrap())
    }

    /// `SELECT a FROM (...) UNION ALL (...) GROUP BY a` over two partitioned joins, with a scan
    /// as a third branch if `with_scan`.
    fn grouped_union(bytes: usize, with_scan: bool) -> Arc<dyn ExecutionPlan> {
        let mut branches = vec![joined("l1", "r1", bytes), joined("l2", "r2", bytes)];
        if with_scan {
            branches.push(scan("s", bytes));
        }
        let union = UnionExec::try_new(branches).unwrap();
        let groups = PhysicalGroupBy::new_single(vec![(a(), "a".to_string())]);
        let schema = union.schema();
        let partial: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                groups.clone(),
                vec![],
                vec![],
                union,
                schema,
            )
            .unwrap(),
        );
        let states = partial.schema();
        let fin: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::FinalPartitioned,
                groups,
                vec![],
                vec![],
                hashed(partial),
                states,
            )
            .unwrap(),
        );
        Arc::new(CoalescePartitionsExec::new(fin))
    }

    /// Two workers of four cores that peers can reach, so that stages may read exchanges.
    fn workers() -> [WorkerInfo; 2] {
        let reachable = |id| WorkerInfo {
            address: "127.0.0.1:1".into(),
            ..worker(id, 4)
        };
        [reachable("a"), reachable("b")]
    }

    async fn planner<'a>(
        workers: &'a [WorkerInfo],
        options: &'a DistributedOptions,
    ) -> StagePlanner<'a> {
        let (coordinator, _) =
            Coordinator::bind("127.0.0.1:0", Secret::new(b"test"), Handle::current())
                .await
                .unwrap();
        let query = Arc::new(Query {
            id: Arc::from("q"),
            cluster: Cluster::new(coordinator),
            policy: Default::default(),
            options: OptionChanges::default(),
            shared_sent: Default::default(),
        });
        StagePlanner::new(query, workers, options)
    }

    /// The plan the planner places for `plan`: as cut, or with its unions' branches exchanged.
    async fn place(
        plan: &Arc<dyn ExecutionPlan>,
        options: &DistributedOptions,
    ) -> (Arc<dyn ExecutionPlan>, Option<Arc<dyn ExecutionPlan>>) {
        let workers = workers();
        let mut planner = planner(&workers, options).await;
        let config = ConfigOptions::default();
        let cut = planner
            .cut_checked(Arc::clone(plan), &config)
            .unwrap()
            .unwrap();
        let exchanged = planner
            .exchanged_unions(plan, Some(&cut), &config)
            .unwrap()
            .map(|(_, placed)| placed);
        (cut, exchanged)
    }

    #[tokio::test]
    async fn a_union_of_partitioned_joins_runs_on_the_workers_with_its_aggregation() {
        let options = DistributedOptions::default();
        for with_scan in [false, true] {
            let plan = grouped_union(64 << 20, with_scan);
            let (cut, exchanged) = place(&plan, &options).await;
            // As cut, the coordinator joins the gathered scans, unions and groups the rows.
            let residue = coordinator_residue(&cut).unwrap();
            for operator in ["HashJoinExec", "UnionExec", "AggregateExec"] {
                assert!(residue.iter().any(|name| name == operator), "{residue:?}");
            }
            // Exchanged by branch, the workers run everything: one gather, of a stage that reads
            // an exchange of each branch.
            let exchanged = exchanged.unwrap();
            assert!(coordinator_residue(&exchanged).unwrap().is_empty());
            let gather = exchanged.children()[0]
                .downcast_ref::<GatherExec>()
                .unwrap();
            let mut unions = vec![];
            gather
                .stage()
                .apply(|node| {
                    if let Some(union) = node.downcast_ref::<PartitionedUnionExec>() {
                        unions.push(union.inputs().len());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            assert_eq!(unions, [if with_scan { 3 } else { 2 }]);
        }
    }

    #[tokio::test]
    async fn small_unions_keep_gathering() {
        let options = DistributedOptions::default();
        // The coordinator joins and groups four scans of 1 MiB sooner than a stage boundary costs.
        let plan = grouped_union(1 << 20, false);
        let (cut, exchanged) = place(&plan, &options).await;
        assert!(!coordinator_residue(&cut).unwrap().is_empty());
        assert!(exchanged.is_none());
        // Past what an exchange costs, it does not.
        let plan = grouped_union(64 << 20, false);
        let (_, exchanged) = place(&plan, &options).await;
        assert!(exchanged.is_some());
        // Nor when an exchange is priced below the scans' bytes.
        let cheap = DistributedOptions {
            costed_join_exchange_bytes: 1 << 20,
            ..Default::default()
        };
        let plan = grouped_union(1 << 20, false);
        let (_, exchanged) = place(&plan, &cheap).await;
        assert!(exchanged.is_some());
    }

    /// `SELECT a FROM l WHERE a IN (SELECT a FROM r)` as a partitioned semi join.
    fn semi_joined(left: &str, right: &str, bytes: usize) -> Arc<dyn ExecutionPlan> {
        let join = hash_join(
            hashed(scan(left, bytes)),
            hashed(scan(right, bytes)),
            JoinType::LeftSemi,
            PartitionMode::Partitioned,
        )
        .build_exec()
        .unwrap();
        Arc::new(ProjectionExec::try_new(vec![(a(), "a".to_string())], join).unwrap())
    }

    #[tokio::test]
    async fn a_union_without_a_repartition_above_runs_each_branch_as_a_stage() {
        let options = DistributedOptions::default();
        let workers = workers();
        let config = ConfigOptions::default();
        for (bytes, staged) in [(64 << 20, true), (1 << 20, false)] {
            // `SELECT a FROM (... UNION ALL ...)`: no hash repartition to give each branch an
            // exchange by, so the union and the joins at the top of its branches stay here.
            let union = UnionExec::try_new(vec![
                semi_joined("l1", "r1", bytes),
                semi_joined("l2", "r2", bytes),
            ])
            .unwrap();
            let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(union));
            let mut planner = planner(&workers, &options).await;
            let cut = planner.cut_checked(Arc::clone(&plan), &config).unwrap();
            let residue = coordinator_residue(cut.as_ref().unwrap()).unwrap();
            assert!(
                residue.iter().any(|name| name == "HashJoinExec"),
                "{residue:?}"
            );
            let branches = planner
                .union_branch_stages(&plan, cut.as_ref(), &config)
                .unwrap();
            // Past what an exchange costs, each branch runs on the workers, and the coordinator
            // unions what they return; below it, the coordinator joins the gathered scans.
            assert_eq!(branches.is_some(), staged);
            if let Some(branches) = branches {
                assert_eq!(coordinator_residue(&branches).unwrap(), ["UnionExec"]);
                let mut gathers = 0;
                branches
                    .apply(|node| {
                        gathers += usize::from(node.is::<GatherExec>());
                        Ok(TreeNodeRecursion::Continue)
                    })
                    .unwrap();
                assert_eq!(gathers, 2);
            }
        }
    }
}
