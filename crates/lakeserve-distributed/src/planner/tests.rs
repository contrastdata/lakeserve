use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{JoinType, ScalarValue};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::{
    KeyGroupedPartitioning, LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{CrossJoinExec, PartitionMode};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::{InterleaveExec, UnionExec};
use lakeserve_common_datafusion::scan::StatisticsForBounds;
use lakeserve_execution::row_fetch::RowFetchExec;
use lakeserve_mesh::{Coordinator, Secret};
use tokio::runtime::Handle;

use super::*;
use crate::extension::BUILTINS;
use crate::options::OptionChanges;
use crate::test::{fetched_schema, files, hash_join, parquet_scan_of, scan_with_row_id, worker};

/// A build every worker of a stage runs whole must return the same rows on each (U1): one
/// that keeps the first rows it reads, or computes a volatile expression, would not, and its
/// join stays where the build runs once.
#[test]
fn a_build_run_whole_by_every_worker_returns_the_same_rows_on_each() {
    let scan = parquet_scan_of(files(&["t.parquet"]), None);
    assert!(replicated_build_bytes(&scan, 0).is_some());
    let limited: Arc<dyn ExecutionPlan> = Arc::new(
        datafusion::physical_plan::limit::GlobalLimitExec::new(Arc::clone(&scan), 0, Some(10)),
    );
    assert!(replicated_build_bytes(&limited, 0).is_none());
    let schema = scan.schema();
    let random: Arc<dyn PhysicalExpr> = Arc::new(
        datafusion::physical_expr::ScalarFunctionExpr::try_new(
            datafusion::functions::math::random(),
            vec![],
            &schema,
            Arc::new(ConfigOptions::default()),
        )
        .unwrap(),
    );
    let projected: Arc<dyn ExecutionPlan> = Arc::new(
        ProjectionExec::try_new(
            vec![
                (
                    Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
                    "a".to_string(),
                ),
                (random, "r".to_string()),
            ],
            Arc::clone(&scan),
        )
        .unwrap(),
    );
    assert!(replicated_build_bytes(&projected, 0).is_none());
    let mut inputs = StageInputs::default();
    assert!(!qualify::replicated(&projected, &mut inputs));
    assert_eq!(
        inputs.refused.map(|why| why.to_string()).as_deref(),
        Some("not_repeatable at ProjectionExec")
    );
}

#[test]
fn plans_that_read_no_table_files_stay_here_by_design() {
    let options = DistributedOptions::default();
    let workers = [worker("a", 4), worker("b", 4)];
    let codecs = &BUILTINS;
    let values: Arc<dyn ExecutionPlan> = Arc::new(
        datafusion::physical_plan::empty::EmptyExec::new(Arc::new(Schema::empty())),
    );
    assert_eq!(
        kept_here(&workers, &values, &options, codecs).unwrap(),
        Some(Unplaced::NoFiles)
    );
    // A scan whose table has no files reads none either.
    let empty_table = parquet_scan_of(vec![], None);
    assert_eq!(
        kept_here(&workers, &empty_table, &options, codecs).unwrap(),
        Some(Unplaced::NoFiles)
    );
    let scan = parquet_scan_of(files(&["t.parquet"]), None);
    assert_eq!(kept_here(&workers, &scan, &options, codecs).unwrap(), None);
    assert_eq!(
        kept_here(&[], &scan, &options, codecs).unwrap(),
        Some(Unplaced::NoWorkers)
    );
}

/// A plan join pruning did not act on loses what the summaries of join keys need of its
/// scans; one it acted on keeps it.
#[test]
fn scans_keep_their_bounds_only_where_join_pruning_acted() {
    use datafusion::common::Statistics;

    let mut unit = PartitionedFile::new("u.parquet", 1000);
    unit.statistics = Some(Arc::new(Statistics::new_unknown(&Schema::new(vec![
        Field::new("a", DataType::Int64, true),
    ]))));
    unit.extensions.insert(StatisticsForBounds);
    let whole = PartitionedFile::new("w.parquet", 1000);
    let scan = parquet_scan_of(vec![unit, whole], None);
    let (config, source) = parquet_scan(&scan).unwrap();
    let scan = DataSourceExec::from_data_source(
        FileScanConfigBuilder::from(config.clone())
            .with_source(Arc::new(source.clone().with_statistics_bounds(true)))
            .build(),
    ) as Arc<dyn ExecutionPlan>;
    assert!(!touched_by_join_pruning(&scan, 256 << 10).unwrap());
    let stripped = without_key_summary_scans(Arc::clone(&scan)).unwrap();
    let (config, source) = parquet_scan(&stripped).unwrap();
    assert!(!source.statistics_bounds());
    let units: Vec<_> = config.file_groups.iter().flat_map(|g| g.iter()).collect();
    assert!(units[0].statistics.is_none());
    // A scan that join pruning cut is acted on.
    let (config, _) = parquet_scan(&scan).unwrap();
    let mut pruned = config.file_groups[0][0].clone();
    pruned.extensions.insert(JoinPruned {
        bytes_before: 1,
        replicate_by_before: true,
    });
    let cut = DataSourceExec::from_data_source(
        FileScanConfigBuilder::from(config.clone())
            .with_file_groups(vec![vec![pruned].into()])
            .build(),
    ) as Arc<dyn ExecutionPlan>;
    assert!(touched_by_join_pruning(&cut, 256 << 10).unwrap());
}

/// An expression the remote codec cannot encode.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Unencodable;

impl std::fmt::Display for Unencodable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.fmt_sql(f)
    }
}

impl PhysicalExpr for Unencodable {
    fn data_type(&self, _schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, _batch: &RecordBatch) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("unencodable")
    }
}

/// A planner of an interactive query on `workers`, with the default options.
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

#[tokio::test]
async fn stages_the_codec_cannot_encode_stay_on_the_coordinator() {
    let (workers, options) = (
        [worker("a", 4), worker("b", 4)],
        DistributedOptions::default(),
    );
    let mut planner = planner(&workers, &options).await;
    let scan = parquet_scan_of(files(&["t.parquet"]), None);
    let filter = FilterExec::try_new(Arc::new(Unencodable), scan).unwrap();
    let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(Arc::new(filter)));
    assert!(planner.single_worker_plan(&plan).unwrap().is_none());
    assert!(!planner.cut(plan).unwrap().transformed);
}

#[tokio::test]
async fn gathering_and_finishing_rows_is_no_residue() {
    let (workers, options) = (
        [worker("a", 4), worker("b", 4)],
        DistributedOptions::default(),
    );
    let mut planner = planner(&workers, &options).await;
    let scan = parquet_scan_of(files(&["t.parquet", "u.parquet"]), None);
    let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(scan));
    let placed = planner
        .cut_checked(Arc::clone(&plan), &ConfigOptions::default())
        .unwrap()
        .unwrap();
    assert!(placed.exists(|node| Ok(node.is::<GatherExec>())).unwrap());
    assert!(coordinator_residue(&placed).unwrap().is_empty());
    assert_eq!(
        stripped_dynamic_filters(&plan, &placed, &BUILTINS).unwrap(),
        0
    );
    let summary = PlacementSummary {
        class: PlacementClass::FanOut { workers: 2 },
        residue: vec![],
        stripped_filters: 0,
    };
    assert_eq!(summary.to_string(), "fan_out(2), full");
    let summary = PlacementSummary {
        class: PlacementClass::SingleWorker,
        residue: vec!["HashJoinExec".into(), "AggregateExec".into()],
        stripped_filters: 3,
    };
    assert_eq!(
        summary.to_string(),
        "single_worker, partial (HashJoinExec, AggregateExec); 3 dynamic filters stripped"
    );
}

#[tokio::test]
async fn stages_whose_scans_have_no_files_stay_on_the_coordinator() {
    let (workers, options) = (
        [worker("a", 4), worker("b", 4)],
        DistributedOptions::default(),
    );
    let mut planner = planner(&workers, &options).await;
    let plan: Arc<dyn ExecutionPlan> =
        Arc::new(CoalescePartitionsExec::new(parquet_scan_of(vec![], None)));
    assert!(!planner.cut(plan).unwrap().transformed);
}

#[tokio::test]
async fn scans_left_on_the_coordinator_lose_dynamic_filters_nothing_produces() {
    let (workers, options) = (
        [worker("a", 4), worker("b", 4)],
        DistributedOptions::default(),
    );
    let mut planner = planner(&workers, &options).await;
    let orphan = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::new(Column::new("a", 0))],
        lit(true),
    ));
    let staged = Arc::new(CoalescePartitionsExec::new(parquet_scan_of(
        files(&["t.parquet"]),
        None,
    )));
    // A scan without files stays on the coordinator.
    let kept = parquet_scan_of(vec![], Some(orphan));
    let plan = UnionExec::try_new(vec![staged, kept]).unwrap();
    let placed = planner
        .cut_checked(Arc::clone(&plan), &ConfigOptions::default())
        .unwrap()
        .unwrap();
    // The coordinator unions the gathered rows with those of a scan it reads itself, which
    // lost its filter.
    assert_eq!(
        coordinator_residue(&placed).unwrap(),
        ["UnionExec", "DataSourceExec"]
    );
    assert_eq!(
        stripped_dynamic_filters(&plan, &placed, &BUILTINS).unwrap(),
        1
    );
    let mut predicates = vec![];
    placed
        .apply(|node| {
            if let Some((_, source)) = parquet_scan(node) {
                predicates.push(source.filter().map(|p| p.to_string()));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert_eq!(predicates, [Some("true".to_string())]);
}

#[tokio::test]
async fn a_placement_that_strips_a_scan_s_dynamic_filter_counts_the_scan() {
    let (workers, options) = (
        [worker("a", 4), worker("b", 4)],
        DistributedOptions::default(),
    );
    let mut planner = planner(&workers, &options).await;
    let estimates = Estimates::unregistered();
    let orphan = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::new(Column::new("a", 0))],
        lit(true),
    ));
    // Nothing in the stage of the scan produces its filter: the scan reads its files whole.
    let filtered = parquet_scan_of(files(&["t.parquet", "u.parquet"]), Some(orphan));
    let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(Arc::clone(&filtered)));
    let placed = planner
        .cut_checked(Arc::clone(&plan), &ConfigOptions::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        stripped_dynamic_filters(&plan, &placed, &BUILTINS).unwrap(),
        1
    );
    let (config, _) = parquet_scan(&filtered).unwrap();
    let scanned = qualify::scan_bytes_of(config);
    assert!(scanned > 0);
    assert_eq!(
        unfiltered_scan_bytes(&plan, &placed, &estimates, &BUILTINS).unwrap(),
        scanned
    );
    // A scan without a dynamic filter loses none.
    let unfiltered: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(
        parquet_scan_of(files(&["t.parquet"]), None),
    ));
    let placed = planner
        .cut_checked(Arc::clone(&unfiltered), &ConfigOptions::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        unfiltered_scan_bytes(&unfiltered, &placed, &estimates, &BUILTINS).unwrap(),
        0
    );
}

#[tokio::test]
async fn workers_fetch_the_rows_of_the_top_n_of_their_splits() {
    let (workers, options) = (
        [worker("a", 4), worker("b", 4)],
        DistributedOptions::default(),
    );
    let mut planner = planner(&workers, &options).await;
    let ordering =
        LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))]).unwrap();
    let top = SortExec::new(ordering.clone(), scan_with_row_id("a"))
        .with_fetch(Some(10))
        .with_preserve_partitioning(true);
    let top = SortPreservingMergeExec::new(ordering.clone(), Arc::new(top)).with_fetch(Some(10));
    let fetch: Arc<dyn ExecutionPlan> = Arc::new(
        RowFetchExec::try_new(
            Arc::new(top),
            scan_with_row_id("b"),
            1,
            24,
            vec![(1, 0)],
            fetched_schema(),
        )
        .unwrap(),
    );
    let stage_of = |plan: &Arc<dyn ExecutionPlan>| {
        let gather = plan.downcast_ref::<GatherExec>().unwrap();
        gather.stage().name().to_string()
    };

    // Below a merge of the top-N of all, each worker fetches the rows of its own.
    let merge = |rows| -> Arc<dyn ExecutionPlan> {
        let merge = SortPreservingMergeExec::new(ordering.clone(), Arc::clone(&fetch));
        Arc::new(merge.with_fetch(Some(rows)))
    };
    let placed = planner.cut(merge(10)).unwrap().data;
    assert_eq!(stage_of(placed.children()[0]), "RowFetchExec");

    // So does each worker over the fetches of the rows of two scans, one over the other.
    let stacked: Arc<dyn ExecutionPlan> = Arc::new(
        RowFetchExec::try_new(
            Arc::clone(&fetch),
            scan_with_row_id("b"),
            1,
            24,
            vec![(1, 0)],
            fetched_schema(),
        )
        .unwrap(),
    );
    let merged = SortPreservingMergeExec::new(ordering.clone(), stacked).with_fetch(Some(10));
    let placed = planner.cut(Arc::new(merged)).unwrap().data;
    assert_eq!(stage_of(placed.children()[0]), "RowFetchExec");

    // A gather of more rows, or of every row, would return rows of each worker's top-N
    // that are not in the top-N of all: the coordinator merges them and fetches the rows.
    let gathers = [
        merge(11),
        Arc::new(CoalescePartitionsExec::new(Arc::clone(&fetch))),
    ];
    for gather in gathers {
        let placed = planner.cut(gather).unwrap().data;
        let fetch = placed.children()[0];
        assert_eq!(fetch.name(), "RowFetchExec");
        let top = fetch.children()[0].children()[0];
        assert_eq!(stage_of(top), "SortExec(TopK)");
    }
}

#[tokio::test]
async fn window_group_limits_below_an_exchange_run_in_the_stage_that_feeds_it() {
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use lakeserve_execution::window_group_limit::{Placement, Ranked, WindowGroupLimitExec};

    let (workers, options) = (
        [worker("a", 4), worker("b", 4)],
        DistributedOptions::default(),
    );
    let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
    let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::clone(&a))]).unwrap();
    let cut = |input: Arc<dyn ExecutionPlan>, placement| -> Arc<dyn ExecutionPlan> {
        Arc::new(
            WindowGroupLimitExec::try_new(
                input,
                vec![Arc::clone(&a)],
                ordering.clone(),
                1,
                Ranked::Rows,
                placement,
                1 << 15,
            )
            .unwrap(),
        )
    };
    // A sort of hash-partitioned rows, as below a window, with or without the cuts.
    let plan = |cuts: bool| -> Arc<dyn ExecutionPlan> {
        let mut input = parquet_scan_of(files(&["t.parquet", "u.parquet"]), None);
        if cuts {
            input = cut(input, Placement::BelowExchange);
        }
        let partitioning = Partitioning::Hash(vec![Arc::clone(&a)], 8);
        input = Arc::new(RepartitionExec::try_new(input, partitioning).unwrap());
        if cuts {
            input = cut(input, Placement::BelowSort);
        }
        let sort = SortExec::new(ordering.clone(), input).with_preserve_partitioning(true);
        Arc::new(CoalescePartitionsExec::new(Arc::new(sort)))
    };
    // The nodes of a placed plan, those of its stages in brackets, without the cuts.
    fn shape(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<String>) {
        if let Some(gather) = plan.downcast_ref::<GatherExec>() {
            out.push("[".to_string());
            shape(gather.stage(), out);
            out.push("]".to_string());
        } else if !plan.is::<WindowGroupLimitExec>() {
            out.push(plan.name().to_string());
        }
        for child in plan.children() {
            shape(child, out);
        }
    }
    let mut shapes = vec![];
    for cuts in [false, true] {
        let mut planner = planner(&workers, &options).await;
        let placed = planner.cut(plan(cuts)).unwrap();
        assert!(placed.transformed);
        let mut out = vec![];
        shape(&placed.data, &mut out);
        shapes.push(out);
        // The partial cut runs in the stage below the exchange, the final one here.
        let mut stages = vec![];
        placed
            .data
            .apply(|node| {
                if let Some(gather) = node.downcast_ref::<GatherExec>() {
                    stages.push(gather.stage().name().to_string());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        let staged = if cuts {
            "WindowGroupLimitExec"
        } else {
            "DataSourceExec"
        };
        assert_eq!(stages, [staged]);
        if cuts {
            let shown = displayable(placed.data.as_ref()).indent(true).to_string();
            assert!(shown.contains("WindowGroupLimitExec: final"), "{shown}");
        }
        // A query that runs whole on one worker carries both.
        assert!(planner.single_worker_plan(&plan(cuts)).unwrap().is_some());
    }
    assert_eq!(shapes[0], shapes[1]);
}

/// A scan of an `a` column whose files are in `groups` groups of the buckets of `a`, of
/// two files each.
fn bucketed_scan(table: &str, groups: usize) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    let file_groups = (0..groups)
        .map(|group| {
            FileGroup::new(vec![
                PartitionedFile::new(format!("{table}/{group}-0.parquet"), 1000),
                PartitionedFile::new(format!("{table}/{group}-1.parquet"), 10 << 20),
            ])
        })
        .collect();
    let partitioning = KeyGroupedPartitioning::try_new(
        vec![Arc::new(Column::new("a", 0))],
        vec![Arc::from(format!("iceberg.bucket(long)[{groups}]"))],
        groups,
    )
    .unwrap();
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::local_filesystem(),
        Arc::new(ParquetSource::new(schema)),
    )
    .with_file_groups(file_groups)
    .with_output_partitioning(Some(Partitioning::KeyGrouped(partitioning)))
    .build();
    DataSourceExec::from_data_source(config)
}

/// The paths of the files of each group of each scan of `plan`.
fn scan_groups(plan: &Arc<dyn ExecutionPlan>) -> Vec<Vec<Vec<String>>> {
    let mut scans = vec![];
    plan.apply(|node| {
        if let Some((config, _)) = parquet_scan(node) {
            scans.push(
                config
                    .file_groups
                    .iter()
                    .map(|group| {
                        group
                            .iter()
                            .map(|file| file.object_meta.location.to_string())
                            .collect()
                    })
                    .collect(),
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    scans
}

#[tokio::test]
async fn workers_read_whole_bucket_groups_of_every_scan_of_a_join() {
    let workers = [worker("a", 4), worker("b", 4), worker("c", 2)];
    let options = DistributedOptions {
        single_worker_threshold: 0,
        ..Default::default()
    };
    let mut planner = planner(&workers, &options).await;
    let (left, right) = (bucketed_scan("l", 8), bucketed_scan("r", 8));
    let join: Arc<dyn ExecutionPlan> = Arc::new(
        hash_join(
            Arc::clone(&left),
            Arc::clone(&right),
            JoinType::Full,
            PartitionMode::Partitioned,
        )
        .build()
        .unwrap(),
    );
    let Some(StagePlan::Leaf { plan, partitioned }) = planner.stage_plan(&join).unwrap() else {
        panic!("a join of bucket groups is a leaf stage");
    };
    let assignments = planner.place_leaf(&partitioned, false);
    assert!(assignments.len() > 1, "the groups spread over the workers");
    let mut placed = vec![0; 8];
    for assignment in assignments {
        let groups = assignment.groups.clone().unwrap();
        let task = planner.with_splits(plan, &partitioned, assignment).unwrap();
        // The worker's plan still reads groups that line up, as distribution needs.
        check_plan_tree_sanity(&task, &ConfigOptions::default().optimizer).unwrap();
        let [left_groups, right_groups] = scan_groups(&task).try_into().unwrap();
        for (scan, original) in [(left_groups, &left), (right_groups, &right)] {
            assert_eq!(scan.len(), 8);
            for (group, files) in scan.iter().enumerate() {
                if groups.contains(&group) {
                    assert_eq!(files, &scan_groups(original)[0][group]);
                } else {
                    assert!(files.is_empty());
                }
            }
        }
        for group in groups {
            placed[group] += 1;
        }
    }
    assert_eq!(placed, [1; 8], "every group is read once, of both scans");
}

/// Each stream of a cold scan waits for its store one file after another, so a scan that every
/// worker reads whole is read in as many as one split between them.
#[tokio::test]
async fn a_repeated_scan_is_read_in_as_many_partitions_as_a_split_one() {
    let workers = [worker("a", 4), worker("b", 4)];
    let options = DistributedOptions {
        single_worker_threshold: 0,
        ..Default::default()
    };
    let mut planner = planner(&workers, &options).await;
    let few = files_of("few", 3, 1 << 20);
    let repeated = files_of("repeated", 40, 1 << 20);
    let bucketed = bucketed_scan("bucketed", 2);
    let fact = files_of("fact", 40, 8 << 20);
    let mut plan = Arc::clone(&fact);
    for build in [&few, &repeated, &bucketed] {
        plan = hash_join(
            Arc::new(CoalescePartitionsExec::new(Arc::clone(build))),
            plan,
            JoinType::Inner,
            PartitionMode::CollectLeft,
        )
        .build_exec()
        .unwrap();
    }
    let Some(StagePlan::Leaf { plan, partitioned }) = planner.stage_plan(&plan).unwrap() else {
        panic!("collected joins of scans are a leaf stage");
    };
    let assignments = planner.place_leaf(&partitioned, false);
    assert_eq!(assignments.len(), 2);
    for assignment in assignments {
        let task = planner.with_splits(plan, &partitioned, assignment).unwrap();
        check_plan_tree_sanity(&task, &ConfigOptions::default().optimizer).unwrap();
        let scans = scan_groups(&task);
        let of = |table: &str| -> &Vec<Vec<String>> {
            let reads =
                |scan: &&Vec<Vec<String>>| scan.iter().flatten().any(|f| f.starts_with(table));
            scans.iter().find(reads).unwrap()
        };
        assert_eq!(of("fact").len(), 4 * options.scan_partitions_per_core);
        assert_eq!(of("repeated").len(), 4 * options.scan_partitions_per_core);
        // Every file of it once, and no more groups than files.
        let mut read: Vec<_> = of("repeated").iter().flatten().collect();
        read.sort();
        read.dedup();
        assert_eq!(read.len(), 40);
        assert_eq!(of("repeated").iter().flatten().count(), 40);
        assert_eq!(of("few").len(), 3);
        // Groups that hold the buckets of a key stay as they are.
        assert_eq!(of("bucketed"), &scan_groups(&bucketed)[0]);
    }
}

#[tokio::test]
async fn stages_reading_bucket_groups_alongside_other_scans_stay_on_the_coordinator() {
    let workers = [worker("a", 4), worker("b", 4)];
    let options = DistributedOptions::default();
    let mut planner = planner(&workers, &options).await;
    let union: Arc<dyn ExecutionPlan> = UnionExec::try_new(vec![
        bucketed_scan("l", 4),
        parquet_scan_of(files(&["t.parquet"]), None),
    ])
    .unwrap();
    assert!(planner.stage_plan(&union).unwrap().is_none());
    let union: Arc<dyn ExecutionPlan> =
        UnionExec::try_new(vec![bucketed_scan("l", 4), bucketed_scan("r", 4)]).unwrap();
    assert!(planner.stage_plan(&union).unwrap().is_some());
}

#[tokio::test]
async fn key_groups_of_a_probe_every_worker_reads_whole_are_not_read_as_groups() {
    let workers = [worker("a", 4), worker("b", 4)];
    let options = DistributedOptions {
        single_worker_threshold: 0,
        ..Default::default()
    };
    let mut planner = planner(&workers, &options).await;
    // The interleaved probe qualifies only read whole, so the build side is split.
    let probe: Arc<dyn ExecutionPlan> = Arc::new(
        InterleaveExec::try_new(vec![bucketed_scan("l", 4), bucketed_scan("r", 4)]).unwrap(),
    );
    let build = parquet_scan_of(files(&["s/0.parquet", "s/1.parquet"]), None);
    let join: Arc<dyn ExecutionPlan> = Arc::new(
        hash_join(build, probe, JoinType::Inner, PartitionMode::CollectLeft)
            .build()
            .unwrap(),
    );
    assert!(matches!(
        join.output_partitioning(),
        Partitioning::KeyGrouped(_)
    ));
    // An aggregation of the probe's key groups would see each key once per worker.
    let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 1));
    let aggregate: Arc<dyn ExecutionPlan> = Arc::new(
        AggregateExec::try_new(
            AggregateMode::SinglePartitioned,
            PhysicalGroupBy::new_single(vec![(key, "a".to_string())]),
            vec![],
            vec![],
            Arc::clone(&join),
            join.schema(),
        )
        .unwrap(),
    );
    assert!(planner.stage_plan(&aggregate).unwrap().is_none());
}

#[tokio::test]
async fn a_session_plans_what_tells_the_rows_of_its_exchanges_apart_only_if_it_reuses_them() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::physical_plan::fingerprint::{Fingerprint, fingerprint_plan, no_rule};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use lakeserve_execution::options::default_session_options;

    use crate::runtime_filter::filter_id;

    // Two workers that exchange rows.
    let secret = Secret::new(b"fingerprints");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut membership = coordinator.membership();
    let mut registrations = vec![];
    for id in ["a", "b"] {
        let info = WorkerInfo {
            address: "127.0.0.1:1".into(),
            build_fingerprint: build_fingerprint(),
            ..worker(id, 2)
        };
        let runtime = Handle::current();
        let registered = lakeserve_mesh::register(address, &secret, info, &runtime);
        registrations.push(registered.await.unwrap());
    }
    membership
        .wait_for(|membership| membership.workers.len() == 2)
        .await
        .unwrap();
    let cluster = Cluster::new(coordinator);
    // A join of two tables on `a`, each hashed by it between the workers.
    let hashed = |path: &str| -> Arc<dyn ExecutionPlan> {
        let keys = Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4);
        let scan = parquet_scan_of(files(&[path]), None);
        Arc::new(RepartitionExec::try_new(scan, keys).unwrap())
    };
    let join = hash_join(
        hashed("l.parquet"),
        hashed("r.parquet"),
        JoinType::Inner,
        PartitionMode::Partitioned,
    );
    let join: Arc<dyn ExecutionPlan> = Arc::new(join.build().unwrap());
    // Whether a session with the options has the fingerprints: one whose queries keep the
    // rows of parts of their plans, or whose joins keep their tables.
    for (enabled, subplans, join_builds, reuses) in [
        (false, true, true, false),
        (true, true, true, true),
        (true, false, true, true),
        (true, true, false, true),
        (true, false, false, false),
    ] {
        let mut config = default_session_options();
        for (option, value) in [
            (
                "lakeserve.distributed.single_worker_threshold",
                "0".to_string(),
            ),
            ("lakeserve.reuse.enabled", enabled.to_string()),
            ("lakeserve.reuse.subplans", subplans.to_string()),
            ("lakeserve.reuse.join_builds", join_builds.to_string()),
        ] {
            config.set(option, &value).unwrap();
        }
        let plan = Arc::clone(&join);
        let config = SessionConfig::from(config);
        let placed = distribute(&cluster, plan, &config)
            .map(Distributed::into_plan)
            .unwrap()
            .unwrap();
        let gather = placed.children()[0].downcast_ref::<GatherExec>().unwrap();
        let salt = Fingerprint::from_bytes([0; 16]);
        let gathered = fingerprint_plan(gather, &salt, &no_rule);
        assert_eq!(gathered.fingerprint.is_ok(), reuses, "{gathered:?}");
        assert_eq!(gather.tasks().len(), 2);
        for task in gather.tasks() {
            // The join's filter of the exchange of its probe side is planned either way.
            let [build] = task.filter_builds.as_slice() else {
                panic!("one filter: {:?}", task.filter_builds);
            };
            let [first, second] = task.inputs.as_slice() else {
                panic!("two exchanges: {:?}", task.inputs);
            };
            assert_ne!(first.exchange, second.exchange);
            for input in [first, second] {
                assert_eq!(input.partition_count, 4);
                assert!(!input.partial);
                if !reuses {
                    assert!(input.fingerprint.is_empty() && input.filters.is_empty());
                    continue;
                }
                assert_eq!(input.fingerprint.len(), 16);
                // Its id is with the exchange that it filters, and with no other.
                let filtered = input.exchange == build.exchange;
                let filters = filtered.then(|| filter_id(build.exchange, build.filter));
                assert_eq!(input.filters, filters.into_iter().collect::<Vec<_>>());
            }
            // The rows of the two tables are not the same.
            assert!(!reuses || first.fingerprint != second.fingerprint);
        }
    }
    // A query that carries the fingerprints of its nodes plans its stages and exchanges with
    // them, which walk each scan once for the query.
    let scans = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&scans);
    let fingerprints = PlanFingerprints::new(Fingerprint::from_bytes([1; 16]), move |node, _| {
        if node.is::<DataSourceExec>() {
            counted.fetch_add(1, Ordering::Relaxed);
        }
        None
    });
    let mut config = default_session_options();
    for option in [
        "lakeserve.distributed.single_worker_threshold=0",
        "lakeserve.reuse.subplans=true",
    ] {
        let (option, value) = option.split_once('=').unwrap();
        config.set(option, value).unwrap();
    }
    let config = SessionConfig::from(config).with_extension(Arc::new(fingerprints));
    let plan = Arc::clone(&join);
    distribute(&cluster, plan, &config)
        .map(Distributed::into_plan)
        .unwrap()
        .unwrap();
    assert_eq!(scans.load(Ordering::Relaxed), 2);
}

/// A query whose scan join pruning cut to a few small units is placed by what its joins see,
/// the scan before pruning: it fans out when that is large, though the survivors are small
/// and few, and runs on one worker when that is small too.
#[tokio::test]
async fn a_pruned_query_is_placed_by_the_work_before_pruning() {
    let workers = [worker("a", 8), worker("b", 8)];
    let options = DistributedOptions::default();
    let planner = planner(&workers, &options).await;
    let pruned = |before: u64| {
        let mut units = files(&["t/data/a.parquet", "t/data/b.parquet"]);
        for unit in &mut units {
            unit.extensions.insert(JoinPruned {
                bytes_before: before,
                replicate_by_before: true,
            });
        }
        parquet_scan_of(units, None)
    };
    let fanned = JOIN_PRUNING
        .fanned_out
        .load(std::sync::atomic::Ordering::Relaxed);
    let large = pruned(options.single_worker_threshold * 100);
    let scans = SingleWorkerScans::of(&large, 0).unwrap().unwrap();
    assert!(scans.pruned);
    assert!(scans.bytes <= options.single_worker_threshold);
    assert!(planner.single_worker_plan(&large).unwrap().is_none());
    assert!(
        JOIN_PRUNING
            .fanned_out
            .load(std::sync::atomic::Ordering::Relaxed)
            > fanned
    );
    let small = pruned(1000);
    assert!(planner.single_worker_plan(&small).unwrap().is_some());
    // Without pruning, the same small scan runs on one worker as before.
    let plain = parquet_scan_of(files(&["t/data/a.parquet", "t/data/b.parquet"]), None);
    assert!(!SingleWorkerScans::of(&plain, 0).unwrap().unwrap().pruned);
    assert!(planner.single_worker_plan(&plain).unwrap().is_some());
}

#[test]
fn a_query_runs_on_a_single_worker_when_small_few_ranged_or_on_the_only_worker() {
    let small = DistributedOptions::default().single_worker_threshold;
    let four = [
        worker("a", 8),
        worker("b", 8),
        worker("c", 4),
        worker("d", 8),
    ];
    assert!(runs_on_single_worker(small, 100, &four, small));
    assert!(!runs_on_single_worker(small + 1, 5, &four, small));
    // As many ranges as the smallest worker has cores, while one worker reads them fast.
    assert!(runs_on_single_worker(small + 1, 4, &four, small));
    assert!(runs_on_single_worker(4 * small, 4, &four, small));
    assert!(!runs_on_single_worker(4 * small + 1, 4, &four, small));
    assert!(runs_on_single_worker(small + 1, 100, &four[..1], small));
}

/// A scan of an `a` column over `count` files of 256 MiB, each a group of its own: more than a
/// single worker reads, or every worker of a stage reads whole.
fn fact_scan(table: &str, count: usize) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    let groups = (0..count)
        .map(|file| {
            FileGroup::new(vec![PartitionedFile::new(
                format!("{table}/{file}.parquet"),
                256 << 20,
            )])
        })
        .collect();
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::local_filesystem(),
        Arc::new(ParquetSource::new(schema)),
    )
    .with_file_groups(groups)
    .build();
    DataSourceExec::from_data_source(config)
}

/// `SELECT count(a) AS a FROM input`: the partial counts of its partitions, gathered and
/// finished.
fn count_of(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let schema = input.schema();
    let count = Arc::new(
        AggregateExprBuilder::new(count_udaf(), vec![Arc::new(Column::new("a", 0))])
            .schema(Arc::clone(&schema))
            .alias("a")
            .build()
            .unwrap(),
    );
    let aggregate = |mode: AggregateMode, input: Arc<dyn ExecutionPlan>| {
        Arc::new(
            AggregateExec::try_new(
                mode,
                PhysicalGroupBy::default(),
                vec![Arc::clone(&count)],
                vec![None],
                input,
                Arc::clone(&schema),
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>
    };
    let partial = aggregate(AggregateMode::Partial, input);
    aggregate(
        AggregateMode::Final,
        Arc::new(CoalescePartitionsExec::new(partial)),
    )
}

/// The scans that `placed` leaves here, outside its stages, and the number of its gathers.
fn scans_here_and_gathers(placed: &Arc<dyn ExecutionPlan>) -> (usize, usize) {
    let (mut scans, mut gathers) = (0, 0);
    placed
        .apply(|node| {
            if node.is::<GatherExec>() {
                gathers += 1;
                return Ok(TreeNodeRecursion::Jump);
            }
            scans += usize::from(node.is::<DataSourceExec>());
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    (scans, gathers)
}

/// `SELECT a, count(a) FROM input GROUP BY a`, its partial counts hashed by `a` over
/// `partitions` partitions, as a partitioned aggregation reads them.
fn grouped_count_of(input: Arc<dyn ExecutionPlan>, partitions: usize) -> Arc<dyn ExecutionPlan> {
    use datafusion::physical_plan::repartition::RepartitionExec;

    let key = || -> Arc<dyn PhysicalExpr> { Arc::new(Column::new("a", 0)) };
    let count = Arc::new(
        AggregateExprBuilder::new(count_udaf(), vec![key()])
            .schema(input.schema())
            .alias("n")
            .build()
            .unwrap(),
    );
    let group = || PhysicalGroupBy::new_single(vec![(key(), "a".to_string())]);
    let partial: Arc<dyn ExecutionPlan> = Arc::new(
        AggregateExec::try_new(
            AggregateMode::Partial,
            group(),
            vec![Arc::clone(&count)],
            vec![None],
            Arc::clone(&input),
            input.schema(),
        )
        .unwrap(),
    );
    let hashed: Arc<dyn ExecutionPlan> = Arc::new(
        RepartitionExec::try_new(
            Arc::clone(&partial),
            Partitioning::Hash(vec![key()], partitions),
        )
        .unwrap(),
    );
    Arc::new(
        AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            group(),
            vec![count],
            vec![None],
            hashed,
            partial.schema(),
        )
        .unwrap(),
    )
}

/// A small dimension joined to a large probe side that only an exchange splits, such as an
/// aggregation by other keys: the stage that holds the join reads the dimension whole on every
/// worker, and the probe side's scans are split between the workers below an exchange, rather
/// than the one worker holding the dimension's only file running the whole probe side.
#[tokio::test]
async fn an_inner_join_splits_its_larger_side_between_the_workers() {
    let workers = [worker("a", 4), worker("b", 4)].map(|mut worker| {
        worker.address = format!("{}:1", worker.id);
        worker
    });
    let options = DistributedOptions::default();
    let mut planner = planner(&workers, &options).await;
    let dimension = parquet_scan_of(files(&["dim.parquet"]), None);
    // 1.75 GiB: within what every worker of a stage may read whole, so that only the choice of
    // the side to repeat keeps the fact scan from being read whole.
    let fact = fact_scan("fact", 7);
    let (dimension_id, fact_id) = (node_id(&dimension), node_id(&fact));
    let join: Arc<dyn ExecutionPlan> = Arc::new(
        hash_join(
            dimension,
            grouped_count_of(fact, 8),
            JoinType::Inner,
            PartitionMode::CollectLeft,
        )
        .build()
        .unwrap(),
    );
    let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(Arc::clone(&join)));
    assert!(planner.single_worker_plan(&plan).unwrap().is_none());
    assert_eq!(
        replicated_scans(&plan, 0),
        HashSet::from([dimension_id]),
        "only the dimension is read whole by every worker"
    );
    let placed = planner
        .cut_checked(Arc::clone(&plan), &ConfigOptions::default())
        .unwrap()
        .unwrap();
    assert!(coordinator_residue(&placed).unwrap().is_empty());
    assert_eq!(scans_here_and_gathers(&placed).0, 0);
    // The fact scan's files are split between the workers of its stage.
    let Some(StagePlan::Intermediate { inputs, .. }) = planner.stage_plan(&join).unwrap() else {
        panic!("the join runs above an exchange of the aggregation's input");
    };
    let [input] = inputs.as_slice() else {
        panic!("one exchanged input");
    };
    let StagePlan::Leaf { partitioned, .. } = &input.input else {
        panic!("the fact scan is a leaf stage");
    };
    let split: Vec<usize> = partitioned.iter().map(|scan| scan.node).collect();
    assert_eq!(split, [fact_id]);
    assert!(planner.place_leaf(partitioned, false).len() > 1);
}

/// A scan of an `a` column over `count` files of `bytes` each, one group.
fn files_of(table: &str, count: usize, bytes: u64) -> Arc<dyn ExecutionPlan> {
    let files = (0..count)
        .map(|file| PartitionedFile::new(format!("{table}/{file}.parquet"), bytes))
        .collect();
    parquet_scan_of(files, None)
}

/// Records the owner of each range of `scan` as a reader of it, as a fanned-out stage of another
/// query leaves it.
fn read_by_owners(planner: &StagePlanner<'_>, scan: &Arc<dyn ExecutionPlan>) {
    let config = parquet_scan(scan).unwrap().0;
    let columns = qualify::read_column_names(config);
    for split in split::reading(split::split_files(qualify::scan_files(config)), &columns) {
        let location = split.file.object_meta.location.as_ref();
        let owner = split::ranked_workers(planner.workers, location, split.range)[0];
        planner
            .query
            .cluster
            .locality()
            .record(&planner.workers[owner].id, &split::reads([&split])[..]);
    }
}

/// A query small enough for one worker runs whole on one unless spreading it over the owners of
/// its ranges is estimated to cost less: on idle workers, when the owners hold its ranges.
#[tokio::test]
async fn a_small_query_spreads_over_the_owners_that_hold_its_ranges() {
    let workers = [
        worker("a", 4),
        worker("b", 4),
        worker("c", 4),
        worker("d", 4),
    ];
    let options = DistributedOptions::default();
    // 96 MiB over 12 files: within `single_worker_threshold`, its ranges over every worker.
    let scan = files_of("t", 12, 8 << 20);
    let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(Arc::clone(&scan)));
    let mut placer = planner(&workers, &options).await;
    // No worker is known to hold its ranges: it runs whole.
    assert!(placer.single_worker_plan(&plan).unwrap().is_some());
    // Once each range's owner read it, it is read there.
    read_by_owners(&placer, &scan);
    assert!(placer.single_worker_plan(&plan).unwrap().is_none());
    // A stage small enough for one worker within a query is placed alike.
    let Some(StagePlan::Leaf { partitioned, .. }) = placer.stage_plan(&scan).unwrap() else {
        panic!("a scan is a leaf stage");
    };
    assert!(placer.place_leaf(&partitioned, false).len() > 1);
    // With another task running, locality alone can still justify spreading.
    let running = placer.query.cluster.start_task("a");
    assert!(placer.single_worker_plan(&plan).unwrap().is_none());
    assert!(placer.place_leaf(&partitioned, false).len() > 1);
    drop(running);
    // Without `spread_by_cost` it runs whole on the worker owning the most of it.
    let whole = DistributedOptions {
        spread_by_cost: false,
        ..Default::default()
    };
    let placer = planner(&workers, &whole).await;
    read_by_owners(&placer, &scan);
    assert!(placer.single_worker_plan(&plan).unwrap().is_some());
    assert_eq!(placer.place_leaf(&partitioned, false).len(), 1);
}

#[tokio::test]
async fn learning_must_cover_the_cost_of_opening_a_scan_on_new_workers() {
    let workers = [worker("a", 4), worker("b", 4)];
    let options = DistributedOptions::default();
    let placer = planner(&workers, &options).await;
    let cluster = &placer.query.cluster;
    let now = std::time::Instant::now();
    let sample = lakeserve_mesh::proto::TaskCost {
        cpu_us: 200_000,
        elapsed_us: 60_000,
    };
    let first = History::observe(None, sample, now);
    let history = History::observe(Some(first), sample, now);
    assert_eq!(
        history.price(&cluster.recent(&workers), 1 << 20, &workers, &options, true),
        None
    );
    let cheaper = DistributedOptions {
        dynamic_scans_cold_us: 10_000,
        ..options.clone()
    };
    assert_eq!(
        history.price(&cluster.recent(&workers), 1 << 20, &workers, &cheaper, true),
        Some(0.2)
    );
    assert_eq!(
        history.price(
            &cluster.recent(&workers),
            300 << 20,
            &workers,
            &cheaper,
            true
        ),
        None
    );
}

#[tokio::test]
async fn measured_local_scans_can_share_file_pages_without_sharing_cpu_history() {
    let mut workers = [worker("a", 4), worker("b", 4)];
    workers[0].address = "127.0.0.1:1".into();
    workers[1].address = "[::1]:2".into();
    let options = DistributedOptions::default();
    let mut placer = planner(&workers, &options).await;
    let cluster = placer.query.cluster.clone();
    let scan = files_of("t", 12, 8 << 20);
    let scans = SingleWorkerScans::of(&scan, 0).unwrap().unwrap();
    let reads = split::reads(&scans.splits[0].1);
    let weigh = |workers: &[WorkerInfo]| {
        single_worker_ranking(
            &cluster,
            &scan,
            &scans,
            true,
            workers,
            &options,
            Weighing::Predict,
        )
    };
    let key = weigh(&workers).work.unwrap();
    let sample = lakeserve_mesh::proto::TaskCost {
        cpu_us: 200_000,
        elapsed_us: 60_000,
    };
    // A confirmed CPU price alone cannot make unseen columns cheap.
    cluster.observe_work(key, sample);
    assert!(weigh(&workers).measured.is_none());
    cluster.observe_work(key, sample);
    assert!(weigh(&workers).ranking.is_some());

    // One worker has read every range. Opening half of them from object storage
    // would cost much more than the CPU time that spreading can save.
    cluster.locality().record("a", &reads[..]);
    let local = weigh(&workers);
    assert_eq!(local.measured, Some(0.2));
    assert!(local.ranking.is_none());
    assert!(local.shared_pages);
    // A single worker with a core per range needs no extra scan slots.
    let mut wide = workers.clone();
    for worker in &mut wide {
        worker.cores = 12;
    }
    assert!(weigh(&wide).ranking.is_some());
    // The adaptive split must not advertise new worker-local cache hits
    // to cheaper expressions or to scans placed under load.
    assert!(placer.single_worker_plan(&scan).unwrap().is_none());
    let Some(StagePlan::Leaf { partitioned, .. }) = placer.stage_plan(&scan).unwrap() else {
        panic!("expected a leaf scan");
    };
    let gather = placer
        .leaf_gather(&scan, &partitioned, GatherMode::Union { fetch: None })
        .unwrap()
        .unwrap();
    let tasks = gather.downcast_ref::<GatherExec>().unwrap().tasks();
    assert_eq!(tasks.len(), 2);
    assert!(tasks.iter().all(|task| task.reads.is_empty()));

    let mut remote = workers.clone();
    remote[1].address = "192.0.2.1:2".into();
    assert!(weigh(&remote).ranking.is_some());
    let different = count_of(Arc::clone(&scan));
    assert!(
        single_worker_ranking(
            &cluster,
            &different,
            &scans,
            true,
            &workers,
            &options,
            Weighing::Predict
        )
        .ranking
        .is_some()
    );
    // Ordinary switching continues to accrue the same savings. Once
    // spreading pays for itself, it can again establish worker affinity.
    let switched = (0..64).any(|_| {
        let next = single_worker_ranking(
            &cluster,
            &scan,
            &scans,
            true,
            &workers,
            &options,
            Weighing::Place,
        );
        assert!(next.ranking.is_none());
        !next.shared_pages
    });
    assert!(switched);
    let _running = cluster.start_task("b");
    assert!(weigh(&workers).ranking.is_some());
}

#[test]
fn shared_pages_require_local_files_and_known_worker_addresses_on_one_host() {
    let mut workers = [worker("a", 4), worker("b", 4)];
    let scan = files_of("t", 2, 1 << 20);
    let mut scans = SingleWorkerScans::of(&scan, 0).unwrap().unwrap();
    assert!(!scans.shares_page_cache(&workers));
    workers[0].address = "192.0.2.1:1".into();
    workers[1].address = "192.0.2.1:2".into();
    assert!(scans.shares_page_cache(&workers));
    for other in ["", "unknown:2", "0.0.0.0:2", "192.0.2.2:2"] {
        workers[1].address = other.into();
        assert!(!scans.shares_page_cache(&workers));
    }
    workers[1].address = "192.0.2.1:2".into();
    for store in ["s3://bucket/", "file://other/", "memory:///"] {
        scans.files[1].0 = store;
        assert!(!scans.shares_page_cache(&workers));
    }
}

#[tokio::test]
async fn only_the_measured_query_spreads_its_small_scan() {
    let workers = [
        worker("a", 4),
        worker("b", 4),
        worker("c", 4),
        worker("d", 4),
    ];
    let options = DistributedOptions::default();
    let scan = files_of("t", 16, 256 << 10);
    let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(Arc::clone(&scan)));
    let mut placer = planner(&workers, &options).await;
    let cluster = placer.query.cluster.clone();
    let scans = SingleWorkerScans::of(&plan, options.replicated_rows_inline_max_size)
        .unwrap()
        .unwrap();
    let reads = split::reads(&scans.splits[0].1);
    for worker in &workers {
        cluster.locality().record(&worker.id, &reads[..]);
    }
    let weigh = |plan: &Arc<dyn ExecutionPlan>, weighing| {
        let scans = SingleWorkerScans::of(plan, options.replicated_rows_inline_max_size)
            .unwrap()
            .unwrap();
        single_worker_ranking(&cluster, plan, &scans, true, &workers, &options, weighing)
    };
    let first = weigh(&plan, Weighing::Place);
    assert!(first.ranking.is_some());
    let key = first.work.unwrap();
    let equivalent: Arc<dyn ExecutionPlan> =
        Arc::new(CoalescePartitionsExec::new(files_of("t", 16, 256 << 10)));
    assert_eq!(weigh(&equivalent, Weighing::Predict).work, Some(key));
    let limited: Arc<dyn ExecutionPlan> =
        Arc::new(GlobalLimitExec::new(Arc::clone(&plan), 0, Some(1)));
    for ineligible in [limited, bucketed_scan("bucket", 1), files_of("one", 1, 16)] {
        assert_eq!(weigh(&ineligible, Weighing::Place).work, None);
    }
    let sample = lakeserve_mesh::proto::TaskCost {
        cpu_us: 400_000,
        elapsed_us: 120_000,
    };
    cluster.observe_work(key, sample);
    assert!(weigh(&plan, Weighing::Predict).ranking.is_some());
    cluster.observe_work(key, sample);
    assert!(weigh(&plan, Weighing::Predict).ranking.is_none());
    // Even one other task can be joined by more short queries while
    // this scan runs. Leave the idle workers available to them.
    let running = cluster.start_task("c");
    for weighing in [Weighing::Predict, Weighing::Place] {
        let busy = weigh(&plan, weighing);
        assert_eq!(busy.work, None);
        assert_eq!(busy.measured, None);
        let ranking = busy.ranking.unwrap();
        assert_ne!(workers[ranking[0].0].id, "c");
    }
    drop(running);
    // No sample from the busy run can displace the idle observations.
    assert_eq!(weigh(&plan, Weighing::Predict).measured, Some(0.4));
    let different = weigh(&count_of(Arc::clone(&scan)), Weighing::Predict);
    assert!(different.work.is_some());
    assert_ne!(different.work, Some(key));
    assert!(different.ranking.is_some());
    assert!(placer.single_worker_plan(&plan).unwrap().is_none());
    let Some(StagePlan::Leaf { partitioned, .. }) = placer.stage_plan(&scan).unwrap() else {
        panic!("a scan is a leaf stage");
    };
    assert!(placer.place_leaf(&partitioned, false).len() > 1);
}

#[tokio::test]
async fn concurrent_placements_cannot_both_spend_idle_capacity_or_teach_the_next_scan() {
    let workers = [worker("a", 4), worker("b", 4)];
    let options = DistributedOptions::default();
    let placer = planner(&workers, &options).await;
    let cluster = &placer.query.cluster;
    let scan = files_of("t", 16, 256 << 10);
    let scans = SingleWorkerScans::of(&scan, 0).unwrap().unwrap();
    let weigh =
        |when| single_worker_ranking(cluster, &scan, &scans, true, &workers, &options, when);
    let first = cluster.start_query();
    let key = weigh(Weighing::Place).work.unwrap();
    // The first query hasn't dispatched any tasks yet.
    assert_eq!(weigh(Weighing::Predict).work, None);
    let second = cluster.start_query();
    assert_eq!(weigh(Weighing::Place).work, None);
    drop(second);
    cluster.observe_work(
        key,
        lakeserve_mesh::proto::TaskCost {
            cpu_us: 400_000,
            elapsed_us: 120_000,
        },
    );
    assert!(cluster.previous_choice(0, Some(key)).1.is_none());
    drop(first);
    assert_eq!(weigh(Weighing::Predict).work, None);
}

#[tokio::test]
async fn a_limit_skips_learning_but_does_not_spend_switching_savings_twice() {
    let workers = [worker("a", 4), worker("b", 4)];
    let options = DistributedOptions::default();
    let scan = files_of("t", 2, 32 << 20);
    let plan: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(
        Arc::new(CoalescePartitionsExec::new(Arc::clone(&scan))),
        0,
        Some(1),
    ));
    let mut placer = planner(&workers, &options).await;
    let scans = SingleWorkerScans::of(&plan, 0).unwrap().unwrap();
    let reads = split::reads(&scans.splits[0].1);
    placer.query.cluster.locality().record("a", &reads[..]);
    // Moving the second range is initially expensive. Once the savings
    // cover the move, another weighing at the leaf would undo it.
    assert!(placer.single_worker_plan(&plan).unwrap().is_some());
    assert!((0..100).any(|_| placer.single_worker_plan(&plan).unwrap().is_none()));
    assert!(placer.single_scan.borrow().as_ref().unwrap().work.is_none());
    let Some(StagePlan::Leaf { partitioned, .. }) = placer.stage_plan(&scan).unwrap() else {
        panic!("a scan is a leaf stage");
    };
    assert_eq!(placer.place_leaf(&partitioned, false).len(), 2);
}

/// Two files in one bucket group always travel together. A second nonempty group
/// lets the other worker take part and read a second copy of the build. The join keeps its probe
/// side's rows, so that only the build can be repeated.
#[test]
fn only_a_leaf_with_several_units_can_repeat_its_build() {
    let workers = [worker("a", 4), worker("b", 4)];
    let options = DistributedOptions::default();
    let build = files_of("dim", 3, 1 << 20);
    let repeated = |probe| {
        let join = hash_join(
            Arc::clone(&build),
            probe,
            JoinType::Right,
            PartitionMode::CollectLeft,
        )
        .build()
        .unwrap();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(Arc::new(join)));
        assert!(replicated_scans(&plan, 0).contains(&node_id(&build)));
        let scans = SingleWorkerScans::of(&plan, 0).unwrap().unwrap();
        spread_reads(&plan, &scans, &options, &workers)
            .get(&node_id(&build))
            .copied()
    };
    assert_eq!(repeated(bucketed_scan("t", 1)), None);
    assert!(matches!(
        repeated(bucketed_scan("t", 2)),
        Some(Read::Repeated(_))
    ));
    assert_eq!(repeated(files_of("t", 1, 1 << 20)), None);
    assert!(matches!(
        repeated(files_of("t", 2, 1 << 20)),
        Some(Read::Repeated(_))
    ));
}

/// The same warm ranges can be worth spreading when the stage splits them, but
/// not when each worker would have to fetch all the ranges it does not hold.
#[tokio::test]
async fn a_small_join_spreads_only_when_it_can_divide_the_work() {
    let workers = [worker("a", 4), worker("b", 4)].map(|mut worker| {
        worker.address = format!("{}:1", worker.id);
        worker
    });
    let options = DistributedOptions::default();
    let placer = planner(&workers, &options).await;
    let large = files_of("t", 12, 8 << 20);
    let small = files_of("dim", 1, 1 << 20);
    read_by_owners(&placer, &large);
    read_by_owners(&placer, &small);
    let join = |build, probe, join_type| -> Arc<dyn ExecutionPlan> {
        let join = hash_join(build, probe, join_type, PartitionMode::CollectLeft)
            .build()
            .unwrap();
        Arc::new(CoalescePartitionsExec::new(Arc::new(join)))
    };
    let check = |plan, repeated, whole| {
        assert_eq!(
            replicated_scans(&plan, 0),
            HashSet::from([node_id(repeated)])
        );
        assert_eq!(placer.single_worker_plan(&plan).unwrap().is_some(), whole);
    };
    // One probe range cannot make another copy of the large build. Keep the
    // ordinary estimate. With two probe ranges the extra copy matters.
    check(
        join(Arc::clone(&large), Arc::clone(&small), JoinType::Right),
        &large,
        false,
    );
    let pair = files_of("pair", 2, 1 << 20);
    read_by_owners(&placer, &pair);
    check(
        join(Arc::clone(&large), Arc::clone(&pair), JoinType::Right),
        &large,
        true,
    );
    // An inner join can split its larger side, whichever it is, and repeat the small one.
    for probe in [&small, &pair] {
        check(
            join(Arc::clone(&large), Arc::clone(probe), JoinType::Inner),
            probe,
            false,
        );
    }
    // Preserving the build splits that side instead. Only the small scan repeats.
    check(
        join(Arc::clone(&large), Arc::clone(&small), JoinType::LeftSemi),
        &small,
        false,
    );
    // A grouped probe can also be repeated when that lets the leaf split the larger side.
    let grouped = grouped_count_of(Arc::clone(&small), 8);
    check(
        join(Arc::clone(&large), Arc::clone(&grouped), JoinType::Inner),
        &small,
        false,
    );
    // With both sides grouped the join runs above an exchange. Each worker reads
    // the large build in full, even though the probe has just one file.
    check(
        join(
            grouped_count_of(Arc::clone(&large), 8),
            grouped,
            JoinType::Inner,
        ),
        &large,
        true,
    );
}

/// Classifying a plan, which happens several times before it is planned, only predicts where its
/// small work runs: the choice that the next weighing continues from is recorded once, when the
/// work is placed.
#[tokio::test]
async fn predicting_where_small_work_runs_records_no_choice_and_placing_it_does() {
    let workers = [
        worker("a", 4),
        worker("b", 4),
        worker("c", 4),
        worker("d", 4),
    ];
    let options = DistributedOptions::default();
    let scan = files_of("t", 12, 8 << 20);
    let placer = planner(&workers, &options).await;
    read_by_owners(&placer, &scan);
    let config = parquet_scan(&scan).unwrap().0;
    let columns = qualify::read_column_names(config);
    let splits = split::reading(split::split_files(qualify::scan_files(config)), &columns);
    let cluster = &placer.query.cluster;
    let ranges = splits.iter().map(|split| (split, Read::default()));
    let key = work_key(&ranges.clone().collect::<Vec<_>>());
    let weigh = |weighing| {
        whole_or_spread(
            cluster,
            ranges.clone(),
            96 << 20,
            1,
            &workers,
            &options,
            weighing,
            false,
            None,
        )
        .ranking
    };
    for _ in 0..3 {
        assert!(weigh(Weighing::Predict).is_none(), "spread over the owners");
    }
    assert!(cluster.previous_choice(key, None).0.is_none());
    assert!(weigh(Weighing::Place).is_none());
    assert!(cluster.previous_choice(key, None).0.is_some());
}

/// A join that keeps its build side's rows has no other placement in a stage than splitting its
/// build side and running its probe side whole on each worker, whatever their sizes.
#[tokio::test]
async fn a_join_that_keeps_its_build_side_splits_it_whatever_the_sizes() {
    let workers = [worker("a", 4), worker("b", 4)].map(|mut worker| {
        worker.address = format!("{}:1", worker.id);
        worker
    });
    let options = DistributedOptions::default();
    let mut planner = planner(&workers, &options).await;
    for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
        let dimension = parquet_scan_of(files(&["dim.parquet"]), None);
        let dimension_id = node_id(&dimension);
        let join: Arc<dyn ExecutionPlan> = Arc::new(
            hash_join(
                dimension,
                grouped_count_of(fact_scan("fact", 7), 8),
                join_type,
                PartitionMode::CollectLeft,
            )
            .build()
            .unwrap(),
        );
        let Some(StagePlan::Leaf { partitioned, .. }) = planner.stage_plan(&join).unwrap() else {
            panic!("{join_type} splits its build side in a leaf stage");
        };
        let split: Vec<usize> = partitioned.iter().map(|scan| scan.node).collect();
        assert_eq!(split, [dimension_id]);
    }
}

/// A join of aggregations too large for every worker of a stage to read whole, as a cross
/// join of several aggregating subqueries, stays here; each of its sides runs as a stage of
/// its own, its build side as its probe side, and the coordinator reads no files.
#[tokio::test]
async fn each_side_of_a_join_collected_here_runs_as_a_stage_of_its_own() {
    let workers = [worker("a", 4), worker("b", 4)];
    let options = DistributedOptions::default();
    let mut planner = planner(&workers, &options).await;
    let side = |table: &str| count_of(fact_scan(table, 16));
    // An aggregation of a large scan joined with a small dimension every worker reads whole.
    let joined = |table: &str| {
        let dimension = parquet_scan_of(files(&[&format!("{table}-dim.parquet")]), None);
        let join = hash_join(
            dimension,
            fact_scan(table, 16),
            JoinType::Inner,
            PartitionMode::CollectLeft,
        );
        count_of(Arc::new(join.build().unwrap()))
    };
    let crossed: Arc<dyn ExecutionPlan> = Arc::new(CrossJoinExec::new(
        side("b1"),
        Arc::new(CrossJoinExec::new(joined("b2"), joined("b3"))),
    ));
    let collected: Arc<dyn ExecutionPlan> = Arc::new(
        hash_join(
            side("l"),
            side("r"),
            JoinType::Inner,
            PartitionMode::CollectLeft,
        )
        .build()
        .unwrap(),
    );
    for (plan, joins, dimensions) in [
        (crossed, vec!["CrossJoinExec", "CrossJoinExec"], 2),
        (collected, vec!["HashJoinExec"], 0),
    ] {
        assert!(planner.single_worker_plan(&plan).unwrap().is_none());
        let placed = planner
            .cut_checked(Arc::clone(&plan), &ConfigOptions::default())
            .unwrap()
            .unwrap();
        assert_eq!(coordinator_residue(&placed).unwrap(), joins);
        assert_eq!(scans_here_and_gathers(&placed), (0, joins.len() + 1));
        // The dimensions that the stages of both sides read whole are found as the cut finds
        // them.
        assert_eq!(replicated_scans(&plan, 0).len(), dimensions);
    }
}

/// The subqueries of a scalar subquery run as stages of their own, as the runner runs each
/// first; the input that uses their values runs on the workers once they are evaluated.
#[tokio::test]
async fn scalar_subqueries_and_the_input_that_uses_them_run_on_the_workers() {
    use datafusion::logical_expr::Operator;
    use datafusion::logical_expr::physical_planning_context::{
        ScalarSubqueryResults, SubqueryIndex,
    };
    use datafusion::physical_expr::expressions::BinaryExpr;
    use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
    use datafusion::physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};

    let workers = [worker("a", 4), worker("b", 4)];
    let options = DistributedOptions::default();
    let mut planner = planner(&workers, &options).await;
    let (results, index) = (ScalarSubqueryResults::new(1), SubqueryIndex::new(0));
    let value = ScalarSubqueryExpr::new(DataType::Int64, true, index, results.clone());
    let below = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("a", 0)),
        Operator::Lt,
        Arc::new(value),
    ));
    let input = count_of(Arc::new(
        FilterExec::try_new(below, fact_scan("t", 16)).unwrap(),
    ));
    let subquery = ScalarSubqueryLink {
        plan: count_of(fact_scan("s", 16)),
        index,
    };
    let plan: Arc<dyn ExecutionPlan> = Arc::new(ScalarSubqueryExec::new(
        Arc::clone(&input),
        vec![subquery],
        results.clone(),
    ));
    let placed = planner.cut(Arc::clone(&plan)).unwrap().data;
    let staged = placed.children()[1];
    assert_eq!(scans_here_and_gathers(staged), (0, 1));
    assert_eq!(coordinator_residue(staged).unwrap(), Vec::<String>::new());
    // Evaluated, the subquery's value is a literal of the input, which runs on the workers.
    results.set(index, ScalarValue::Int64(Some(10))).unwrap();
    let placed = planner.cut(Arc::clone(&input)).unwrap().data;
    assert_eq!(scans_here_and_gathers(&placed), (0, 1));
    assert!(coordinator_residue(&placed).unwrap().is_empty());
}
