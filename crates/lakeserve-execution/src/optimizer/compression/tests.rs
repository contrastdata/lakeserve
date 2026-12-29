use datafusion::arrow::array::{
    Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use datafusion::arrow::compute::{
    SortColumn, concat_batches, lexsort_to_indices, take_record_batch,
};
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::{JoinType, NullEquality, Statistics};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::{binary, col, lit};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::sanity_checker::check_plan_tree_sanity;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter::FilterExecBuilder;
use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlanProperties, Partitioning, PlanProperties, collect,
    displayable,
};
use lakeserve_common_datafusion::session::topology::{ProcessResources, Role};

use super::*;
use crate::options::default_session_options;
use crate::reuse_rows::none_remote;
use crate::shared_subplans::share_subplans;
use crate::test_source::Source;

/// Compress a plan whose nodes are all known to this crate.
fn compress(plan: Plan, config: &SessionConfig, site: &Site) -> Result<Plan> {
    super::compress(plan, config, site, &|_| false)
}

fn site() -> Site {
    Site {
        role: Role::Local,
        process: ProcessResources::with_cores(3),
        processes: 1,
        concurrent: 1,
    }
}

fn config() -> SessionConfig {
    SessionConfig::from(default_session_options())
        .with_target_partitions(3)
        .with_batch_size(128)
}

// Each build partition sees the labels in a different order. Include real NULLs,
// missing dimension rows, duplicate labels and keys longer than an inline view.
fn joined(partitioned: bool, probes: usize) -> Result<Plan> {
    let labels = [
        Some(""),
        None,
        Some("é\0♫"),
        Some("the same prefix, a"),
        Some("the same prefix, b"),
    ];
    let build = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("a", DataType::Utf8View, true),
        Field::new("b", DataType::Utf8, true),
        Field::new("c", DataType::LargeUtf8, true),
    ]));
    let probe = Arc::new(Schema::new(vec![
        Field::new("fk", DataType::Int32, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let mut dimensions = vec![];
    let mut facts = vec![];
    for p in 0..3 {
        let column = |stride: usize| {
            (0..32)
                .map(|i| labels[(i / stride + p) % labels.len()])
                .collect::<Vec<_>>()
        };
        dimensions.push(vec![RecordBatch::try_new(
            Arc::clone(&build),
            vec![
                Arc::new(Int32Array::from_iter_values(
                    (0..32).map(|i| (p * 32 + i) as i32),
                )),
                Arc::new(StringViewArray::from(column(1))),
                Arc::new(StringArray::from(column(3))),
                Arc::new(LargeStringArray::from(column(5))),
            ],
        )?]);
        facts.push(vec![RecordBatch::try_new(
            Arc::clone(&probe),
            vec![
                Arc::new(Int32Array::from_iter_values(
                    (0..probes).map(|i| ((i + p) % 101) as i32),
                )),
                Arc::new(Int64Array::from_iter_values(
                    (0..probes).map(|i| (i * p) as i64 - 7),
                )),
            ],
        )?]);
    }
    let mut left: Plan = Arc::new(Source::over(
        Some(0),
        MemorySourceConfig::try_new_exec(&dimensions, build, None)?,
    ));
    let mut right: Plan = Arc::new(Source::over(
        Some(probes as u64),
        MemorySourceConfig::try_new_exec(&facts, probe, None)?,
    ));
    let l = col("key", &left.schema())?;
    let r = col("fk", &right.schema())?;
    let mode = if partitioned {
        left = Arc::new(RepartitionExec::try_new(
            left,
            Partitioning::Hash(vec![l.clone()], 3),
        )?);
        right = Arc::new(RepartitionExec::try_new(
            right,
            Partitioning::Hash(vec![r.clone()], 3),
        )?);
        PartitionMode::Partitioned
    } else {
        left = Arc::new(CoalescePartitionsExec::new(left));
        PartitionMode::CollectLeft
    };
    Ok(Arc::new(
        HashJoinExecBuilder::new(left, right, vec![(l, r)], JoinType::Right)
            .with_partition_mode(mode)
            .with_projection(Some(vec![5, 2, 1, 3]))
            .with_null_equality(NullEquality::NullEqualsNothing)
            .build()?,
    ))
}

fn grouped(
    input: Plan,
    names: &[&str],
    masks: Vec<Vec<bool>>,
    count: Option<&str>,
) -> Result<Plan> {
    let partitioned = !masks.is_empty();
    grouped_with_final(input, names, masks, count, partitioned)
}

fn grouped_with_final(
    input: Plan,
    names: &[&str],
    masks: Vec<Vec<bool>>,
    count: Option<&str>,
    partitioned: bool,
) -> Result<Plan> {
    let schema = input.schema();
    let mut keys = vec![];
    let mut nulls = vec![];
    for &name in names {
        let key = col(name, &schema)?;
        nulls.push((
            lit(ScalarValue::try_from(&key.data_type(&schema)?)?),
            name.to_owned(),
        ));
        keys.push((key, name.to_owned()));
    }
    let groups = if masks.is_empty() {
        PhysicalGroupBy::new_single(keys)
    } else {
        PhysicalGroupBy::new(keys, nulls, masks, true)
    };
    let (function, arg) = match count {
        Some(arg) => (count_udaf(), arg),
        None => (sum_udaf(), "value"),
    };
    let aggs = vec![Arc::new(
        AggregateExprBuilder::new(function, vec![col(arg, &schema)?])
            .schema(Arc::clone(&schema))
            .alias("s")
            .build()?,
    )];
    let partial = AggregateExec::try_new(
        AggregateMode::Partial,
        groups.clone(),
        aggs.clone(),
        vec![None],
        input,
        Arc::clone(&schema),
    )?;
    let (mode, input): (_, Plan) = if partitioned {
        let hash = Partitioning::Hash(groups.output_exprs(), 3);
        (
            AggregateMode::FinalPartitioned,
            Arc::new(RepartitionExec::try_new(Arc::new(partial), hash)?),
        )
    } else {
        (
            AggregateMode::Final,
            Arc::new(CoalescePartitionsExec::new(Arc::new(partial))),
        )
    };
    Ok(Arc::new(AggregateExec::try_new(
        mode,
        groups.as_final(),
        aggs,
        vec![None],
        input,
        schema,
    )?))
}

async fn collected(plan: Plan, cfg: SessionConfig) -> Result<RecordBatch> {
    check_plan_tree_sanity(&plan, &cfg.options().optimizer)?;
    let schema = plan.schema();
    let batches = collect(
        plan,
        Arc::new(TaskContext::default().with_session_config(cfg)),
    )
    .await?;
    Ok(concat_batches(&schema, &batches)?)
}

async fn sorted(plan: Plan, cfg: SessionConfig) -> Result<RecordBatch> {
    let batch = collected(plan, cfg).await?;
    let columns = batch
        .columns()
        .iter()
        .map(|c| SortColumn {
            values: Arc::clone(c),
            options: None,
        })
        .collect::<Vec<_>>();
    let order = lexsort_to_indices(&columns, None)?;
    Ok(take_record_batch(&batch, &order)?)
}

async fn compare(
    make: impl Fn() -> Result<Plan>,
    cfg: SessionConfig,
    expected: &str,
) -> Result<()> {
    let original = make()?;
    let plan = compress(make()?, &cfg, &site())?;
    let text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(text.contains(expected), "{text}");
    assert_eq!(text.matches("DictionaryDecodeExec").count(), 1, "{text}");
    assert_eq!(plan.name(), "DictionaryDecodeExec", "{text}");
    assert_eq!(plan.schema(), original.schema());
    assert_eq!(
        sorted(original, cfg.clone()).await?,
        sorted(Arc::clone(&plan), cfg).await?
    );
    let metrics = plan.metrics().unwrap_or_default();
    for name in ["output_rows", "output_batches", "output_bytes"] {
        assert!(
            metrics
                .iter()
                .any(|metric| metric.value().name() == name && metric.value().as_usize() > 0),
            "{name} missing from {metrics:?}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn multiple_key_types_across_partitions_and_outer_join() -> Result<()> {
    for partitioned in [false, true] {
        compare(
            || grouped(joined(partitioned, 1024)?, &["a", "b", "c"], vec![], None),
            config(),
            "DictionaryEncodeExec: [a, b, c]",
        )
        .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rollup_and_repeated_sets_preserve_nulls_and_grouping_ids() -> Result<()> {
    for cascade in [false, true] {
        for masks in [
            vec![vec![false, false], vec![false, true], vec![true, true]],
            vec![
                vec![true, false],
                vec![false, true],
                vec![true, false],
                vec![true, true],
            ],
        ] {
            compare(
                || grouped(joined(true, 1024)?, &["b", "a"], masks.clone(), None),
                config().set_bool("datafusion.execution.enable_grouping_set_cascade", cascade),
                "DictionaryEncodeExec: [a, b]",
            )
            .await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn aliases_share_one_code_and_value_uses_veto_only_the_column_they_read() -> Result<()> {
    compare(
        || {
            let input = joined(false, 1024)?;
            let s = input.schema();
            let filter =
                FilterExecBuilder::new(binary(col("b", &s)?, Operator::NotEq, lit(""), &s)?, input)
                    .apply_projection(Some(vec![2, 3, 1]))?
                    .build()?;
            let input = Arc::new(ProjectionExec::try_new(
                ["a", "c", "b", "a"]
                    .into_iter()
                    .zip(["x", "y", "z", "again"])
                    .map(|(from, to)| Ok((col(from, &filter.schema())?, to.to_owned())))
                    .collect::<Result<Vec<_>>>()?,
                Arc::new(filter),
            )?);
            grouped(input, &["x", "again", "y", "z"], vec![], Some("y"))
        },
        config(),
        "DictionaryEncodeExec: [a]",
    )
    .await
}

#[test]
fn many_probes_cannot_pay_for_encoding_if_the_join_returns_few_rows() -> Result<()> {
    let cfg = config();
    let input = joined(false, 1024)?;
    let Some(join) = input.downcast_ref::<HashJoinExec>() else {
        return datafusion::common::internal_err!("expected a hash join");
    };
    // The same build and probe qualify for the right join. A left semi join
    // returns at most one row per build row, however many probes match.
    let many = grouped(Arc::clone(&input), &["a"], vec![], None)?;
    assert!(!Arc::ptr_eq(
        &many,
        &compress(Arc::clone(&many), &cfg, &site())?
    ));
    let semi = HashJoinExecBuilder::new(
        Arc::clone(join.left()),
        Arc::clone(join.right()),
        join.on().to_vec(),
        JoinType::LeftSemi,
    )
    .with_partition_mode(PartitionMode::CollectLeft)
    .with_null_equality(NullEquality::NullEqualsNothing)
    .build()?;
    let few = grouped(Arc::new(semi), &["a"], vec![], Some("key"))?;
    assert!(Arc::ptr_eq(
        &few,
        &compress(Arc::clone(&few), &cfg, &site())?
    ));
    Ok(())
}

#[test]
fn costs_memory_retry_and_value_uses_leave_the_plan_alone() -> Result<()> {
    let plain = |plan: Plan, config: SessionConfig, site: Site| -> Result<()> {
        assert!(Arc::ptr_eq(
            &plan,
            &compress(Arc::clone(&plan), &config, &site)?
        ));
        Ok(())
    };
    let group = |n| grouped(joined(false, n)?, &["a", "b"], vec![], None);
    // Group the same string labels directly on the dimension scan, without a join.
    let scan = Arc::clone(joined(false, 1024)?.children()[0]);
    plain(
        grouped(scan, &["a", "b"], vec![], Some("key"))?,
        config(),
        site(),
    )?;
    plain(group(128)?, config(), site())?;
    plain(
        grouped(joined(false, 1024)?, &["b"], vec![], Some("b"))?,
        config(),
        site(),
    )?;
    let mut small = site();
    small.process.query_memory = Some(2048);
    plain(group(1024)?, config(), small)?;
    let mut retry = config();
    QueryPolicy {
        memory_retry: true,
        ..Default::default()
    }
    .install(&mut retry);
    plain(group(1024)?, retry, site())?;
    plain(
        group(1024)?,
        config().set_bool("lakeserve.optimizer.dictionary_encoding", false),
        site(),
    )
}

#[cfg(all(target_pointer_width = "64", target_endian = "little"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn fused_topk_prunes_groups_before_decoding_and_breaks_ties_on_text() -> Result<()> {
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::topk_aggregation::TopKAggregation;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;

    let make = || -> Result<Plan> {
        let groups = grouped_with_final(joined(false, 4096)?, &["a", "value"], vec![], None, true)?;
        // Reorder the outputs. The leading sort key is an aggregate at index 2.
        let schema = groups.schema();
        let projection: Plan = Arc::new(ProjectionExec::try_new(
            vec![
                (col("s", &schema)?, "total".to_owned()),
                (col("a", &schema)?, "label".to_owned()),
                (col("value", &schema)?, "v".to_owned()),
            ],
            groups,
        )?);
        let key = |name| col(name, &projection.schema()).map(PhysicalSortExpr::new_default);
        let order = LexOrdering::from([key("total")?, key("label")?, key("v")?]);
        let sort = SortExec::new(order.clone(), projection)
            .with_preserve_partitioning(true)
            .with_fetch(Some(7));
        Ok(Arc::new(
            SortPreservingMergeExec::new(order, Arc::new(sort)).with_fetch(Some(7)),
        ))
    };
    let expected = collected(make()?, config()).await?;
    assert_eq!(expected.num_rows(), 7);
    for enabled in [true, false] {
        let cfg = config().set_bool("datafusion.optimizer.enable_topk_aggregation", enabled);
        let before = TopKAggregation::new().optimize(make()?, cfg.options())?;
        let after = compress(before, &cfg, &site())?;
        assert!(after.exists(|n| Ok(DictionaryExec::decoder(n).is_some()))?);
        assert_eq!(collected(Arc::clone(&after), cfg).await?, expected);
        let pruned = after.exists(|node| {
            let metrics = node.metrics().unwrap_or_default();
            Ok(metrics
                .iter()
                .any(|m| m.value().name() == "fused_topk_pruned" && m.value().as_usize() > 0))
        })?;
        assert_eq!(pruned, enabled);
    }
    Ok(())
}

#[tokio::test]
async fn a_stage_restores_values_before_the_exchange_and_never_changes_its_output_hash()
-> Result<()> {
    let make = || {
        grouped(
            joined(true, 1024)?,
            &["a", "c"],
            vec![vec![false, false], vec![false, true]],
            None,
        )
    };
    let cfg = config();
    let expected = sorted(make()?, cfg.clone()).await?;
    for role in Role::ALL {
        let plan = compress(make()?, &cfg, &Site { role, ..site() })?;
        let text = displayable(plan.as_ref()).indent(true).to_string();
        assert!(text.contains("DictionaryEncodeExec"), "{text}");
        match role {
            Role::WorkerStage | Role::CoordinatorRemainder => {
                assert_eq!(plan.name(), "AggregateExec", "{text}");
                assert!(
                    text.find("RepartitionExec") < text.find("DictionaryDecodeExec"),
                    "{text}"
                );
            }
            Role::Local | Role::WorkerWhole => {
                assert_eq!(plan.name(), "DictionaryDecodeExec", "{text}")
            }
        }
        assert_eq!(expected, sorted(plan, cfg.clone()).await?);
    }
    Ok(())
}

#[tokio::test]
async fn hashing_a_label_on_the_way_to_the_group_needs_its_string_value() -> Result<()> {
    compare(
        || {
            let input = joined(false, 1024)?;
            let key = col("a", &input.schema())?;
            let exchange = RepartitionExec::try_new(input, Partitioning::Hash(vec![key], 3))?;
            grouped(Arc::new(exchange), &["a", "b"], vec![], None)
        },
        config(),
        "DictionaryEncodeExec: [b]",
    )
    .await
}

#[tokio::test]
async fn single_aggregate_filter_keeps_its_argument_as_text() -> Result<()> {
    compare(
        || {
            let input: Plan = Arc::new(CoalescePartitionsExec::new(joined(false, 1024)?));
            let schema = input.schema();
            let group = PhysicalGroupBy::new_single(vec![
                (col("b", &schema)?, "filtered".into()),
                (col("c", &schema)?, "label".into()),
            ]);
            let sum = AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("total")
                .build()?;
            let condition = binary(col("b", &schema)?, Operator::NotEq, lit(""), &schema)?;
            Ok(Arc::new(AggregateExec::try_new(
                AggregateMode::Single,
                group,
                vec![Arc::new(sum)],
                vec![Some(condition)],
                input,
                schema,
            )?))
        },
        config(),
        "DictionaryEncodeExec: [c]",
    )
    .await
}

#[test]
fn a_parent_join_cannot_pair_partitions_by_independently_assigned_ids() -> Result<()> {
    let make = || {
        grouped(
            joined(true, 1024)?,
            &["a"],
            vec![vec![false], vec![true]],
            None,
        )
    };
    let left = make()?;
    let right = make()?;
    let on = (0..2)
        .map(|i| {
            let name = left.schema().field(i).name().to_owned();
            Ok((col(&name, &left.schema())?, col(&name, &right.schema())?))
        })
        .collect::<Result<Vec<_>>>()?;
    let plan: Plan = Arc::new(
        HashJoinExecBuilder::new(left, right, on, JoinType::Inner)
            .with_partition_mode(PartitionMode::Partitioned)
            .with_null_equality(NullEquality::NullEqualsNothing)
            .build()?,
    );
    let cfg = config();
    check_plan_tree_sanity(&plan, &cfg.options().optimizer)?;
    let after = compress(Arc::clone(&plan), &cfg, &site())?;
    assert!(
        Arc::ptr_eq(&plan, &after),
        "{}",
        displayable(after.as_ref()).indent(true)
    );
    Ok(())
}

#[tokio::test]
async fn share_repeated_groups_once_and_still_encode_independent_work() -> Result<()> {
    let branch = |n| grouped(joined(false, n)?, &["a", "b"], vec![], None);
    let make = || UnionExec::try_new(vec![branch(1024)?, branch(1024)?, branch(2048)?]);
    let cfg = config();
    let shared = share_subplans(make()?, cfg.options(), &none_remote)?;
    let compressed = compress(shared, &cfg, &site())?;
    let text = displayable(compressed.as_ref()).indent(true).to_string();
    assert_eq!(text.matches("SharedSubplanExec").count(), 2, "{text}");
    assert_eq!(text.matches("DictionaryEncodeExec").count(), 1, "{text}");
    assert_eq!(
        sorted(make()?, cfg.clone()).await?,
        sorted(compressed, cfg).await?
    );
    Ok(())
}

#[tokio::test]
async fn history_keys_and_observations_survive_encoding_and_decoding() -> Result<()> {
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::object_store::ObjectStoreExt;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::physical_plan::limit::LocalLimitExec;
    use datafusion::prelude::SessionContext;
    use lakeserve_common_datafusion::history::{describe, observe};
    use lakeserve_common_datafusion::scan::ScanTable;

    let schema = Arc::new(Schema::new(vec![
        Field::new("label", DataType::Utf8View, true),
        Field::new("value", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec!["blue", "blue", "green"])),
            Arc::new(Int64Array::from(vec![2, 3, 5])),
        ],
    )?;
    let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), None)?;
    writer.write(&batch)?;
    let bytes = writer.into_inner()?;
    let ctx = SessionContext::new_with_config(config());
    let store = Arc::new(InMemory::new());
    let url = ObjectStoreUrl::parse("memory://")?;
    let mut file = PartitionedFile::new("labels.parquet", bytes.len() as u64);
    store
        .put(&Path::from("labels.parquet"), bytes.into())
        .await?;
    ctx.register_object_store(url.as_ref(), store);
    file.extensions.insert(ScanTable {
        table: Arc::from("labels"),
        snapshot: 1,
        rows: Some(3),
    });
    // Independent scans keep their output counters independent too.
    let scan = || -> Plan {
        DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                url.clone(),
                Arc::new(ParquetSource::new(Arc::clone(&schema))),
            )
            .with_file_group(FileGroup::new(vec![file.clone()]))
            .build(),
        )
    };
    let source = scan();
    let columns = vec![(0, Dictionary::new(&schema.fields()[0])?)];
    let encoded = DictionaryExec::encode(scan(), columns.clone());
    let identity = |plan: &Plan| describe(plan.as_ref()).map(|d| (d.key(), d.columns().to_vec()));
    assert!(identity(&source).is_some());
    assert_eq!(identity(&source), identity(&encoded));
    let plain = grouped(source, &["label"], vec![], None)?;
    let grouped_ids = grouped(encoded, &["label"], vec![], None)?;
    let decoded = DictionaryExec::decode(grouped_ids, columns, plain.schema())?;
    assert!(identity(&plain).is_some());
    assert_eq!(identity(&plain), identity(&decoded));

    // A matching key is not enough. Downgrading an exact row count to a lower
    // bound changes how much parallelism the next execution can use.
    collect(Arc::clone(&plain), ctx.task_ctx()).await?;
    collect(Arc::clone(&decoded), ctx.task_ctx()).await?;
    let expected = observe(&plain);
    assert_eq!(expected.len(), 2);
    assert!(expected.iter().all(|o| o.exact));
    assert_eq!(observe(&decoded), expected);

    // A limit above the endpoints can still stop a streaming scan early.
    let columns = vec![(0, Dictionary::new(&schema.fields()[0])?)];
    let encoded = DictionaryExec::encode(scan(), columns.clone());
    let decoded = DictionaryExec::decode(encoded, columns, Arc::clone(&schema))?;
    let limited: Plan = Arc::new(LocalLimitExec::new(decoded, 1));
    collect(Arc::clone(&limited), ctx.task_ctx()).await?;
    let observations = observe(&limited);
    assert_eq!(observations.len(), 1);
    assert!(!observations[0].exact);
    Ok(())
}

/// What the stage of an exchange's reader sees: the rows of `plan` from a node without inputs
/// that knows of no partitioning, and `distinct` values of each column named.
#[derive(Debug)]
struct Reader {
    plan: Plan,
    properties: Arc<PlanProperties>,
    statistics: Arc<Statistics>,
}

impl Reader {
    fn new(plan: Plan, rows: usize, distinct: &[(&str, usize)]) -> Plan {
        let schema = plan.schema();
        let mut statistics = Statistics::new_unknown(&schema);
        statistics.num_rows = Precision::Inexact(rows);
        for (field, column) in schema
            .fields()
            .iter()
            .zip(&mut statistics.column_statistics)
        {
            if let Some((_, n)) = distinct.iter().find(|(name, _)| name == field.name()) {
                column.distinct_count = Precision::Inexact(*n);
            }
        }
        let partitions = plan.output_partitioning().partition_count();
        Arc::new(Self {
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            plan,
            statistics: Arc::new(statistics),
        })
    }
}

impl DisplayAs for Reader {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Reader")
    }
}

impl ExecutionPlan for Reader {
    fn name(&self) -> &'static str {
        "Reader"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Plan> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, _: Vec<Plan>) -> Result<Plan> {
        Ok(self)
    }

    fn statistics_from_inputs(
        &self,
        _inputs: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&self.statistics))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.plan.execute(partition, context)
    }
}

/// A node of the caller's own that returns the rows of its input.
#[derive(Debug)]
struct Forward(Plan);

impl DisplayAs for Forward {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Forward")
    }
}

impl ExecutionPlan for Forward {
    fn name(&self) -> &'static str {
        "Forward"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.0.properties()
    }

    fn children(&self) -> Vec<&Plan> {
        vec![&self.0]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Plan>) -> Result<Plan> {
        Ok(Arc::new(Self(children.swap_remove(0))))
    }

    fn statistics_from_inputs(
        &self,
        inputs: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&inputs[0]))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.0.execute(partition, context)
    }
}

async fn stage_rows(plan: Plan, cfg: SessionConfig) -> Result<RecordBatch> {
    // A stage does not meet the requirements of its own nodes by its own account.
    let schema = plan.schema();
    let context = Arc::new(TaskContext::default().with_session_config(cfg));
    let batch = concat_batches(&schema, &collect(plan, context).await?)?;
    let columns = batch
        .columns()
        .iter()
        .map(|values| SortColumn {
            values: Arc::clone(values),
            options: None,
        })
        .collect::<Vec<_>>();
    let order = lexsort_to_indices(&columns, None)?;
    Ok(take_record_batch(&batch, &order)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_stage_that_joins_what_it_reads_of_exchanges_groups_codes() -> Result<()> {
    // Both sides of a partitioned join come from exchanges, and the join is run by a node of the
    // caller's own, as a worker runs one whose outputs help each other.
    let make = || -> Result<Plan> {
        let input = joined(true, 1024)?;
        let sides = input.children();
        let read = Arc::clone(&input).replace_children(
            vec![
                Reader::new(Arc::clone(sides[0]), 96, &[]),
                Reader::new(Arc::clone(sides[1]), 3 * 1024, &[]),
            ],
            recompute(),
        )?;
        let masks = vec![vec![false, false], vec![false, true], vec![true, true]];
        let grouped = grouped(Arc::new(Forward(read)), &["a", "b"], masks, None)?;
        // The stage ends with the partial aggregate, below the exchange of its groups.
        Ok(Arc::clone(grouped.children()[0].children()[0]))
    };
    let stage = Site {
        role: Role::WorkerStage,
        ..site()
    };
    let cfg = config();
    let plan = make()?;
    assert!(!input_requirements_hold(&plan));
    let kept = super::compress(Arc::clone(&plan), &cfg, &stage, &|_| false)?;
    assert!(Arc::ptr_eq(&kept, &plan), "an unknown node is a barrier");
    // Where codes may decide the partitions of rows, no requirement may go unmet.
    let whole = super::compress(Arc::clone(&plan), &cfg, &site(), &|n| n.is::<Forward>())?;
    assert!(Arc::ptr_eq(&whole, &plan));
    let coded = super::compress(Arc::clone(&plan), &cfg, &stage, &|n| n.is::<Forward>())?;
    let text = displayable(coded.as_ref()).indent(true).to_string();
    assert!(text.contains("DictionaryEncodeExec: [a, b]"), "{text}");
    assert_eq!(coded.name(), "DictionaryDecodeExec", "{text}");
    // Partial groups depend on which rows met, so compare what they finish as.
    assert_eq!(
        stage_rows(make_final(plan)?, cfg.clone()).await?,
        stage_rows(make_final(coded)?, cfg).await?
    );
    Ok(())
}

/// The final aggregate over all of the groups of `partial`, a partial `SUM(value)` by `a` and `b`
/// with a grouping ID.
fn make_final(partial: Plan) -> Result<Plan> {
    let schema = joined(true, 1024)?.schema();
    let keys = partial.schema().fields()[..3]
        .iter()
        .map(|field| Ok((col(field.name(), &partial.schema())?, field.name().clone())))
        .collect::<Result<Vec<_>>>()?;
    let sum = AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
        .schema(Arc::clone(&schema))
        .alias("s")
        .build()?;
    Ok(Arc::new(AggregateExec::try_new(
        AggregateMode::Final,
        PhysicalGroupBy::new_single(keys),
        vec![Arc::new(sum)],
        vec![None],
        Arc::new(CoalescePartitionsExec::new(partial)),
        schema,
    )?))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_stage_that_finishes_groups_encodes_the_keys_that_repeat() -> Result<()> {
    let make = |rows, distinct: &[(&str, usize)]| -> Result<Plan> {
        let masks = vec![vec![false, false], vec![false, true], vec![true, true]];
        let whole = grouped(joined(true, 1024)?, &["a", "b"], masks, None)?;
        let exchange = Arc::clone(whole.children()[0]);
        whole.replace_children(vec![Reader::new(exchange, rows, distinct)], recompute())
    };
    let stage = Site {
        role: Role::WorkerStage,
        ..site()
    };
    let cfg = config();
    let expected = stage_rows(make(4096, &[])?, cfg.clone()).await?;
    for (rows, distinct, encoded) in [
        (4096, &[("a", 5), ("b", 5)][..], Some("[a, b]")),
        (4096, &[("a", 5), ("b", 4000)], Some("[a]")),
        (4096, &[("b", 512)], Some("[b]")),
        // Nearly unique, unknown, and too few rows to repeat them.
        (4096, &[("a", 513), ("b", 4000)], None),
        (4096, &[], None),
        (32, &[("a", 5), ("b", 5)], None),
    ] {
        let plan = make(rows, distinct)?;
        let coded = compress(Arc::clone(&plan), &cfg, &stage)?;
        let text = displayable(coded.as_ref()).indent(true).to_string();
        match encoded {
            Some(names) => {
                let encode = format!("DictionaryEncodeExec: {names}");
                assert!(text.contains(&encode), "{text}");
                assert_eq!(coded.name(), "DictionaryDecodeExec", "{text}");
            }
            None => assert!(Arc::ptr_eq(&coded, &plan), "{text}"),
        }
        assert_eq!(coded.schema(), plan.schema());
        assert_eq!(expected, stage_rows(coded, cfg.clone()).await?);
    }
    Ok(())
}
