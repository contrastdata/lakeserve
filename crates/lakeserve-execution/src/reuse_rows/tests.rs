use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::common::{JoinType, NullEquality};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    DeferredParquetRowSelection, ParquetRowSelector,
};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::Operator;
use datafusion::parquet::arrow::arrow_reader::RowSelection;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr::expressions::{binary, col, lit};
use datafusion::physical_expr::{KeyGroupedPartitioning, Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::aggregates::PhysicalGroupBy;
use datafusion::physical_plan::common::collect;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::reuse::{PlanArtifacts, PlanReuse};
use datafusion::physical_plan::{displayable, get_plan_string};
use datafusion::prelude::SessionConfig;
use futures::StreamExt;
use lakeserve_common_datafusion::fingerprint::plan_fingerprints;

use super::*;
use crate::options::default_session_options;
use crate::reuse::{ArtifactCache, fingerprints_for_query};
use crate::test_source::{Source, schema};

/// A server with a cache of artifacts, and the sessions of it.
struct Server(Arc<ArtifactCache>);

impl Server {
    fn new() -> Self {
        Self(ArtifactCache::new(64 << 20).unwrap())
    }

    /// A session that reuses artifacts, with `options` set.
    fn session(&self, options: &[(&str, &str)]) -> Arc<TaskContext> {
        let mut config = SessionConfig::from(default_session_options());
        config.set_extension(Arc::new(PlanReuse(Arc::clone(&self.0) as _)));
        let set = config.options_mut();
        set.set("lakeserve.reuse.enabled", "true").unwrap();
        set.set("lakeserve.reuse.subplans", "true").unwrap();
        set.set("lakeserve.reuse.join_builds", "true").unwrap();
        for (key, value) in options {
            set.set(key, value).unwrap();
        }
        Arc::new(TaskContext::default().with_session_config(config))
    }

    fn stored(&self) -> u64 {
        self.0.stats().stored
    }
}

/// The values that `node` returns to `session`, by partition and batch.
async fn values(
    node: &dyn ExecutionPlan,
    session: &Arc<TaskContext>,
) -> Result<Vec<Vec<Vec<i64>>>> {
    let mut partitions = vec![];
    for partition in 0..node.output_partitioning().partition_count() {
        let batches = collect(node.execute(partition, Arc::clone(session))?).await?;
        let values = |batch: &RecordBatch| {
            let values = batch.column(0).as_primitive::<Int64Type>();
            values.values().to_vec()
        };
        partitions.push(batches.iter().map(values).collect());
    }
    Ok(partitions)
}

/// The values that a [`ReuseRowsExec`] above `source` returns to `session`, by partition and
/// batch, with the number of partitions of the source that ran.
async fn returned(
    session: &Arc<TaskContext>,
    source: Source,
) -> Result<(Vec<Vec<Vec<i64>>>, usize)> {
    let ran = Arc::clone(&source.ran);
    let node = ReuseRowsExec::new(Arc::new(source));
    Ok((values(&node, session).await?, ran.load(Ordering::Relaxed)))
}

const ROWS: &[&[&[i64]]] = &[&[&[3, 1], &[2]], &[], &[&[5]]];

fn rows() -> Vec<Vec<Vec<i64>>> {
    vec![vec![vec![3, 1], vec![2]], vec![], vec![vec![5]]]
}

#[tokio::test]
async fn a_part_of_a_plan_takes_the_rows_kept_of_it_in_their_partitions() {
    let server = Server::new();
    let session = server.session(&[]);
    let first = returned(&session, Source::new(Some(1), ROWS))
        .await
        .unwrap();
    assert_eq!(first, (rows(), 3));
    assert_eq!(server.stored(), 1);
    // The part of a later plan, of any session of the server, runs nothing.
    for session in [&session, &server.session(&[])] {
        let later = returned(session, Source::new(Some(1), ROWS)).await.unwrap();
        assert_eq!(later, (rows(), 0));
    }
    // Another part runs, and so does one whose rows may change from one run to the next.
    let other = returned(&session, Source::new(Some(2), ROWS))
        .await
        .unwrap();
    assert_eq!(other, (rows(), 3));
    let changing = returned(&session, Source::new(None, ROWS)).await.unwrap();
    assert_eq!(changing, (rows(), 3));
    assert_eq!(server.stored(), 2);
}

#[tokio::test]
async fn a_node_reports_the_rows_it_took() {
    let server = Server::new();
    let session = server.session(&[]);
    returned(&session, Source::new(Some(1), ROWS))
        .await
        .unwrap();
    let node = ReuseRowsExec::new(Arc::new(Source::new(Some(1), ROWS)));
    for partition in 0..3 {
        collect(node.execute(partition, Arc::clone(&session)).unwrap())
            .await
            .unwrap();
    }
    let metrics = node.metrics().unwrap();
    assert_eq!(metrics.sum_by_name("rows_reused").unwrap().as_usize(), 4);
    // A node that ran its input took none.
    let node = ReuseRowsExec::new(Arc::new(Source::new(Some(2), ROWS)));
    collect(node.execute(0, session).unwrap()).await.unwrap();
    assert!(node.metrics().unwrap().sum_by_name("rows_reused").is_none());
}

#[tokio::test]
async fn a_node_reports_the_rows_it_kept_once_the_cache_holds_them() {
    let server = Server::new();
    let session = server.session(&[]);
    let kept = |node: &ReuseRowsExec| {
        let metrics = node.metrics().unwrap();
        metrics
            .sum_by_name("rows_kept")
            .map(|count| count.as_usize())
    };
    let node = ReuseRowsExec::new(Arc::new(Source::new(Some(1), ROWS)));
    assert_eq!(values(&node, &session).await.unwrap(), rows());
    assert_eq!(kept(&node), Some(4));
    assert!(node.metrics().unwrap().sum_by_name("rows_reused").is_none());
    let kinds: Vec<_> = server.0.entries().iter().map(|entry| entry.kind).collect();
    assert_eq!(kinds, ["part"]);
    // A node that takes the rows keeps none, nor does one whose rows are more than its
    // session keeps of a part.
    let node = ReuseRowsExec::new(Arc::new(Source::new(Some(1), ROWS)));
    values(&node, &session).await.unwrap();
    assert_eq!(kept(&node), None);
    let small = server.session(&[("lakeserve.reuse.subplans_max_size", "1")]);
    let node = ReuseRowsExec::new(Arc::new(Source::new(Some(2), ROWS)));
    values(&node, &small).await.unwrap();
    assert_eq!(kept(&node), None);
    assert_eq!(server.stored(), 1);
}

#[tokio::test]
async fn rows_are_taken_only_by_a_part_that_lays_them_out_alike() {
    let server = Server::new();
    let session = server.session(&[]);
    let key = || vec![col("v", &schema()).unwrap()];
    let by_key = |partitions| Partitioning::Hash(key(), partitions);
    let two: &[&[&[i64]]] = &[&[&[1, 2]], &[&[3]]];
    let kept = Source::laid_out(Some(1), two, by_key(2), true);
    assert_eq!(returned(&session, kept).await.unwrap().1, 2);
    // The same rows in partitions by no key, in no order, and in other partitions.
    let layouts = [
        Source::laid_out(Some(1), two, Partitioning::UnknownPartitioning(2), true),
        Source::laid_out(Some(1), two, by_key(2), false),
        Source::laid_out(Some(1), &[&[&[1, 2, 3]]], by_key(1), true),
    ];
    for (other, partitions) in layouts.into_iter().zip([2, 2, 1]) {
        assert_eq!(returned(&session, other).await.unwrap().1, partitions);
    }
    // Each of them is kept as its own.
    assert_eq!(server.stored(), 4);
    let again = Source::laid_out(Some(1), two, by_key(2), true);
    assert_eq!(returned(&session, again).await.unwrap().1, 0);
    // Rows in partitions that a round robin fills are rows in any partitions.
    let any = Source::laid_out(Some(1), two, Partitioning::RoundRobinBatch(2), true);
    assert_eq!(returned(&session, any).await.unwrap().1, 0);
    // Rows that a source grouped by its own scheme have no key: nothing tells that another
    // plan groups them alike.
    let grouped = KeyGroupedPartitioning::try_new(key(), vec!["bucket".into()], 2).unwrap();
    let grouped = || {
        Source::laid_out(
            Some(2),
            two,
            Partitioning::KeyGrouped(grouped.clone()),
            false,
        )
    };
    for _ in 0..2 {
        assert_eq!(returned(&session, grouped()).await.unwrap().1, 2);
    }
    assert_eq!(server.stored(), 4);
}

#[tokio::test]
async fn a_part_that_is_not_read_to_its_end_keeps_no_rows() {
    let server = Server::new();
    let session = server.session(&[]);
    // Two of three partitions are read.
    let node = ReuseRowsExec::new(Arc::new(Source::new(Some(1), ROWS)));
    for partition in 0..2 {
        collect(node.execute(partition, Arc::clone(&session)).unwrap())
            .await
            .unwrap();
    }
    drop(node);
    assert_eq!(server.stored(), 0);
    // A partition is left after its first batch.
    let node = ReuseRowsExec::new(Arc::new(Source::new(Some(1), ROWS)));
    let mut left = node.execute(0, Arc::clone(&session)).unwrap();
    assert!(left.next().await.is_some());
    drop(left);
    for partition in 1..3 {
        collect(node.execute(partition, Arc::clone(&session)).unwrap())
            .await
            .unwrap();
    }
    assert_eq!(server.stored(), 0);
    // A partition is read twice: the rows are those of more than one run.
    let node = ReuseRowsExec::new(Arc::new(Source::new(Some(1), ROWS)));
    for partition in [0, 0, 1, 2] {
        collect(node.execute(partition, Arc::clone(&session)).unwrap())
            .await
            .unwrap();
    }
    assert_eq!(server.stored(), 0);
    assert_eq!(session.memory_pool().reserved(), 0);
    let whole = returned(&session, Source::new(Some(1), ROWS))
        .await
        .unwrap();
    assert_eq!((whole.1, server.stored()), (3, 1));
}

#[tokio::test]
async fn a_session_keeps_and_takes_the_rows_of_parts_as_it_is_set_to() {
    let server = Server::new();
    let reusing = server.session(&[]);
    for options in [
        &[("lakeserve.reuse.enabled", "false")],
        &[("lakeserve.reuse.subplans", "false")],
    ] {
        let session = server.session(options);
        let passed = returned(&session, Source::new(Some(1), ROWS))
            .await
            .unwrap();
        assert_eq!((passed, server.stored()), ((rows(), 3), 0));
    }
    // A session that keeps the rows of parts and not those of whole queries.
    let session = server.session(&[("lakeserve.reuse.rows", "false")]);
    returned(&session, Source::new(Some(1), ROWS))
        .await
        .unwrap();
    assert_eq!(server.stored(), 1);
    // A session that takes none runs the part that others kept.
    let session = server.session(&[("lakeserve.reuse.subplans", "false")]);
    let passed = returned(&session, Source::new(Some(1), ROWS))
        .await
        .unwrap();
    assert_eq!(passed, (rows(), 3));
    // More bytes than a session keeps of one part are returned and not kept.
    let session = server.session(&[("lakeserve.reuse.subplans_max_size", "16")]);
    let many = returned(&session, Source::new(Some(2), ROWS))
        .await
        .unwrap();
    assert_eq!((many, server.stored()), ((rows(), 3), 1));
    let kept = returned(&reusing, Source::new(Some(2), ROWS))
        .await
        .unwrap();
    assert_eq!((kept, server.stored()), ((rows(), 3), 2));
}

#[tokio::test]
async fn a_session_of_a_server_without_artifacts_asks_for_no_fingerprint() {
    let mut config = SessionConfig::from(default_session_options());
    let set = config.options_mut();
    set.set("lakeserve.reuse.enabled", "true").unwrap();
    set.set("lakeserve.reuse.subplans", "true").unwrap();
    let session = Arc::new(TaskContext::default().with_session_config(config));
    let source = Source::new(Some(1), ROWS);
    let asked = Arc::clone(&source.fingerprinted);
    let passed = returned(&session, source).await.unwrap();
    assert_eq!(passed, (rows(), 3));
    assert_eq!(asked.load(Ordering::Relaxed), 0);
    // Nor does the query for its own rows.
    let source = Source::new(Some(1), ROWS);
    let asked = Arc::clone(&source.fingerprinted);
    let source: Arc<dyn ExecutionPlan> = Arc::new(source);
    let (config, pool) = (session.session_config(), session.memory_pool());
    assert!(RowsReuse::of(config, pool, &source).is_none());
    assert_eq!(asked.load(Ordering::Relaxed), 0);
    // A session of a server that has them asks.
    let session = Server::new().session(&[]);
    let (config, pool) = (session.session_config(), session.memory_pool());
    assert!(RowsReuse::of(config, pool, &source).is_some());
    assert_eq!(asked.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn a_session_that_verifies_runs_the_part_and_fails_if_its_rows_differ() {
    let server = Server::new();
    returned(&server.session(&[]), Source::new(Some(1), ROWS))
        .await
        .unwrap();
    let taken = server.0.stats();
    let verifying = server.session(&[("lakeserve.reuse.verify", "true")]);
    // The same rows, in other partitions of the three.
    let same: &[&[&[i64]]] = &[&[&[5]], &[&[1, 2, 3]], &[]];
    let again = returned(&verifying, Source::new(Some(1), same))
        .await
        .unwrap();
    assert_eq!(again.1, 3);
    // Other rows under the fingerprint of the rows kept: a rule that is wrong. The error
    // says whose rows, what differs and what to do.
    let other: &[&[&[i64]]] = &[&[&[5]], &[&[1, 2, 4]], &[]];
    let error = returned(&verifying, Source::new(Some(1), other))
        .await
        .unwrap_err()
        .to_string();
    for part in [
        "The rows kept for reuse of Source differ from those computed again",
        "4 rows of other values",
        "report it, and set lakeserve.reuse.enabled = false",
    ] {
        assert!(error.contains(part), "{error}");
    }
    let fewer: &[&[&[i64]]] = &[&[&[5]], &[&[1, 2]], &[]];
    let error = returned(&verifying, Source::new(Some(1), fewer))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("4 rows kept and 3 computed"), "{error}");
    // Rows that are only compared are not used: they count as no hit, and save no time.
    assert_eq!(server.0.stats(), taken);
}

/// The rows of `node`, of all its partitions.
async fn all(node: &ReuseRowsExec, session: &Arc<TaskContext>) -> Result<usize> {
    let partitions = values(node, session).await?;
    Ok(partitions.iter().flatten().map(Vec::len).sum())
}

#[tokio::test]
async fn the_nodes_under_a_node_that_takes_its_rows_are_told_that_they_do_not_run() {
    let server = Server::new();
    let session = server.session(&[]);
    // An aggregation of a source: two nodes under the one that keeps and takes.
    let part = || {
        let source = Source::new(Some(1), ROWS);
        let (ran, told) = (Arc::clone(&source.ran), Arc::clone(&source.told));
        let node = ReuseRowsExec::new(grouped(AggregateMode::Single, Arc::new(source)));
        (node, ran, told)
    };
    let counts = |ran: &Arc<AtomicUsize>, told: &Arc<AtomicUsize>| {
        (ran.load(Ordering::Relaxed), told.load(Ordering::Relaxed))
    };
    let (node, ran, told) = part();
    assert_eq!(all(&node, &session).await.unwrap(), 4);
    assert_eq!(counts(&ran, &told), (3, 0));
    // The source of a later plan does not run, and is told so once, whatever the
    // partitions that are read.
    let (node, ran, told) = part();
    assert_eq!(all(&node, &session).await.unwrap(), 4);
    assert_eq!(counts(&ran, &told), (0, 1));
    // One that a session runs to compare is told nothing.
    let verifying = server.session(&[("lakeserve.reuse.verify", "true")]);
    let (node, ran, told) = part();
    assert_eq!(all(&node, &verifying).await.unwrap(), 4);
    assert_eq!(counts(&ran, &told), (3, 0));
}

#[tokio::test]
async fn the_node_at_the_top_of_a_part_whose_rows_are_taken_is_told_the_rows() {
    let server = Server::new();
    let session = server.session(&[]);
    let told = |source: &Source| {
        let (reused, told) = (Arc::clone(&source.reused), Arc::clone(&source.told));
        move || (reused.load(Ordering::Relaxed), told.load(Ordering::Relaxed))
    };
    // A source that runs is told nothing.
    let source = Source::new(Some(1), ROWS);
    let first = told(&source);
    returned(&session, source).await.unwrap();
    assert_eq!(first(), (0, 0));
    // The one of a later plan is told all the rows of all its partitions, once, as one
    // that collects their keys for others needs them, and that it does not run.
    let source = Source::new(Some(1), ROWS);
    let later = told(&source);
    assert_eq!(returned(&session, source).await.unwrap(), (rows(), 0));
    assert_eq!(later(), (4, 1));
    // So is one under the nodes that only pass its rows on, and none under a node that
    // computes its own rows of them.
    let source = Source::new(Some(1), ROWS);
    let passed = told(&source);
    let gathered = CoalescePartitionsExec::new(Arc::new(source));
    let node = ReuseRowsExec::new(Arc::new(gathered));
    assert_eq!(all(&node, &session).await.unwrap(), 4);
    assert_eq!(
        all(&ReuseRowsExec::new(Arc::clone(&node.input)), &session)
            .await
            .unwrap(),
        4
    );
    assert_eq!(passed(), (4, 1));
    let source = Source::new(Some(2), ROWS);
    let under = told(&source);
    let part = || grouped(AggregateMode::Single, Arc::new(Source::new(Some(2), ROWS)));
    all(&ReuseRowsExec::new(part()), &session).await.unwrap();
    let node = ReuseRowsExec::new(grouped(AggregateMode::Single, Arc::new(source)));
    assert_eq!(all(&node, &session).await.unwrap(), 4);
    assert_eq!(under(), (0, 1));
    // A node that cannot be told changes no row: its rows are taken all the same.
    let deaf = Source::new(Some(1), ROWS).deaf();
    assert_eq!(returned(&session, deaf).await.unwrap(), (rows(), 0));
}

#[tokio::test]
async fn one_of_several_valid_results_is_kept_only_where_it_is_the_only_copy() {
    let server = Server::new();
    let session = server.session(&[]);
    // Any two rows of each partition of a source.
    let some = |id: u64| -> Arc<dyn ExecutionPlan> {
        Arc::new(LocalLimitExec::new(
            Arc::new(Source::new(Some(id), ROWS)),
            2,
        ))
    };
    let reused = |node: ReuseRowsExec| {
        let session = Arc::clone(&session);
        async move {
            all(&node, &session).await.unwrap();
            node.metrics().unwrap().sum_by_name("rows_reused").is_some()
        }
    };
    // A worker runs its stage beside others that compute the same: what one kept and
    // another computes anew would be two results in one.
    assert!(!reused(ReuseRowsExec::in_stage(some(1))).await);
    assert!(!reused(ReuseRowsExec::of_stage(some(1))).await);
    assert_eq!(server.stored(), 0);
    // The process that runs all of a plan has the only copy of the rows.
    assert!(!reused(ReuseRowsExec::new(some(1))).await);
    assert_eq!(server.stored(), 1);
    assert!(reused(ReuseRowsExec::new(some(1))).await);
    // A worker takes none of what such a process kept.
    assert!(!reused(ReuseRowsExec::in_stage(some(1))).await);
    // Rows that follow from what the part reads are kept by either, and taken by both.
    let exact = || Arc::new(Source::new(Some(2), ROWS)) as Arc<dyn ExecutionPlan>;
    assert!(!reused(ReuseRowsExec::in_stage(exact())).await);
    assert!(reused(ReuseRowsExec::new(exact())).await);
    assert!(reused(ReuseRowsExec::in_stage(exact())).await);
    assert_eq!(server.stored(), 2);
    // A session that verifies compares what it can of one of several valid results: the
    // number of its rows.
    let verifying = server.session(&[("lakeserve.reuse.verify", "true")]);
    let node = ReuseRowsExec::new(some(1));
    assert_eq!(all(&node, &verifying).await.unwrap(), 3);
    let fewer: &[&[&[i64]]] = &[&[&[3]], &[], &[&[5]]];
    let other = Arc::new(LocalLimitExec::new(
        Arc::new(Source::new(Some(1), fewer)),
        2,
    ));
    let error = all(&ReuseRowsExec::new(other), &verifying)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("differ from those"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_part_costs_the_time_that_the_slowest_of_its_partitions_took() {
    let server = Server::new();
    let session = server.session(&[]);
    // Each partition takes three seconds, as one that waits for a stage on other workers,
    // and its nodes report none of them as their own.
    let waiting = Source::new(Some(1), ROWS).waiting(Duration::from_secs(3));
    assert_eq!(returned(&session, waiting).await.unwrap(), (rows(), 3));
    let cost = Duration::from_nanos(server.0.stats().stored_nanos);
    // Read one after the other, the partitions took nine seconds together.
    let second = Duration::from_secs(1);
    assert!((3 * second..4 * second).contains(&cost), "{cost:?}");
    // What a later query saves is that time.
    returned(&session, Source::new(Some(1), ROWS))
        .await
        .unwrap();
    assert_eq!(server.0.stats().saved_nanos, server.0.stats().stored_nanos);
}

fn grouped(mode: AggregateMode, input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let by = PhysicalGroupBy::new_single(vec![(col("v", &schema()).unwrap(), "v".into())]);
    Arc::new(AggregateExec::try_new(mode, by, vec![], vec![], input, schema()).unwrap())
}

fn joined(
    mode: PartitionMode,
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
) -> Arc<dyn ExecutionPlan> {
    let v = || col("v", &schema()).unwrap();
    let by_key = |input| {
        let by_key = Partitioning::Hash(vec![v()], 2);
        Arc::new(RepartitionExec::try_new(input, by_key).unwrap()) as Arc<dyn ExecutionPlan>
    };
    let join = HashJoinExec::try_new(
        by_key(left),
        by_key(right),
        vec![(v(), v())],
        None,
        &JoinType::Inner,
        None,
        mode,
        NullEquality::NullEqualsNothing,
        false,
    );
    Arc::new(join.unwrap())
}

fn sorted(input: Arc<dyn ExecutionPlan>, fetch: Option<usize>) -> Arc<dyn ExecutionPlan> {
    let v = col("v", &schema()).unwrap();
    let order = [PhysicalSortExpr::new(v, SortOptions::default())].into();
    Arc::new(SortExec::new(order, input).with_fetch(fetch))
}

fn named(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let exprs = vec![(col("v", &schema()).unwrap(), "w".to_string())];
    Arc::new(ProjectionExec::try_new(exprs, input).unwrap())
}

/// The `columns` of `input`, each under the name it has above.
fn selected(columns: &[(&str, &str)], input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let schema = input.schema();
    let column = |(column, name): &(&str, &str)| (col(column, &schema).unwrap(), name.to_string());
    let exprs = columns.iter().map(column).collect::<Vec<_>>();
    Arc::new(ProjectionExec::try_new(exprs, input).unwrap())
}

/// The column of `input`, and one more than it.
fn computed(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let schema = input.schema();
    let v = || col(schema.field(0).name(), &schema).unwrap();
    let more = binary(v(), Operator::Plus, lit(1i64), &schema).unwrap();
    let exprs = vec![(v(), "v".to_string()), (more, "more".to_string())];
    Arc::new(ProjectionExec::try_new(exprs, input).unwrap())
}

fn filtered(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(FilterExec::try_new(lit(true), input).unwrap())
}

fn source() -> Arc<dyn ExecutionPlan> {
    Arc::new(Source::new(Some(1), ROWS))
}

fn options(set: &[(&str, &str)]) -> ConfigOptions {
    let mut config = default_session_options();
    config.set("lakeserve.reuse.enabled", "true").unwrap();
    config.set("lakeserve.reuse.subplans", "true").unwrap();
    config.set("lakeserve.reuse.join_builds", "true").unwrap();
    for (key, value) in set {
        config.set(key, value).unwrap();
    }
    config
}

/// The names of the nodes of `plan`, each indented under the node that reads it.
fn names(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
    let name = |line: String| {
        let indent = line.len() - line.trim_start().len();
        let name = line
            .trim_start()
            .split([':', ' '])
            .next()
            .unwrap_or_default();
        format!("{}{name}", " ".repeat(indent))
    };
    get_plan_string(plan).into_iter().map(name).collect()
}

/// The names of the nodes of `plan` as placed for a session with `set` set.
fn placed(plan: Arc<dyn ExecutionPlan>, set: &[(&str, &str)]) -> Vec<String> {
    names(&reuse_subplans(plan, &options(set), &none_remote).unwrap())
}

#[test]
fn the_rows_of_aggregations_that_finish_are_kept() {
    let partial = grouped(AggregateMode::Partial, source());
    let plan = grouped(AggregateMode::FinalPartitioned, partial);
    let plan = grouped(AggregateMode::Single, plan);
    assert_eq!(
        placed(Arc::clone(&plan), &[]),
        [
            "ReuseRowsExec",
            "  AggregateExec",
            "    ReuseRowsExec",
            "      AggregateExec",
            "        AggregateExec",
            "          Source",
        ]
    );
    // A session that reuses nothing, or not the rows of parts, runs the plan as it is.
    for options in [
        ("lakeserve.reuse.enabled", "false"),
        ("lakeserve.reuse.subplans", "false"),
    ] {
        assert_eq!(
            placed(Arc::clone(&plan), &[options]),
            [
                "AggregateExec",
                "  AggregateExec",
                "    AggregateExec",
                "      Source"
            ]
        );
    }
}

#[test]
fn the_rows_under_the_nodes_that_arrange_those_of_a_plan_are_kept() {
    let cut = |input: Arc<dyn ExecutionPlan>| {
        Arc::new(GlobalLimitExec::new(input, 1, Some(2))) as Arc<dyn ExecutionPlan>
    };
    let join = || joined(PartitionMode::CollectLeft, source(), source());
    // A page of the rows of a join in an order, under another name: the rows of the join,
    // for the queries that arrange them otherwise. Those of the page are the rows of the
    // query.
    let page = || cut(named(sorted(join(), Some(3))));
    let under_page = [
        "GlobalLimitExec",
        "  ProjectionExec",
        "    SortExec",
        "      ReuseRowsExec",
        "        HashJoinExec",
        "          RepartitionExec",
        "            Source",
        "          RepartitionExec",
        "            Source",
    ];
    assert_eq!(placed(page(), &[]), under_page);
    // Under a node that names them again, they are the rows of a part, which are fewer than
    // those of the join.
    let mut renamed = vec!["ProjectionExec".to_string(), "  ReuseRowsExec".to_string()];
    renamed.extend(under_page.iter().map(|name| format!("    {name}")));
    assert_eq!(placed(selected(&[("w", "x")], page()), &[]), renamed);
    // The first groups of an aggregation in an order, as a server plans them: sorted in
    // each partition, merged, laid out again for a column that the plan computes, and
    // named. The groups, and under the nodes that keep all the rows they read, the first
    // of them.
    let v = col("v", &schema()).unwrap();
    let order = [PhysicalSortExpr::new(v, SortOptions::default())].into();
    let first = sorted(grouped(AggregateMode::Single, source()), Some(2));
    let merged = SortPreservingMergeExec::new(order, selected(&[("v", "v")], first));
    let merged = Arc::new(merged.with_fetch(Some(2)));
    let spread = RepartitionExec::try_new(merged, Partitioning::RoundRobinBatch(3)).unwrap();
    let plan = selected(&[("more", "m"), ("v", "w")], computed(Arc::new(spread)));
    assert_eq!(
        placed(plan, &[]),
        [
            "ProjectionExec",
            "  ProjectionExec",
            "    RepartitionExec",
            "      ReuseRowsExec",
            "        SortPreservingMergeExec",
            "          ProjectionExec",
            "            SortExec",
            "              ReuseRowsExec",
            "                AggregateExec",
            "                  Source",
        ]
    );
    // The first rows of a scan in an order are what its files hold, as all of them are.
    assert_eq!(
        placed(named(sorted(source(), Some(3))), &[]),
        ["ProjectionExec", "  SortExec", "    Source"]
    );
    // The rows of a plan that arranges nothing are kept as those of its query, the rows
    // of a scan are what its files hold, and an aggregation has its node already.
    assert!(!placed(join(), &[]).contains(&"ReuseRowsExec".to_string()));
    assert_eq!(
        placed(sorted(source(), None), &[]),
        ["SortExec", "  Source"]
    );
    let grouped = grouped(AggregateMode::Single, source());
    assert_eq!(
        placed(named(sorted(grouped, None)), &[]),
        [
            "ProjectionExec",
            "  SortExec",
            "    ReuseRowsExec",
            "      AggregateExec",
            "        Source",
        ]
    );
}

#[test]
fn a_part_above_a_part_is_left_out_only_where_it_would_hold_the_same_rows() {
    let aggregated = || grouped(AggregateMode::Single, source());
    let no_tables = [("lakeserve.reuse.join_builds", "false")];
    let built = |side| {
        placed(
            joined(PartitionMode::Partitioned, side, source()),
            &no_tables,
        )
    };
    let stage = |plan| names(&reuse_stage(plan, &options(&[]), &none_remote).unwrap());
    // `above` the node that keeps the rows of an aggregation.
    let under = |above: &[&str]| {
        let part = ["ReuseRowsExec", "AggregateExec", "Source"];
        let indent = |(depth, name): (usize, &&str)| format!("{}{name}", "  ".repeat(depth));
        let nodes = above.iter().chain(&part).enumerate();
        nodes.map(indent).collect::<Vec<_>>()
    };
    // The build side of a partitioned join that reads `side`, in a session whose joins
    // keep no tables.
    let build = |side: &[&str]| {
        let mut nodes = vec!["HashJoinExec".to_string()];
        let side = under(&[&["RepartitionExec"], side].concat());
        nodes.extend(side.iter().map(|name| format!("  {name}")));
        nodes.extend(["  RepartitionExec".to_string(), "    Source".to_string()]);
        nodes
    };
    type Above = fn(Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan>;
    // The groups of an aggregation as a node selects their column, once or twice, and all
    // of them in an order, are the rows of the aggregation: no node keeps them again, at
    // the top of a plan, under a build side or as all of a stage.
    let once: Above = |input| selected(&[("v", "v")], input);
    let twice: Above = |input| selected(&[("v", "v"), ("v", "b")], input);
    let all_in_order: Above = |input| sorted(input, None);
    for (above, name) in [
        (once, "ProjectionExec"),
        (twice, "ProjectionExec"),
        (all_in_order, "SortExec"),
    ] {
        assert_eq!(placed(above(aggregated()), &[]), under(&[name]));
        assert_eq!(built(above(aggregated())), build(&[name]));
        assert_eq!(stage(above(aggregated())), under(&[name]));
    }
    // Those that a filter chooses among them are other rows, and fewer: they have a node
    // of their own, which keeps them where the groups are too many to keep.
    let chosen = ["ReuseRowsExec", "FilterExec"];
    assert_eq!(
        placed(sorted(filtered(aggregated()), None), &[]),
        under(&["SortExec", "ReuseRowsExec", "FilterExec"])
    );
    assert_eq!(built(filtered(aggregated())), build(&chosen));
    assert_eq!(stage(filtered(aggregated())), under(&chosen));
    // So have the first of them in an order, under the nodes that name them,
    let first: Above = |input| sorted(input, Some(2));
    assert_eq!(
        placed(named(first(aggregated())), &[]),
        under(&["ProjectionExec", "ReuseRowsExec", "SortExec"])
    );
    assert_eq!(
        built(first(aggregated())),
        build(&["ReuseRowsExec", "SortExec"])
    );
    assert_eq!(
        stage(first(aggregated())),
        under(&["ReuseRowsExec", "SortExec"])
    );
    // and the first of those that a filter chooses: the groups, those chosen, and the
    // first of them.
    assert_eq!(
        placed(named(first(filtered(aggregated()))), &[]),
        under(&[
            "ProjectionExec",
            "ReuseRowsExec",
            "SortExec",
            "ReuseRowsExec",
            "FilterExec"
        ])
    );
    // Rows with a column that a node computes of them are other rows, which a build side
    // keeps; at the top of a plan they are those of its query.
    assert_eq!(
        built(computed(aggregated())),
        build(&["ReuseRowsExec", "ProjectionExec"])
    );
    assert_eq!(
        placed(computed(aggregated()), &[]),
        under(&["ProjectionExec"])
    );
    // A join of rows that are kept is work of its own, whose rows are kept.
    let join = joined(PartitionMode::CollectLeft, aggregated(), source());
    assert_eq!(
        placed(sorted(join, None), &[]),
        [
            "SortExec",
            "  ReuseRowsExec",
            "    HashJoinExec",
            "      RepartitionExec",
            "        ReuseRowsExec",
            "          AggregateExec",
            "            Source",
            "      RepartitionExec",
            "        Source",
        ]
    );
}

#[tokio::test]
async fn the_first_rows_of_an_order_are_kept_where_the_rows_under_it_are_too_many() {
    let server = Server::new();
    // A session that keeps fewer bytes of a part than the groups of the aggregation take.
    let session = server.session(&[("lakeserve.reuse.subplans_max_size", "4096")]);
    let groups = (0..2000).rev().collect::<Vec<i64>>();
    // The first `fetch` groups in their order, under another name, with the number of
    // partitions of the source that ran.
    let query = |fetch: usize| {
        let source = Source::new(Some(1), &[&[&groups]]);
        let ran = Arc::clone(&source.ran);
        let groups = grouped(AggregateMode::Single, Arc::new(source));
        let plan = named(sorted(groups, Some(fetch)));
        let placed = reuse_subplans(plan, &options(&[]), &none_remote).unwrap();
        assert_eq!(
            names(&placed),
            [
                "ProjectionExec",
                "  ReuseRowsExec",
                "    SortExec",
                "      ReuseRowsExec",
                "        AggregateExec",
                "          Source",
            ]
        );
        (placed, ran)
    };
    let flat = |values: Vec<Vec<Vec<i64>>>| values.concat().concat();
    // The two rows of the order are kept, and the groups are not: they are too many.
    let (placed, ran) = query(2);
    let first = flat(values(placed.as_ref(), &session).await.unwrap());
    assert_eq!(first, [0, 1]);
    assert_eq!((ran.load(Ordering::Relaxed), server.stored()), (1, 1));
    // The same query takes its rows, and runs nothing under them.
    let (placed, ran) = query(2);
    assert_eq!(
        flat(values(placed.as_ref(), &session).await.unwrap()),
        first
    );
    assert_eq!((ran.load(Ordering::Relaxed), server.stored()), (0, 1));
    // One that asks for more of them finds no groups to take, computes them, and keeps
    // its rows.
    let (placed, ran) = query(3);
    let more = flat(values(placed.as_ref(), &session).await.unwrap());
    assert_eq!(more, [0, 1, 2]);
    assert_eq!((ran.load(Ordering::Relaxed), server.stored()), (1, 2));
    // In a session that keeps the groups, it sorts those that an earlier query computed.
    let session = server.session(&[]);
    let (placed, _) = query(4);
    values(placed.as_ref(), &session).await.unwrap();
    assert_eq!(server.stored(), 4);
    let (placed, ran) = query(5);
    let most = flat(values(placed.as_ref(), &session).await.unwrap());
    assert_eq!(most, [0, 1, 2, 3, 4]);
    assert_eq!((ran.load(Ordering::Relaxed), server.stored()), (0, 5));
}

#[test]
fn the_rows_of_a_stage_are_kept_above_all_of_it() {
    let config = options(&[]);
    let names = |plan: &Arc<dyn ExecutionPlan>| {
        let name = |line: String| line.split(',').next().unwrap_or_default().to_string();
        get_plan_string(plan)
            .into_iter()
            .map(name)
            .collect::<Vec<_>>()
    };
    // A stage that ends in the states of an aggregation, which another stage finishes.
    let stage = grouped(AggregateMode::Partial, source());
    let placed = reuse_stage(Arc::clone(&stage), &config, &none_remote).unwrap();
    assert_eq!(
        names(&placed),
        [
            "ReuseRowsExec: stage",
            "  AggregateExec: mode=Partial",
            "    Source"
        ]
    );
    // A stage that only scans keeps nothing, and one that ends in an aggregation that
    // finishes keeps its rows once.
    let placed = reuse_stage(source(), &config, &none_remote).unwrap();
    assert_eq!(names(&placed), ["Source"]);
    let whole = grouped(AggregateMode::Single, source());
    let placed = reuse_stage(whole, &config, &none_remote).unwrap();
    assert_eq!(
        names(&placed),
        [
            "ReuseRowsExec",
            "  AggregateExec: mode=Single",
            "    Source"
        ]
    );
    // As does one that gathers the rows of such an aggregation, which are kept under it.
    let gathered = CoalescePartitionsExec::new(grouped(AggregateMode::Single, source()));
    let placed = reuse_stage(Arc::new(gathered), &config, &none_remote).unwrap();
    assert_eq!(
        names(&placed),
        [
            "CoalescePartitionsExec",
            "  ReuseRowsExec",
            "    AggregateExec: mode=Single",
            "      Source"
        ]
    );
    // A stage that only passes on what other workers computed and sent keeps that.
    let reads = |node: &Arc<dyn ExecutionPlan>| node.is::<Source>();
    let placed = reuse_stage(source(), &config, &reads).unwrap();
    assert_eq!(names(&placed), ["ReuseRowsExec: stage", "  Source"]);
    // A session that keeps no rows of parts runs the stage as it is.
    let config = options(&[("lakeserve.reuse.subplans", "false")]);
    let stage = grouped(AggregateMode::Partial, source());
    assert_eq!(
        names(&reuse_stage(stage, &config, &none_remote).unwrap()),
        ["AggregateExec: mode=Partial", "  Source"]
    );
}

#[tokio::test]
async fn the_states_of_an_aggregation_are_kept_only_as_the_rows_of_a_stage() {
    let server = Server::new();
    let session = server.session(&[]);
    let states = || grouped(AggregateMode::Partial, source());
    let ran = |node: ReuseRowsExec| {
        let session = Arc::clone(&session);
        async move {
            all(&node, &session).await.unwrap();
            node.metrics().unwrap().sum_by_name("rows_reused").is_some()
        }
    };
    assert!(!ran(ReuseRowsExec::new(states())).await);
    assert_eq!(server.stored(), 0);
    assert!(!ran(ReuseRowsExec::of_stage(states())).await);
    assert_eq!(server.stored(), 1);
    assert!(ran(ReuseRowsExec::of_stage(states())).await);
    // A part of a plan that is no stage takes none of them.
    assert!(!ran(ReuseRowsExec::new(states())).await);
    // A session that verifies runs the stage: the states of two runs are not the same rows.
    let verifying = server.session(&[("lakeserve.reuse.verify", "true")]);
    let node = ReuseRowsExec::of_stage(states());
    all(&node, &verifying).await.unwrap();
    assert!(node.metrics().unwrap().sum_by_name("rows_reused").is_none());
    assert_eq!(server.stored(), 1);
}

#[test]
fn the_rows_under_the_build_side_of_a_partitioned_join_are_kept_unless_its_tables_are() {
    let inner = || joined(PartitionMode::CollectLeft, source(), source());
    let plan = || joined(PartitionMode::Partitioned, inner(), source());
    // A session whose joins keep the tables that they build keeps those of the join, which
    // hold the rows that its build side returns: the rows are not kept beside them, nor
    // those that the build side only reads of other workers.
    let tables = [
        "HashJoinExec",
        "  RepartitionExec",
        "    HashJoinExec",
        "      RepartitionExec",
        "        Source",
        "      RepartitionExec",
        "        Source",
        "  RepartitionExec",
        "    Source",
    ];
    assert_eq!(placed(plan(), &[]), tables);
    let plain = [
        "HashJoinExec",
        "  RepartitionExec",
        "    Source",
        "  RepartitionExec",
        "    Source",
    ];
    let read = joined(PartitionMode::Partitioned, source(), source());
    let reads = |node: &Arc<dyn ExecutionPlan>| node.is::<Source>();
    let placed_reading = reuse_subplans(read, &options(&[]), &reads).unwrap();
    assert_eq!(names(&placed_reading), plain);
    // One whose joins keep none keeps the rows, under the node that lays them out for the
    // join, and not above a join that keeps its table, nor above a scan.
    let no_tables = [("lakeserve.reuse.join_builds", "false")];
    assert_eq!(
        placed(plan(), &no_tables),
        [
            "HashJoinExec",
            "  RepartitionExec",
            "    ReuseRowsExec",
            "      HashJoinExec",
            "        RepartitionExec",
            "          Source",
            "        RepartitionExec",
            "          Source",
            "  RepartitionExec",
            "    Source",
        ]
    );
    let plan = joined(PartitionMode::Partitioned, source(), source());
    assert_eq!(placed(plan, &no_tables), plain);
    // An aggregation that the build side reads keeps its rows in either, as an
    // aggregation: other plans read them without the join.
    let aggregated = grouped(AggregateMode::Single, source());
    let plan = joined(PartitionMode::Partitioned, aggregated, source());
    for set in [&[][..], &no_tables] {
        assert_eq!(
            placed(Arc::clone(&plan), set),
            [
                "HashJoinExec",
                "  RepartitionExec",
                "    ReuseRowsExec",
                "      AggregateExec",
                "        Source",
                "  RepartitionExec",
                "    Source",
            ]
        );
    }
    // The node passes on what the plan under it is and returns.
    let placed = reuse_subplans(plan, &options(&[]), &none_remote).unwrap();
    let node = &placed.children()[0].children()[0];
    assert!(node.downcast_ref::<ReuseRowsExec>().is_some());
    assert_eq!(node.schema(), node.children()[0].schema());
    assert!(
        displayable(node.as_ref())
            .one_line()
            .to_string()
            .starts_with("ReuseRowsExec")
    );
}

#[test]
fn the_node_that_keeps_the_rows_of_a_plan_is_told_that_they_are_those_of_its_query() {
    let place =
        |plan, set: &[(&str, &str)]| reuse_subplans(plan, &options(set), &none_remote).unwrap();
    let aggregated = || grouped(AggregateMode::Single, source());
    // An aggregation at the top of a plan, and under a node that only gathers its rows.
    assert!(keep_as_result(&place(aggregated(), &[])));
    let gathered = Arc::new(CoalescePartitionsExec::new(aggregated()));
    assert!(keep_as_result(&place(gathered, &[])));
    // The rows of a plan that orders those of a part are not those of the part, and a
    // plan that arranges nothing, or only scans, has no node.
    assert!(!keep_as_result(&place(sorted(aggregated(), None), &[])));
    let join = joined(PartitionMode::CollectLeft, source(), source());
    assert!(!keep_as_result(&place(join, &[])));
    assert!(!keep_as_result(&place(source(), &[])));
    // Nor has any plan of a session that keeps no rows of parts.
    let none = [("lakeserve.reuse.subplans", "false")];
    assert!(!keep_as_result(&place(aggregated(), &none)));
    // Rows of a part that are laid out without a key are not kept by it.
    let v = vec![col("v", &schema()).unwrap()];
    let layout = KeyGroupedPartitioning::try_new(v, vec!["bucket".into()], 3).unwrap();
    let layout = Partitioning::KeyGrouped(layout);
    let grouped_by_source = Source::laid_out(Some(1), ROWS, layout, false);
    let node: Arc<dyn ExecutionPlan> = Arc::new(ReuseRowsExec::new(Arc::new(grouped_by_source)));
    assert!(!keep_as_result(&node));
    // Nor are those of a part of a stage, which is one copy of several.
    let stage = reuse_stage(aggregated(), &options(&[]), &none_remote).unwrap();
    assert!(!keep_as_result(&stage));
}

#[test]
fn the_part_under_nodes_that_only_select_columns_keeps_the_rows_of_its_query() {
    let place = |plan| reuse_subplans(plan, &options(&[]), &none_remote).unwrap();
    let aggregated = || grouped(AggregateMode::Single, source());
    // That its fingerprint has one, that its rows are one of several valid results, and
    // that they are the states of an aggregation.
    let said = |plan: &dyn ExecutionPlan| {
        let fingerprint = plan_fingerprints(plan, &options(&[]));
        let keyed = fingerprint.fingerprint.is_ok();
        (keyed, fingerprint.any_valid, fingerprint.partial)
    };
    // What the part that keeps the rows of `placed` says of them, if the plan says the same.
    let agreed = |placed: &Arc<dyn ExecutionPlan>| {
        let node = keeping(placed, &|node| lays_out(node) || selects(node)).unwrap();
        let of_part = said(node.input.as_ref());
        assert_eq!(said(placed.as_ref()), of_part, "{:?}", names(placed));
        of_part
    };
    // The column of an aggregation under another name; twice, in another order; and one
    // of the two, gathered.
    let twice = |input| selected(&[("v", "a"), ("v", "b")], input);
    let gathered = Arc::new(CoalescePartitionsExec::new(twice(aggregated())));
    for plan in [
        named(aggregated()),
        selected(&[("b", "a"), ("a", "b")], twice(aggregated())),
        selected(&[("b", "x")], gathered),
    ] {
        let placed = place(plan);
        assert!(keep_as_result(&placed), "{:?}", names(&placed));
        // The part has a key, as the plan has.
        assert_eq!(agreed(&placed), (true, false, false));
    }
    // What a part says of its rows, the plan says of them under other names: that they are
    // one of several valid results, which the part keeps as the only copy of them, and
    // that they are the states of an aggregation, which no caller keeps as rows of a query.
    let some = Arc::new(LocalLimitExec::new(source(), 2));
    let placed = named(Arc::new(ReuseRowsExec::new(some)));
    assert!(keep_as_result(&placed));
    assert_eq!(agreed(&placed), (true, true, false));
    let states = grouped(AggregateMode::Partial, source());
    let placed = named(Arc::new(ReuseRowsExec::new(states)));
    assert_eq!(agreed(&placed), (true, false, true));
    // The rows of a plan that computes a column are not those of the part under it,
    // whatever selects columns above or below.
    assert!(!keep_as_result(&place(computed(aggregated()))));
    assert!(!keep_as_result(&place(named(computed(aggregated())))));
    assert!(!keep_as_result(&place(computed(named(aggregated())))));
    // Nor are those that a filter chooses among them, which a part of their own keeps as
    // the rows of the query.
    let chosen = place(named(filtered(aggregated())));
    assert!(keep_as_result(&chosen));
    let node = keeping(&chosen, &selects).unwrap();
    assert!(node.input.is::<FilterExec>() && node.as_result.load(Ordering::Relaxed));
    // Nor are those of a part of a stage, under any names.
    let stage = reuse_stage(named(aggregated()), &options(&[]), &none_remote).unwrap();
    assert!(!keep_as_result(&stage));
}

#[tokio::test]
async fn a_query_that_selects_columns_of_a_part_takes_its_rows_and_runs_nothing_under_it() {
    let server = Server::new();
    // A session that keeps few bytes of a part, and more of a query.
    let session = server.session(&[("lakeserve.reuse.subplans_max_size", "16")]);
    type Above = fn(Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan>;
    // A plan that is `above` a part, with the number of partitions of the part that ran.
    let query = |id: u64, above: Above| {
        let source = Source::new(Some(id), ROWS);
        let ran = Arc::clone(&source.ran);
        (above(Arc::new(ReuseRowsExec::new(Arc::new(source)))), ran)
    };
    // The rows of a part under another name are those of its query, and the part keeps
    // them as such: as those of a part they are too many for the session.
    let (placed, ran) = query(1, named);
    assert!(keep_as_result(&placed));
    assert_eq!(values(placed.as_ref(), &session).await.unwrap(), rows());
    assert_eq!((ran.load(Ordering::Relaxed), server.stored()), (3, 1));
    // The same query takes them at the part and runs nothing under it, and so does one
    // that selects the column otherwise.
    let twice: Above = |part| selected(&[("v", "b"), ("v", "a")], part);
    for above in [named as Above, twice] {
        let (placed, ran) = query(1, above);
        assert!(keep_as_result(&placed));
        assert_eq!(values(placed.as_ref(), &session).await.unwrap(), rows());
        assert_eq!((ran.load(Ordering::Relaxed), server.stored()), (0, 1));
    }
    // The rows of a plan that computes a column are for its caller to keep: the part
    // under it is told nothing, and keeps what the session keeps of a part.
    let (placed, ran) = query(2, computed);
    assert!(!keep_as_result(&placed));
    assert_eq!(values(placed.as_ref(), &session).await.unwrap(), rows());
    assert_eq!((ran.load(Ordering::Relaxed), server.stored()), (3, 1));
}

#[tokio::test]
async fn the_rows_of_a_query_are_kept_once_as_those_of_the_part_that_returns_them() {
    let server = Server::new();
    // A session that keeps few bytes of a part, and more of a query.
    let few = ("lakeserve.reuse.subplans_max_size", "16");
    let session = server.session(&[few]);
    let part = || Arc::new(ReuseRowsExec::new(source())) as Arc<dyn ExecutionPlan>;
    // As a part, the rows are too many to keep.
    assert_eq!(values(part().as_ref(), &session).await.unwrap(), rows());
    assert_eq!(server.stored(), 0);
    // As those of its query, they are kept, also by the node of a plan that is made of
    // the placed one.
    let placed = part();
    assert!(keep_as_result(&placed));
    let input = vec![Arc::clone(placed.children()[0])];
    let placed = placed.replace_children(input, recompute()).unwrap();
    assert_eq!(values(placed.as_ref(), &session).await.unwrap(), rows());
    assert_eq!(server.stored(), 1);
    // The same query takes them and runs nothing, and so does a query that arranges the
    // rows of the part otherwise.
    let again = Source::new(Some(1), ROWS);
    let ran = Arc::clone(&again.ran);
    let placed: Arc<dyn ExecutionPlan> = Arc::new(ReuseRowsExec::new(Arc::new(again)));
    assert!(keep_as_result(&placed));
    assert_eq!(values(placed.as_ref(), &session).await.unwrap(), rows());
    assert_eq!(
        returned(&session, Source::new(Some(1), ROWS))
            .await
            .unwrap()
            .1,
        0
    );
    assert_eq!((ran.load(Ordering::Relaxed), server.stored()), (0, 1));
    // A session that keeps no rows of queries keeps of them what it keeps of a part.
    let session = server.session(&[few, ("lakeserve.reuse.rows", "false")]);
    let other: Arc<dyn ExecutionPlan> =
        Arc::new(ReuseRowsExec::new(Arc::new(Source::new(Some(2), ROWS))));
    assert!(keep_as_result(&other));
    assert_eq!(values(other.as_ref(), &session).await.unwrap(), rows());
    assert_eq!(server.stored(), 1);
}

#[tokio::test]
async fn the_rows_of_a_query_are_those_of_a_plan_of_its_order_and_its_schema() {
    let server = Server::new();
    let session = server.session(&[]);
    let (config, pool) = (session.session_config(), session.memory_pool());
    let one: &[&[&[i64]]] = &[&[&[1, 2, 3]]];
    let plan =
        |ordered| Source::laid_out(Some(1), one, Partitioning::UnknownPartitioning(1), ordered);
    let keep = |plan: Arc<dyn ExecutionPlan>| {
        let session = Arc::clone(&session);
        async move {
            let reuse = RowsReuse::of(session.session_config(), session.memory_pool(), &plan);
            let rows = plan.execute(0, Arc::clone(&session)).unwrap();
            collect(reuse.unwrap().keep(rows)).await.unwrap();
        }
    };
    let takes = |plan: Arc<dyn ExecutionPlan>| {
        let mut reuse = RowsReuse::of(config, pool, &plan).unwrap();
        reuse.take(&plan.schema()).is_some()
    };
    // Two plans of one fingerprint, of which one says that its rows are in order: a query
    // that counts on the order takes no rows of the other.
    keep(Arc::new(plan(false))).await;
    assert!(takes(Arc::new(plan(false))));
    assert!(!takes(Arc::new(plan(true))));
    keep(Arc::new(plan(true))).await;
    assert!(takes(Arc::new(plan(true))));
    assert_eq!(server.stored(), 2);
    // Nor does a plan of one fingerprint and another schema, whose rows are kept as its
    // own.
    let other = || Arc::new(Source::over(Some(1), named(Arc::new(plan(false)))));
    assert!(!takes(other()));
    keep(other()).await;
    assert!(takes(other()));
    assert_eq!(server.stored(), 3);
    // So with the rows of a part.
    let part = |plan: Arc<dyn ExecutionPlan>| {
        let session = Arc::clone(&session);
        async move {
            let node = ReuseRowsExec::new(plan);
            all(&node, &session).await.unwrap();
            node.metrics().unwrap().sum_by_name("rows_reused").is_some()
        }
    };
    assert!(!part(Arc::new(plan(false))).await);
    assert!(!part(other()).await);
    assert!(part(other()).await);
    assert_eq!(server.stored(), 5);
}

#[tokio::test]
async fn a_query_fingerprints_each_node_once_for_all_that_ask() {
    // A query that keeps its rows, over a part that keeps its rows, over the build side of a
    // join that keeps its table, over a part that keeps its rows of a source: each asks for
    // the fingerprint of what it keeps as it runs, and the source is under all of them.
    let ran = |session: Arc<TaskContext>| async move {
        let source = Source::new(Some(1), ROWS);
        let walked = Arc::clone(&source.fingerprinted);
        let kept = Arc::new(ReuseRowsExec::new(Arc::new(source)));
        let v = || col("v", &schema()).unwrap();
        let join = HashJoinExec::try_new(
            Arc::new(CoalescePartitionsExec::new(kept)),
            Arc::new(Source::new(Some(2), ROWS)),
            vec![(v(), v())],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        );
        let joined = Arc::new(CoalescePartitionsExec::new(Arc::new(join.unwrap())));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ReuseRowsExec::new(joined));
        let (config, pool) = (session.session_config(), session.memory_pool());
        let reuse = RowsReuse::of(config, pool, &plan).unwrap();
        let rows = plan.execute(0, Arc::clone(&session)).unwrap();
        assert_eq!(collect(reuse.keep(rows)).await.unwrap().len(), 2);
        walked.load(Ordering::Relaxed)
    };
    // Each walks the source on its own.
    assert_eq!(ran(Server::new().session(&[])).await, 4);
    // With the fingerprints of the query, the source is walked once.
    let config = Server::new().session(&[]).session_config().clone();
    let fingerprints = fingerprints_for_query(config.options()).unwrap();
    let config = config.with_extension(fingerprints);
    assert_eq!(
        ran(Arc::new(TaskContext::default().with_session_config(config))).await,
        1
    );
}

/// Counts the times that the files of a scan are written into a fingerprint, as the rows
/// that one of them deletes.
#[derive(Debug)]
struct Hashed(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl ParquetRowSelector for Hashed {
    async fn row_selection(&self, _: &ParquetMetaData) -> Result<Option<RowSelection>> {
        Ok(None)
    }

    fn fingerprint(&self, _: &mut Fingerprinter) -> std::result::Result<(), NoFingerprint> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

/// A query that scans `files` files under fifteen parts that keep their rows and eight
/// joins that keep their tables, each of which reads the scan on its build side, with what
/// each part and join asks for the fingerprint of, for a session of `server`; and the count
/// of the times that the files of the scan were written.
struct ManyFiles {
    plan: Arc<dyn ExecutionPlan>,
    kept: Vec<Arc<dyn ExecutionPlan>>,
    built: Vec<Arc<dyn ExecutionPlan>>,
    hashed: Arc<AtomicUsize>,
}

impl ManyFiles {
    fn new(files: usize) -> Self {
        let scan = |name: &str, files: usize, hashed: Option<&Arc<AtomicUsize>>| {
            let file = |index| {
                let mut file = PartitionedFile::new(format!("{name}/{index:06}.parquet"), 1 << 20);
                file.object_meta.e_tag = Some(format!("{name}-{index}"));
                file
            };
            let mut files = (0..files).map(file).collect::<Vec<_>>();
            if let Some(hashed) = hashed {
                let deletes = Arc::new(Hashed(Arc::clone(hashed)));
                files[0] = file(0).with_extension(DeferredParquetRowSelection::new(deletes));
            }
            let groups = files.chunks(files.len().div_ceil(8));
            let source = ParquetSource::new(schema()).with_pushdown_filters(true);
            let url = ObjectStoreUrl::parse("s3://bucket").unwrap();
            let config = FileScanConfigBuilder::new(url, Arc::new(source))
                .with_file_groups(groups.map(|group| FileGroup::new(group.to_vec())).collect())
                .build();
            DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>
        };
        let hashed = Arc::new(AtomicUsize::new(0));
        let v = || col("v", &schema()).unwrap();
        let mut plan = scan("t", files, Some(&hashed));
        let (mut kept, mut built) = (vec![], vec![]);
        for bound in 0_i64..7 {
            let above = binary(v(), Operator::Gt, lit(bound), &schema()).unwrap();
            let filtered = Arc::new(FilterExec::try_new(above, plan).unwrap());
            kept.push(filtered as Arc<dyn ExecutionPlan>);
            plan = Arc::new(ReuseRowsExec::new(Arc::clone(&kept[kept.len() - 1])));
        }
        for join in 0..8 {
            let build = Arc::new(CoalescePartitionsExec::new(plan)) as Arc<dyn ExecutionPlan>;
            built.push(Arc::clone(&build));
            let joined = HashJoinExec::try_new(
                build,
                scan(&format!("d{join}"), 10, None),
                vec![(v(), v())],
                None,
                &JoinType::LeftSemi,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            );
            kept.push(Arc::new(joined.unwrap()));
            plan = Arc::new(ReuseRowsExec::new(Arc::clone(&kept[kept.len() - 1])));
        }
        Self {
            plan,
            kept,
            built,
            hashed,
        }
    }

    /// Asks for every fingerprint that the query asks for in a session of `config`, as the
    /// query, its parts and its joins ask; returns how often the files were written.
    fn ask(&self, server: &Server, config: &SessionConfig) -> usize {
        let pool = TaskContext::default().memory_pool().clone();
        self.hashed.store(0, Ordering::Relaxed);
        assert!(RowsReuse::of(config, &pool, &self.plan).is_some());
        for part in &self.kept {
            assert!(RowsReuse::of_subplan(config, &pool, part, false, true).is_some());
        }
        for build in &self.built {
            assert!(server.0.fingerprint(build, config).is_some());
        }
        self.hashed.load(Ordering::Relaxed)
    }
}

/// The configuration of a session of `server`, and that of one of its queries.
fn configs(server: &Server) -> (SessionConfig, impl Fn() -> SessionConfig) {
    let config = server.session(&[]).session_config().clone();
    let of_query = config.clone();
    let query = move || {
        let fingerprints = fingerprints_for_query(of_query.options()).unwrap();
        of_query.clone().with_extension(fingerprints)
    };
    (config, query)
}

#[test]
fn a_query_writes_the_files_of_a_scan_once() {
    let server = Server::new();
    let query = ManyFiles::new(100);
    let (config, of_query) = configs(&server);
    // Each part and join that keeps what it computes, and the query, write the files.
    assert_eq!(query.ask(&server, &config), 24);
    assert_eq!(query.ask(&server, &of_query()), 1);
}

/// What asking for the fingerprints of the query of [`ManyFiles`] costs over 100,000 files,
/// each part and join walking its plan or all asking the fingerprints of the query: run with
/// `cargo test --profile fast-release -p lakeserve-execution --lib -- --ignored --nocapture
/// fingerprints_of_a_query_over_many_files`.
#[test]
#[ignore]
fn fingerprints_of_a_query_over_many_files() {
    let server = Server::new();
    let query = ManyFiles::new(100_000);
    let (config, of_query) = configs(&server);
    let (mut alone, mut shared) = (vec![], vec![]);
    for _ in 0..5 {
        let start = Instant::now();
        assert_eq!(query.ask(&server, &config), 24);
        alone.push(start.elapsed());
        let start = Instant::now();
        assert_eq!(query.ask(&server, &of_query()), 1);
        shared.push(start.elapsed());
    }
    alone.sort();
    shared.sort();
    println!(
        "each walks its plan: {:?} (least {:?}); the query's fingerprints: {:?} (least {:?})",
        alone[2], alone[0], shared[2], shared[0]
    );
}
