use datafusion::arrow::array::{AsArray, Float64Array, Int32Array, Int64Array};
use datafusion::arrow::compute::{LexicographicalComparator, SortColumn, SortOptions};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::{collect, collect_partitioned};
use datafusion::prelude::SessionConfig;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::*;

/// Rows of `id`, keys `k1` and `k2`, and ordering columns `o1` and `o2`, NULL in some.
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k1", DataType::Int32, true),
        Field::new("k2", DataType::Utf8, true),
        Field::new("o1", DataType::Int64, true),
        Field::new("o2", DataType::Float64, true),
    ]))
}

type Row = (Option<i32>, Option<String>, Option<i64>, Option<f64>);

fn batch(first_id: i64, rows: &[Row]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..rows.len() as i64).map(|i| first_id + i),
            )),
            Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.0))),
            Arc::new(datafusion::arrow::array::StringArray::from_iter(
                rows.iter().map(|r| r.1.clone()),
            )),
            Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.2))),
            Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.3))),
        ],
    )
    .unwrap()
}

/// Random rows of `keys` keys (NULL in some), ordering values with ties, NULLs, NaN, and
/// both zeros, in batches of at most `batch_rows`.
fn random_batches(
    random: &mut StdRng,
    rows: usize,
    keys: i32,
    batch_rows: usize,
    first_id: i64,
) -> Vec<RecordBatch> {
    let floats = [0.0, -0.0, f64::NAN, 1.5, -2.0, f64::INFINITY];
    let rows: Vec<Row> = (0..rows)
        .map(|_| {
            let k1 = random
                .random_bool(0.95)
                .then(|| random.random_range(0..keys));
            let k2 = random
                .random_bool(0.9)
                .then(|| format!("k{}", random.random_range(0..2)));
            let o1 = random.random_bool(0.9).then(|| random.random_range(0..6));
            let o2 = random
                .random_bool(0.9)
                .then(|| floats[random.random_range(0..floats.len())]);
            (k1, k2, o1, o2)
        })
        .collect();
    rows.chunks(batch_rows)
        .enumerate()
        .map(|(i, chunk)| batch(first_id + (i * batch_rows) as i64, chunk))
        .collect()
}

fn column(name: &str) -> Arc<dyn PhysicalExpr> {
    let index = schema().index_of(name).unwrap();
    Arc::new(Column::new(name, index))
}

fn ordering(options: [SortOptions; 2]) -> LexOrdering {
    LexOrdering::new([
        PhysicalSortExpr::new(column("o1"), options[0]),
        PhysicalSortExpr::new(column("o2"), options[1]),
    ])
    .unwrap()
}

fn cut_of(
    partitions: &[Vec<RecordBatch>],
    order_by: LexOrdering,
    limit: usize,
    ranked: Ranked,
) -> WindowGroupLimitExec {
    let input = MemorySourceConfig::try_new_exec(partitions, schema(), None).unwrap();
    WindowGroupLimitExec::try_new(
        input,
        vec![column("k1"), column("k2")],
        order_by,
        limit,
        ranked,
        Placement::BelowExchange,
        PROBE_ROWS,
    )
    .unwrap()
}

/// The ids of the rows that the cut keeps of each partition, in their order, by a direct
/// count of the rows before each that are of its key and strictly before it in the ordering:
/// with a comparator of the columns, not the row format.
fn expected(
    partitions: &[Vec<RecordBatch>],
    order_by: &LexOrdering,
    limit: usize,
    ranked: Ranked,
) -> Vec<Vec<i64>> {
    partitions
        .iter()
        .map(|batches| {
            let batch = datafusion::arrow::compute::concat_batches(&schema(), batches).unwrap();
            let sort_columns = |exprs: Vec<(Arc<dyn PhysicalExpr>, SortOptions)>| {
                exprs
                    .into_iter()
                    .map(|(expr, options)| SortColumn {
                        values: expr
                            .evaluate(&batch)
                            .unwrap()
                            .into_array(batch.num_rows())
                            .unwrap(),
                        options: Some(options),
                    })
                    .collect::<Vec<_>>()
            };
            let keys = sort_columns(vec![
                (column("k1"), SortOptions::default()),
                (column("k2"), SortOptions::default()),
            ]);
            let keys = LexicographicalComparator::try_new(&keys).unwrap();
            let values = sort_columns(
                order_by
                    .iter()
                    .map(|sort| (Arc::clone(&sort.expr), sort.options))
                    .collect(),
            );
            let values = LexicographicalComparator::try_new(&values).unwrap();
            let ids = batch.column(0).as_primitive::<Int64Type>();
            (0..batch.num_rows())
                .filter(|&row| {
                    let before: Vec<usize> = (0..row)
                        .filter(|&other| {
                            keys.compare(row, other).is_eq() && values.compare(other, row).is_lt()
                        })
                        .collect();
                    let count = match ranked {
                        Ranked::Rows => before.len(),
                        Ranked::Values => {
                            let mut distinct: Vec<usize> = vec![];
                            for other in before {
                                if !distinct.iter().any(|&d| values.compare(d, other).is_eq()) {
                                    distinct.push(other);
                                }
                            }
                            distinct.len()
                        }
                    };
                    count < limit
                })
                .map(|row| ids.value(row))
                .collect()
        })
        .collect()
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

fn metric(exec: &WindowGroupLimitExec, name: &str) -> usize {
    exec.metrics()
        .unwrap()
        .sum_by_name(name)
        .map_or(0, |value| value.as_usize())
}

async fn run(exec: &Arc<WindowGroupLimitExec>, context: Arc<TaskContext>) -> Vec<Vec<i64>> {
    let plan = Arc::clone(exec) as Arc<dyn ExecutionPlan>;
    collect_partitioned(plan, context)
        .await
        .unwrap()
        .iter()
        .map(|batches| ids(batches))
        .collect()
}

const OPTIONS: [SortOptions; 4] = [
    SortOptions {
        descending: false,
        nulls_first: true,
    },
    SortOptions {
        descending: false,
        nulls_first: false,
    },
    SortOptions {
        descending: true,
        nulls_first: true,
    },
    SortOptions {
        descending: true,
        nulls_first: false,
    },
];

#[tokio::test]
async fn rows_are_dropped_only_behind_limit_rows_or_values_of_their_key() {
    let mut random = StdRng::seed_from_u64(11);
    for round in 0..40 {
        let keys = [1, 3, 20][round % 3];
        let partitions: Vec<_> = (0..3)
            .map(|partition| {
                let rows = random.random_range(0..400);
                let batch_rows = random.random_range(1..70);
                random_batches(&mut random, rows, keys, batch_rows, partition * 10_000)
            })
            .collect();
        let order_by = ordering([
            OPTIONS[random.random_range(0..4)],
            OPTIONS[random.random_range(0..4)],
        ]);
        let limit = [1, 2, 3, 10][random.random_range(0..4)];
        let ranked = if random.random_bool(0.5) {
            Ranked::Rows
        } else {
            Ranked::Values
        };
        let exec = Arc::new(cut_of(&partitions, order_by.clone(), limit, ranked));
        let kept = run(&exec, Arc::new(TaskContext::default())).await;
        assert_eq!(
            kept,
            expected(&partitions, &order_by, limit, ranked),
            "round {round}: limit {limit}, {ranked:?}, {order_by}"
        );
        let input: usize = partitions.iter().flatten().map(RecordBatch::num_rows).sum();
        assert_eq!(metric(&exec, "input_rows"), input);
        assert_eq!(
            metric(&exec, "dropped_rows"),
            input - kept.iter().map(Vec::len).sum::<usize>()
        );
        assert_eq!(metric(&exec, "gave_up"), 0);
    }
}

#[tokio::test]
async fn ties_with_the_last_kept_value_pass() {
    let row = |k: i32, o: i64| (Some(k), Some("a".to_string()), Some(o), Some(0.0));
    // Key 1: 5, 3, 3, 7, 3, 1, 3, 2; key 2: NULL ordering values tie with each other.
    let rows = [
        row(1, 5),
        row(1, 3),
        row(1, 3),
        row(1, 7),
        row(1, 3),
        row(1, 1),
        row(1, 3),
        row(1, 2),
        (Some(2), None, None, None),
        (Some(2), None, None, None),
        (Some(2), None, Some(0), None),
    ];
    let partitions = vec![vec![batch(0, &rows)]];
    let order_by = ordering([OPTIONS[1], OPTIONS[1]]);
    let kept = |limit, ranked| {
        let exec = Arc::new(cut_of(&partitions, order_by.clone(), limit, ranked));
        async move { run(&exec, Arc::new(TaskContext::default())).await }
    };
    // Two rows: 5 and 3 pass, then 3 (before 5); 7 is behind 3 and 3; 3 ties with the
    // second; 1 passes; 3 ties with the second again (1, 3); 2 is before it. Key 2, with
    // NULLs last: both NULLs pass, and 0 is before them.
    assert_eq!(
        kept(2, Ranked::Rows).await,
        [vec![0, 1, 2, 4, 5, 6, 7, 8, 9, 10]]
    );
    // One row: the best so far and its ties.
    assert_eq!(kept(1, Ranked::Rows).await, [vec![0, 1, 2, 4, 5, 8, 9, 10]]);
    // Two distinct values: 7 is behind 3 and 5; 3 is held; 1 passes, and 3 is second to
    // it; 2 comes before 3.
    assert_eq!(
        kept(2, Ranked::Values).await,
        [vec![0, 1, 2, 4, 5, 6, 7, 8, 9, 10]]
    );
    assert_eq!(
        kept(3, Ranked::Values).await,
        [vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]]
    );
}

#[tokio::test]
async fn a_cut_without_keys_holds_the_best_of_its_stream() {
    let rows: Vec<Row> = (0..100)
        .map(|i| (Some(i % 7), None, Some(100 - i as i64), None))
        .collect();
    let partitions = vec![vec![batch(0, &rows[..50]), batch(50, &rows[50..])]];
    let input = MemorySourceConfig::try_new_exec(&partitions, schema(), None).unwrap();
    let order_by = LexOrdering::new([PhysicalSortExpr::new(column("o1"), OPTIONS[0])]).unwrap();
    let exec = WindowGroupLimitExec::try_new(
        input,
        vec![],
        order_by,
        3,
        Ranked::Rows,
        Placement::BelowSort,
        PROBE_ROWS,
    )
    .unwrap();
    // Each row is better than every one before it.
    let kept = collect(Arc::new(exec), Arc::new(TaskContext::default()))
        .await
        .unwrap();
    assert_eq!(ids(&kept).len(), 100);
    let rows: Vec<Row> = (0..100)
        .map(|i| (None, None, Some(i as i64), None))
        .collect();
    let partitions = vec![vec![batch(0, &rows)]];
    let exec = Arc::new(cut_of(
        &partitions,
        ordering([OPTIONS[0], OPTIONS[0]]),
        3,
        Ranked::Rows,
    ));
    assert_eq!(
        run(&exec, Arc::new(TaskContext::default())).await,
        [vec![0, 1, 2]]
    );
}

#[tokio::test]
async fn empty_inputs_give_no_rows() {
    let partitions = vec![vec![], vec![batch(0, &[])]];
    let exec = Arc::new(cut_of(
        &partitions,
        ordering([OPTIONS[0], OPTIONS[0]]),
        1,
        Ranked::Rows,
    ));
    assert_eq!(
        run(&exec, Arc::new(TaskContext::default())).await,
        [vec![], vec![]] as [Vec<i64>; 2]
    );
}

/// Rows of `keys` keys with an ordering value each, best last in each key.
fn worst_first(first_id: i64, rows: usize, keys: usize) -> RecordBatch {
    let rows: Vec<Row> = (0..rows)
        .map(|i| {
            let key = (i % keys) as i32;
            (Some(key), None, Some(-(i as i64)), Some(0.0))
        })
        .collect();
    batch(first_id, &rows)
}

#[tokio::test]
async fn a_stream_that_drops_too_little_lets_every_row_through_from_then_on() {
    // A few keys that drop most rows, then unique keys that drop none.
    let mut batches = vec![];
    let few: Vec<Row> = (0..1000)
        .map(|i| (Some(i % 4), None, Some(i as i64), Some(0.0)))
        .collect();
    batches.push(batch(0, &few));
    for b in 0..20 {
        let rows: Vec<Row> = (0..500)
            .map(|i| (Some(1000 + b * 500 + i), None, Some(0), Some(0.0)))
            .collect();
        batches.push(batch(1000 + b as i64 * 500, &rows));
    }
    // And rows of the first keys that the cut would drop, had it not stopped.
    batches.push(batch(20_000, &few));
    let partitions = vec![batches];
    let order_by = ordering([OPTIONS[0], OPTIONS[0]]);
    let exec =
        Arc::new(cut_of(&partitions, order_by.clone(), 1, Ranked::Rows).with_tuning(2000, BUDGET));
    let kept = run(&exec, Arc::new(TaskContext::default())).await;
    assert_eq!(metric(&exec, "gave_up"), 1);
    // The first batch dropped 996 of 1000 rows, and unique keys drop none: past 2000 rows,
    // 996 is less than a fifth of the input from 5000 rows, after the batch that ends there.
    let expected = expected(&partitions, &order_by, 1, Ranked::Rows);
    let first: Vec<i64> = kept[0].iter().copied().filter(|&id| id < 5000).collect();
    assert_eq!(
        first,
        expected[0]
            .iter()
            .copied()
            .filter(|&id| id < 5000)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        kept[0].iter().filter(|&&id| id >= 5000).count(),
        12 * 500 + 1000
    );
    assert_eq!(metric(&exec, "dropped_rows"), 996);
    // In one batch, it stops where the probe ends: 996 dropped of the first 5120 rows (a
    // multiple of 1024) is less than a fifth, and every later row passes.
    let mut rows = few.clone();
    rows.extend((0..10_000).map(|i| (Some(1000 + i), None, Some(0), Some(0.0))));
    rows.extend(few.iter().cloned());
    let partitions = vec![vec![batch(0, &rows)]];
    let exec =
        Arc::new(cut_of(&partitions, order_by.clone(), 1, Ranked::Rows).with_tuning(2000, BUDGET));
    let kept = run(&exec, Arc::new(TaskContext::default())).await;
    assert_eq!(metric(&exec, "gave_up"), 1);
    assert_eq!(kept[0].len(), rows.len() - 996);
    assert!((5120..rows.len() as i64).all(|id| kept[0].contains(&id)));
}

#[tokio::test]
async fn a_refused_reservation_lets_every_row_through_and_releases_the_memory() {
    let partitions = vec![vec![
        worst_first(0, 3000, 3000),
        worst_first(3000, 3000, 3000),
        worst_first(6000, 3000, 3000),
    ]];
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100_000));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()
        .unwrap();
    let context = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new())
            .with_runtime(runtime),
    );
    let order_by = ordering([OPTIONS[0], OPTIONS[0]]);
    let exec = Arc::new(cut_of(&partitions, order_by, 1, Ranked::Rows));
    let kept = run(&exec, Arc::clone(&context)).await;
    // The pool held less than the first 3000 keys: the cut stopped in the first batch,
    // and passed every row, having dropped none (each row was better than those before).
    assert_eq!(kept[0].len(), 9000);
    assert_eq!(metric(&exec, "memory_refused"), 1);
    assert_eq!(metric(&exec, "gave_up"), 1);
    assert_eq!(pool.reserved(), 0);
    // Stopped mid-stream after dropping: the rows it dropped stay dropped, the rest pass.
    let mut rows: Vec<Row> = (0..200)
        .map(|i| (Some(i % 2), None, Some(i as i64), Some(0.0)))
        .collect();
    rows.extend((0..3000).map(|i| (Some(100 + i), None, Some(0), Some(0.0))));
    rows.extend((0..200).map(|i| (Some(i % 2), None, Some(1000 + i as i64), Some(0.0))));
    let partitions = vec![vec![batch(0, &rows)]];
    let exec = Arc::new(cut_of(
        &partitions,
        ordering([OPTIONS[0], OPTIONS[0]]),
        1,
        Ranked::Rows,
    ));
    let kept = run(&exec, Arc::clone(&context)).await;
    assert_eq!(metric(&exec, "memory_refused"), 1);
    let dropped = rows.len() - kept[0].len();
    assert_eq!(dropped, 198);
    assert_eq!(kept[0][..2], [0, 1]);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn a_stream_at_its_budget_forgets_its_keys_and_goes_on() {
    // Each key three times in a row, the first best: two of three rows drop while the keys
    // are held, and the keys fill the budget many times over.
    let rows: Vec<Row> = (0..30_000)
        .map(|i| {
            (
                Some(i / 3),
                Some("x".repeat(40)),
                Some(i as i64 % 3),
                Some(0.0),
            )
        })
        .collect();
    let partitions = vec![
        rows.chunks(4096)
            .enumerate()
            .map(|(i, c)| batch(i as i64 * 4096, c))
            .collect::<Vec<_>>(),
    ];
    let order_by = ordering([OPTIONS[0], OPTIONS[0]]);
    let exec = Arc::new(cut_of(&partitions, order_by, 1, Ranked::Rows).with_tuning(1000, 64 << 10));
    let kept = run(&exec, Arc::new(TaskContext::default())).await;
    assert!(metric(&exec, "resets") >= 10, "{}", metric(&exec, "resets"));
    assert_eq!(metric(&exec, "gave_up"), 0);
    assert!(metric(&exec, "bytes_held") <= 64 << 10);
    // The first row of each key passes; a key forgotten between its rows passes them too.
    let firsts: Vec<i64> = (0..10_000).map(|key| key * 3).collect();
    assert!(firsts.iter().all(|id| kept[0].contains(id)));
    assert!(kept[0].len() < 11_000);
}

#[tokio::test]
async fn partitions_executed_together_or_twice_cut_alike() {
    let mut random = StdRng::seed_from_u64(5);
    let partitions: Vec<_> = (0..8)
        .map(|partition| random_batches(&mut random, 2000, 30, 100, partition * 10_000))
        .collect();
    let order_by = ordering([OPTIONS[2], OPTIONS[1]]);
    let expected = expected(&partitions, &order_by, 2, Ranked::Rows);
    let exec = Arc::new(cut_of(&partitions, order_by, 2, Ranked::Rows));
    assert_eq!(run(&exec, Arc::new(TaskContext::default())).await, expected);
    assert_eq!(run(&exec, Arc::new(TaskContext::default())).await, expected);
    let reset = Arc::clone(&exec).reset_state().unwrap();
    let reset = reset.downcast_ref::<WindowGroupLimitExec>().unwrap();
    assert_eq!(metric(reset, "input_rows"), 0);
    // Streams run at once, on several threads: the metrics add up.
    let streams = (0..8)
        .map(|partition| {
            let stream = exec
                .execute(partition, Arc::new(TaskContext::default()))
                .unwrap();
            tokio::spawn(async move {
                ids(&datafusion::physical_plan::common::collect(stream)
                    .await
                    .unwrap())
            })
        })
        .collect::<Vec<_>>();
    let mut kept = vec![];
    for stream in streams {
        kept.push(stream.await.unwrap());
    }
    assert_eq!(kept, expected);
    assert_eq!(metric(&exec, "input_rows"), 3 * 8 * 2000);
}

#[test]
fn hash_tables_are_sized_as_hashbrown_sizes_them() {
    let mut table = HashTable::<usize>::new();
    let hasher = DefaultHashBuilder::default();
    for len in 0..5000 {
        if table.len() == table.capacity() {
            let estimate = table_size(len + 1);
            table.reserve(1, |&v| hasher.hash_one(v));
            assert!(
                table.allocation_size() <= estimate,
                "{len}: {} > {estimate}",
                table.allocation_size()
            );
        }
        table.insert_unique(hasher.hash_one(len), len, |&v| hasher.hash_one(v));
    }
}
