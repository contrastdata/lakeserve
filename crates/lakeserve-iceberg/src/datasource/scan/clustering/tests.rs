use datafusion::prelude::lit;
use lakeserve_maintenance::MAINTAINED_PROPERTY;
use serde_json::json;

use super::*;
use crate::spec::{Datum, MatchedDeletes, PrimitiveType};

fn key() -> SortedSnapshot {
    SortedSnapshot {
        manifest_list: String::new(),
        spec_id: 0,
        order_id: 1,
        field_id: 3,
    }
}

fn file(i: usize, lo: i64, hi: i64) -> serde_json::Result<IcebergFileScanTask> {
    let mut f: DataFile = serde_json::from_value(json!({
        "content":"DATA", "file_path":format!("test{i}"),
        "file_format":"PARQUET", "partition":[], "partition_spec_id":0, "sort_order_id":1,
        "record_count":1000, "file_size_in_bytes":512<<20, "split_offsets":[4]
    }))?;
    let bound = |x| Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(x));
    f.lower_bounds.insert(3, bound(lo));
    f.upper_bounds.insert(3, bound(hi));
    Ok(IcebergFileScanTask {
        data_file: Arc::new(f),
        data_sequence_number: 1,
        deletes: MatchedDeletes::default(),
        residual: vec![],
        change: None,
    })
}

fn sample(files: &[IcebergFileScanTask], probes: usize) -> Sample {
    Sample {
        field: 3,
        files: files.iter().map(|t| Arc::downgrade(&t.data_file)).collect(),
        probes,
        last_region: Some(3),
    }
}

#[test]
fn a_rewrite_needs_depth_repeated_probes_and_budget() -> serde_json::Result<()> {
    let mut tasks = (0..10)
        .map(|i| file(i, -10, 100))
        .collect::<Result<Vec<_>, _>>()?;
    let policy = Policy::default();
    let run = sample(&tasks, 128 * PROBES_PER_UNIT);
    assert_eq!(
        run.select(&key(), &policy),
        Some(Action::Recluster {
            paths: (0..8).map(|i| format!("test{i}")).collect(),
            bytes: 4 << 30
        })
    );
    assert_eq!(
        run.select(
            &key(),
            &Policy {
                max_files_per_run: 7,
                ..policy.clone()
            }
        ),
        None
    );
    assert_eq!(
        run.select(
            &key(),
            &Policy {
                max_bytes_per_run: (4 << 30) - 1,
                ..policy.clone()
            }
        ),
        None
    );
    assert_eq!(
        sample(&tasks, 128 * PROBES_PER_UNIT - 1).select(&key(), &policy),
        None
    );
    assert_eq!(
        run.select(
            &SortedSnapshot {
                order_id: 2,
                ..key()
            },
            &policy
        ),
        None
    );
    assert_eq!(
        run.select(
            &SortedSnapshot {
                spec_id: 2,
                ..key()
            },
            &policy
        ),
        None
    );
    assert_eq!(
        run.select(
            &SortedSnapshot {
                field_id: 2,
                ..key()
            },
            &policy
        ),
        None
    );
    tasks.truncate(MIN_DEPTH - 1);
    assert_eq!(run.select(&key(), &policy), None);
    Ok(())
}

#[test]
fn marginal_intersections_and_shared_endpoints_do_not_pay_for_a_rewrite() -> serde_json::Result<()>
{
    let p = Policy::default();
    let mut tasks = (0..7)
        .map(|i| file(i, i64::MIN, 10))
        .collect::<Result<Vec<_>, _>>()?;
    tasks.push(file(7, 10, i64::MAX)?);
    tasks.push(file(8, 9, 50)?);
    tasks.push(file(9, -200, 100)?);
    assert_eq!(
        sample(&tasks, 128 * PROBES_PER_UNIT).select(&key(), &p),
        None
    );
    tasks.push(file(10, i64::MIN, 2)?);
    assert!(
        sample(&tasks, 128 * PROBES_PER_UNIT)
            .select(&key(), &p)
            .is_some()
    );
    Ok(())
}

#[test]
fn observations_are_scoped_to_the_files_that_overlap_the_lookup()
-> Result<(), Box<dyn std::error::Error>> {
    let mut meta: TableMetadata = serde_json::from_value(json!({
        "format-version":2,"location":"file:///t","last-updated-ms":1,
        "last-column-id":3, "current-schema-id":0, "schemas":[{"schema-id":0,"type":"struct",
            "fields":[{"id":3,"name":"k","required":true,"type":"long"}]}],
        "default-sort-order-id":1,"sort-orders":[{"order-id":1,"fields":[{"source-id":3,
            "transform":"identity","direction":"desc","null-order":"nulls-last"}]}]
    }))?;
    meta.properties
        .insert(MAINTAINED_PROPERTY.into(), "true".into());
    let mut meta = Arc::new(meta);
    let scan =
        IcebergScan::new_empty("file:///t", meta.schemas[0].clone(), vec![], 0)?.made_from(&meta);
    let mut tasks = (0..8)
        .map(|i| file(i, -10, 90))
        .collect::<Result<Vec<_>, _>>()?;
    tasks.push(file(8, 0, 0)?);
    tasks.push(file(9, 0, 1)?);
    tasks.push(file(10, -1, 1)?);
    Arc::make_mut(&mut tasks[10].data_file).upper_bounds.clear();
    let overlap = Overlap::default();
    let observe = |id, value, tasks: &[_]| {
        overlap.observe(
            &scan,
            &[(
                &lit(true),
                Predicate::Leaf {
                    id,
                    primitive: PrimitiveType::Long,
                    operation: Operation::Eq(PrimitiveLiteral::Long(value)),
                },
            )],
            tasks,
        )
    };
    for _ in 0..16 {
        observe(2, 0, &tasks);
    }
    let action = || {
        overlap
            .0
            .lock()
            .ok()
            .and_then(|s| s.select(&key(), &Policy::default()))
    };
    assert_eq!(action(), None);
    for _ in 0..(128 * PROBES_PER_UNIT) {
        observe(3, 0, &tasks);
    }
    assert_eq!(action(), None, "one repeated value");
    observe(3, 10, &tasks);
    assert_eq!(action(), None, "one outlier does not pay for a hot key");
    for i in 2..(128 * PROBES_PER_UNIT) {
        assert_eq!(
            observe(3, (i % 2) as i64 * 10, &tasks),
            (i + 1).is_multiple_of(PROBES_PER_UNIT)
        );
    }
    assert!(action().is_some());
    observe(2, 10, &tasks[..1]);
    assert_eq!(action(), None, "competing lookup");
    for i in 0..SAMPLE {
        observe(3, (i % 2) as i64 * 10, &tasks);
    }
    assert!(action().is_some());
    overlap.observe(&scan, &[], &tasks);
    assert_eq!(action(), None, "full scan");
    for i in 0..SAMPLE {
        observe(3, (i % 2) as i64 * 10, &tasks);
    }
    assert!(action().is_some());
    tasks[0] = file(11, -10, 90)?;
    observe(3, 0, &tasks);
    assert_eq!(action(), None);
    Arc::make_mut(&mut meta).sort_orders[0].fields[0].transform = Transform::Bucket(4);
    assert!(leading_field(&meta).is_none());
    Ok(())
}

#[test]
fn only_conjunctive_bounded_ranges_on_the_leading_field_count() {
    let expr = lit(true);
    let leaf = |id, operation| {
        (
            &expr,
            Predicate::Leaf {
                id,
                primitive: PrimitiveType::Long,
                operation,
            },
        )
    };
    let low = Operation::GtEq(PrimitiveLiteral::Long(10));
    let high = Operation::Lt(PrimitiveLiteral::Long(20));
    assert_eq!(probe(&[leaf(3, low.clone())], 3), None);
    assert_eq!(
        probe(&[leaf(3, low.clone()), leaf(2, high.clone())], 3),
        None
    );
    assert_eq!(probe(&[leaf(3, high), leaf(3, low)], 3), Some((10, 20)));
}

#[test]
fn a_single_file_with_many_groups_needs_more_evidence() -> serde_json::Result<()> {
    let mut tasks = (0..8)
        .map(|i| file(i, 0, 10000))
        .collect::<Result<Vec<_>, _>>()?;
    for t in &mut tasks {
        Arc::make_mut(&mut t.data_file).file_size_in_bytes = 2 << 20;
    }
    Arc::make_mut(&mut tasks[0].data_file).split_offsets = vec![4, 4000];
    let policy = Policy {
        target_file_size: 2 << 20,
        min_file_size: 1 << 20,
        ..Policy::default()
    };
    assert_eq!(
        sample(&tasks, 2 * PROBES_PER_UNIT - 1).select(&key(), &policy),
        None
    );
    assert!(
        sample(&tasks, 2 * PROBES_PER_UNIT)
            .select(&key(), &policy)
            .is_some()
    );
    Arc::make_mut(&mut tasks[0].data_file).record_count = BATCH_ROWS * 16;
    assert_eq!(
        sample(&tasks, 2 * PROBES_PER_UNIT).select(&key(), &policy),
        None
    );
    assert!(
        sample(&tasks, 4 * PROBES_PER_UNIT)
            .select(&key(), &policy)
            .is_some()
    );
    Arc::make_mut(&mut tasks[0].data_file).record_count = 1000;
    Arc::make_mut(&mut tasks[0].data_file).file_size_in_bytes = 100;
    assert_eq!(
        sample(&tasks, 2 * PROBES_PER_UNIT).select(&key(), &policy),
        None
    );
    Ok(())
}

#[test]
fn ranges_count_only_when_the_estimated_result_fits_one_batch() {
    let budget = BATCH_ROWS / 8;
    assert!(narrow(131072, 131071, 20, budget));
    assert!(!narrow(131072, 131071, 4096, budget));
    assert!(!narrow(131072, 100, 0, budget));
    assert!(!narrow(32, 128, 17, budget));
    assert!(narrow(u64::MAX, u64::MAX, 0, budget));
    assert!(!narrow(u64::MAX, u64::MAX, u64::MAX, budget));
}
