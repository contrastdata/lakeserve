// SPDX-License-Identifier: Apache-2.0
//
// The selection and grouping tests are ported from Sail
// (https://github.com/lakehq/sail, crates/sail-iceberg/src/procedure/rewrite_data_files.rs at
// commit 7fa0aa0), licensed under the Apache License, Version 2.0, and extended for the options
// that Lakeserve adds.

use std::collections::HashSet;

use super::*;
use crate::spec::PrimitiveLiteral;

fn data_file(path: &str, size: u64, partition: i32) -> RewriteFile {
    RewriteFile {
        index: 0,
        path: path.to_string(),
        size,
        records: 1,
        spec_id: 0,
        partition: vec![Some(Literal::Primitive(PrimitiveLiteral::Int(partition)))],
        parquet: true,
        delete_files: 0,
        deleted_records: 0,
    }
}

fn options(pairs: &[(&str, &str)]) -> Result<RewriteOptions> {
    RewriteOptions::new(
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        &HashMap::new(),
    )
}

fn sized(min: u64, target: u64, max: u64, min_input_files: usize) -> RewriteOptions {
    RewriteOptions {
        sizes: FileSizes {
            min_file_size: min,
            max_file_size: max,
            min_input_files,
            ..FileSizes::of_target(target)
        },
        delete_file_threshold: usize::MAX,
        delete_ratio_threshold: DEFAULT_DELETE_RATIO_THRESHOLD,
        remove_dangling_deletes: false,
    }
}

fn paths(groups: Vec<Vec<&RewriteFile>>) -> Vec<Vec<&str>> {
    groups
        .into_iter()
        .map(|group| group.into_iter().map(|file| file.path.as_str()).collect())
        .collect()
}

#[test]
fn listed_files_ignore_unsupported_files_in_skipped_groups() -> Result<()> {
    let mut files = [
        data_file("a", 10, 0),
        data_file("b", 10, 0),
        data_file("c", 10, 1),
    ];
    files[2].parquet = false;
    let listed = ["a", "b", "c", "gone", "a"].map(str::to_owned);
    let groups = listed_file_groups(&files, &listed, &sized(15, 20, 30, 2))?;
    assert_eq!(paths(groups), vec![vec!["a", "b"]]);
    Ok(())
}

#[test]
fn binpack_selection_applies_thresholds_per_partition() -> Result<()> {
    let mut files = vec![
        data_file("p1-a", 10, 1),
        data_file("p1-b", 10, 1),
        data_file("p2-a", 10, 2),
        data_file("p3-large", 200, 3),
    ];
    let options = sized(75, 100, 180, 2);

    // Unsupported formats in ineligible groups do not turn a no-op into an error.
    files[2].parquet = false;
    let selected = select_file_groups(&files, &options)?
        .into_iter()
        .flatten()
        .map(|file| file.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(selected, vec!["p1-a", "p1-b", "p3-large"]);

    files[0].parquet = false;
    assert!(select_file_groups(&files, &options).is_err());
    Ok(())
}

// [CREDIT]: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/test/java/org/apache/iceberg/actions/TestBinPackRewriteFilePlanner.java#L371-L453
#[test]
fn binpack_selects_groups_by_file_count_or_content_size() -> Result<()> {
    for (sizes, min, target, max, min_count, expected) in [
        (vec![100, 450, 1000], 250, 500, 750, 5, vec![100, 1000]),
        (vec![100; 4], 150, 1000, 5000, 3, vec![100; 4]),
        (vec![100; 3], 200, 250, 500, 5, vec![100; 3]),
        (vec![2000], 200, 250, 500, 5, vec![2000]),
        (vec![10, 20, 30], 30, 500, 750, 1, vec![10, 20]),
    ] {
        let files = sizes
            .iter()
            .enumerate()
            .map(|(index, &size)| data_file(&format!("file-{index}"), size, 0))
            .collect::<Vec<_>>();
        let groups = select_file_groups(&files, &sized(min, target, max, min_count))?;
        assert_eq!(groups.len(), 1);
        assert_eq!(
            groups[0].iter().map(|file| file.size).collect::<Vec<_>>(),
            expected
        );
    }
    Ok(())
}

#[test]
fn rewrite_groups_scale_and_keep_partitions_separate() -> Result<()> {
    let files = (0..20)
        .map(|index| data_file(&format!("file-{index:02}"), 60, index % 2))
        .collect::<Vec<_>>();
    let groups = rewrite_groups(files.iter().collect(), 100);
    assert_eq!(groups.len(), 20);
    assert_eq!(groups.iter().map(Vec::len).sum::<usize>(), files.len());
    for group in groups {
        assert!(group.iter().map(|file| file.size).sum::<u64>() <= 100);
        let partitions = group
            .iter()
            .map(|file| file.partition.clone())
            .collect::<HashSet<_>>();
        assert_eq!(partitions.len(), 1);
    }
    Ok(())
}

#[test]
fn rewrite_group_limit_packs_small_files_and_isolates_oversized_files() -> Result<()> {
    let files = [60, 60, 40, 40, 300]
        .into_iter()
        .enumerate()
        .map(|(index, size)| data_file(&format!("file-{index}"), size, 0))
        .collect::<Vec<_>>();
    let groups = rewrite_groups(files.iter().collect(), 100);
    assert_eq!(
        groups
            .iter()
            .map(|group| group.iter().map(|file| file.size).sum::<u64>())
            .collect::<Vec<_>>(),
        vec![100, 100, 300]
    );
    assert_eq!(groups[2].len(), 1);
    let assignments = balance_by_size((0..groups.len()).collect(), 2, |index| {
        groups[*index].iter().map(|file| file.size).sum()
    });
    assert_eq!(assignments, vec![vec![2], vec![0, 1]]);
    assert!(rewrite_groups(Vec::<&RewriteFile>::new(), 100).is_empty());
    Ok(())
}

#[test]
fn rewrite_all_selects_every_file_in_groups_of_its_partition() -> Result<()> {
    let files = vec![
        data_file("p1-a", 500, 1),
        data_file("p1-b", 500, 1),
        data_file("p2-a", 500, 2),
    ];
    let mut options = sized(75, 100, 180, 5);
    assert_eq!(
        paths(select_file_groups(&files, &options)?),
        vec![vec!["p1-a", "p1-b"], vec!["p2-a"]],
        "files past max-file-size-bytes are rewritten, which splits them"
    );
    options = sized(300, 400, 720, 5);
    assert!(select_file_groups(&files, &options)?.is_empty());
    options.sizes.rewrite_all = true;
    assert_eq!(
        paths(select_file_groups(&files, &options)?),
        vec![vec!["p1-a", "p1-b"], vec!["p2-a"]]
    );
    Ok(())
}

#[test]
fn files_with_deletes_are_selected_by_count_and_by_ratio() -> Result<()> {
    let mut files = vec![
        data_file("clean", 100, 0),
        data_file("two-deletes", 100, 0),
        data_file("third-deleted", 100, 0),
        data_file("partition-deletes", 100, 0),
    ];
    for file in &mut files {
        file.records = 100;
    }
    files[1].delete_files = 2;
    files[2].delete_files = 1;
    files[2].deleted_records = 30;
    // A delete file of the whole partition counts as a delete file, and for no deleted row.
    files[3].delete_files = 1;
    let mut options = sized(75, 100, 180, 5);
    assert_eq!(
        paths(select_file_groups(&files, &options)?),
        vec![vec!["third-deleted"]],
        "the default ratio threshold is 0.3, inclusive"
    );
    options.delete_ratio_threshold = 0.31;
    assert!(select_file_groups(&files, &options)?.is_empty());
    options.delete_file_threshold = 2;
    assert_eq!(
        paths(select_file_groups(&files, &options)?),
        vec![vec!["two-deletes"]]
    );
    options.delete_file_threshold = 1;
    assert_eq!(
        paths(select_file_groups(&files, &options)?),
        vec![vec!["partition-deletes", "third-deleted", "two-deletes"]]
    );
    // More deleted rows than rows, as two delete files of one file may count, is every row.
    files[2].deleted_records = 1000;
    options.delete_file_threshold = usize::MAX;
    options.delete_ratio_threshold = 1.0;
    assert_eq!(
        paths(select_file_groups(&files, &options)?),
        vec![vec!["third-deleted"]]
    );
    Ok(())
}

#[test]
fn a_pass_for_deletes_rewrites_only_the_files_past_a_delete_threshold() -> Result<()> {
    let mut files = vec![
        data_file("small", 10, 0),
        data_file("large", 1 << 40, 0),
        data_file("deleted-rows", 10, 0),
        data_file("delete-files", 1 << 40, 1),
        data_file("out-of-tier", 500, 1),
    ];
    for file in &mut files {
        file.records = 100;
    }
    files[2].delete_files = 1;
    files[2].deleted_records = 10;
    files[3].delete_files = 3;
    files[4].delete_files = 3;
    let max = i64::MAX.to_string();
    let pass = [
        ("min-file-size-bytes", "0"),
        ("max-file-size-bytes", max.as_str()),
        ("min-input-files", "1"),
        ("delete-file-threshold", "3"),
        ("delete-ratio-threshold", "0.1"),
    ];
    assert_eq!(
        paths(select_file_groups(&files, &options(&pass)?)?),
        vec![
            vec!["delete-files"],
            vec!["deleted-rows"],
            vec!["out-of-tier"]
        ]
    );
    Ok(())
}

#[test]
fn options_default_as_iceberg_defaults_them() -> Result<()> {
    assert_eq!(
        options(&[])?,
        RewriteOptions {
            sizes: FileSizes {
                rewrite_all: false,
                target_file_size: 512 * 1024 * 1024,
                min_file_size: 384 * 1024 * 1024,
                max_file_size: 966_367_641,
                min_input_files: 5,
                max_file_group_size: 100 * 1024 * 1024 * 1024,
                max_concurrent_file_groups: 5,
            },
            delete_file_threshold: usize::MAX,
            delete_ratio_threshold: 0.3,
            remove_dangling_deletes: false,
        }
    );
    let table = HashMap::from([(
        "write.target-file-size-bytes".to_string(),
        "1000".to_string(),
    )]);
    let from_table = RewriteOptions::new(BTreeMap::new(), &table)?.sizes;
    assert_eq!(
        (
            from_table.min_file_size,
            from_table.target_file_size,
            from_table.max_file_size
        ),
        (750, 1000, 1800)
    );
    let given = options(&[
        ("Rewrite-All", "TRUE"),
        ("target-file-size-bytes", "268435456"),
        ("max-file-group-size-bytes", "10995116277760"),
        ("min-input-files", "2"),
        ("max-concurrent-file-group-rewrites", "3"),
        ("delete-file-threshold", "4"),
        ("delete-ratio-threshold", "0.5"),
        ("remove-dangling-deletes", "true"),
    ])?;
    assert_eq!(
        given,
        RewriteOptions {
            sizes: FileSizes {
                rewrite_all: true,
                target_file_size: 268_435_456,
                min_file_size: 201_326_592,
                max_file_size: 483_183_820,
                min_input_files: 2,
                max_file_group_size: 10_995_116_277_760,
                max_concurrent_file_groups: 3,
            },
            delete_file_threshold: 4,
            delete_ratio_threshold: 0.5,
            remove_dangling_deletes: true,
        }
    );
    Ok(())
}

#[test]
fn a_finished_indexed_file_stays_out_of_the_next_compaction() -> Result<()> {
    let properties = HashMap::from([(
        lakeserve_maintenance::TARGET_FILE_SIZE.into(),
        crate::equality_index::INDEXED_TARGET_FILE_SIZE.to_string(),
    )]);
    let files = (0..5)
        .map(|i| data_file(&format!("part{i}"), 100 << 20, 0))
        .collect::<Vec<_>>();
    let defaults = RewriteOptions::new(BTreeMap::new(), &properties)?;
    assert_eq!(defaults.sizes.min_file_size, 96 << 20);
    assert!(select_file_groups(&files, &defaults)?.is_empty());
    let larger = RewriteOptions::new(
        BTreeMap::from([("target-file-size-bytes".into(), (256 << 20).to_string())]),
        &properties,
    )?;
    assert_eq!(larger.sizes.min_file_size, 192 << 20);
    assert_eq!(select_file_groups(&files, &larger)?[0].len(), 5);
    Ok(())
}

#[test]
fn the_compaction_of_the_benchmarks_parses() -> Result<()> {
    let options = options(&[
        ("rewrite-all", "true"),
        ("target-file-size-bytes", "268435456"),
        ("max-file-group-size-bytes", "10995116277760"),
    ])?;
    assert!(options.sizes.rewrite_all);
    assert_eq!(
        (
            options.sizes.target_file_size,
            options.sizes.max_file_group_size
        ),
        (268_435_456, 10_995_116_277_760)
    );
    Ok(())
}

#[test]
fn unknown_and_invalid_options_are_errors() {
    for pairs in [
        &[("partial-progress.enabled", "true")][..],
        &[("max-files-to-rewrite", "10")],
        &[("use-starting-sequence-number", "false")],
        &[("no-such-option", "1")],
        &[("rewrite-all", "yes")],
        &[("target-file-size-bytes", "many")],
        &[("target-file-size-bytes", "0")],
        &[("min-input-files", "0")],
        &[("delete-file-threshold", "0")],
        &[("delete-ratio-threshold", "0")],
        &[("delete-ratio-threshold", "1.5")],
        &[("max-file-group-size-bytes", "0")],
        &[("max-concurrent-file-group-rewrites", "0")],
        &[
            ("min-file-size-bytes", "600"),
            ("target-file-size-bytes", "500"),
        ],
        &[
            ("max-file-size-bytes", "400"),
            ("target-file-size-bytes", "500"),
        ],
        &[("rewrite-all", "true"), ("REWRITE-ALL", "false")],
    ] {
        assert!(options(pairs).is_err(), "{pairs:?}");
    }
}

#[test]
fn strategies_are_binpack_or_sort() -> Result<()> {
    assert_eq!(Strategy::of(None, None)?, Strategy::BinPack);
    assert_eq!(Strategy::of(Some("BinPack"), None)?, Strategy::BinPack);
    assert_eq!(Strategy::of(Some("sort"), None)?, Strategy::Sort(None));
    assert_eq!(
        Strategy::of(None, Some("id DESC"))?,
        Strategy::Sort(Some("id DESC".to_string()))
    );
    for (strategy, sort_order) in [
        (Some("zorder"), None),
        (Some("sort"), Some("zorder(a, b)")),
        (None, Some(" ZORDER(a,b)")),
        (Some("binpack"), Some("id")),
        (Some("shuffle"), None),
    ] {
        assert!(
            Strategy::of(strategy, sort_order).is_err(),
            "{strategy:?} {sort_order:?}"
        );
    }
    Ok(())
}

#[test]
fn zorder_column_names_are_not_sort_transforms() -> Result<()> {
    for order in ["zorder_id DESC", "zorder ASC"] {
        assert_eq!(
            Strategy::of(Some("sort"), Some(order))?,
            Strategy::Sort(Some(order.to_string()))
        );
    }
    assert!(Strategy::of(Some("sort"), Some(" ZORDER (id, p)")).is_err());
    Ok(())
}

fn table_metadata() -> TableMetadata {
    serde_json::from_value(serde_json::json!({
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": "file:///tmp/t",
        "last-sequence-number": 0,
        "last-updated-ms": 1,
        "last-column-id": 4,
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": false, "type": "long"},
                {"id": 2, "name": "Name", "required": false, "type": "string"},
                {"id": 3, "name": "ts", "required": false, "type": "timestamp"},
                {"id": 4, "name": "job, `number", "required": false, "type": "int"}
            ]
        }],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 1,
        "sort-orders": [
            {"order-id": 0, "fields": []},
            {"order-id": 1, "fields": [
                {"source-id": 3, "transform": "identity", "direction": "desc", "null-order": "nulls-last"}
            ]}
        ]
    }))
    .unwrap_or_else(|error| unreachable!("table metadata: {error}"))
}

#[test]
fn sort_order_honors_backtick_quoting() -> Result<()> {
    let metadata = table_metadata();
    let order = parse_sort_order("`job, ``number` DESC NULLS FIRST, id", &metadata)?;
    assert_eq!(order.fields.len(), 2);
    assert_eq!(order.fields[0].source_id, 4);
    assert_eq!(order.fields[0].direction, SortDirection::Descending);
    assert_eq!(order.fields[0].null_order, NullOrder::First);
    assert_eq!(order.fields[1].source_id, 1);
    for malformed in ["`id", "id`", "``id``"] {
        assert!(
            parse_sort_order(malformed, &metadata).is_err(),
            "{malformed}"
        );
    }
    Ok(())
}

#[test]
fn sort_orders_are_columns_with_directions_and_null_orders() -> Result<()> {
    let mut metadata = table_metadata();
    let fields = |order: &str| {
        parse_sort_order(order, &metadata).map(|order| {
            (
                order.order_id,
                order
                    .fields
                    .iter()
                    .map(|field| (field.source_id, field.direction, field.null_order))
                    .collect::<Vec<_>>(),
            )
        })
    };
    use NullOrder::{First, Last};
    use SortDirection::{Ascending, Descending};
    assert_eq!(fields("id")?, (0, vec![(1, Ascending, First)]));
    assert_eq!(
        fields("id desc, name ASC NULLS LAST, \u{60}ts\u{60} nulls first")?,
        (
            0,
            vec![
                (1, Descending, Last),
                (2, Ascending, Last),
                (3, Ascending, First)
            ]
        )
    );
    assert_eq!(
        fields("ts DESC NULLS LAST")?,
        (1, vec![(3, Descending, Last)])
    );
    assert_eq!(fields("ts DESC")?, (1, vec![(3, Descending, Last)]));
    for invalid in [
        "",
        "id,",
        "missing",
        "id sideways",
        "id NULLS",
        "bucket(4, id)",
        "id ASC DESC",
    ] {
        assert!(fields(invalid).is_err(), "{invalid}");
    }

    // The sort strategy without an order sorts by the table's.
    assert_eq!(
        Strategy::Sort(None).sort_order(&metadata)?,
        Some(metadata.sort_orders[1].clone())
    );
    assert_eq!(Strategy::BinPack.sort_order(&metadata)?, None);
    metadata.default_sort_order_id = Some(0);
    assert!(Strategy::Sort(None).sort_order(&metadata).is_err());
    Ok(())
}
