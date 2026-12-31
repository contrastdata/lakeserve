//! The fingerprints of the plans a session runs: see
//! [`datafusion::physical_plan::fingerprint`].

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    DeferredParquetRowSelection, ParquetAccessPlan, ParquetRowSelection,
};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::fingerprint::{
    Fingerprint, Fingerprinter, InQueryFingerprint, NoFingerprint, NodeFingerprint,
    PlanFingerprint, PlanFingerprints, fingerprint_plan, fingerprint_plan_in_query,
};
use datafusion::physical_plan::materialized_cte::MaterializedCteExec;
use datafusion::prelude::SessionConfig;
use datafusion_common::config::{ConfigExtension, ConfigOptions};
use datafusion_datasource::ScanCost;
use datafusion_datasource::file_scan_config::FileRead;

use crate::options::{MAX_STALENESS_OPTION, PlanResources, option_entries};
use crate::scan::{
    ColumnGroupStatistics, ColumnSamples, FileBounds, FileBuckets, FileFieldIds, FilterSample,
    GroupsMemo, JoinPruned, KeptParts, ParquetScanMetadata, PlannedReads, RowGroupBounds,
    RowGroupStatistics, ScanPart, ScanTable, StatisticsForBounds, ValueFrequencies,
};

/// The version of the rules that fingerprints are made by.
const RULES: u64 = 3;

/// The options that change how a plan is laid out and run, and no row it returns.
const LAYOUT_OPTIONS: [&str; 2] = [
    "datafusion.execution.batch_size",
    "datafusion.execution.target_partitions",
];

/// The options of the reuse of what plans compute, which change no row either: sessions that
/// differ in them share what they compute. Nor does the staleness that a session allows its
/// tables: it chooses the files that a plan reads, which the fingerprint of the plan covers.
const REUSE_OPTIONS: &str = "lakeserve.reuse.";

/// The salt of the fingerprints of the plans that a session with `options` runs: the options
/// stand for what a plan reads of its session as it runs, such as the time zone of a function.
/// The resources that a query is planned for lay its plan out, as its partitions do, which they
/// depend on.
pub fn fingerprint_salt(options: &ConfigOptions) -> Fingerprint {
    let mut state = Fingerprinter::part();
    state.write_u64(RULES);
    state.write_str(env!("CARGO_PKG_VERSION"));
    let mut entries = option_entries(options)
        .filter(|entry| {
            !LAYOUT_OPTIONS.contains(&entry.key.as_str())
                && !entry.key.starts_with(REUSE_OPTIONS)
                && !entry.key.starts_with(PlanResources::PREFIX)
                && entry.key != MAX_STALENESS_OPTION
        })
        .collect::<Vec<_>>();
    entries.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    state.write_usize(entries.len());
    for entry in entries {
        state.write_str(&entry.key);
        state.write_hash(&entry.value);
    }
    state.finish()
}

/// How the queries of a session compute the salt of its options, as an extension of its
/// configuration: a server keeps the salts of the options its sessions had last, since
/// [`fingerprint_salt`] writes each of some 300 options as text.
pub struct OptionsSalt(pub fn(&ConfigOptions) -> Fingerprint);

/// The [`fingerprint_salt`] of the options of `config`.
pub fn salt_in(config: &SessionConfig) -> Fingerprint {
    match config.get_extension::<OptionsSalt>() {
        Some(salt) => salt.0(config.options()),
        None => fingerprint_salt(config.options()),
    }
}

/// The fingerprints of `plan` and of every node under it, as a session with `options` runs it.
pub fn plan_fingerprints(plan: &dyn ExecutionPlan, options: &ConfigOptions) -> PlanFingerprint {
    fingerprint_plan(plan, &fingerprint_salt(options), &rule)
}

/// The fingerprints of `plan` and of every node under it within one query, as a session whose
/// options have `salt`, by [`fingerprint_salt`], runs it: see [`fingerprint_plan_in_query`].
pub fn plan_in_query_fingerprints(
    plan: &dyn ExecutionPlan,
    salt: &Fingerprint,
) -> InQueryFingerprint {
    fingerprint_plan_in_query(plan, salt, &rule)
}

/// The fingerprints of the plans of one query of a session whose options have `salt`, by
/// [`fingerprint_salt`], which the parts of the query that ask for them share: each node's is
/// that of [`plan_fingerprints`], computed once.
pub fn salted_fingerprints(salt: Fingerprint) -> PlanFingerprints {
    PlanFingerprints::new(salt, rule)
}

/// The fingerprint of `plan`, without those of the nodes under it, in a query of a session with
/// `config`: from the fingerprints of the query if its configuration carries them (see
/// [`salted_fingerprints`]), or else from a walk of `plan` alone.
pub fn fingerprint_in(plan: &Arc<dyn ExecutionPlan>, config: &SessionConfig) -> PlanFingerprint {
    if let Some(fingerprints) = config.get_extension::<PlanFingerprints>() {
        return fingerprints.of(plan);
    }
    let mut fingerprint = fingerprint_plan(plan.as_ref(), &salt_in(config), &rule);
    fingerprint.inputs.clear();
    fingerprint
}

/// The fingerprint of `plan` where a node of another plan returns its rows, as the scans of a
/// materialized common table expression return those of its body: under no salt of its own,
/// since the node's fingerprint, which it is written into, has the salt of its session.
pub fn fingerprint_within(plan: &dyn ExecutionPlan) -> PlanFingerprint {
    fingerprint_plan(plan, &Fingerprint::from_bytes([0; 16]), &rule)
}

/// The rules of the nodes whose fingerprints a session tells apart beyond their own: see
/// [`scan`] and [`materialized_cte`].
fn rule(
    plan: &dyn ExecutionPlan,
    state: &mut Fingerprinter,
) -> Option<Result<NodeFingerprint, NoFingerprint>> {
    scan(plan, state).or_else(|| materialized_cte(plan))
}

/// The rule of the node that computes a materialized common table expression: it returns the
/// rows of its continuation, its second input, whose scans of the expression have the
/// fingerprint of its body, its first.
fn materialized_cte(plan: &dyn ExecutionPlan) -> Option<Result<NodeFingerprint, NoFingerprint>> {
    (plan as &dyn Any)
        .downcast_ref::<MaterializedCteExec>()
        .map(|_| Ok(NodeFingerprint::Deterministic))
}

/// The rule of a scan of files, which carry what planning attached to them.
fn scan(
    plan: &dyn ExecutionPlan,
    state: &mut Fingerprinter,
) -> Option<Result<NodeFingerprint, NoFingerprint>> {
    // The scan itself, and not a node that passes for the scan it wraps.
    let config = (plan as &dyn Any)
        .downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<FileScanConfig>()?;
    // Which files a steered scan reads is decided as it runs.
    if crate::scan::steered(config).is_some() {
        return Some(Err(NoFingerprint::new(
            "the scan's files move between workers as it runs",
        )));
    }
    // The groups of the scan of a selection of files that a cache keeps are those of every scan
    // of it, which their fingerprint is kept by.
    static FILES: GroupsMemo<bool, Result<Fingerprint, String>> = GroupsMemo::new(64);
    let files = FILES.get_or_compute(&config.file_groups, config.limit.is_some(), || {
        if !reads_ranges_whole(config) {
            return Err("the scan reads some of the parts of a range of a file".to_string());
        }
        // Split ranges can share metadata across file groups. Remember the sorted prefix
        // by allocation, since the same path can carry different metadata. The borrowed
        // file groups keep those allocations alive for this walk.
        let prefixes = RefCell::new(HashMap::new());
        config
            .files_fingerprint(&|file, state| file_extensions(file, state, &prefixes))
            .map_err(|error| error.reason().to_string())
    });
    Some(match files {
        Ok(files) => config.fingerprint_with_files(state, &files),
        Err(reason) => Err(NoFingerprint::new(reason)),
    })
}

/// Whether the scan of `config` reads all the parts of each range of a file that it reads in
/// parts (see [`ScanPart`]), each once: the parts are then one way to read the range.
fn reads_ranges_whole(config: &FileScanConfig) -> bool {
    let files = config.file_groups.iter().flat_map(FileGroup::iter);
    let mut parts = files
        .filter_map(|file| {
            let part = file.extensions.get::<ScanPart>()?;
            let range = file.range.as_ref().map(|range| (range.start, range.end));
            let location = file.object_meta.location.as_ref();
            Some((location, range, part.of, part.index))
        })
        .collect::<Vec<_>>();
    parts.sort_unstable();
    parts
        .chunk_by(|a, b| (a.0, a.1) == (b.0, b.1))
        .all(|range| {
            let places = range.iter().enumerate();
            places.len() == range[0].2
                && places
                    .into_iter()
                    .all(|(index, part)| (part.2, part.3) == (range[0].2, index))
        })
}

/// Writes what tells `file` apart to `state`, and returns what its entry reads of it: the row
/// groups that its range reads if planning read them, as ranges that read the same row groups
/// read the same rows, wherever they begin and end, and a planner places them where it likes. A
/// part of a range (see [`ScanPart`]) reads some of the rows of the range by its plan of them,
/// and the first part stands for them all: the scan reads every one, as its rule has seen.
fn file_extensions(
    file: &PartitionedFile,
    state: &mut Fingerprinter,
    prefixes: &RefCell<HashMap<*const ParquetScanMetadata, usize>>,
) -> Result<FileRead, NoFingerprint> {
    let extensions = &file.extensions;
    // Iceberg snapshot data files are immutable. Other scans need an object identity
    // that changes when a file is replaced, even at the same path, size and timestamp.
    let table = extensions.get::<ScanTable>();
    if table.is_none() && file.object_meta.e_tag.is_none() && file.object_meta.version.is_none() {
        return Err(NoFingerprint::new(
            "the file has no version, ETag or Iceberg snapshot",
        ));
    }
    // A later snapshot may retain the same immutable file. Its delete selection
    // is fingerprinted separately below.
    state.write_hash(&table.map(|table| &table.table));
    // What planning keeps of a file for itself and for the scan to start from changes no row.
    let planning = [
        extensions.contains::<ParquetScanMetadata>(),
        extensions.contains::<PlannedReads>(),
        extensions.contains::<ColumnSamples>(),
        extensions.contains::<FileBuckets>(),
        extensions.contains::<ScanCost>(),
        extensions.contains::<RowGroupStatistics>(),
        extensions.contains::<StatisticsForBounds>(),
        extensions.contains::<FileBounds>(),
        extensions.contains::<RowGroupBounds>(),
        // The row positions themselves enter the fingerprint below.
        extensions.contains::<crate::scan::RequiredRowSelection>(),
        extensions.contains::<FileFieldIds>(),
        extensions.contains::<ColumnGroupStatistics>(),
        extensions.contains::<ValueFrequencies>(),
        extensions.contains::<FilterSample>(),
        // What placement weighs a scan that join pruning cut by: the files left are read whole.
        extensions.contains::<JoinPruned>(),
        extensions.contains::<KeptParts>(),
        table.is_some(),
    ];
    let known = planning.into_iter().filter(|present| *present).count();
    let selection = extensions.get::<DeferredParquetRowSelection>();
    let candidates = extensions.get::<ParquetRowSelection>();
    // A plan of the rows to read is that of a part of a range, or it chooses rows of the file
    // as nothing here can tell.
    let part = extensions.get::<ScanPart>();
    let in_part = match (part, extensions.contains::<ParquetAccessPlan>()) {
        (Some(_), true) => 2,
        (None, false) => 0,
        _ => {
            return Err(NoFingerprint::new(
                "the scan reads rows of a file by a plan of them",
            ));
        }
    };
    // The extensions cannot be listed: one that no rule knows may choose the rows of the file.
    if extensions.len()
        != known + in_part + usize::from(selection.is_some()) + usize::from(candidates.is_some())
    {
        return Err(NoFingerprint::new(
            "no rule for something the scan carries with a file",
        ));
    }
    // Index matches and position deletes independently restrict the rows.
    // Distinguish a whole file, runs and a packed mask in the fingerprint.
    if let Some(candidates) = candidates {
        let rows = candidates.selection();
        if let Some(mask) = rows.as_mask() {
            state.write_u8(2);
            state.write_usize(mask.len());
            // Hash the logical slice without expanding a run per hit.
            // Arrow handles the bit offset and zeroes the trailing padding.
            for word in mask.bit_chunks().iter_padded() {
                state.write_u64(word);
            }
        } else {
            state.write_u8(1);
            state.write_usize(rows.iter().count());
            for run in rows.iter() {
                state.write_bool(run.skip);
                state.write_usize(run.row_count);
            }
        }
    } else {
        state.write_u8(0);
    }
    state.write_bool(selection.is_some());
    if let Some(selection) = selection {
        let selector = selection.selector().as_ref();
        state.write_hash(&(selector as &dyn Any).type_id());
        selector.fingerprint(state)?;
    }
    if part.is_some_and(|part| part.index > 0) {
        return Ok(FileRead::Shared);
    }
    // A range reads the row groups whose first page is in it.
    let row_groups = extensions.get::<ParquetScanMetadata>().map(|metadata| {
        let groups = &metadata.row_groups;
        let Some(range) = &file.range else {
            return (0..groups.len()).collect();
        };
        // A linear scan costs less on small footers. On larger ones, search up to
        // the first decrease in offsets and check the remaining groups in file order.
        let prefix = if groups.len() < 256 {
            0
        } else {
            *prefixes
                .borrow_mut()
                .entry(std::ptr::from_ref(metadata))
                .or_insert_with(|| {
                    groups
                        .windows(2)
                        .position(|pair| pair[0].offset > pair[1].offset)
                        .map_or(groups.len(), |index| index + 1)
                })
        };
        let (sorted, rest) = groups.split_at(prefix);
        // FileRange includes its start and excludes its end, also at duplicate offsets.
        let first = sorted.partition_point(|group| group.offset < range.start);
        let end = sorted.partition_point(|group| group.offset < range.end);
        let mut selected: Vec<_> = (first..end).collect();
        for (index, group) in rest.iter().enumerate() {
            if range.contains(group.offset) {
                selected.push(prefix + index);
            }
        }
        selected
    });
    Ok(row_groups.map_or(FileRead::Range, FileRead::Parts))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::physical_plan::parquet::ParquetRowSelector;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::parquet::arrow::arrow_reader::RowSelection;
    use datafusion::parquet::file::metadata::ParquetMetaData;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion_common::Result;

    use super::*;
    use crate::scan::ParquetRowGroup;

    #[derive(Debug)]
    struct Deletes(Option<u64>);

    #[async_trait]
    impl ParquetRowSelector for Deletes {
        async fn row_selection(&self, _: &ParquetMetaData) -> Result<Option<RowSelection>> {
            Ok(None)
        }

        fn fingerprint(&self, state: &mut Fingerprinter) -> Result<(), NoFingerprint> {
            let version = self.0.ok_or_else(|| NoFingerprint::new("no rule"))?;
            state.write_u64(version);
            Ok(())
        }
    }

    fn source() -> ParquetSource {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
        ParquetSource::new(Arc::new(schema)).with_pushdown_filters(true)
    }

    fn greater_than(value: i64) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            lit(value),
        ))
    }

    fn scan_of(source: ParquetSource, groups: Vec<Vec<PartitionedFile>>) -> Arc<DataSourceExec> {
        let url = ObjectStoreUrl::parse("s3://bucket").unwrap();
        let config = FileScanConfigBuilder::new(url, Arc::new(source))
            .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
            .build();
        DataSourceExec::from_data_source(config)
    }

    fn fingerprint(source: ParquetSource, groups: Vec<Vec<PartitionedFile>>) -> PlanFingerprint {
        plan_fingerprints(scan_of(source, groups).as_ref(), &ConfigOptions::new())
    }

    fn files(groups: Vec<Vec<PartitionedFile>>) -> Result<Fingerprint, NoFingerprint> {
        fingerprint(source(), groups).fingerprint
    }

    fn file(name: &str) -> PartitionedFile {
        let mut file = PartitionedFile::new(name, 100);
        file.object_meta.e_tag = Some(format!("etag-{name}"));
        file
    }

    #[test]
    fn a_mutable_file_without_an_object_identity_cannot_be_reused() {
        let mut file = PartitionedFile::new("a", 100);
        file.object_meta.last_modified = chrono::Utc::now();
        assert!(files(vec![vec![file.clone()]]).is_err());
        file.object_meta.version = Some("v1".into());
        let first = files(vec![vec![file.clone()]]).unwrap();
        file.object_meta.version = Some("v2".into());
        assert_ne!(files(vec![vec![file]]), Ok(first));
    }

    #[test]
    fn the_order_and_the_groups_of_files_do_not_change_the_fingerprint() {
        let expected = files(vec![vec![file("a"), file("b"), file("c")]]).unwrap();
        assert_eq!(
            files(vec![vec![file("c")], vec![file("a")], vec![file("b")]]),
            Ok(expected)
        );
        assert_ne!(files(vec![vec![file("a"), file("b")]]), Ok(expected));
        assert_ne!(
            files(vec![vec![file("a"), file("b"), file("c"), file("c")]]),
            Ok(expected)
        );
        let longer = PartitionedFile::new("c", 101);
        assert_ne!(
            files(vec![vec![file("a"), file("b"), longer]]),
            Ok(expected)
        );
    }

    #[test]
    fn the_way_files_are_adapted_to_the_table_changes_the_fingerprint() {
        use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;

        use crate::schema_evolution::{
            SchemaEvolutionPhysicalExprAdapterFactory as Plain,
            SchemaEvolutionPhysicalExprAdapterFactoryWithMatching as WithMatching,
            StructFieldMatching,
        };

        let adapted = |factory: Option<Arc<dyn PhysicalExprAdapterFactory>>| {
            let url = ObjectStoreUrl::parse("s3://bucket").unwrap();
            let config = FileScanConfigBuilder::new(url, Arc::new(source()))
                .with_file_group(FileGroup::new(vec![file("a")]))
                .with_expr_adapter(factory)
                .build();
            let scan = DataSourceExec::from_data_source(config);
            plan_fingerprints(scan.as_ref(), &ConfigOptions::new())
                .fingerprint
                .unwrap()
        };
        let by_name = adapted(Some(Arc::new(WithMatching::new(StructFieldMatching::Name))));
        let by_field_id = adapted(Some(Arc::new(WithMatching::new(
            StructFieldMatching::FieldId,
        ))));
        let relaxed = adapted(Some(Arc::new(WithMatching::new_relaxed_timezone(
            StructFieldMatching::Name,
        ))));
        assert_ne!(by_name, by_field_id);
        assert_ne!(by_name, relaxed);
        assert_ne!(by_name, adapted(None));
        // The factory that only matches by name adapts as the one set to, and writes what it
        // writes: the scan tells the two kinds of factory apart.
        let written = |factory: &dyn PhysicalExprAdapterFactory| {
            let mut state = Fingerprinter::part();
            factory.fingerprint(&mut state).unwrap();
            state.finish()
        };
        let named = WithMatching::new(StructFieldMatching::Name);
        assert_eq!(written(&Plain {}), written(&named));
        assert_ne!(adapted(Some(Arc::new(Plain {}))), by_name);
    }

    #[test]
    fn a_file_in_ranges_that_follow_one_another_is_the_file() {
        let expected = files(vec![vec![file("a")]]).unwrap();
        let ranges = |ranges: &[(i64, i64)]| {
            let groups = ranges
                .iter()
                .map(|(start, end)| vec![file("a").with_range(*start, *end)])
                .collect();
            files(groups)
        };
        assert_eq!(ranges(&[(60, 100), (0, 25), (25, 60)]), Ok(expected));
        assert_ne!(ranges(&[(0, 25), (60, 100)]), Ok(expected));
        assert_ne!(ranges(&[(0, 25), (25, 60), (25, 100)]), Ok(expected));
        assert_eq!(ranges(&[(0, 25), (60, 100)]), ranges(&[(60, 100), (0, 25)]));
    }

    fn with_row_groups(offsets: impl IntoIterator<Item = i64>) -> PartitionedFile {
        let row_groups = offsets
            .into_iter()
            .map(|offset| ParquetRowGroup {
                offset,
                compressed_size: 20,
                num_rows: 10,
                column_sizes: vec![20],
            })
            .collect();
        file("a").with_extension(ParquetScanMetadata {
            pages: None,
            row_groups,
            columns: vec!["a".to_string()].into(),
        })
    }

    /// File `a` with its row groups, which start at `offsets`, read in each of `ranges`.
    fn row_groups(offsets: &[i64], ranges: &[(i64, i64)]) -> Result<Fingerprint, NoFingerprint> {
        let planned = || with_row_groups(offsets.iter().copied());
        let groups = ranges
            .iter()
            .map(|(start, end)| vec![planned().with_range(*start, *end)])
            .collect();
        files(groups)
    }

    #[test]
    fn range_membership_follows_offsets_in_file_order() {
        // Split copies can share metadata. Files with the same path can have different offsets.
        let sorted = with_row_groups((0..512).map(|i| i / 2));
        let mut swapped = (0..512).map(|i| i / 2).collect::<Vec<_>>();
        swapped.swap(2, 411);
        let mut late = (0..512).collect::<Vec<_>>();
        late.swap(510, 511);
        let files = [
            sorted.clone(),
            with_row_groups(swapped),
            with_row_groups(late),
            with_row_groups((0..512).rev()),
            sorted,
            with_row_groups(0..0),
            with_row_groups(0..16),
            with_row_groups(0..255),
            with_row_groups(0..256),
        ];
        let prefixes = RefCell::new(HashMap::new());
        for file in &files {
            let groups = &file
                .extensions
                .get::<ParquetScanMetadata>()
                .unwrap()
                .row_groups;
            for (start, end) in [
                (0, 0),
                (0, 1),
                (1, 2),
                (1, 64),
                (64, 1),
                (510, 511),
                (511, 512),
                (i64::MIN, 0),
                (0, i64::MAX),
            ] {
                let ranged = file.clone().with_range(start, end);
                let expected = (0..groups.len())
                    .filter(|&i| (start..end).contains(&groups[i].offset))
                    .collect();
                let read = file_extensions(&ranged, &mut Fingerprinter::part(), &prefixes).unwrap();
                assert_eq!(read, FileRead::Parts(expected));
            }
            let whole = file_extensions(file, &mut Fingerprinter::part(), &prefixes).unwrap();
            assert_eq!(whole, FileRead::Parts((0..groups.len()).collect()));
        }
    }

    #[test]
    fn ranges_that_read_the_same_row_groups_are_the_same_read() {
        let offsets = [4, 24, 44, 64];
        let whole = row_groups(&offsets, &[(0, 100)]).unwrap();
        // Wherever the ranges are cut, and in whatever order they are read.
        assert_eq!(row_groups(&offsets, &[(0, 44), (44, 100)]), Ok(whole));
        assert_eq!(row_groups(&offsets, &[(50, 100), (0, 50)]), Ok(whole));
        assert_eq!(row_groups(&offsets, &[(4, 65)]), Ok(whole));
        // A range that ends at the first page of a row group does not read it.
        let all_but_last = row_groups(&offsets, &[(0, 64)]).unwrap();
        assert_ne!(all_but_last, whole);
        assert_eq!(row_groups(&offsets, &[(0, 30), (30, 50)]), Ok(all_but_last));
        assert_ne!(row_groups(&offsets, &[(0, 24), (44, 64)]), Ok(all_but_last));
        // A row group read twice is not a row group read once.
        assert_ne!(row_groups(&offsets, &[(0, 50), (30, 100)]), Ok(whole));
        // Other row groups in the same ranges are another read.
        assert_ne!(row_groups(&[4, 24, 44], &[(0, 100)]), Ok(whole));
        // The row groups are written only if planning read them for every range of the file.
        let planned = row_groups(&offsets, &[(0, 50)]).unwrap();
        assert_ne!(files(vec![vec![file("a").with_range(0, 50)]]), Ok(planned));
    }

    #[test]
    fn what_planning_attaches_to_a_file_does_not_change_the_fingerprint() {
        let expected = files(vec![vec![file("a")]]).unwrap();
        let costed = file("a").with_extension(ScanCost(7));
        assert_eq!(files(vec![vec![costed]]), Ok(expected));
        let bounded = file("a").with_extension(RowGroupBounds(Arc::new([])));
        assert_eq!(files(vec![vec![bounded]]), Ok(expected));
        // An extension that no rule knows may choose the rows of the file.
        let unknown = file("a").with_extension(7usize);
        assert!(files(vec![vec![unknown]]).is_err());
    }

    #[test]
    fn a_scan_that_join_pruning_cut_is_the_scan_of_the_files_it_kept() {
        let pruned = |name| {
            file(name).with_extension(JoinPruned {
                bytes_before: 1 << 30,
                replicate_by_before: true,
            })
        };
        let kept = files(vec![vec![file("a")], vec![file("c")]]).unwrap();
        assert_eq!(files(vec![vec![pruned("a")], vec![pruned("c")]]), Ok(kept));
        // It reads fewer files than the scan before pruning, and so other rows.
        let whole = files(vec![vec![file("a"), file("b")], vec![file("c")]]).unwrap();
        assert_ne!(kept, whole);
        // Nor is a scan pruned to other files the same.
        assert_ne!(files(vec![vec![pruned("a")], vec![pruned("b")]]), Ok(kept));
    }

    #[test]
    fn a_range_read_in_all_of_its_parts_is_the_range() {
        let part = |file: PartitionedFile, index, of| {
            file.with_extension(ParquetAccessPlan::new_all(4))
                .with_extension(ScanPart {
                    index,
                    of,
                    together: true,
                })
        };
        let expected = files(vec![vec![file("a")], vec![file("b")]]).unwrap();
        // In as many parts as there are cores to read them, in any groups.
        for of in [1, 2, 5] {
            let parts = (0..of).rev().map(|index| vec![part(file("a"), index, of)]);
            let groups = parts.chain([vec![file("b")]]).collect();
            assert_eq!(files(groups), Ok(expected), "{of}");
        }
        // Some of the parts of a range are not the range, nor is a part read twice.
        let b = || vec![file("b")];
        assert!(files(vec![vec![part(file("a"), 0, 2)], b()]).is_err());
        assert!(files(vec![vec![part(file("a"), 1, 2)], b()]).is_err());
        let twice = [0, 1, 1].map(|index| part(file("a"), index, 2));
        assert!(files(vec![twice.to_vec(), b()]).is_err());
        let mixed = vec![
            part(file("a"), 0, 2),
            part(file("a"), 1, 3),
            part(file("a"), 2, 3),
        ];
        assert!(files(vec![mixed, b()]).is_err());
        // Each range of a file has its own parts.
        let ranges = |first: usize, second: usize| {
            let parts = |start, end, of| {
                (0..of).map(move |index| part(file("a").with_range(start, end), index, of))
            };
            let a = parts(0, 40, first).chain(parts(40, 100, second)).collect();
            files(vec![a, b()])
        };
        assert_eq!(ranges(2, 3), Ok(expected));
        assert_eq!(ranges(1, 4), Ok(expected));
        let first_of_each = vec![
            part(file("a").with_range(0, 40), 0, 2),
            part(file("a").with_range(40, 100), 0, 2),
        ];
        assert!(files(vec![first_of_each, b()]).is_err());
        // A plan of rows that is that of no part may read any rows of the file.
        let planned = file("a").with_extension(ParquetAccessPlan::new_all(4));
        assert!(files(vec![vec![planned], b()]).is_err());
        let placed = file("a").with_extension(ScanPart {
            index: 0,
            of: 1,
            together: true,
        });
        assert!(files(vec![vec![placed], b()]).is_err());
    }

    fn selected_rows(
        rows: RowSelection,
        version: Option<u64>,
    ) -> Result<Fingerprint, NoFingerprint> {
        let deletes = DeferredParquetRowSelection::new(Arc::new(Deletes(version)));
        files(vec![vec![
            file("a")
                .with_extension(ParquetRowSelection::new(rows))
                .with_extension(deletes),
        ]])
    }

    #[test]
    fn equality_candidates_and_deletes_both_change_the_fingerprint() {
        let selected = |row: usize, version: u64| {
            let selection =
                RowSelection::from_consecutive_ranges(std::iter::once(row..row + 1), 10);
            selected_rows(selection, Some(version))
        };
        let first = selected(3, 1).unwrap();
        assert_eq!(selected(3, 1), Ok(first));
        assert_ne!(selected(4, 1), Ok(first));
        assert_ne!(selected(3, 2), Ok(first));
    }

    #[test]
    fn packed_candidates_identify_the_logical_bits_and_deletes() {
        use datafusion::arrow::buffer::BooleanBuffer;

        let packed =
            |mask, version| selected_rows(RowSelection::from_boolean_buffer(mask), version);
        let mask = BooleanBuffer::from_iter((0..69).map(|i| i % 3 == 0));
        let first = packed(mask.clone(), Some(1)).unwrap();
        // The same bits cross a word boundary at a different offset, with
        // set bits before and after the slice.
        let padded =
            BooleanBuffer::from_iter([true; 5].into_iter().chain(mask.iter()).chain([true; 7]));
        assert_eq!(packed(padded.slice(5, 69), Some(1)), Ok(first));
        // The last bit is zero, so shortening the mask changes only its length.
        assert_ne!(packed(mask.slice(0, 68), Some(1)), Ok(first));
        for bit in [0, 68] {
            let mut changed = mask.iter().collect::<Vec<_>>();
            changed[bit] = !changed[bit];
            assert_ne!(packed(BooleanBuffer::from(changed), Some(1)), Ok(first));
        }
        let runs = RowSelection::from_consecutive_ranges((0..69).step_by(3).map(|i| i..i + 1), 69);
        assert_ne!(selected_rows(runs, Some(1)), Ok(first));
        assert_ne!(packed(mask.clone(), Some(2)), Ok(first));
        assert!(packed(mask, None).is_err());
    }

    #[test]
    fn the_deletes_of_a_file_change_the_fingerprint() {
        let deleted = |version: Option<u64>| {
            let selection = DeferredParquetRowSelection::new(Arc::new(Deletes(version)));
            files(vec![vec![file("a").with_extension(selection)]])
        };
        let expected = files(vec![vec![file("a")]]).unwrap();
        let first = deleted(Some(1)).unwrap();
        assert_ne!(first, expected);
        assert_eq!(deleted(Some(1)), Ok(first));
        assert_ne!(deleted(Some(2)), Ok(first));
        assert!(deleted(None).is_err());
    }

    #[test]
    fn the_filter_of_a_scan_changes_the_fingerprint() {
        let filtered = |source: ParquetSource, value: i64| {
            let source = source.with_predicate(greater_than(value));
            fingerprint(source, vec![vec![file("a")]]).fingerprint
        };
        let expected = files(vec![vec![file("a")]]).unwrap();
        let first = filtered(source(), 1).unwrap();
        assert_ne!(first, expected);
        assert_eq!(filtered(source(), 1), Ok(first));
        assert_ne!(filtered(source(), 2), Ok(first));
        // A scan that only prunes with its filter returns rows that the filter drops.
        assert!(filtered(source().with_pushdown_filters(false), 1).is_err());
    }

    #[test]
    fn a_limit_returns_one_of_several_valid_results() {
        let scan = scan_of(source(), vec![vec![file("a")]]);
        let limited = scan.with_fetch(Some(10)).unwrap();
        let options = ConfigOptions::new();
        let whole = plan_fingerprints(scan.as_ref(), &options);
        let limited = plan_fingerprints(limited.as_ref(), &options);
        assert!(!whole.any_valid);
        assert!(limited.any_valid);
        assert_ne!(limited.fingerprint, whole.fingerprint);
    }

    #[test]
    fn the_options_of_a_session_change_the_fingerprint_unless_they_lay_rows_out() {
        let expected = fingerprint_salt(&ConfigOptions::new());
        let with = |key: &str, value: &str| {
            let mut options = ConfigOptions::new();
            options.set(key, value).unwrap();
            fingerprint_salt(&options)
        };
        assert_ne!(with("datafusion.execution.time_zone", "+08:00"), expected);
        assert_eq!(
            with("datafusion.execution.target_partitions", "3"),
            expected
        );
        assert_eq!(with("datafusion.execution.batch_size", "17"), expected);
        let mut planned = ConfigOptions::new();
        planned.extensions.insert(PlanResources {
            memory_per_partition: Some(1),
            local_cores: Some(1),
        });
        assert_eq!(fingerprint_salt(&planned), expected);
    }
}
