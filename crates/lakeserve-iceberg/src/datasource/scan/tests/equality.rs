use datafusion::arrow::array::{Int32Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::RowSelector;

use super::super::equality::{ProbeBudget, probe_deadline};
use super::super::read_files::IcebergReadFilesExec;
use super::*;
use crate::equality_index::{
    Analyzer, IndexConfig, sidecar_path, test_index_without_positions, test_inverted_index,
};
use crate::spec::manifest::DataContentType;

// Both values have the same tokens. A candidate still has
// to satisfy the original equality, including punctuation.
const TRACE: &str = "trace-20127";
const OTHER: &str = "trace.20127";

fn name(sequence: usize) -> String {
    format!("part-234fb029-644d-4635-9ba5-bb01fc84b8ee-{sequence:020}.ls-iv-2.parquet")
}

fn traces() -> Result<IcebergScan> {
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields([
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                2,
                "trace_id",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()
        .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
    let mut scan = IcebergScan::new_empty(
        "file:///tmp/trace-lookup/",
        schema,
        vec![PartitionSpec::unpartitioned_spec()],
        0,
    )?;
    scan.index_config = Some(IndexConfig::single(2, Analyzer::Text));
    Ok(scan)
}

#[test]
fn planned_and_streamed_scans_keep_large_sibling_directory_sizes() -> Result<()> {
    use super::super::list_files::ListFiles;
    use crate::equality_index::TextIndex;
    use crate::equality_index::receipt::Attachment;

    let scan = traces()?;
    let url = Url::parse(scan.table_uri()).map_err(crate::utils::external_error)?;
    let store = StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &url)?;
    let fields = IndexConfig::single(2, Analyzer::Text).fields;
    let (mut file, _) = trace_file(&scan, &name(1), &[Some(TRACE)], 0)?;
    // At the exact suffix boundary the filename is sufficient. A directory
    // one byte larger would need two GETs without its manifest hint.
    for (size, initial) in [(32 << 10, 16 << 10), (128 << 20, 32 << 10)] {
        file.file_size_in_bytes = size;
        for directory in [initial, initial + 1] {
            file.text_index = Some(Box::new(TextIndex::new(&fields, 1 << 20, directory, None)));
            let stats = Statistics::new_unknown(&scan.schema());
            let planned = scan.partitioned_files(&store, [(&file, stats)])?;
            let attached = planned[0].extensions.get::<Attachment>();
            assert_eq!(
                attached.map(|a| a.receipt.directory_bytes as usize),
                (directory > initial).then_some(directory)
            );
            let streamed = ListFiles::index_column(std::iter::once(&file))?;
            assert_eq!(streamed.is_valid(0), directory > initial);
        }
    }
    Ok(())
}

fn parquet(path: &str, batch: RecordBatch) -> Result<(DataFile, Vec<u8>)> {
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
    let midpoint = batch.num_rows() / 2;
    if midpoint > 0 {
        writer.write(&batch.slice(0, midpoint))?;
        writer.flush()?;
    }
    writer.write(&batch.slice(midpoint, batch.num_rows() - midpoint))?;
    let bytes = writer.into_inner()?;
    let file = serde_json::from_value(serde_json::json!({
        "content": "DATA", "file_path": path, "file_format": "PARQUET",
        "partition": [], "record_count": batch.num_rows(), "file_size_in_bytes": bytes.len(),
        "partition_spec_id": 0
    }))
    .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
    Ok((file, bytes))
}

fn trace_file(
    scan: &IcebergScan,
    path: &str,
    values: &[Option<&str>],
    first: i32,
) -> Result<(DataFile, Vec<u8>)> {
    let batch = RecordBatch::try_new(
        Arc::clone(&scan.arrow_schema),
        vec![
            Arc::new(Int32Array::from_iter_values(
                first..first + values.len() as i32,
            )),
            Arc::new(StringArray::from(values.to_vec())),
        ],
    )?;
    parquet(path, batch)
}

async fn put_index(store: &StoreContext, file: &DataFile, values: &[Option<&str>]) -> Result<()> {
    let path = store.resolve_to_absolute_path(file.file_path())?;
    let sidecar = sidecar_path(&path)
        .ok_or_else(|| datafusion_common::plan_datafusion_err!("bad test path"))?;
    let object = crate::utils::immutable_object_meta(path, file.file_size_in_bytes());
    let index = test_inverted_index(&object, 2, Analyzer::Text, values);
    store.base.put(&sidecar, index.into()).await?;
    Ok(())
}

#[tokio::test]
async fn planned_and_streamed_lookups_skip_footers_and_keep_residuals() -> Result<()> {
    for streamed in [false, true] {
        let mut scan = traces()?.with_streamed_files(streamed);
        let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
        let values = [Some(TRACE), None, Some(OTHER), Some("a"), Some(TRACE)];
        let (hit, bytes) = trace_file(&scan, &name(1), &values, 0)?;
        let (miss, _) = trace_file(&scan, &name(2), &[Some("other")], 20)?;
        let store = commit_data_files(
            &mut scan,
            &context,
            PartitionSpec::unpartitioned_spec(),
            vec![hit.clone(), miss.clone()],
        )
        .await?;
        // The missing Parquet object makes this fail if any scan or planner reads its footer.
        store
            .prefixed
            .put(&Path::from(hit.file_path()), bytes.into())
            .await?;
        put_index(&store, &hit, &values).await?;
        put_index(&store, &miss, &[Some("other")]).await?;
        let state = context.state();
        let eq = lit(TRACE).eq(col("trace_id"));
        assert_eq!(
            scanned_ids(&scan, &state, std::slice::from_ref(&eq)).await?,
            [0, 4]
        );
        let alternatives = col("trace_id").in_list(vec![lit(TRACE), lit("a"), lit(TRACE)], false);
        assert_eq!(
            scanned_ids(&scan, &state, &[alternatives]).await?,
            [0, 3, 4]
        );
        // Only the last candidate passes both residuals. A limit must count
        // rows accepted by the query, not index candidates.
        let plan = scan
            .create_physical_plan(
                &state,
                Some(&vec![0]),
                &[eq.and(col("id").gt(lit(1)))],
                Some(1),
                None,
            )
            .await?;
        let batches = collect(Arc::clone(&plan), state.task_ctx()).await?;
        let ids: Vec<i32> = batches
            .iter()
            .filter_map(|batch| batch.column(0).as_any().downcast_ref::<Int32Array>())
            .flat_map(|ids| ids.values().iter().copied())
            .collect();
        assert_eq!(ids, [4]);
        let mut observed = vec![];
        plan.apply(|node| {
            if let Some(metrics) = node.metrics()
                && let Some(rows) = metrics.sum_by_name("equality_index_candidate_rows")
            {
                observed.push(rows.as_usize());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(observed, [3]);
        let absent = col("trace_id").eq(lit("not-present"));
        assert!(scanned_ids(&scan, &state, &[absent]).await?.is_empty());
        if !streamed {
            let plan = scan
                .create_physical_plan(&state, None, &[col("trace_id").eq(lit(TRACE))], None, None)
                .await?;
            let mut candidates = vec![];
            plan.apply(|node| {
                if let Some((config, source)) =
                    lakeserve_common_datafusion::scan::parquet_scan(node)
                {
                    assert!(!source.table_parquet_options().global.bloom_filter_on_read);
                    for file in config.file_groups.iter().flat_map(FileGroup::iter) {
                        if let Some(rows) = file.extensions.get::<ParquetRowSelection>() {
                            candidates.push(rows.selection().row_count());
                        }
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert_eq!(candidates, [3]);
        }
    }
    Ok(())
}

fn streamed_condition_cache(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<bool>> {
    let mut cache = vec![];
    plan.apply(|node| {
        if let Some(read) = node.downcast_ref::<IcebergReadFilesExec>() {
            let source = read
                .file_scan_config()
                .file_source
                .downcast_ref::<ParquetSource>()
                .ok_or_else(|| datafusion_common::plan_datafusion_err!("expected Parquet"))?;
            cache.push(source.table_parquet_options().global.condition_cache);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(cache)
}

#[tokio::test]
async fn streamed_lookups_have_a_fresh_selection_budget_on_reset() -> Result<()> {
    use datafusion::physical_plan::execution_plan::reset_plan_states;

    let mut scan = traces()?.with_streamed_files(true);
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    // Alternating positions force a packed mask in each file. Both
    // executions must attach these independently of Parquet condition caching.
    let values = [Some(TRACE), None].repeat(4096);
    let (template, data) = trace_file(&scan, &name(0), &values, 0)?;
    let files = (0..9)
        .map(|index| DataFile {
            file_path: name(index),
            ..template.clone()
        })
        .collect::<Vec<_>>();
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        files.clone(),
    )
    .await?;
    for file in &files {
        store
            .prefixed
            .put(&Path::from(file.file_path()), data.clone().into())
            .await?;
        put_index(&store, file, &values).await?;
    }
    let state = context.state();
    let plan = scan
        .create_physical_plan(
            &state,
            Some(&vec![0]),
            &[col("trace_id").eq(lit(TRACE))],
            None,
            None,
        )
        .await?;
    assert_eq!(streamed_condition_cache(&plan)?, [false]);
    let run = async |plan: Arc<dyn ExecutionPlan>| -> Result<()> {
        let batches = collect(Arc::clone(&plan), state.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            9 * 4096
        );
        let mut fallback = vec![];
        plan.apply(|node| {
            if let Some(count) = node
                .metrics()
                .and_then(|m| m.sum_by_name("equality_index_files_fallback"))
            {
                fallback.push(count.as_usize());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(fallback, [0]);
        Ok(())
    };
    run(Arc::clone(&plan)).await?;
    run(reset_plan_states(plan)?).await
}

#[tokio::test]
async fn adding_a_field_preserves_covered_conjuncts_and_rechecks_the_rest() -> Result<()> {
    use crate::equality_index::IndexedField;

    for streamed in [false, true] {
        let mut scan = traces()?.with_streamed_files(streamed);
        scan.index_config = Some(IndexConfig {
            fields: vec![
                IndexedField {
                    field_id: 1,
                    kind: Analyzer::Integer,
                },
                IndexedField {
                    field_id: 2,
                    kind: Analyzer::Text,
                },
            ],
        });
        let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
        // Written before the ID index was added, with only trace_id indexed.
        let values = [Some("red"), Some("blue"), Some("red"), None];
        let (file, data) = trace_file(&scan, &name(1), &values, 0)?;
        let store = commit_data_files(
            &mut scan,
            &context,
            PartitionSpec::unpartitioned_spec(),
            vec![file.clone()],
        )
        .await?;
        store
            .prefixed
            .put(&Path::from(file.file_path()), data.into())
            .await?;
        put_index(&store, &file, &values).await?;
        let state = context.state();
        let red = col("trace_id").eq(lit("red"));
        let id = |n: i32| col("id").eq(lit(n));
        let filter = id(2).and(red.clone());
        let plan = scan
            .create_physical_plan(
                &state,
                Some(&vec![]),
                std::slice::from_ref(&filter),
                None,
                None,
            )
            .await?;
        let batches = collect(Arc::clone(&plan), state.task_ctx()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let mut candidates = vec![];
        plan.apply(|node| {
            if let Some(metrics) = node.metrics()
                && let Some(rows) = metrics.sum_by_name("equality_index_candidate_rows")
            {
                candidates.push(rows.as_usize());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(candidates, [2]);
        for (filter, expected) in [
            (filter, vec![2]),
            (red.clone().or(id(1)), vec![0, 1, 2]),
            (red.and(col("trace_id").eq(lit("blue")).or(id(0))), vec![0]),
        ] {
            assert_eq!(scanned_ids(&scan, &state, &[filter]).await?, expected);
        }
    }
    Ok(())
}

#[tokio::test]
async fn missing_corrupt_and_legacy_indexes_fall_back_per_file() -> Result<()> {
    let mut scan = traces()?;
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let values = [Some(TRACE), Some("other")];
    let mut files = vec![];
    let mut objects = vec![];
    for (i, path) in [name(1), name(2), name(3), name(4).replace("ls-iv", "ls-eq")]
        .iter()
        .enumerate()
    {
        let (file, bytes) = trace_file(&scan, path, &values, i as i32 * 10)?;
        files.push(file);
        objects.push((Path::from(path.as_str()), bytes));
    }
    let indexed = files[0].clone();
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        files,
    )
    .await?;
    for (path, bytes) in objects {
        store.prefixed.put(&path, bytes.into()).await?;
    }
    put_index(&store, &indexed, &values).await?;
    let corrupt = sidecar_path(&Path::from(name(2)))
        .ok_or_else(|| datafusion_common::plan_datafusion_err!("bad test path"))?;
    store.prefixed.put(&corrupt, vec![0; 256].into()).await?;
    let state = context.state();
    let eq = col("trace_id").eq(lit(TRACE));
    assert_eq!(
        scanned_ids(&scan, &state, std::slice::from_ref(&eq)).await?,
        [0, 10, 20, 30]
    );
    assert_eq!(
        scanned_ids(&scan, &state, &[eq.or(col("id").eq(lit(1)))]).await?,
        [0, 1, 10, 20, 30]
    );
    Ok(())
}

#[tokio::test]
async fn sparse_lookup_intersects_deletes_in_original_file_coordinates() -> Result<()> {
    for with_deletes in [false, true] {
        let mut scan = traces()?;
        let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
        // The first row group is ruled out entirely. Row 3 is in the
        // second group at group-relative position 1, file-relative position 3.
        let values = [None, Some("other"), Some(TRACE), Some(TRACE), Some(TRACE)];
        let (file, bytes) = trace_file(&scan, &name(1), &values, 0)?;
        let positions = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("file_path", DataType::Utf8, false),
                Field::new("pos", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec![file.file_path()])),
                Arc::new(Int64Array::from(vec![3])),
            ],
        )?;
        let (mut delete, positions) = parquet("positions.parquet", positions)?;
        delete.content = DataContentType::PositionDeletes;
        let store = commit_files(
            &mut scan,
            &context,
            PartitionSpec::unpartitioned_spec(),
            vec![file.clone()],
            if with_deletes { vec![delete] } else { vec![] },
        )
        .await?;
        store
            .prefixed
            .put(&Path::from(file.file_path()), bytes.into())
            .await?;
        store
            .prefixed
            .put(&Path::from("positions.parquet"), positions.into())
            .await?;
        put_index(&store, &file, &values).await?;
        let state = context.state();
        let eq = col("trace_id").eq(lit(TRACE));
        let plan = scan
            .create_physical_plan(&state, None, std::slice::from_ref(&eq), None, None)
            .await?;
        let mut ranged = 0;
        plan.apply(|node| {
            if let Some((config, _)) = lakeserve_common_datafusion::scan::parquet_scan(node) {
                for candidate in config.file_groups.iter().flat_map(FileGroup::iter) {
                    let metadata = candidate
                        .extensions
                        .get::<lakeserve_common_datafusion::scan::ParquetScanMetadata>()
                        .ok_or_else(|| {
                            datafusion_common::plan_datafusion_err!("expected scan metadata")
                        })?;
                    assert_eq!(metadata.row_groups.len(), 2);
                    let range = candidate.range.as_ref().ok_or_else(|| {
                        datafusion_common::plan_datafusion_err!("expected candidate range")
                    })?;
                    assert_eq!(range.start, metadata.row_groups[1].offset);
                    assert_eq!(range.end, file.file_size_in_bytes as i64);
                    assert_eq!(
                        candidate.statistics.as_ref().map(|s| s.num_rows),
                        Some(Precision::Inexact(5))
                    );
                    ranged += 1;
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(ranged, 1);
        let expected = if with_deletes {
            vec![2, 4]
        } else {
            vec![2, 3, 4]
        };
        assert_eq!(scanned_ids(&scan, &state, &[eq]).await?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn small_limit_stops_only_after_exact_matches_in_file_coordinates() -> Result<()> {
    for config in [SessionConfig::new(), mesh_session()] {
        check_small_limit(config).await?;
    }
    Ok(())
}

async fn check_small_limit(config: SessionConfig) -> Result<()> {
    let scan = traces()?;
    let context = SessionContext::new_with_config(with_metadata_cache(config));
    let state = context.state();
    let source = ParquetSource::new(scan.schema());
    let counted = Arc::new(HeldGetStore {
        inner: Arc::new(object_store::memory::InMemory::new()),
        held: "none",
        release: tokio::sync::Semaphore::new(0),
        gets: Default::default(),
    });
    let store: Arc<dyn object_store::ObjectStore> = counted.clone();
    let mut files = Vec::new();
    for (i, values) in [
        vec![None, Some("x"), Some("y")],
        vec![Some("y")],
        [Some("x"), Some("y")].repeat(512),
        vec![Some("x")],
    ]
    .into_iter()
    .enumerate()
    {
        let stats =
            Statistics::new_unknown(&scan.schema()).with_num_rows(Precision::Exact(values.len()));
        let file = PartitionedFile::new(name(i), 100).with_statistics(Arc::new(stats));
        if i != 3 {
            let index = test_inverted_index(&file.object_meta, 2, Analyzer::Text, &values);
            let path = sidecar_path(&file.object_meta.location)
                .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing index path"))?;
            store.put(&path, index.into()).await?;
        }
        files.push(file);
    }
    let lookup = |expr| {
        scan.equality_lookup(&state, &[expr], &scan.object_store_url()?, &source)
            .ok_or_else(|| datafusion_common::plan_datafusion_err!("expected lookup"))
    };
    let eq = col("trace_id").eq(lit("x"));
    // With no projected columns even the first file's one proven hit
    // suffices. A request for four matches below must keep probing.
    let mut pending = files.clone();
    let count = lookup(eq.clone())?
        .count(
            &store,
            &mut pending,
            std::slice::from_ref(&eq),
            2,
            probe_deadline(),
            Some(1),
        )
        .await;
    assert_eq!(count, Some(1));
    assert_eq!(counted.gets(".puffin"), 1);
    assert_eq!(pending.len(), files.len() - 1);
    let selected = lookup(eq.clone())?
        .select_files(
            &store,
            files.clone(),
            2,
            probe_deadline(),
            scan.probe_limit(&files, Some(4)),
        )
        .await;
    assert_eq!(counted.gets(".puffin"), 3);
    assert_eq!(selected.len(), 2);
    let mask = |file: &PartitionedFile| {
        file.extensions
            .get::<ParquetRowSelection>()
            .map(|s| s.selection().clone())
            .ok_or_else(|| datafusion_common::plan_datafusion_err!("expected mask"))
    };
    assert_eq!(mask(&selected[0])?.row_count(), 1);
    let last = mask(&selected[1])?;
    assert_eq!(last.row_count(), 3);
    assert_eq!(last.total_row_count(), 1024);
    assert_eq!(
        last.iter().copied().collect::<Vec<_>>(),
        vec![
            RowSelector::select(1),
            RowSelector::skip(1),
            RowSelector::select(1),
            RowSelector::skip(1),
            RowSelector::select(1),
            RowSelector::skip(1019),
        ]
    );
    // A residual or a missing earlier index keeps every later candidate.
    let residual = lookup(eq.clone().and(col("id").gt(lit(50))))?
        .select_files(
            &store,
            files.clone(),
            2,
            probe_deadline(),
            scan.probe_limit(&files, Some(1)),
        )
        .await;
    assert_eq!(residual.len(), 3);
    assert_eq!(mask(&residual[1])?.row_count(), 512);
    files.rotate_right(1);
    let limit = scan.probe_limit(&files, Some(1));
    let missing = lookup(eq)?
        .select_files(&store, files, 2, probe_deadline(), limit)
        .await;
    assert_eq!(missing.len(), 3);
    assert!(!missing[0].extensions.contains::<ParquetRowSelection>());
    assert_eq!(mask(&missing[2])?.row_count(), 512);
    Ok(())
}

#[tokio::test]
async fn residual_limit_can_keep_reading_past_a_full_file_of_rejected_hits() -> Result<()> {
    let mut scan = traces()?.with_streamed_files(false);
    let context = SessionContext::new_with_config(with_metadata_cache(
        SessionConfig::new().with_target_partitions(4),
    ));
    let values = [Some("x"); 4];
    let records = (0..4)
        .map(|i| trace_file(&scan, &name(i), &values, 4 * i as i32))
        .collect::<Result<Vec<_>>>()?;
    let files = records.iter().map(|(file, _)| file.clone()).collect();
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        files,
    )
    .await?;
    for (file, bytes) in records {
        store
            .prefixed
            .put(&Path::from(file.file_path()), bytes.into())
            .await?;
        put_index(&store, &file, &values).await?;
    }
    let state = context.state();
    let filter = col("trace_id").eq(lit("x")).and(col("id").gt(lit(13)));
    let plan = scan
        .create_physical_plan(&state, Some(&vec![0]), &[filter], Some(2), None)
        .await?;
    let mut groups = vec![];
    plan.apply(|node| {
        if let Some((config, _)) = lakeserve_common_datafusion::scan::parquet_scan(node) {
            groups.push(config.file_groups.len());
            // A plain one-group scan could be repartitioned by the optimizer.
            assert!(matches!(
                config.output_partitioning,
                Some(Partitioning::UnknownPartitioning(1))
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(groups, [1]);
    let batches = collect(plan, state.task_ctx()).await?;
    let ids: Vec<_> = batches
        .iter()
        .filter_map(|batch| batch.column(0).as_any().downcast_ref::<Int32Array>())
        .flat_map(|ids| ids.values().iter().copied())
        .collect();
    assert_eq!(ids, [14, 15]);
    Ok(())
}

/// Four files of four rows with ids 0 to 15, the first with "x" in every row and the others in
/// every second one. Runs `trace_id = 'x' AND id > after LIMIT 1` after dropping the indexes of
/// `lost` files between planning and execution. Returns the ids, the files looked up late, and
/// those whose late lookup fell back to the filter.
async fn late_lookups(after: i32, lost: &[usize]) -> Result<(Vec<i32>, usize, usize)> {
    let mut scan = traces()?.with_streamed_files(false);
    let mut config = SessionConfig::new().with_target_partitions(4);
    config.options_mut().execution.parquet.pushdown_filters = true;
    let context = SessionContext::new_with_config(with_metadata_cache(config));
    let values = |file: usize| match file {
        0 => [Some("x"); 4],
        _ => [Some("x"), Some("y"), Some("x"), Some("y")],
    };
    let records = (0..4)
        .map(|i| trace_file(&scan, &name(i), &values(i), 4 * i as i32))
        .collect::<Result<Vec<_>>>()?;
    let files = records.iter().map(|(file, _)| file.clone()).collect();
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        files,
    )
    .await?;
    let mut indexes = vec![];
    for (i, (file, bytes)) in records.into_iter().enumerate() {
        store
            .prefixed
            .put(&Path::from(file.file_path()), bytes.into())
            .await?;
        put_index(&store, &file, &values(i)).await?;
        let path = store.resolve_to_absolute_path(file.file_path())?;
        indexes.extend(sidecar_path(&path));
    }
    let state = context.state();
    let filter = col("trace_id").eq(lit("x")).and(col("id").gt(lit(after)));
    let mut plan = scan
        .create_physical_plan(&state, Some(&vec![0]), &[filter], Some(1), None)
        .await?;
    // A stream plans files ahead unless the scan itself has the limit, as the optimizer gives it.
    for rule in state.physical_optimizers() {
        plan = rule.optimize(plan, state.config_options())?;
    }
    for &file in lost {
        store.base.delete(&indexes[file]).await?;
    }
    let batches = collect(Arc::clone(&plan), state.task_ctx()).await?;
    let ids = batches
        .iter()
        .filter_map(|batch| batch.column(0).as_any().downcast_ref::<Int32Array>())
        .flat_map(|ids| ids.values().iter().copied())
        .collect();
    let (mut late, mut fallback) = (0, 0);
    plan.apply(|node| {
        if let Some(metrics) = node.metrics() {
            let count = |name| {
                metrics
                    .sum_by_name(name)
                    .map_or(0, |value| value.as_usize())
            };
            late += count("equality_index_files_late");
            fallback += count("equality_index_files_fallback");
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok((ids, late, fallback))
}

#[tokio::test]
async fn a_small_limit_looks_up_later_files_only_as_the_scan_opens_them() -> Result<()> {
    assert_eq!(late_lookups(2, &[]).await?, (vec![3], 0, 0));
    // Once a file falls short, the stream may open several of the others at once.
    for (after, rows) in [(5, vec![6]), (12, vec![14]), (14, vec![])] {
        let (ids, late, fallback) = late_lookups(after, &[]).await?;
        assert_eq!((ids, fallback), (rows, 0));
        assert!((1..=3).contains(&late));
    }
    Ok(())
}

#[tokio::test]
async fn a_late_lookup_without_its_index_applies_the_whole_filter() -> Result<()> {
    // Rows 5 and 13 pass the filter that the scan has left, but hold "y".
    for (after, lost, row) in [(4, vec![1], 6), (12, vec![1, 3], 14)] {
        let (ids, _, fallback) = late_lookups(after, &lost).await?;
        assert_eq!((ids, fallback), (vec![row], lost.len()));
    }
    Ok(())
}

#[tokio::test]
async fn ordered_limit_skips_only_files_strictly_beyond_proven_matches() -> Result<()> {
    for config in [SessionConfig::new(), mesh_session()] {
        check_ordered_limit(config).await?;
    }
    Ok(())
}

async fn check_ordered_limit(config: SessionConfig) -> Result<()> {
    use crate::spec::types::values::Datum;

    for descending in [false, true] {
        let mut scan = traces()?.with_streamed_files(false).with_top_n(TopNFiles {
            field_id: 1,
            descending,
            nulls_first: true,
            fetch: 2,
        });
        let context = SessionContext::new_with_config(with_metadata_cache(config.clone()));
        let values = [Some("x"), None, Some("x"), Some("x")];
        let mut records = vec![];
        // The first file sorts strictly later. The next two tie and overlap
        // with the leader. The last two lack bounds or a null count.
        let offsets = if descending {
            [10, 37, 38, 40, 50, 20]
        } else {
            [90, 43, 42, 40, 30, 80]
        };
        for (i, first) in offsets.into_iter().enumerate() {
            let (mut file, bytes) = trace_file(&scan, &name(i), &values, first)?;
            let int = |v| Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(v));
            if i != 4 {
                file.lower_bounds.insert(1, int(first));
                file.upper_bounds.insert(1, int(first + 3));
            }
            if i != 5 {
                file.null_value_counts.insert(1, 0);
            }
            records.push((file, bytes));
        }
        let files = records.iter().map(|(file, _)| file.clone()).collect();
        let store = commit_data_files(
            &mut scan,
            &context,
            PartitionSpec::unpartitioned_spec(),
            files,
        )
        .await?;
        for (file, bytes) in records.iter().skip(1) {
            store
                .prefixed
                .put(&Path::from(file.file_path()), bytes.clone().into())
                .await?;
            put_index(&store, file, &values).await?;
        }
        let eq = col("trace_id").eq(lit("x"));
        let state = context.state();
        // The eliminated file has neither index nor Parquet bytes. The
        // physical sort still needs every match from every possible file.
        let mut expected: Vec<_> = offsets[1..]
            .iter()
            .flat_map(|&i| [i, i + 2, i + 3])
            .collect();
        expected.sort_unstable();
        assert_eq!(
            scanned_ids(&scan, &state, std::slice::from_ref(&eq)).await?,
            expected
        );

        let (old, bytes) = &records[0];
        store
            .prefixed
            .put(&Path::from(old.file_path()), bytes.clone().into())
            .await?;
        // Insufficient matches or an extra predicate make this file necessary.
        // Its missing index must still allow the complete query to run.
        let mut all = expected;
        let start = offsets[0];
        all.extend([start, start + 2, start + 3]);
        all.sort_unstable();
        let filter = eq.clone().and(col("id").not_eq(lit(40)));
        let filtered: Vec<_> = all.iter().copied().filter(|id| *id != 40).collect();
        assert_eq!(scanned_ids(&scan, &state, &[filter]).await?, filtered);
        let more = scan.with_top_n(TopNFiles {
            field_id: 1,
            descending,
            nulls_first: false,
            fetch: 4,
        });
        assert_eq!(scanned_ids(&more, &state, &[eq]).await?, all);
    }
    Ok(())
}

#[tokio::test]
async fn expired_or_wrong_field_probes_leave_the_file_untouched() -> Result<()> {
    let scan = traces()?;
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let state = context.state();
    let source = ParquetSource::new(scan.schema());
    let lookup = scan
        .equality_lookup(
            &state,
            &[col("trace_id").eq(lit(TRACE))],
            &scan.object_store_url()?,
            &source,
        )
        .ok_or_else(|| datafusion_common::plan_datafusion_err!("expected equality lookup"))?;
    let counted = Arc::new(HeldGetStore {
        inner: Arc::new(object_store::memory::InMemory::new()),
        held: "none",
        release: tokio::sync::Semaphore::new(0),
        gets: Default::default(),
    });
    let store: Arc<dyn object_store::ObjectStore> = counted.clone();
    let stats = Statistics::new_unknown(&scan.schema()).with_num_rows(Precision::Exact(5));
    let mut file = PartitionedFile::new(name(1), 100).with_statistics(Arc::new(stats));
    assert!(
        lookup
            .select(
                &store,
                &mut file,
                &ProbeBudget::new(tokio::time::Instant::now())
            )
            .await
    );
    let budget = ProbeBudget::new(probe_deadline());
    let mut other = file.clone();
    other.object_meta.location = Path::from(name(1).replace("ls-iv-2", "ls-iv-4"));
    assert!(lookup.select(&store, &mut other, &budget).await);
    assert_eq!(counted.gets(".puffin"), 0);
    assert!(lookup.select(&store, &mut file, &budget).await);
    assert_eq!(counted.gets(".puffin"), 1);
    assert!(!file.extensions.contains::<ParquetRowSelection>());
    Ok(())
}

#[tokio::test]
async fn tantivy_token_and_exact_filters_skip_an_unreadable_parquet_file_only_on_verified_miss()
-> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::string::has_token::HasToken;

    for streamed in [false, true] {
        for kind in [Analyzer::String, Analyzer::Text] {
            let mut scan = traces()?.with_streamed_files(streamed);
            scan.index_config = Some(IndexConfig::single(2, kind));
            let context =
                SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
            let values = [
                Some("first"),
                None,
                Some("blue sky"),
                Some("blue"),
                Some("blueberry"),
            ];
            let (hit, bytes) = trace_file(&scan, &name(1), &values, 0)?;
            let others = [Some("bluebird"), Some("green")];
            let (miss, _) = trace_file(&scan, &name(2), &others, 20)?;
            let store = commit_data_files(
                &mut scan,
                &context,
                PartitionSpec::unpartitioned_spec(),
                vec![hit.clone(), miss.clone()],
            )
            .await?;
            store
                .prefixed
                .put(&Path::from(hit.file_path()), bytes.into())
                .await?;
            for (file, vals) in [(&hit, values.as_slice()), (&miss, others.as_slice())] {
                let path = store.resolve_to_absolute_path(file.file_path())?;
                let sidecar = sidecar_path(&path)
                    .ok_or_else(|| datafusion_common::plan_datafusion_err!("bad test path"))?;
                let meta = crate::utils::immutable_object_meta(path, file.file_size_in_bytes());
                store
                    .base
                    .put(&sidecar, test_inverted_index(&meta, 2, kind, vals).into())
                    .await?;
            }
            let (predicate, expected) = if kind == Analyzer::Text {
                (
                    ScalarUDF::from(HasToken::new()).call(vec![col("trace_id"), lit("blue")]),
                    vec![2, 3],
                )
            } else {
                (col("trace_id").eq(lit("blue")), vec![3])
            };
            if streamed {
                let plan = scan
                    .create_physical_plan(
                        &context.state(),
                        Some(&vec![0]),
                        std::slice::from_ref(&predicate),
                        None,
                        None,
                    )
                    .await?;
                assert_eq!(streamed_condition_cache(&plan)?, [false]);
            }
            let ids = scanned_ids(&scan, &context.state(), &[predicate]).await?;
            assert_eq!(ids, expected);
        }
    }
    Ok(())
}

/// A verified token can stand in for the original SQL comparison. Exercise
/// scattered matches across both row groups, repeats, nulls and residuals.
#[tokio::test]
async fn exact_token_projection_intersects_live_rows_and_counts_once() -> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::string::has_token::HasToken;

    for deletes in [false, true] {
        let mut scan = traces()?;
        let kind = Analyzer::Text;
        scan.index_config = Some(IndexConfig::single(2, kind));
        let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
        let values: Vec<_> = (0..33_013)
            .map(|i| match i % 4 {
                0 => Some("blue blue"),
                1 => Some("blueberry"),
                2 => Some("green.blue"),
                _ => None,
            })
            .collect();
        let (file, data) = trace_file(&scan, &name(1), &values, 0)?;
        let positions = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("file_path", DataType::Utf8, false),
                Field::new("pos", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec![file.file_path(); 4])),
                Arc::new(Int64Array::from(vec![0, 3, 16_506, 33_012])),
            ],
        )?;
        let (mut delete, positions) = parquet("positions.parquet", positions)?;
        delete.content = DataContentType::PositionDeletes;
        let store = commit_files(
            &mut scan,
            &context,
            PartitionSpec::unpartitioned_spec(),
            vec![file.clone()],
            if deletes { vec![delete] } else { vec![] },
        )
        .await?;
        store
            .prefixed
            .put(&Path::from("positions.parquet"), positions.into())
            .await?;
        let path = store.resolve_to_absolute_path(file.file_path())?;
        let sidecar = sidecar_path(&path)
            .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing index path"))?;
        let meta = crate::utils::immutable_object_meta(path, file.file_size_in_bytes());
        store
            .base
            .put(
                &sidecar,
                test_inverted_index(&meta, 2, kind, &values).into(),
            )
            .await?;
        let state = context.state();
        let token = |s: &str| {
            ScalarUDF::from(HasToken::new()).call(vec![col("trace_id"), lit(s.to_owned())])
        };
        let prefix = |s: &str| {
            ScalarUDF::from(HasToken::prefix()).call(vec![col("trace_id"), lit(s.to_owned())])
        };
        let expected: Vec<i32> = (0..33_013)
            .step_by(2)
            .filter(|v| !deletes || ![0, 16_506, 33_012].contains(v))
            .collect();
        // Without deletes, even planning a footer read would fail here.
        if deletes {
            store
                .prefixed
                .put(&Path::from(file.file_path()), data.clone().into())
                .await?;
        }
        for limit in [None, Some(5)] {
            let green = expected.iter().filter(|i| *i % 4 == 2).count();
            let berries = (0..33_013).filter(|i| i % 4 == 1).count();
            for (filter, count) in [
                (token("blue"), expected.len()),
                (prefix("blue"), expected.len() + berries),
                (prefix("bl").and(!token("blue")), berries),
                (token("blue").and(!prefix("gr")), expected.len() - green),
                (prefix("gr").or(token("blue")), expected.len()),
                (prefix("Blue"), 0),
                (token("blue").or(token("green")), expected.len()),
                (token("green").and(token("blue")), green),
                (token("blue").and(!token("green")), expected.len() - green),
                ((!token("absent")).and(token("blue")), expected.len()),
                (token("green").and(!token("blue")), 0),
                (
                    token("blue")
                        .and(token("green"))
                        .or(token("blue").and(token("blueberry"))),
                    green,
                ),
                (token("blue").and(token("absent")), 0),
                (
                    token("blue")
                        .or(token("absent"))
                        .and(token("green").or(token("blueberry"))),
                    green,
                ),
            ] {
                let plan = scan
                    .create_physical_plan(&state, Some(&vec![]), &[filter], limit, None)
                    .await?;
                let batches = collect(plan, state.task_ctx()).await?;
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    limit.map_or(count, |n| n.min(count))
                );
            }
        }
        if !deletes {
            store
                .prefixed
                .put(&Path::from(file.file_path()), data.into())
                .await?;
        }
        // A live-row mask removes position zero. Stopping after the first
        // five postings before the delete would return only four rows.
        let limited = scan
            .create_physical_plan(&state, Some(&vec![0]), &[token("blue")], Some(5), None)
            .await?;
        let batches = collect(limited, state.task_ctx()).await?;
        let actual: Vec<_> = batches
            .iter()
            .filter_map(|batch| batch.column(0).as_any().downcast_ref::<Int32Array>())
            .flat_map(|ids| ids.values().iter().copied())
            .collect();
        assert_eq!(actual.len(), 5);
        assert!(actual.iter().all(|id| expected.contains(id)));
        let plan = scan
            .create_physical_plan(&state, Some(&vec![0]), &[token("blue")], None, None)
            .await?;
        let mut direct = 0;
        plan.apply(|node| {
            if let Some((config, _)) = lakeserve_common_datafusion::scan::parquet_scan(node) {
                assert_eq!(node.schema().fields().len(), 1);
                for file in config.file_groups.iter().flat_map(FileGroup::iter) {
                    let selection =
                        file.extensions
                            .get::<ParquetRowSelection>()
                            .ok_or_else(|| {
                                datafusion_common::plan_datafusion_err!("expected a row mask")
                            })?;
                    assert!(selection.selection().as_mask().is_some());
                    direct += 1;
                }
            }
            assert!(!node.is::<FilterExec>());
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(direct, 1);
        assert_eq!(
            scanned_ids(&scan, &state, &[token("blue")]).await?,
            expected
        );
        let either = token("green").or(token("blue")).or(token("unknown"));
        assert_eq!(scanned_ids(&scan, &state, &[either]).await?, expected);
        // An unrelated arm makes the whole OR ineligible.
        let mixed = token("blue").or(col("id").eq(lit(1)));
        let mut with_other = expected.clone();
        with_other.push(1);
        with_other.sort_unstable();
        assert_eq!(scanned_ids(&scan, &state, &[mixed]).await?, with_other);
        let green: Vec<_> = expected
            .iter()
            .copied()
            .filter(|i| i % 4 == 2 && *i > 16_500)
            .collect();
        let filter = token("blue")
            .and(token("green"))
            .and(col("id").gt(lit(16_500)));
        assert_eq!(scanned_ids(&scan, &state, &[filter]).await?, green);
    }
    Ok(())
}

#[tokio::test]
async fn combinations_of_tokens_count_each_row_once_without_parquet() -> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::string::has_token::HasToken;

    let mut scan = traces()?;
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let words = ["a", "b", "c", "d"];
    let messages: Vec<_> = (0..16)
        .map(|mask| {
            words
                .iter()
                .enumerate()
                .filter_map(|(i, &word)| (mask & (1 << i) != 0).then_some(word))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    let mut values: Vec<_> = messages.iter().map(|s| Some(s.as_str())).collect();
    values.push(None);
    let (file, _) = trace_file(&scan, &name(1), &values, 0)?;
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![file.clone()],
    )
    .await?;
    put_index(&store, &file, &values).await?;
    let state = context.state();
    let token =
        |s: &str| ScalarUDF::from(HasToken::new()).call(vec![col("trace_id"), lit(s.to_owned())]);
    let mut pairs = vec![];
    for (i, a) in words.iter().enumerate() {
        for b in &words[i + 1..] {
            pairs.push(token(a).and(token(b)));
        }
    }
    let at_least_two = pairs
        .into_iter()
        .reduce(Expr::or)
        .ok_or_else(|| datafusion_common::plan_datafusion_err!("expected word pairs"))?;
    let phrase = |s: &str| {
        ScalarUDF::from(HasToken::phrase()).call(vec![col("trace_id"), lit(s.to_owned())])
    };
    for (filter, expected) in [
        (phrase("a c"), 2),
        (phrase("c a"), 0),
        (phrase("a_a"), 0),
        (phrase("a c").and(token("d")), 1),
        (phrase("a b").or(token("c")), 10),
        (phrase("b c").or(phrase("c d")), 6),
        (at_least_two.clone(), 11),
        (at_least_two.and(!token("a")), 4),
        (token("a").or(token("b")).and(!token("c")), 6),
        ((!token("c")).and(token("a")).and(!token("b")), 2),
        (token("d").and(!(token("a").or(token("b")))), 2),
        (token("a").and(!phrase("a c")), 6),
        (token("a").and(!phrase("c a")), 8),
        (phrase("a c").and(!token("d")), 1),
        (phrase("a c").and(!phrase("c d")), 1),
        (token("d").and(!(phrase("a b").or(token("c")))), 3),
        (token("a").and(!(phrase("a b").and(token("c")))), 6),
    ] {
        let plan = scan
            .create_physical_plan(&state, Some(&vec![]), &[filter], None, None)
            .await?;
        let batches = collect(plan, state.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected
        );
    }
    Ok(())
}

/// Without positions the index only knows which rows may hold a phrase.
#[tokio::test]
async fn an_excluded_phrase_without_positions_is_checked_in_sql() -> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::string::has_token::HasToken;

    let mut scan = traces()?;
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let values = [
        Some("a"),
        Some("a b"),
        Some("b a"),
        Some("b"),
        None,
        Some("a b c"),
        Some("a c b"),
    ];
    let (file, data) = trace_file(&scan, &name(1), &values, 0)?;
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![file.clone()],
    )
    .await?;
    let path = store.resolve_to_absolute_path(file.file_path())?;
    let sidecar = sidecar_path(&path)
        .ok_or_else(|| datafusion_common::plan_datafusion_err!("bad test path"))?;
    let object = crate::utils::immutable_object_meta(path, file.file_size_in_bytes());
    let index = test_index_without_positions(&object, 2, &values);
    store.base.put(&sidecar, index.into()).await?;
    store
        .prefixed
        .put(&Path::from(file.file_path()), data.into())
        .await?;
    let state = context.state();
    let token =
        |s: &str| ScalarUDF::from(HasToken::new()).call(vec![col("trace_id"), lit(s.to_owned())]);
    let phrase = |s: &str| {
        ScalarUDF::from(HasToken::phrase()).call(vec![col("trace_id"), lit(s.to_owned())])
    };
    for (filter, expected) in [
        (token("a").and(!phrase("a b")), vec![0, 2, 6]),
        (token("b").and(!phrase("b a")), vec![1, 3, 5, 6]),
        (token("a").and(!(phrase("a b").or(token("c")))), vec![0, 2]),
        (phrase("a b").and(!token("c")), vec![1]),
    ] {
        assert_eq!(
            scanned_ids(&scan, &state, std::slice::from_ref(&filter)).await?,
            expected,
            "{filter}"
        );
    }
    // The index alone does not answer it.
    store.prefixed.delete(&Path::from(file.file_path())).await?;
    let filter = token("a").and(!phrase("a b"));
    assert!(scanned_ids(&scan, &state, &[filter]).await.is_err());
    Ok(())
}

#[tokio::test]
async fn broad_prefix_and_unproven_string_prefix_keep_sql_semantics() -> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::string::has_token::HasToken;

    let mut scan = traces()?;
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let words: Vec<String> = (0..600).map(|i| format!("event{i}")).collect();
    let mut values: Vec<_> = words.iter().map(|s| Some(s.as_str())).collect();
    values.extend([None, Some("some event0 event1"), Some("different")]);
    let (file, data) = trace_file(&scan, &name(1), &values, 0)?;
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![file.clone()],
    )
    .await?;
    put_index(&store, &file, &values).await?;
    store
        .prefixed
        .put(&Path::from(file.file_path()), data.into())
        .await?;
    let state = context.state();
    let prefix = |s: &str| {
        ScalarUDF::from(HasToken::prefix()).call(vec![col("trace_id"), lit(s.to_owned())])
    };
    let mut expected = (0..600).collect::<Vec<_>>();
    assert_eq!(
        scanned_ids(&scan, &state, &[col("trace_id").like(lit("event%"))]).await?,
        expected
    );
    expected.push(601);
    assert_eq!(
        scanned_ids(&scan, &state, &[prefix("event")]).await?,
        expected
    );
    assert_eq!(
        scanned_ids(&scan, &state, &[!prefix("event")]).await?,
        [602]
    );
    assert_eq!(
        scanned_ids(&scan, &state, &[prefix("event0").and(prefix("event1"))]).await?,
        [601]
    );
    // A matching token anywhere is only a candidate for a value prefix.
    // Never subtract it in a negation or skip the whole-value check.
    let starts = col("trace_id").like(lit("event0%"));
    assert_eq!(
        scanned_ids(&scan, &state, std::slice::from_ref(&starts)).await?,
        [0]
    );
    assert_eq!(
        scanned_ids(&scan, &state, &[prefix("event0").and(!starts)]).await?,
        [601]
    );
    // A verified miss, on the other hand, can avoid Parquet entirely.
    store.prefixed.delete(&Path::from(file.file_path())).await?;
    assert!(
        scanned_ids(&scan, &state, &[col("trace_id").like(lit("doesnotexist%"))])
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn a_missing_conjunct_avoids_even_the_first_terms_postings() -> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::string::has_token::HasToken;

    let mut scan = traces()?;
    let kind = Analyzer::Text;
    scan.index_config = Some(IndexConfig::single(2, kind));
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    // "aaa" sorts first. Distinct tokens keep the first posting page
    // outside the resident tail of the companion.
    let messages: Vec<_> = (0..32768)
        .map(|i| {
            if i % 2 == 0 {
                format!("aaa b{i}")
            } else {
                format!("b{i}")
            }
        })
        .collect();
    let values: Vec<_> = messages.iter().map(|v| Some(v.as_str())).collect();
    let (file, _) = trace_file(&scan, &name(1), &values, 0)?;
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![file.clone()],
    )
    .await?;
    let path = store.resolve_to_absolute_path(file.file_path())?;
    let sidecar = sidecar_path(&path)
        .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing index path"))?;
    let meta = crate::utils::immutable_object_meta(path, file.file_size_in_bytes());
    let mut bytes = test_inverted_index(&meta, 2, kind, &values);
    bytes[4] ^= 1;
    store.base.put(&sidecar, bytes.into()).await?;
    let token =
        |s: &str| ScalarUDF::from(HasToken::new()).call(vec![col("trace_id"), lit(s.to_owned())]);
    let state = context.state();
    // No data object. Either visiting the damaged page or falling back
    // to the data file would fail the query.
    for filter in [
        token("aaa").and(token("absent")),
        token("absent").and(token("aaa")),
    ] {
        assert!(scanned_ids(&scan, &state, &[filter]).await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn distinct_scalar_alternatives_need_only_dictionary_counts() -> Result<()> {
    let mut scan = traces()?;
    let kind = Analyzer::String;
    scan.index_config = Some(IndexConfig::single(2, kind));
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let values = [Some("aa"), None, Some("a"), Some("a"), Some("b")];
    let (file, _) = trace_file(&scan, &name(1), &values, 0)?;
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![file.clone()],
    )
    .await?;
    let path = store.resolve_to_absolute_path(file.file_path())?;
    let sidecar = sidecar_path(&path)
        .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing index path"))?;
    let meta = crate::utils::immutable_object_meta(path, file.file_size_in_bytes());
    store
        .base
        .put(
            &sidecar,
            test_inverted_index(&meta, 2, kind, &values).into(),
        )
        .await?;
    // No Parquet object. Adding the frequency of "a" twice would yield
    // a plausible but incorrect count equal to the physical row count.
    let predicate = col("trace_id").in_list(vec![lit("a"), lit("aa"), lit("z"), lit("a")], false);
    let state = context.state();
    let plan = scan
        .create_physical_plan(&state, Some(&vec![]), &[predicate], None, None)
        .await?;
    let batches = collect(plan, state.task_ctx()).await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    Ok(())
}

#[tokio::test]
async fn mixed_counts_only_open_parquet_for_unresolved_files() -> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::string::has_token::HasToken;

    let mut scan = traces()?.with_streamed_files(false);
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let whole = [Some("red"), Some("blue"), Some("red"), None];
    let text = [Some("red team"), Some("red"), Some("red blue"), None];
    let old = [Some("blue"), Some("red blue"), Some("red"), None];
    let (covered, _) = trace_file(&scan, &name(1), &whole, 0)?;
    let (check, check_bytes) = trace_file(&scan, &name(2), &text, 10)?;
    let (legacy, legacy_bytes) = trace_file(&scan, "old.parquet", &old, 20)?;
    let (missing, missing_bytes) = trace_file(&scan, &name(3), &old, 30)?;
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![
            legacy.clone(),
            covered.clone(),
            missing.clone(),
            check.clone(),
        ],
    )
    .await?;
    put_index(&store, &covered, &whole).await?;
    put_index(&store, &check, &text).await?;
    for (file, bytes) in [(legacy, legacy_bytes), (missing, missing_bytes)] {
        store
            .prefixed
            .put(&Path::from(file.file_path()), bytes.into())
            .await?;
    }
    let state = context.state();
    let token = |word: &str| {
        ScalarUDF::from(HasToken::new()).call(vec![col("trace_id"), lit(word.to_string())])
    };
    let red = token("red");
    let blue = token("blue");
    let count = |filter: Expr, limit| {
        let (scan, state) = (&scan, &state);
        async move {
            let plan = scan
                .create_physical_plan(state, Some(&vec![]), &[filter], limit, None)
                .await?;
            Ok::<_, datafusion::common::DataFusionError>(
                collect(plan, state.task_ctx())
                    .await?
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>(),
            )
        }
    };
    // Neither indexed data file exists. Token counts need no verification.
    assert_eq!(count(red.clone(), None).await?, 9);
    assert_eq!(count(red.clone().or(blue.clone()), None).await?, 12);
    assert_eq!(count(red.clone().and(blue.clone()), None).await?, 3);
    assert_eq!(count(red.clone().and(!blue), None).await?, 6);
    for limit in [1, 5, 7, 10] {
        assert_eq!(count(red.clone(), Some(limit)).await?, 9.min(limit));
    }
    // Equality needs the second file's text, but the first file's
    // whole-token flag still proves its count. Only supply the second.
    store
        .prefixed
        .put(&Path::from(check.file_path()), check_bytes.into())
        .await?;
    assert_eq!(count(col("trace_id").eq(lit("red")), None).await?, 5);
    let choices = col("trace_id").in_list(vec![lit("red"), lit("blue")], false);
    assert_eq!(count(choices, None).await?, 8);
    Ok(())
}

#[tokio::test]
async fn counts_use_only_files_proven_to_pass_every_remaining_filter() -> Result<()> {
    use crate::spec::types::values::Datum;

    let mut scan = traces()?.with_streamed_files(false);
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let values = [Some("red"), None, Some("red"), Some("red")];
    let mut records = vec![];
    for (i, first) in [0, 10, 11].into_iter().enumerate() {
        let (mut file, bytes) = trace_file(&scan, &name(i), &values, first)?;
        if i < 2 {
            let int = |v| Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(v));
            file.lower_bounds.insert(1, int(first));
            file.upper_bounds.insert(1, int(first + 3));
            file.null_value_counts.insert(1, 0);
        }
        records.push((file, bytes));
    }
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        records.iter().map(|(file, _)| file.clone()).collect(),
    )
    .await?;
    for (i, (file, bytes)) in records.iter().enumerate() {
        put_index(&store, file, &values).await?;
        // The first file has no Parquet object. The second proves only
        // the lower bound. The third has no bounds at all.
        if i != 0 {
            store
                .prefixed
                .put(&Path::from(file.file_path()), bytes.clone().into())
                .await?;
        }
    }
    let state = context.state();
    let red = col("trace_id").eq(lit("red"));
    let lo = col("id").gt_eq(lit(0));
    let hi = col("id").lt(lit(13));
    for filters in [
        vec![lo.clone(), red.clone(), hi.clone()],
        vec![red.clone().and(hi.clone().and(lo.clone()))],
        vec![hi.and(red), lo],
    ] {
        let plan = scan
            .create_physical_plan(&state, Some(&vec![]), &filters, None, None)
            .await?;
        let batches = collect(plan, state.task_ctx()).await?;
        // Red rows in [0, 13) have IDs (0, 2, 3), (10, 12), and (11).
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);
    }
    // A condition beyond the proof mask must stay in SQL. This time the
    // upper bound cuts through the first file, so supply its data too.
    let (file, bytes) = &records[0];
    store
        .prefixed
        .put(&Path::from(file.file_path()), bytes.clone().into())
        .await?;
    let mut filters = vec![col("trace_id").eq(lit("red"))];
    filters.extend((0..63).map(|n| col("id").gt_eq(lit(-n))));
    filters.push(col("id").lt(lit(2)));
    let plan = scan
        .create_physical_plan(&state, Some(&vec![]), &filters, None, None)
        .await?;
    let batches = collect(plan, state.task_ctx()).await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    Ok(())
}

fn mesh_session() -> SessionConfig {
    use lakeserve_common_datafusion::session::job::JobService;

    let runner = Box::new(crate::physical_plan::ThreeWorkers);
    SessionConfig::new().with_extension(Arc::new(JobService::new(runner)))
}

#[tokio::test]
async fn mesh_counts_exact_matches_and_marks_required_rows_after_a_limit() -> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::string::has_token::HasToken;

    let mut scan = traces()?.with_streamed_files(false);
    let context = SessionContext::new_with_config(with_metadata_cache(mesh_session()));
    let values = [None, Some(TRACE), Some(OTHER), Some("other"), Some(TRACE)];
    let (file, bytes) = trace_file(&scan, &name(1), &values, 0)?;
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![file.clone()],
    )
    .await?;
    put_index(&store, &file, &values).await?;
    let state = context.state();
    let token = ScalarUDF::from(HasToken::new()).call(vec![col("trace_id"), lit("trace")]);
    // The Parquet object is absent. Even requesting its footer would fail.
    let plan = scan
        .create_physical_plan(
            &state,
            Some(&vec![]),
            std::slice::from_ref(&token),
            None,
            None,
        )
        .await?;
    let rows = collect(plan, state.task_ctx()).await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

    store
        .prefixed
        .put(&Path::from(file.file_path()), bytes.into())
        .await?;
    // Equality needs the punctuation, which the token postings cannot prove.
    let equality = col("trace_id").eq(lit(TRACE));
    let plan = scan
        .create_physical_plan(&state, Some(&vec![]), &[equality], None, None)
        .await?;
    let rows = collect(plan, state.task_ctx()).await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);

    // Only a mandatory selection can replace the worker filter.
    // The coordinator can stop as soon as the limit is satisfied.
    let plan = scan
        .create_physical_plan(&state, Some(&vec![0]), &[token], Some(1), None)
        .await?;
    let mut filter = false;
    let mut selected = vec![];
    plan.apply(|node| {
        filter |= node.is::<FilterExec>();
        if let Some((config, _)) = lakeserve_common_datafusion::scan::parquet_scan(node) {
            for file in config.file_groups.iter().flat_map(FileGroup::iter) {
                if let Some(mask) = file.extensions.get::<ParquetRowSelection>() {
                    assert!(
                        file.extensions
                            .contains::<lakeserve_common_datafusion::scan::RequiredRowSelection>()
                    );
                    selected.push(mask.selection().row_count());
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(!filter);
    assert_eq!(selected, [1]);
    let batches = collect(plan, state.task_ctx()).await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    Ok(())
}

#[tokio::test]
async fn counts_scan_only_the_file_with_position_deletes() -> Result<()> {
    for config in [SessionConfig::new(), mesh_session()] {
        check_count_with_position_deletes(config).await?;
    }
    Ok(())
}

async fn check_count_with_position_deletes(config: SessionConfig) -> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::string::has_token::HasToken;

    let mut scan = traces()?.with_streamed_files(false);
    let context = SessionContext::new_with_config(with_metadata_cache(config));
    let values = [Some("green"), Some("red"), None, Some("red red")];
    let (clean, _) = trace_file(&scan, &name(1), &values, 0)?;
    let (changed, bytes) = trace_file(&scan, &name(2), &values, 10)?;
    let positions = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec![changed.file_path(); 2])),
            Arc::new(Int64Array::from(vec![1, 2])),
        ],
    )?;
    let (mut delete, positions) = parquet("positions.parquet", positions)?;
    delete.content = DataContentType::PositionDeletes;
    delete.referenced_data_file = Some(changed.file_path().to_string());
    let store = commit_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![clean.clone(), changed.clone()],
        vec![delete],
    )
    .await?;
    // No data object for the clean file. In the other file one match
    // and one non-match are deleted, so subtracting two would be wrong.
    put_index(&store, &clean, &values).await?;
    put_index(&store, &changed, &values).await?;
    store
        .prefixed
        .put(&Path::from(changed.file_path()), bytes.into())
        .await?;
    store
        .prefixed
        .put(&Path::from("positions.parquet"), positions.into())
        .await?;
    let state = context.state();
    let red = ScalarUDF::from(HasToken::new()).call(vec![col("trace_id"), lit("red")]);
    for limit in [None, Some(1), Some(3), Some(4)] {
        let plan = scan
            .create_physical_plan(
                &state,
                Some(&vec![]),
                std::slice::from_ref(&red),
                limit,
                None,
            )
            .await?;
        let batches = collect(Arc::clone(&plan), state.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            limit.unwrap_or(3).min(3)
        );
        if limit.is_none() {
            let mut counted = vec![];
            plan.apply(|node| {
                if let Some(count) = node
                    .metrics()
                    .and_then(|m| m.sum_by_name("equality_index_files_counted"))
                {
                    counted.push(count.as_usize());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert_eq!(counted, [1]);
        }
    }
    Ok(())
}

#[tokio::test]
async fn unindexed_file_preserves_exact_sql_predicate_and_count() -> Result<()> {
    let mut scan = traces()?;
    let kind = Analyzer::String;
    scan.index_config = Some(IndexConfig::single(2, kind));
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let values = [Some("aa"), None, Some("a"), Some("a")];
    let (file, data) = trace_file(&scan, &name(1), &values, 0)?;
    let (old, old_data) = trace_file(&scan, "old.parquet", &values, 10)?;
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![file.clone(), old],
    )
    .await?;
    store
        .prefixed
        .put(&Path::from(file.file_path()), data.into())
        .await?;
    store
        .prefixed
        .put(&Path::from("old.parquet"), old_data.into())
        .await?;
    let path = store.resolve_to_absolute_path(file.file_path())?;
    let sidecar = sidecar_path(&path)
        .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing index path"))?;
    let meta = crate::utils::immutable_object_meta(path, file.file_size_in_bytes());
    store
        .base
        .put(
            &sidecar,
            test_inverted_index(&meta, 2, kind, &values).into(),
        )
        .await?;
    let state = context.state();
    let filter = col("trace_id").eq(lit("a"));
    assert_eq!(
        scanned_ids(&scan, &state, std::slice::from_ref(&filter)).await?,
        [2, 3, 12, 13]
    );
    let plan = scan
        .create_physical_plan(&state, Some(&vec![]), &[filter], None, None)
        .await?;
    assert_eq!(
        collect(plan, state.task_ctx())
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        4
    );
    Ok(())
}

#[tokio::test]
async fn cold_planning_needs_an_exact_conjunct_and_a_bounded_file_list() -> Result<()> {
    use super::super::listed::files_fit_one_wave;

    let mut scan = traces()?;
    let context = SessionContext::new_with_config(with_metadata_cache(SessionConfig::new()));
    let values = [Some("x"), Some("y")];
    let (a, _) = trace_file(&scan, &name(1), &values, 0)?;
    let (b, _) = trace_file(&scan, &name(2), &values, 2)?;
    let store = commit_data_files(
        &mut scan,
        &context,
        PartitionSpec::unpartitioned_spec(),
        vec![a, b],
    )
    .await?;
    let cache = scan.metadata_cache(&context.state())?;
    let files = scan.load_snapshot_files(&cache, &store).await?;
    assert!(!files_fit_one_wave(&files, 1));
    assert!(files_fit_one_wave(&files, 2));

    let eq = col("trace_id").eq(lit("x"));
    let other = col("id").gt(lit(3));
    scan.index_config = None;
    assert!(!scan.has_exact_lookup(std::slice::from_ref(&eq)));
    scan.index_config = Some(IndexConfig::single(2, Analyzer::String));
    assert!(!scan.has_exact_lookup(&[]));
    assert!(scan.has_exact_lookup(&[other.clone().and(eq.clone())]));
    assert!(scan.has_exact_lookup(&[eq.clone().or(col("trace_id").eq(lit("y")))]));
    assert!(!scan.has_exact_lookup(&[eq.or(other)]));
    let many = (0..17).map(|n| lit(n.to_string())).collect();
    assert!(!scan.has_exact_lookup(&[col("trace_id").in_list(many, false)]));
    Ok(())
}
