//! The physical plan of `rewrite_data_files`: the scan of its file groups under the table's
//! writer, and the commit that replaces the files the scan read.

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use lakeserve_data_source::options::ResolveOptions;
use lakeserve_physical_plan::repartition::ExplicitRepartitionExec;
use lakeserve_source::datasource::PhysicalSinkMode;

use crate::cache::IcebergMetadataCache;
use crate::datasource::scan::IcebergFileScanTask;
use crate::io::StoreContext;
use crate::lake_source::{IcebergLakeSource, split_iceberg_write_options_and_table_properties};
use crate::operations::SnapshotUpdateKind;
use crate::options::r#gen::IcebergWriteOptions;
use crate::physical_plan::commit::validation::{CommitValidation, ConflictFilter};
use crate::physical_plan::write_distribution::{project_write_input, sorted_in_parallel};
use crate::physical_plan::write_requirements::{
    WriteCommand, WriteDistribution, partition_value_column, table_write_requirements,
};
use crate::physical_plan::{
    IcebergCommitExec, IcebergWriteContext, IcebergWriterExec, IcebergWriterExecOptions,
    prepare_iceberg_write_context,
};
use crate::procedure::RewriteDataFilesNode;
use crate::spec::{FormatVersion, SortOrder, TableRequirement, Transform};
use crate::table::Table;
use crate::table::files::balance_by_size;
use crate::table::metadata_loader::metadata_location_to_object_path_string;
use crate::utils::get_object_store_from_session;

/// The most bytes a batch of the rewrite's rows holds: rows of strings of tens of kilobytes come
/// in batches of fewer rows than the session's batch size, so that what the scan, the exchange,
/// the sort and the writers each hold in flight is bounded by bytes rather than by rows.
const BATCH_BYTES: u64 = 4 << 20;
/// The fewest rows in a batch of the rewrite's rows, however wide.
const MIN_BATCH_ROWS: usize = 64;
/// The files, the largest the rewrite reads, whose footers tell how wide its rows are.
const WIDTH_SAMPLE_FILES: usize = 8;

pub(crate) async fn plan_rewrite_data_files(
    session: &dyn Session,
    node: &RewriteDataFilesNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let write = node.write();
    let table_url = IcebergLakeSource::parse_table_url(vec![write.path.clone()]).await?;
    let table = Table::load_with_metadata_location(
        session.runtime_env().as_ref(),
        IcebergMetadataCache::of(session.config())?.as_ref(),
        table_url.clone(),
        Some(metadata_location_to_object_path_string(
            &write.metadata_location,
        )?),
    )
    .await?;
    let metadata = table.metadata();
    let partition_columns = IcebergLakeSource::partition_columns_from_metadata(&table)?;
    let (clean_options, table_properties) =
        split_iceberg_write_options_and_table_properties(write.options.clone())?;
    let variant_presence =
        IcebergWriterExecOptions::variant_shredding_option_presence(&clean_options);
    let mut options = IcebergWriterExecOptions::for_session(
        session,
        IcebergWriteOptions::resolve(session, clean_options)?,
        variant_presence,
    );
    options.table_properties = table_properties;
    options.lakehouse_table = write.lakehouse_table.clone();
    options.target_file_size_bytes = Some(write.target_file_size);
    options.rewrite_lineage = metadata.format_version == FormatVersion::V3;
    let width = row_width(session, &table_url, node.groups()).await;
    options.batch_rows = width.and_then(|width| batch_rows(session, width));
    options.share_memory_with_input = true;
    options.max_rows = Some(
        node.groups()
            .iter()
            .flatten()
            .map(|task| task.data_file.record_count)
            .sum(),
    );

    let scan = node.scan();
    let mut write_context = prepare_iceberg_write_context(
        &table_url,
        Some(metadata),
        &options,
        &partition_columns,
        &PhysicalSinkMode::Append,
        scan.schema().as_ref(),
    )?;
    if let Some(uuid) = metadata.table_uuid {
        write_context
            .requirements
            .push(TableRequirement::UuidMatch { uuid });
    }
    options.requirements = match &write.sort_order {
        Some(order) => {
            // An order the table does not have still sorts the rows; the files then name no
            // sort order.
            let mut layout = write_context.clone();
            layout.sort_order = SortOrder {
                order_id: if order.order_id == 0 {
                    i64::MAX
                } else {
                    order.order_id
                },
                fields: order.fields.clone(),
            };
            write_context.sort_order = if order.order_id == 0 {
                SortOrder::unsorted_order()
            } else {
                order.clone()
            };
            table_write_requirements(WriteCommand::Insert, &layout, &options)?
        }
        None => table_write_requirements(WriteCommand::Insert, &write_context, &options)?,
    };
    // A sorted rewrite of one partition is split between sorts that each read a share of its
    // files. Each sort feeds a writer of its own when the rewrite is large enough to keep every
    // file at twice the size below which files are rewritten and at an eighth of the target, since
    // one writer encodes some 50 MB/s of wide rows; otherwise the sorts are merged in order for
    // one writer.
    let sorted = sorters(session, node.groups(), width)
        .filter(|_| !options.requirements.ordering.is_empty());
    let writers = sorted.map(|sorters| {
        let bytes = node
            .groups()
            .iter()
            .flatten()
            .map(|task| task.data_file.file_size_in_bytes)
            .sum::<u64>();
        let per_writer = write
            .min_file_size
            .saturating_mul(2)
            .max(write.target_file_size / 8)
            .max(1);
        usize::try_from(bytes / per_writer)
            .unwrap_or(usize::MAX)
            .clamp(1, sorters.min(write.max_writers))
    });
    let groups = match (sorted, writers) {
        (Some(sorters), Some(writers)) => balance_by_size(
            node.groups().iter().flatten().cloned().collect(),
            if writers > 1 { writers } else { sorters },
            |task| task.data_file.file_size_in_bytes,
        ),
        _ => node.groups().to_vec(),
    };
    let group_count = groups.len();
    let input = scan.scan_rewrite(session, groups).await?;
    // Each writer writes the groups its partition of the scan reads.
    let merged = writers == Some(1);
    options.requirements.distribution = if merged {
        WriteDistribution::Single
    } else {
        WriteDistribution::Unspecified
    };
    let input = project_write_input(input, &write_context, &options.requirements)?;
    let input = match writers {
        Some(1) => input,
        Some(writers) => Arc::new(ExplicitRepartitionExec::new(
            input,
            Partitioning::UnknownPartitioning(writers),
        )),
        None => on_writers(input, group_count, &write_context)?,
    };
    let writer = IcebergWriterExec::new(
        input,
        table_url.clone(),
        partition_columns,
        PhysicalSinkMode::Append,
        true,
        options,
        write_context,
    )?;
    let writer = match sorted {
        Some(sorters) if merged => sorted_in_parallel(writer, sorters)?,
        _ => writer,
    };
    Ok(Arc::new(
        IcebergCommitExec::new(
            Arc::new(writer),
            table_url,
            write.lakehouse_table.clone(),
            SnapshotUpdateKind::RewriteDataFiles,
        )
        .with_snapshot_id(write.snapshot_id)
        .with_expected_snapshot_id(Some(Some(write.starting_snapshot_id)))
        .with_validation(Some(CommitValidation {
            starting_snapshot_id: Some(write.starting_snapshot_id),
            isolation_level: None,
            filter: ConflictFilter::always_true(),
            removes_matching_files: false,
        }))
        .with_removed_data_file_paths(write.removed_data_file_paths.clone())
        .with_remove_dangling_deletes(write.remove_dangling_deletes),
    ))
}

/// How many sorts the rows of the rewrite are split between, when the rewrite reads the files of
/// one table partition: as many as the session runs partitions at once, but no more than the
/// files. `None` when its files are of several partitions, when one sort is enough, or when the
/// rows take more than a quarter of a memory pool of known size decoded: `width` bytes each, as
/// the footers record them, or else [`DECODED_BYTES_PER_STORED_BYTE`] for each byte stored.
///
/// The files of one table partition went to one writer, so that they are merged rather than
/// written again as files as small as before. A sort under that one writer held every row of the
/// rewrite, sorted them on one core and spilled them to disk: an L0 merge of 5 GB of wide rows
/// took four minutes that way. Split between sorts that each read a share of the files, the rows
/// are sorted on every core, each sort holding a share of them, and reach either one writer
/// through a merge in order or a few writers by ranges of the sort order.
fn sorters(
    session: &dyn Session,
    groups: &[Vec<IcebergFileScanTask>],
    width: Option<u64>,
) -> Option<usize> {
    let mut tasks = groups.iter().flatten();
    let first = tasks.next()?;
    let one_partition = tasks.all(|task| {
        task.data_file.partition_spec_id == first.data_file.partition_spec_id
            && task.data_file.partition == first.data_file.partition
    });
    let files = groups.iter().map(Vec::len).sum::<usize>();
    let decoded = match width {
        Some(width) => groups
            .iter()
            .flatten()
            .map(|task| task.data_file.record_count)
            .sum::<u64>()
            .saturating_mul(width),
        None => groups
            .iter()
            .flatten()
            .map(|task| task.data_file.file_size_in_bytes)
            .sum::<u64>()
            .saturating_mul(DECODED_BYTES_PER_STORED_BYTE),
    };
    let decoded = usize::try_from(decoded).unwrap_or(usize::MAX);
    #[expect(
        clippy::disallowed_methods,
        reason = "sorts that must spill to fit the pool are not split"
    )]
    let fits = match session.runtime_env().memory_pool.memory_limit() {
        MemoryLimit::Finite(bytes) => decoded <= bytes / 4,
        MemoryLimit::Infinite | MemoryLimit::Unknown => true,
    };
    let sorters = session.config().target_partitions().min(files);
    (one_partition && fits && sorters > 1).then_some(sorters)
}

/// What the rows of a stored byte take decoded, when no footer tells, as the sorts of a rewrite
/// hold them.
/// Several sorts that spill do not hand memory to each other: once the query holds more than its
/// share, a sort that has spilled all it held is refused the next batch, and the query fails. One
/// sort that spills is given its next batch, so a rewrite whose rows do not fit is sorted by one.
const DECODED_BYTES_PER_STORED_BYTE: u64 = 8;

/// The rows of a batch of the rewrite's rows, of `width` bytes each, that hold about
/// [`BATCH_BYTES`], if fewer than the session's batch size.
fn batch_rows(session: &dyn Session, width: u64) -> Option<usize> {
    let batch_rows = usize::try_from(BATCH_BYTES / width.max(1))
        .unwrap_or(usize::MAX)
        .max(MIN_BATCH_ROWS);
    (batch_rows < session.config().batch_size()).then_some(batch_rows)
}

/// The bytes of a row of the rewrite: what the row groups of the largest files the rewrite reads
/// hold uncompressed, as their footers record it, for each of their rows. The manifests record
/// only compressed sizes, which say little about strings that compress well. A footer that cannot
/// be read leaves its file out.
async fn row_width(
    session: &dyn Session,
    table_url: &url::Url,
    groups: &[Vec<IcebergFileScanTask>],
) -> Option<u64> {
    let store = get_object_store_from_session(session, table_url).ok()?;
    let store = StoreContext::new(store, table_url).ok()?;
    let mut files: Vec<_> = groups
        .iter()
        .flatten()
        .map(|task| &task.data_file)
        .collect();
    files.sort_by_key(|file| std::cmp::Reverse(file.file_size_in_bytes));
    let (mut bytes, mut rows) = (0u64, 0u64);
    for file in files.into_iter().take(WIDTH_SAMPLE_FILES) {
        match row_group_sizes(&store, &file.file_path, file.file_size_in_bytes).await {
            Ok((file_bytes, file_rows)) => {
                bytes += file_bytes;
                rows += file_rows;
            }
            Err(error) => log::debug!("cannot read the footer of {}: {error}", file.file_path),
        }
    }
    Some(bytes.checked_div(rows)?.max(1))
}

/// The uncompressed bytes and the rows of the row groups of the Parquet file at `path`, of
/// `size` bytes, as its footer records them.
async fn row_group_sizes(store: &StoreContext, path: &str, size: u64) -> Result<(u64, u64)> {
    use object_store::ObjectStoreExt;
    use parquet::file::FOOTER_SIZE;
    use parquet::file::metadata::{FooterTail, ParquetMetaDataReader};
    let (store, path) = store.resolve(path)?;
    let footer = FOOTER_SIZE as u64;
    let tail = store
        .get_range(&path, size.saturating_sub(footer)..size)
        .await
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
    let length = FooterTail::try_from(tail.as_ref())?.metadata_length() as u64;
    let start = size.saturating_sub(footer + length);
    let metadata = store
        .get_range(&path, start..size - footer)
        .await
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
    let metadata = ParquetMetaDataReader::decode_metadata(&metadata)?;
    Ok(metadata
        .row_groups()
        .iter()
        .fold((0, 0), |(bytes, rows), group| {
            (
                bytes + group.total_byte_size().max(0) as u64,
                rows + group.num_rows().max(0) as u64,
            )
        }))
}

/// `input`, the scan of the file groups with the partition values of its rows, on `writers`
/// writers. The optimizer may spread the rows of a scan partition over every core, as it does to
/// compute a partition transform such as `days(at)`, and each core would then write a file of
/// every table partition it saw: the small files of a partition would be written again rather
/// than merged. So the rows of each table partition are sent to one writer, and the rows of an
/// unpartitioned table are gathered back onto the writers.
fn on_writers(
    input: Arc<dyn ExecutionPlan>,
    writers: usize,
    context: &IcebergWriteContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let writers = writers.max(1);
    let schema = input.schema();
    let values = context
        .writer_partition_spec
        .iter()
        .flat_map(|spec| spec.fields())
        .enumerate()
        .filter(|(_, field)| field.transform != Transform::Void)
        .map(|(index, _)| {
            let column = Column::new_with_schema(&partition_value_column(index), &schema)?;
            Ok(Arc::new(column) as Arc<dyn PhysicalExpr>)
        })
        .collect::<Result<Vec<_>>>()?;
    let partitioning = if writers > 1 && !values.is_empty() {
        Partitioning::Hash(values, writers)
    } else {
        Partitioning::UnknownPartitioning(writers)
    };
    Ok(Arc::new(ExplicitRepartitionExec::new(input, partitioning)))
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionConfig;

    use super::sorters;
    use crate::datasource::scan::IcebergFileScanTask;
    use crate::spec::DataFile;
    use crate::spec::delete_index::MatchedDeletes;

    fn files(count: usize, bytes: u64) -> Vec<Vec<IcebergFileScanTask>> {
        let task = |index: usize| {
            let file: DataFile = serde_json::from_value(serde_json::json!({
                "content": "DATA", "file_path": format!("s3://b/t/{index}.parquet"),
                "file_format": "PARQUET", "partition": [], "record_count": 1,
                "file_size_in_bytes": bytes, "partition_spec_id": 0
            }))
            .expect("data file");
            IcebergFileScanTask {
                data_file: Arc::new(file),
                data_sequence_number: 1,
                deletes: MatchedDeletes::default(),
                residual: vec![],
                change: None,
            }
        };
        vec![(0..count).map(task).collect()]
    }

    #[test]
    fn rows_that_fit_a_quarter_of_the_pool_are_split_between_sorts() {
        const MIB: u64 = 1 << 20;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(4096 << 20, 1.0)
            .build_arc()
            .expect("runtime");
        let session = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(8))
            .with_runtime_env(runtime)
            .build();
        assert_eq!(sorters(&session, &files(64, 2 * MIB), None), Some(8));
        assert_eq!(sorters(&session, &files(3, 2 * MIB), None), Some(3));
        assert_eq!(sorters(&session, &files(64, 2 * MIB + 1), None), None);
        assert_eq!(sorters(&session, &files(1, MIB), None), None);
        // Rows whose footers say they take more decoded than the stored bytes suggest.
        assert_eq!(sorters(&session, &files(64, MIB), Some(16 * MIB)), Some(8));
        assert_eq!(sorters(&session, &files(64, MIB), Some(16 * MIB + 1)), None);
        let unlimited = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(8))
            .build();
        assert_eq!(sorters(&unlimited, &files(64, 1024 * MIB), None), Some(8));
    }
}
