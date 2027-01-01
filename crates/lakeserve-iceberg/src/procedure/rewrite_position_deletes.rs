//! `rewrite_position_delete_files`: replaces the position delete files of the current snapshot
//! with few files of the size that the table asks for, as Iceberg's Spark procedure does.
//!
//! Every read of a data file opens the delete files that may name it, so that many small ones
//! slow every query until they are rewritten. The files are selected and grouped by partition as
//! those of `rewrite_data_files` are. Deletes from data files that are gone are left out. From
//! format version 3 on a table has at most one deletion vector for each data file, which needs no
//! rewrite: there only the Parquet files that the table had before its upgrade are replaced, by
//! deletion vectors.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
use datafusion::catalog::Session;
use datafusion::common::{
    DataFusionError, Result, exec_err, not_impl_err, plan_datafusion_err, plan_err,
};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use educe::Educe;
use futures::{StreamExt, TryStreamExt, stream};
use lakeserve_common_datafusion::catalog::PublishDeadline;
use lakeserve_source::datasource::SourceInfo;
use lakeserve_source::lakeprocedure::{LakeProcedureInvocation, LakeProcedurePredicate};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use url::Url;

use super::arguments::optional_string_map;
use super::file_groups::{FileSizes, RewriteInput, RewriteOptionMap, rewrite_groups};
use super::rewrite_data_files::selection_filters;
use super::snapshot::{PreparedSnapshotOperation, commit_prepared_operation, replace_delete_files};
use super::table::{ProcedureTable, load_current_metadata};
use crate::datasource::predicate::Predicate;
use crate::io::StoreContext;
use crate::io::delete_files::read_position_deletes;
use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table};
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::physical_plan::position_delete_writer::{DeletedRows, write_deleted_rows};
use crate::physical_plan::writer_options::IcebergWriterExecOptions;
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, Literal, ManifestContentType,
    PartitionKey, PartitionKeys, TableMetadata,
};
use crate::table::files::collect_live_entries;
use crate::utils::external_error;

/// How many manifests, and how many delete files, are read at once.
const READ_CONCURRENCY: usize = 16;

/// How often the files are selected and rewritten again because another commit replaced some of
/// them meanwhile.
const MAX_ATTEMPTS: usize = 3;

/// The partitions whose delete files to rewrite.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe, Serialize, Deserialize)]
#[educe(PartialOrd)]
pub(crate) struct RewritePositionDeletesPlan {
    /// The call's `where`, which selects partitions.
    #[educe(PartialOrd(ignore))]
    predicate: Option<Predicate>,
}

pub(super) async fn plan(
    session: &dyn Session,
    info: SourceInfo,
    predicates: &[LakeProcedurePredicate],
) -> Result<RewritePositionDeletesPlan> {
    let filters = selection_filters(predicates)?;
    if filters.is_empty() {
        return Ok(RewritePositionDeletesPlan { predicate: None });
    }
    let (table, _) = load_iceberg_read_table(session, info, IcebergReadPurpose::DataScan).await?;
    let schema = (table.metadata().current_schema())
        .ok_or_else(|| plan_datafusion_err!("Iceberg table metadata has no current schema"))?;
    let predicate = Predicate::conjunction(schema, &filters);
    if !predicate.supported() {
        return plan_err!(
            "rewrite_position_delete_files cannot translate its where expression to an Iceberg \
             predicate"
        );
    }
    Ok(RewritePositionDeletesPlan {
        predicate: Some(predicate),
    })
}

/// A live position delete file in Parquet.
struct DeleteFile {
    file: DataFile,
    sequence_number: i64,
    partition: PartitionKey,
}

impl RewriteInput for DeleteFile {
    fn path(&self) -> &str {
        &self.file.file_path
    }

    fn size(&self) -> u64 {
        self.file.file_size_in_bytes
    }

    fn partition(&self) -> PartitionKey {
        self.partition.clone()
    }
}

/// A live data file that deletes name.
struct DataFileOfDeletes {
    sequence_number: i64,
    partition_spec_id: i32,
    partition: Vec<Option<Literal>>,
}

/// Delete files and those that replace them.
struct Rewrite {
    replaced: Vec<DataFile>,
    added: Vec<DataFile>,
    /// The data sequence number of the newest delete file replaced.
    sequence_number: i64,
}

/// What the procedure returns.
#[derive(Clone, Copy, Default)]
struct Counts {
    rewritten_files: usize,
    added_files: usize,
    rewritten_bytes: u64,
    added_bytes: u64,
}

impl Counts {
    fn of(rewrite: &Rewrite) -> Self {
        // A deletion vector is the part of its file that holds it.
        let size = |file: &DataFile| {
            (file.content_size_in_bytes)
                .and_then(|size| u64::try_from(size).ok())
                .unwrap_or(file.file_size_in_bytes)
        };
        Self {
            rewritten_files: rewrite.replaced.len(),
            added_files: rewrite.added.len(),
            rewritten_bytes: rewrite.replaced.iter().map(size).sum(),
            added_bytes: rewrite.added.iter().map(size).sum(),
        }
    }

    fn output(self, invocation: &LakeProcedureInvocation) -> Result<RecordBatch> {
        let int = |count: usize| {
            let count = i32::try_from(count).unwrap_or(i32::MAX);
            Arc::new(Int32Array::from(vec![count])) as ArrayRef
        };
        let long = |bytes: u64| {
            let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
            Arc::new(Int64Array::from(vec![bytes])) as ArrayRef
        };
        Ok(RecordBatch::try_new(
            invocation.procedure.schema(),
            vec![
                int(self.rewritten_files),
                int(self.added_files),
                long(self.rewritten_bytes),
                long(self.added_bytes),
            ],
        )?)
    }
}

pub(crate) async fn execute(
    ctx: &TaskContext,
    table: &ProcedureTable,
    plan: &RewritePositionDeletesPlan,
    invocation: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    let options = RewriteOptionMap::new(
        "rewrite_position_delete_files",
        optional_string_map(invocation, "options")?.unwrap_or_default(),
        &[],
    )?;
    let table_url = table.table_url().await?;
    let store = (ctx.runtime_env().object_store_registry)
        .get_store(&table_url)
        .map_err(external_error)?;
    let store = StoreContext::new(store, &table_url)?;
    for _ in 0..MAX_ATTEMPTS {
        let metadata = load_current_metadata(
            ctx,
            &table_url,
            &table.table_properties,
            table.lakehouse_table(),
        )
        .await?;
        let target =
            IcebergWriterExecOptions::default().delete_target_file_size(&metadata.properties)?;
        let rewriter = Rewriter {
            ctx,
            store: &store,
            table_url: &table_url,
            metadata: &metadata,
            sizes: FileSizes::new(&options, target)?,
            predicate: plan.predicate.as_ref(),
        };
        let deadline = PublishDeadline::start();
        let Some((rewrite, uploads)) = rewriter.rewrite().await? else {
            return Counts::default().output(invocation);
        };
        let committed = commit_prepared_operation(
            ctx,
            &table_url,
            &table.table_properties,
            table.lakehouse_table(),
            false,
            metadata.table_uuid,
            (deadline, uploads),
            |current| rewrite.prepare(&store, &table_url, &metadata, current),
        )
        .await?;
        if committed.output {
            return Counts::of(&rewrite).output(invocation);
        }
    }
    exec_err!(
        "Cannot commit rewrite_position_delete_files: other commits kept replacing the delete \
         files that it rewrites"
    )
}

/// One pass over the delete files of a table version.
struct Rewriter<'a> {
    ctx: &'a TaskContext,
    store: &'a StoreContext,
    table_url: &'a Url,
    metadata: &'a TableMetadata,
    sizes: FileSizes,
    predicate: Option<&'a Predicate>,
}

impl Rewriter<'_> {
    /// Writes the files that replace the selected ones, if there are any. The files written are
    /// deleted again with what is returned beside them, unless it is handed on.
    async fn rewrite(&self) -> Result<Option<(Rewrite, UncommittedFiles)>> {
        if self.metadata.current_snapshot().is_none() {
            return Ok(None);
        }
        let (files, vectors) = self.delete_files().await?;
        let groups = self.select(files)?;
        if groups.is_empty() {
            return Ok(None);
        }
        let memory = MemoryConsumer::new("IcebergPositionDeletes").register(self.ctx.memory_pool());
        let deletes = self.read(&groups, &memory).await?;
        let named = (deletes.iter().flatten())
            .flat_map(|(_, rows)| rows.keys())
            .filter(|path| !vectors.contains(*path))
            .map(String::as_str)
            .collect::<HashSet<_>>();
        let data_files = self.data_files(&named).await?;
        let target = self.sizes.target_file_size;
        let writes = (deletes.into_iter())
            .map(|group| deleted_rows(group, &data_files))
            .map(|rows| write_deleted_rows(self.ctx, self.metadata, self.table_url, rows, target))
            .collect::<Vec<_>>();
        let mut writes = stream::iter(writes).buffered(self.sizes.max_concurrent_file_groups);
        let (mut added, mut uploads) = (vec![], UncommittedFiles::default());
        while let Some((files, written)) = writes.try_next().await? {
            added.extend(files);
            uploads.append(written);
        }
        let replaced = groups.into_iter().flatten().collect::<Vec<_>>();
        let sequence_number = replaced.iter().map(|delete| delete.sequence_number).max();
        let rewrite = Rewrite {
            sequence_number: sequence_number.unwrap_or_default(),
            replaced: replaced.into_iter().map(|delete| delete.file).collect(),
            added,
        };
        Ok(Some((rewrite, uploads)))
    }

    /// The live position delete files in the partitions that the call names, and the data files
    /// that have a deletion vector.
    async fn delete_files(&self) -> Result<(Vec<DeleteFile>, HashSet<String>)> {
        let specs = &self.metadata.partition_specs;
        let keys = PartitionKeys::new(specs, &self.metadata.schemas);
        let selected = |file: &DataFile| match self.predicate {
            None => true,
            Some(predicate) => (specs.iter())
                .find(|spec| spec.spec_id() == file.partition_spec_id)
                .is_none_or(|spec| predicate.partition(spec, &file.partition).may_match()),
        };
        let files = collect_live_entries(
            self.store,
            self.metadata,
            Some(ManifestContentType::Deletes),
            READ_CONCURRENCY,
            |entry| {
                let file = entry.data_file;
                let position_deletes = file.content == DataContentType::PositionDeletes;
                Ok(
                    (position_deletes && (file.is_deletion_vector() || selected(&file))).then(
                        || DeleteFile {
                            sequence_number: entry.sequence_number.unwrap_or(0),
                            partition: keys.of(&file),
                            file,
                        },
                    ),
                )
            },
        )
        .await?;
        let (vectors, files) =
            (files.into_iter()).partition::<Vec<_>, _>(|delete| delete.file.is_deletion_vector());
        let vectors = (vectors.into_iter())
            .filter_map(|vector| vector.file.referenced_data_file)
            .collect();
        Ok((files, vectors))
    }

    /// The groups of `files` to rewrite.
    fn select(&self, files: Vec<DeleteFile>) -> Result<Vec<Vec<DeleteFile>>> {
        let sizes = &self.sizes;
        let worthwhile =
            |group: &[DeleteFile]| sizes.selects_group(group.iter().map(RewriteInput::size));
        let groups = if self.metadata.format_version >= FormatVersion::V3 {
            // A reader of a data file with a deletion vector ignores all other position deletes
            // of it, so that the vectors must hold those of every file of the partition.
            let mut groups = rewrite_groups(files, u64::MAX);
            groups.retain(|group| {
                let candidates = (group.iter().map(RewriteInput::size))
                    .filter(|size| sizes.selects(*size))
                    .collect::<Vec<_>>();
                !candidates.is_empty() && sizes.selects_group(candidates.into_iter())
            });
            groups
        } else {
            let candidates = (files.into_iter())
                .filter(|delete| sizes.selects(delete.size()))
                .collect();
            let mut groups = rewrite_groups(candidates, sizes.max_file_group_size);
            groups.retain(|group| worthwhile(group));
            groups
        };
        let parquet = |delete: &DeleteFile| delete.file.file_format == DataFileFormat::Parquet;
        if !groups.iter().flatten().all(parquet) {
            return not_impl_err!(
                "rewrite_position_delete_files supports only Parquet delete files"
            );
        }
        Ok(groups)
    }

    /// The positions that each file of `groups` deletes, by data file, beside the file's data
    /// sequence number.
    async fn read(
        &self,
        groups: &[Vec<DeleteFile>],
        memory: &MemoryReservation,
    ) -> Result<Vec<Vec<DeletesOfFile>>> {
        let read = async |group: usize, delete: &DeleteFile| {
            let rows = read_position_deletes(self.store, delete.path(), delete.size()).await?;
            Ok::<_, DataFusionError>((group, (delete.sequence_number, rows)))
        };
        let reads = (groups.iter().enumerate())
            .flat_map(|(group, files)| files.iter().map(move |delete| (group, delete)))
            .map(|(group, delete)| read(group, delete))
            .collect::<Vec<_>>();
        let mut reads = stream::iter(reads).buffered(READ_CONCURRENCY);
        let mut deletes = (groups.iter())
            .map(|files| Vec::with_capacity(files.len()))
            .collect::<Vec<_>>();
        while let Some((group, rows)) = reads.try_next().await? {
            // Twice what they take, for the union of the files of a group.
            let bytes = (rows.1.iter())
                .map(|(path, positions)| path.capacity() + 2 * positions.serialized_size())
                .sum();
            memory.try_grow(bytes)?;
            deletes[group].push(rows);
        }
        Ok(deletes)
    }

    /// The live data files whose paths are in `named`.
    async fn data_files(
        &self,
        named: &HashSet<&str>,
    ) -> Result<HashMap<String, DataFileOfDeletes>> {
        let files = collect_live_entries(
            self.store,
            self.metadata,
            Some(ManifestContentType::Data),
            READ_CONCURRENCY,
            |entry| {
                let file = entry.data_file;
                Ok(named.contains(file.file_path.as_str()).then(|| {
                    let data_file = DataFileOfDeletes {
                        sequence_number: entry.sequence_number.unwrap_or(0),
                        partition_spec_id: file.partition_spec_id,
                        partition: file.partition,
                    };
                    (file.file_path, data_file)
                }))
            },
        )
        .await?;
        Ok(files.into_iter().collect())
    }
}

/// The data sequence number of a delete file, and the positions that it deletes by data file.
type DeletesOfFile = (i64, HashMap<String, RoaringTreemap>);

/// The rows that the delete files of `group` remove from those of `data_files` that are as old as
/// them: a delete applies to no newer file.
fn deleted_rows(
    group: Vec<DeletesOfFile>,
    data_files: &HashMap<String, DataFileOfDeletes>,
) -> Vec<DeletedRows> {
    let mut deleted = BTreeMap::<String, DeletedRows>::new();
    for (sequence_number, rows) in group {
        for (path, positions) in rows {
            let Some(data_file) = (data_files.get(&path))
                .filter(|data_file| data_file.sequence_number <= sequence_number)
            else {
                continue;
            };
            match deleted.get_mut(&path) {
                Some(rows) => rows.positions |= positions,
                None => {
                    let rows = DeletedRows {
                        data_file: path.clone(),
                        partition_spec_id: data_file.partition_spec_id,
                        partition: data_file.partition.clone(),
                        positions,
                    };
                    deleted.insert(path, rows);
                }
            }
        }
    }
    deleted.into_values().collect()
}

impl Rewrite {
    /// The snapshot that replaces the files in the version `current` of the table, or none with
    /// the output `false` if the files no longer are what the table had at `base`.
    async fn prepare(
        &self,
        store: &StoreContext,
        table_url: &Url,
        base: &TableMetadata,
        current: TableMetadata,
    ) -> Result<PreparedSnapshotOperation<bool>> {
        let applies = current.format_version == base.format_version
            && (current.current_snapshot_id == base.current_snapshot_id
                || self.applies_to(store, &current).await?);
        if !applies {
            return Ok(PreparedSnapshotOperation {
                requirements: vec![],
                updates: vec![],
                staged: Default::default(),
                manifests: vec![],
                output: false,
                changed: false,
            });
        }
        let files = (self.added.clone(), self.replaced.clone());
        replace_delete_files(
            store,
            table_url,
            &current,
            files,
            self.sequence_number,
            true,
        )
        .await
    }

    /// Whether the delete files replaced are all live in `metadata` still, and no data file got a
    /// deletion vector that one of the added ones would replace.
    async fn applies_to(&self, store: &StoreContext, metadata: &TableMetadata) -> Result<bool> {
        let replaced = (self.replaced.iter())
            .map(|file| file.file_path.as_str())
            .collect::<HashSet<_>>();
        let vectors = (self.added.iter())
            .filter(|file| file.is_deletion_vector())
            .filter_map(|file| file.referenced_data_file.as_deref())
            .collect::<HashSet<_>>();
        let found = collect_live_entries(
            store,
            metadata,
            Some(ManifestContentType::Deletes),
            READ_CONCURRENCY,
            |entry| {
                let file = &entry.data_file;
                let vector_of = |path: &String| vectors.contains(path.as_str());
                if file.is_deletion_vector()
                    && file.referenced_data_file.as_ref().is_some_and(vector_of)
                {
                    return Ok(Some(false));
                }
                Ok(replaced.contains(file.file_path.as_str()).then_some(true))
            },
        )
        .await?;
        Ok(found.len() == replaced.len() && found.into_iter().all(|replaced| replaced))
    }
}
