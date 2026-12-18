//! A commit that the catalog refuses deletes the files its write wrote only once the table, read
//! again, is known not to have the commit's snapshot: a catalog can refuse a resend whose first
//! request took effect. Only a catalog without the table tells that; a table that cannot be read,
//! or whose catalog answers without its metadata location, keeps the files, and the error says
//! that the write may have been committed.
#![expect(clippy::expect_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use datafusion::common::DataFusionError;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use lakeserve_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use lakeserve_catalog::lakehouse::{LakehouseCommitOutcome, LakehouseCommitRequest};
use lakeserve_catalog::manager::{CatalogManager, CatalogManagerOptions};
use lakeserve_catalog::provider::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableOptions,
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
};
use lakeserve_common_datafusion::catalog::{
    CatalogProviderId, CatalogTableIdentity, CommitAuthority, DatabaseStatus, LakehouseAuthority,
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, MetadataPointerAuthority,
    PublishDeadline, ScanAuthority, TableKind, TableStatus,
};
use lakeserve_common_datafusion::command::CommandOutput;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use url::Url;

use super::IcebergCommitExec;
use crate::io::StoreContext;
use crate::operations::SnapshotUpdateKind;
use crate::operations::bootstrap::{NewTableMetadataStyle, bootstrap_empty_table_metadata};
use crate::operations::staged::StagedTable;
use crate::physical_plan::action_schema::{
    CommitMeta, encode_add_data_files, encode_commit_meta, iceberg_action_schema,
};
use crate::spec::metadata::table_metadata::SnapshotLog;
use crate::spec::snapshots::{MAIN_BRANCH, SnapshotBuilder, SnapshotReference, SnapshotRetention};
use crate::spec::types::{NestedField, PrimitiveType, Type};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, Operation, PartitionSpec, Schema as IcebergSchema,
    TableMetadata, TableRequirement,
};
use crate::table::metadata_loader::encode_metadata_file;

const TABLE: &str = "s3://bucket/table/";
const DATA_FILE: &str = "s3://bucket/table/data/a.parquet";

/// How the catalog answers about the table once it has refused a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterRefusal {
    /// As before, with the table's metadata location.
    Answers,
    /// The first conditional update is definitely rejected. Accept its retry.
    RejectOnce,
    /// With the table, but not its metadata location.
    AnswersWithoutLocation,
    /// That it cannot load tables.
    NotSupported,
    /// That it has no such table.
    NotFound,
    RenamedAfterUnknown,
    LostPointerResponse,
    /// Not at all.
    Fails,
    /// With the same pointer as before, after its metadata object became unreadable.
    RemovedMetadata,
}

impl AfterRefusal {
    /// Whether the answer tells whether the table has the commit's snapshot.
    fn tells(self) -> bool {
        matches!(self, Self::Answers | Self::NotFound)
    }
}

/// A catalog of table `c.d.t`, which refuses every commit to it as a conflict, and then answers
/// about the table as `after_refusal` says, first for the outcome check and then for retries.
struct RefusingCatalog {
    writer_deadline: PublishDeadline,
    store: Arc<dyn ObjectStore>,
    metadata_location: String,
    /// When set, apply the pointer update before refusing its replay.
    published: Option<Arc<Mutex<Option<String>>>>,
    update_outcome_unknown: bool,
    initializes: bool,
    after_refusal: [AfterRefusal; 2],
    reads_after_refusal: AtomicUsize,
    attempts: AtomicUsize,
    parents: Option<Arc<Mutex<Vec<i64>>>>,
}

impl RefusingCatalog {
    fn status(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let answer = if self.attempts.load(Ordering::SeqCst) > 0 {
            let read = self.reads_after_refusal.fetch_add(1, Ordering::SeqCst);
            self.after_refusal[read.min(1)]
        } else if self.initializes {
            AfterRefusal::AnswersWithoutLocation
        } else {
            AfterRefusal::Answers
        };
        let properties = match answer {
            AfterRefusal::Answers
            | AfterRefusal::RejectOnce
            | AfterRefusal::LostPointerResponse
            | AfterRefusal::RemovedMetadata => vec![(
                "metadata_location".to_string(),
                self.published
                    .as_ref()
                    .and_then(|published| published.lock().expect("published pointer").clone())
                    .unwrap_or_else(|| self.metadata_location.clone()),
            )],
            AfterRefusal::AnswersWithoutLocation => vec![],
            AfterRefusal::NotSupported => {
                return Err(CatalogError::NotSupported(
                    "loading a table for a commit".to_string(),
                ));
            }
            AfterRefusal::NotFound | AfterRefusal::RenamedAfterUnknown => {
                return Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    table.to_string(),
                ));
            }
            AfterRefusal::Fails => {
                return Err(CatalogError::External(
                    "the catalog did not answer".to_string(),
                ));
            }
        };
        let mut properties = properties;
        properties.push(("table_type".to_string(), "iceberg".to_string()));
        Ok(TableStatus {
            catalog: Some("c".to_string()),
            database: database.clone().into(),
            name: table.to_string(),
            kind: TableKind::Table {
                columns: vec![],
                comment: None,
                constraints: vec![],
                location: Some(TABLE.to_string()),
                format: "iceberg".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties,
                is_external: true,
            },
        })
    }
}

#[async_trait::async_trait]
impl CatalogProvider for RefusingCatalog {
    fn get_name(&self) -> &str {
        "c"
    }

    async fn create_database(
        &self,
        _database: &Namespace,
        _options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        unreachable!()
    }

    async fn get_database(&self, _database: &Namespace) -> CatalogResult<DatabaseStatus> {
        unreachable!()
    }

    async fn list_databases(
        &self,
        _prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        unreachable!()
    }

    async fn drop_database(
        &self,
        _database: &Namespace,
        _options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        unreachable!()
    }

    async fn create_table(
        &self,
        _database: &Namespace,
        _table: &str,
        _options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        unreachable!()
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.status(database, table)
    }

    async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        unreachable!()
    }

    async fn drop_table(
        &self,
        _database: &Namespace,
        _table: &str,
        _options: DropTableOptions,
    ) -> CatalogResult<()> {
        unreachable!()
    }

    /// Refuses a metadata location update, as a catalog whose pointer moved does.
    async fn alter_table(
        &self,
        _database: &Namespace,
        _table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        assert_eq!(options.publish_deadline(), Some(self.writer_deadline));
        let (AlterTableOptions::SetTableProperties { properties }
        | AlterTableOptions::PublishMetadataLocation { properties, .. }) = options
        else {
            unreachable!()
        };
        let location = crate::lake_source::metadata_location_from_properties(&properties)
            .expect("metadata pointer update");
        if let Some(parents) = &self.parents {
            let path = crate::table::metadata_loader::metadata_location_to_object_path(&location)
                .expect("updated metadata path");
            let bytes =
                crate::table::metadata_loader::load_metadata_file_bytes(&self.store, path.as_ref())
                    .await
                    .expect("updated metadata");
            let metadata = TableMetadata::from_json(&bytes).expect("updated metadata JSON");
            if let Some(parent) = metadata
                .current_snapshot()
                .and_then(|snapshot| snapshot.parent_snapshot_id())
            {
                parents.lock().expect("attempted parents").push(parent);
            }
        }
        let retryable = self.after_refusal[0] == AfterRefusal::RejectOnce;
        if retryable {
            lakeserve_catalog::publication::preparing();
            lakeserve_catalog::publication::submitting()?;
            if self.attempts.load(Ordering::SeqCst) == 0 {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                lakeserve_catalog::publication::preparing_retry();
                return Err(CatalogError::Conflict("pointer moved".to_string()));
            }
        }
        if let Some(published) = &self.published {
            *published.lock().expect("published pointer") = Some(location);
        }
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if retryable {
            return Ok(());
        }
        if self.after_refusal[0] == AfterRefusal::RemovedMetadata {
            let path = crate::table::metadata_loader::metadata_location_to_object_path(
                &self.metadata_location,
            )
            .expect("current metadata path");
            self.store
                .delete(&path)
                .await
                .expect("remove current metadata");
        }
        if self.after_refusal[0] == AfterRefusal::LostPointerResponse {
            return Err(CatalogError::External("pointer request interrupted".into()));
        }
        if self.after_refusal[0] == AfterRefusal::RenamedAfterUnknown {
            return Err(CatalogError::CommitStateUnknown(
                "lost pointer update answer".to_string().into(),
            ));
        }
        Err(if self.update_outcome_unknown {
            CatalogError::CommitStateUnknown(
                "the metadata update did not answer".to_string().into(),
            )
        } else {
            CatalogError::Conflict("the metadata location moved".to_string())
        })
    }

    async fn commit_lakehouse_table(
        &self,
        _database: &Namespace,
        _table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        assert_eq!(request.context.publish_deadline, Some(self.writer_deadline));
        if let Some(parents) = &self.parents {
            for update in request.updates {
                if let crate::spec::catalog::TableUpdate::AddSnapshot { snapshot } =
                    serde_json::from_value(update).expect("catalog update")
                    && let Some(parent) = snapshot.parent_snapshot_id()
                {
                    parents.lock().expect("attempted parents").push(parent);
                }
            }
        }
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if self.after_refusal[0] == AfterRefusal::RenamedAfterUnknown {
            return Ok(LakehouseCommitOutcome::StateUnknown {
                message: "lost commit answer".into(),
            });
        }
        Ok(LakehouseCommitOutcome::RetryableConflict {
            message: "the table changed".to_string(),
        })
    }

    async fn create_view(
        &self,
        _database: &Namespace,
        _view: &str,
        _options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        unreachable!()
    }

    async fn get_view(&self, _database: &Namespace, _view: &str) -> CatalogResult<TableStatus> {
        unreachable!()
    }

    async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        unreachable!()
    }

    async fn drop_view(
        &self,
        _database: &Namespace,
        _view: &str,
        _options: DropViewOptions,
    ) -> CatalogResult<()> {
        unreachable!()
    }
}

/// Table `TABLE` in a store, with a data file that a write wrote to it.
struct Fixture {
    output: CommandOutput,
    store: Arc<dyn ObjectStore>,
    /// The location of the table's metadata file.
    metadata_location: String,
    metadata: TableMetadata,
    properties: Vec<(String, String)>,
    published: Option<Arc<Mutex<Option<String>>>>,
    update_outcome_unknown: bool,
    initializes: bool,
    parents: Option<Arc<Mutex<Vec<i64>>>>,
}

/// The table, which has a current snapshot if `with_snapshot`, and retries a commit `retries`
/// times.
async fn table(with_snapshot: bool, retries: u32) -> Fixture {
    table_with_properties(with_snapshot, table_properties(retries)).await
}

async fn table_with_properties(with_snapshot: bool, properties: Vec<(String, String)>) -> Fixture {
    let table_url = Url::parse(TABLE).expect("table URL");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let store_ctx = StoreContext::new(Arc::clone(&store), &table_url).expect("store context");
    let schema = IcebergSchema::builder()
        .with_fields([Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Int),
        ))])
        .build()
        .expect("schema");
    let bootstrap = bootstrap_empty_table_metadata(
        &table_url,
        &store_ctx,
        schema.clone(),
        PartitionSpec::unpartitioned_spec(),
        &properties,
        NewTableMetadataStyle::Hadoop,
    )
    .await
    .expect("table metadata");
    let mut metadata = bootstrap.table_metadata;
    if with_snapshot {
        let snapshot = SnapshotBuilder::new()
            .with_snapshot_id(17)
            .with_sequence_number(1)
            .with_timestamp_ms(123)
            .with_manifest_list("")
            .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
            .with_schema_id(schema.schema_id())
            .build()
            .expect("current snapshot");
        metadata.last_sequence_number = snapshot.sequence_number();
        metadata.current_snapshot_id = Some(snapshot.snapshot_id());
        metadata.snapshot_log = vec![SnapshotLog {
            timestamp_ms: snapshot.timestamp_ms,
            snapshot_id: snapshot.snapshot_id(),
        }];
        metadata.refs.insert(
            MAIN_BRANCH.to_string(),
            SnapshotReference {
                snapshot_id: snapshot.snapshot_id(),
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            },
        );
        metadata.snapshots = vec![snapshot];
        let json = metadata.to_json().expect("metadata JSON");
        let bytes = Bytes::from(
            encode_metadata_file(&bootstrap.metadata_file, &json).expect("metadata bytes"),
        );
        store_ctx
            .prefixed
            .put(
                &Path::from(bootstrap.metadata_file.as_str()),
                PutPayload::from(bytes),
            )
            .await
            .expect("metadata with a snapshot");
    }
    store
        .put(
            &Path::from("table/data/a.parquet"),
            PutPayload::from_static(b"parquet"),
        )
        .await
        .expect("data file");
    Fixture {
        output: CommandOutput::Count,
        store,
        metadata_location: format!("{TABLE}{}", bootstrap.metadata_file),
        metadata,
        properties,
        published: None,
        update_outcome_unknown: false,
        initializes: false,
        parents: None,
    }
}

fn table_properties(retries: u32) -> Vec<(String, String)> {
    vec![
        ("format-version".to_string(), "2".to_string()),
        ("commit.retry.num-retries".to_string(), retries.to_string()),
        ("commit.retry.min-wait-ms".to_string(), "1".to_string()),
        ("commit.retry.max-wait-ms".to_string(), "1".to_string()),
    ]
}

pub(super) fn data_file() -> DataFile {
    DataFile {
        content: DataContentType::Data,
        file_path: DATA_FILE.to_string(),
        file_format: DataFileFormat::Parquet,
        partition: vec![],
        record_count: 1,
        file_size_in_bytes: 7,
        column_sizes: HashMap::new(),
        value_counts: HashMap::new(),
        null_value_counts: HashMap::new(),
        nan_value_counts: HashMap::new(),
        lower_bounds: HashMap::new(),
        upper_bounds: HashMap::new(),
        block_size_in_bytes: None,
        key_metadata: None,
        split_offsets: vec![],
        equality_ids: vec![],
        sort_order_id: None,
        first_row_id: None,
        partition_spec_id: 0,
        referenced_data_file: None,
        content_offset: None,
        content_size_in_bytes: None,
        text_index: None,
    }
}

/// The context of table `c.d.t` for a write that `commit` commits.
fn lakehouse_table(
    pointer: MetadataPointerAuthority,
    commit: CommitAuthority,
) -> LakehouseExecutionContext {
    let mut context = LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("c".to_string()),
        vec!["c".to_string(), "d".to_string(), "t".to_string()],
        CatalogTableIdentity {
            table_id: None,
            table_uri: Some(TABLE.to_string()),
        },
        LakehouseOperation::Write,
        LakehouseFormat::Iceberg,
        LakehouseAuthority::PathManaged,
        ScanAuthority::ClientLakeSource,
    );
    context.pointer = pointer;
    context.commit = commit;
    context
}

fn catalog_session(catalog: &Arc<RefusingCatalog>) -> (SessionContext, Url) {
    let manager = CatalogManager::try_new(CatalogManagerOptions {
        catalogs: HashMap::from([(
            "c".to_string(),
            Arc::clone(catalog) as Arc<dyn CatalogProvider>,
        )]),
        default_catalog: "c".to_string(),
        default_database: vec!["d".to_string()],
        global_temporary_database: vec!["global_temp".to_string()],
        global_temporary_views: Arc::default(),
    })
    .expect("catalog manager");
    let session =
        SessionContext::new_with_config(SessionConfig::new().with_extension(Arc::new(manager)));
    let table_url = Url::parse(TABLE).expect("table URL");
    session
        .runtime_env()
        .register_object_store(&table_url, Arc::clone(&catalog.store));
    (session, table_url)
}

// A tracked negative response permits a new attempt. An untracked conflict
// can be the reply to a replay after a successful first request.
#[tokio::test]
async fn only_a_confirmed_pointer_conflict_retries_a_procedure() {
    use crate::operations::write::uncommitted::UncommittedFiles;
    use crate::procedure::snapshot::{PreparedSnapshotOperation, commit_prepared_operation};
    for answer in [AfterRefusal::RejectOnce, AfterRefusal::Answers] {
        let fixture = table(true, 1).await;
        let deadline = PublishDeadline::start();
        let catalog = Arc::new(RefusingCatalog {
            writer_deadline: deadline,
            store: Arc::clone(&fixture.store),
            metadata_location: fixture.metadata_location,
            published: Some(Arc::default()),
            update_outcome_unknown: false,
            initializes: false,
            after_refusal: [answer; 2],
            reads_after_refusal: AtomicUsize::new(0),
            attempts: AtomicUsize::new(0),
            parents: None,
        });
        let (session, url) = catalog_session(&catalog);
        let context = lakehouse_table(
            MetadataPointerAuthority::CatalogPropertyCas,
            CommitAuthority::IcebergMetadataLocationCas,
        );
        let mut uploads = UncommittedFiles::default();
        let input = Path::from("table/metadata/input.puffin");
        let attempt = Path::from("table/metadata/attempt.avro");
        uploads
            .create(&fixture.store, input.clone(), vec![1].into())
            .await
            .expect("input");
        let result = commit_prepared_operation(
            &session.task_ctx(),
            &url,
            &fixture.properties,
            Some(&context),
            false,
            fixture.metadata.table_uuid,
            (deadline, uploads),
            |_| async {
                let mut uploads = UncommittedFiles::default();
                fixture.store.head(&input).await?;
                // A second create at this path requires the first attempt's cleanup.
                uploads
                    .create(&fixture.store, attempt.clone(), vec![2].into())
                    .await?;
                Ok(PreparedSnapshotOperation {
                    changed: true,
                    requirements: vec![],
                    updates: vec![],
                    staged: uploads,
                    manifests: vec![],
                    output: (),
                })
            },
        )
        .await;
        let retry = answer == AfterRefusal::RejectOnce;
        assert_eq!(result.is_ok(), retry, "{:?}", result.err());
        assert_eq!(
            catalog.attempts.load(Ordering::SeqCst),
            if retry { 2 } else { 1 }
        );
        for path in [input, attempt] {
            assert!(fixture.store.head(&path).await.is_ok());
        }
    }
}

/// Writes the data file to the fixture's table through a catalog that refuses the commit, as a
/// staged create if `staged`, and returns whether the data file is still there afterwards, with
/// the error of the write and the number of catalog commit calls.
async fn refused_write(
    fixture: Fixture,
    after_refusal: [AfterRefusal; 2],
    mut lakehouse_table: LakehouseExecutionContext,
    staged: bool,
) -> (bool, Option<DataFusionError>, usize) {
    let writer_deadline = lakehouse_table.publish_deadline.take().unwrap_or_else(|| {
        PublishDeadline::from_unix_millis(PublishDeadline::start().as_unix_millis() - 10_000)
    });
    let schema = if fixture.initializes {
        fixture.metadata.current_schema().cloned()
    } else {
        None
    };
    let catalog = Arc::new(RefusingCatalog {
        writer_deadline,
        store: Arc::clone(&fixture.store),
        metadata_location: fixture.metadata_location,
        published: fixture.published,
        update_outcome_unknown: fixture.update_outcome_unknown,
        initializes: fixture.initializes,
        after_refusal,
        reads_after_refusal: AtomicUsize::new(0),
        attempts: AtomicUsize::new(0),
        parents: fixture.parents,
    });
    let (session, table_url) = catalog_session(&catalog);

    let action_schema = iceberg_action_schema().expect("action schema");
    let actions = datafusion::arrow::compute::concat_batches(
        &action_schema,
        &[
            encode_add_data_files(vec![data_file()]).expect("data file action"),
            encode_commit_meta(CommitMeta {
                table_uri: TABLE.to_string(),
                publish_deadline: Some(writer_deadline),
                row_count: 1,
                table_properties: fixture.properties,
                schema,
                writer_partitions: 1,
                writer_id: "test".into(),
                writer_partition: 0,
                ..Default::default()
            })
            .expect("commit metadata action"),
        ],
    )
    .expect("writer output");
    let input = MemorySourceConfig::try_new_exec(&[vec![actions]], action_schema, None)
        .expect("memory input");
    let staged = staged.then(|| StagedTable {
        metadata: fixture.metadata,
        requirements: vec![TableRequirement::NotExist],
        updates: vec![],
        base_metadata_location: None,
    });
    let commit = IcebergCommitExec::new(
        input,
        table_url,
        Some(lakehouse_table),
        SnapshotUpdateKind::FastAppend,
    )
    .with_output(fixture.output)
    .with_staged_table(staged);
    let result = commit
        .execute(0, session.task_ctx())
        .expect("commit stream")
        .try_collect::<Vec<_>>()
        .await;
    let error = result.err();
    let kept = fixture
        .store
        .head(&Path::from("table/data/a.parquet"))
        .await
        .is_ok();
    (kept, error, catalog.attempts.load(Ordering::SeqCst))
}

/// Whether `error` says that the write may have been committed.
fn may_have_committed(error: &DataFusionError) -> bool {
    super::is_commit_state_unknown(error)
}

const AFTER_REFUSAL: [AfterRefusal; 5] = [
    AfterRefusal::Answers,
    AfterRefusal::AnswersWithoutLocation,
    AfterRefusal::NotSupported,
    AfterRefusal::NotFound,
    AfterRefusal::Fails,
];

#[tokio::test]
async fn expired_publication_abandons_staged_and_ordinary_writer_files() {
    for (pointer, authority) in [
        (
            MetadataPointerAuthority::IcebergRest,
            CommitAuthority::IcebergRestCommit,
        ),
        (
            MetadataPointerAuthority::CatalogPropertyCas,
            CommitAuthority::IcebergMetadataLocationCas,
        ),
    ] {
        for staged in [false, true] {
            let mut context =
                serde_json::to_value(lakehouse_table(pointer, authority)).expect("context");
            context["publish_deadline"] = 0.into();
            let fixture = table(!staged, 1).await;
            let (kept, error, _) = refused_write(
                fixture,
                [AfterRefusal::Fails; 2],
                serde_json::from_value(context).expect("expired context"),
                staged,
            )
            .await;
            let error = error.expect("expired publication fails").to_string();
            assert!(
                error.contains("publish deadline") && !kept,
                "{authority:?}, staged={staged}: {error}; kept={kept}"
            );
        }
    }
}

#[tokio::test]
async fn an_unclassified_submitted_pointer_error_does_not_delete_staged_files() {
    let (kept, error, _) = refused_write(
        table(false, 1).await,
        [AfterRefusal::LostPointerResponse; 2],
        lakehouse_table(
            MetadataPointerAuthority::CatalogPropertyCas,
            CommitAuthority::IcebergMetadataLocationCas,
        ),
        true,
    )
    .await;
    let error = error.expect("lost pointer response fails").to_string();
    assert!(kept, "{error}");
    assert!(error.contains("commit state unknown"), "{error}");
}

#[tokio::test]
async fn a_commit_state_unknown_followed_by_rename_keeps_the_writers_files() {
    for (pointer, commit) in [
        (
            MetadataPointerAuthority::IcebergRest,
            CommitAuthority::IcebergRestCommit,
        ),
        (
            MetadataPointerAuthority::CatalogPropertyCas,
            CommitAuthority::IcebergMetadataLocationCas,
        ),
    ] {
        for staged in [false, true] {
            let fixture = table(!staged, 1).await;
            let store = Arc::clone(&fixture.store);
            let (kept, error, _) = refused_write(
                fixture,
                [AfterRefusal::RenamedAfterUnknown; 2],
                lakehouse_table(pointer, commit),
                staged,
            )
            .await;
            let error = error.expect("unknown commit fails").to_string();
            assert!(
                kept && error.contains("lost"),
                "{commit:?}, staged={staged}: {error}"
            );
            let files = store
                .list(Some(&Path::from("table/metadata")))
                .try_collect::<Vec<_>>()
                .await
                .expect("metadata files");
            assert!(
                files
                    .iter()
                    .filter(|file| file.location.as_ref().ends_with(".avro"))
                    .count()
                    >= 2,
                "{files:?}"
            );
        }
    }
}

#[tokio::test]
async fn only_confirmed_buffered_conflicts_offer_a_client_retry() {
    for output in [CommandOutput::Count, CommandOutput::Appended] {
        for answer in [AfterRefusal::Answers, AfterRefusal::Fails] {
            let mut fixture = table(true, 0).await;
            fixture.output = output;
            let (kept, error, attempts) = refused_write(
                fixture,
                [answer; 2],
                lakehouse_table(
                    MetadataPointerAuthority::IcebergRest,
                    CommitAuthority::IcebergRestCommit,
                ),
                false,
            )
            .await;
            let error = error.expect("the catalog refused the commit");
            assert_eq!(attempts, 1);
            assert_eq!(kept, !answer.tells());
            assert_eq!(may_have_committed(&error), !answer.tells());
            let conflict = matches!(error.find_root(),
                DataFusionError::External(e) if e.is::<crate::buffered_append::CommitConflict>());
            assert_eq!(
                conflict,
                answer.tells() && output == CommandOutput::Appended,
                "{error}"
            );
        }
    }
}

#[tokio::test]
async fn a_refused_catalog_commit_deletes_its_files_only_when_the_table_lacks_its_snapshot() {
    for with_snapshot in [false, true] {
        for after_refusal in AFTER_REFUSAL {
            let (kept, error, _) = refused_write(
                table(with_snapshot, 0).await,
                [after_refusal; 2],
                lakehouse_table(
                    MetadataPointerAuthority::IcebergRest,
                    CommitAuthority::IcebergRestCommit,
                ),
                false,
            )
            .await;
            let error = error.expect("a refused commit fails");
            let context = format!("with a snapshot: {with_snapshot}, {after_refusal:?}: {error}");
            assert_eq!(kept, !after_refusal.tells(), "{context}");
            assert_eq!(may_have_committed(&error), kept, "{context}");
        }
    }
}

#[tokio::test]
async fn a_retry_that_cannot_read_the_table_says_the_refused_commit_may_have_taken_effect() {
    for with_snapshot in [false, true] {
        let (kept, error, _) = refused_write(
            table(with_snapshot, 1).await,
            [AfterRefusal::Fails; 2],
            lakehouse_table(
                MetadataPointerAuthority::IcebergRest,
                CommitAuthority::IcebergRestCommit,
            ),
            false,
        )
        .await;
        let error = error.expect("a refused commit fails");
        assert!(kept, "with a snapshot: {with_snapshot}: {error}");
        assert!(
            may_have_committed(&error) && error.to_string().contains("the catalog did not answer"),
            "with a snapshot: {with_snapshot}: {error}"
        );
    }
}

#[tokio::test]
async fn a_refused_staged_create_deletes_its_files_only_when_the_table_lacks_its_snapshot() {
    for (pointer, commit) in [
        (
            MetadataPointerAuthority::IcebergRest,
            CommitAuthority::IcebergRestCommit,
        ),
        (
            MetadataPointerAuthority::CatalogPropertyCas,
            CommitAuthority::IcebergMetadataLocationCas,
        ),
    ] {
        for after_refusal in AFTER_REFUSAL {
            let (kept, error, _) = refused_write(
                table(false, 0).await,
                [after_refusal; 2],
                lakehouse_table(pointer, commit),
                true,
            )
            .await;
            let error = error.expect("a refused commit fails");
            let context = format!("{commit:?}, {after_refusal:?}: {error}");
            // A create refused by a catalog that then has no such table did not happen.
            assert_eq!(kept, !after_refusal.tells(), "{context}");
            assert_eq!(may_have_committed(&error), kept, "{context}");
        }
    }
}

#[tokio::test]
async fn catalog_retries_never_discover_metadata_from_storage() {
    let mut failures = Vec::new();
    for (pointer, commit) in [
        (
            MetadataPointerAuthority::IcebergRest,
            CommitAuthority::IcebergRestCommit,
        ),
        (
            MetadataPointerAuthority::CatalogPropertyCas,
            CommitAuthority::IcebergMetadataLocationCas,
        ),
        (
            MetadataPointerAuthority::StorageDiscovery,
            CommitAuthority::Filesystem,
        ),
    ] {
        let metadata_cas = matches!(
            commit,
            CommitAuthority::IcebergMetadataLocationCas | CommitAuthority::Filesystem
        );
        for with_snapshot in [false, true] {
            // The first-snapshot CAS path resolves the outcome on its next read, or at
            // exhaustion if there will be no next attempt.
            if !with_snapshot && metadata_cas {
                for gzip in [false, true] {
                    for retries in [0, 1] {
                        for answer in AFTER_REFUSAL
                            .into_iter()
                            .chain([AfterRefusal::RemovedMetadata])
                        {
                            let mut properties = table_properties(retries);
                            if gzip {
                                properties.push((
                                    "write.metadata.compression-codec".to_string(),
                                    "gzip".to_string(),
                                ));
                            }
                            let (kept, error, attempts) = refused_write(
                                table_with_properties(false, properties).await,
                                [answer; 2],
                                lakehouse_table(pointer, commit),
                                false,
                            )
                            .await;
                            let expected_attempts = if answer == AfterRefusal::Answers {
                                retries as usize + 1
                            } else {
                                1
                            };
                            // A retry that finds the table gone cannot tell whether the
                            // refused swap landed before the drop.
                            let unknown = !answer.tells()
                                || (retries > 0 && answer == AfterRefusal::NotFound);
                            let actual = (
                                attempts,
                                kept,
                                error.as_ref().is_some_and(may_have_committed),
                                error.is_some(),
                            );
                            let expected = (expected_attempts, true, unknown, true);
                            if actual != expected {
                                failures.push(format!(
                                "first-snapshot {commit:?}, gzip: {gzip}, retries: {retries}, {answer:?}: \
                                 {actual:?} != {expected:?}"
                            ));
                            }
                        }
                    }
                }
                continue;
            }
            for outcome_answer in AFTER_REFUSAL {
                for retry_answer in AFTER_REFUSAL {
                    let (kept, error, attempts) = refused_write(
                        table(with_snapshot, 1).await,
                        [outcome_answer, retry_answer],
                        lakehouse_table(pointer, commit),
                        false,
                    )
                    .await;
                    // CAS returns immediately if the refused swap's outcome cannot be read.
                    let retries = outcome_answer.tells() || !metadata_cas;
                    let expected_attempts = if retries && retry_answer == AfterRefusal::Answers {
                        2
                    } else {
                        1
                    };
                    // A table gone on retry cannot tell whether the refused commit landed first.
                    let unknown = !outcome_answer.tells()
                        && (!retries || retry_answer != AfterRefusal::Answers);
                    let actual = (
                        attempts,
                        kept,
                        error.as_ref().is_some_and(may_have_committed),
                        error.is_some(),
                    );
                    let expected = (expected_attempts, unknown, unknown, true);
                    if actual != expected {
                        failures.push(format!(
                            "{commit:?}, with a snapshot: {with_snapshot}, outcome: {outcome_answer:?}, \
                             retry: {retry_answer:?}: {actual:?} != {expected:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "catalog retry must keep pointer authority: {failures:#?}"
    );
}

#[tokio::test]
async fn a_committed_first_snapshot_cas_is_not_reported_as_a_definite_failure() {
    for (pointer, commit) in [
        (
            MetadataPointerAuthority::CatalogPropertyCas,
            CommitAuthority::IcebergMetadataLocationCas,
        ),
        (
            MetadataPointerAuthority::StorageDiscovery,
            CommitAuthority::Filesystem,
        ),
    ] {
        for (gzip, initializes, update_outcome_unknown) in [
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (true, true, false),
            (false, false, true),
            (false, true, true),
            (true, false, true),
            (true, true, true),
        ] {
            for retries in [0, 1] {
                for answer in [
                    AfterRefusal::Answers,
                    AfterRefusal::AnswersWithoutLocation,
                    AfterRefusal::NotSupported,
                    AfterRefusal::Fails,
                ] {
                    let published = Arc::new(Mutex::new(None));
                    let mut properties = table_properties(retries);
                    if gzip {
                        properties.push((
                            "write.metadata.compression-codec".to_string(),
                            "gzip".to_string(),
                        ));
                    }
                    let mut fixture = table_with_properties(false, properties).await;
                    if initializes {
                        fixture.initializes = true;
                    }
                    fixture.published = Some(Arc::clone(&published));
                    fixture.update_outcome_unknown = update_outcome_unknown;
                    let store = Arc::clone(&fixture.store);
                    let (kept, error, attempts) = refused_write(
                        fixture,
                        [answer; 2],
                        lakehouse_table(pointer, commit),
                        false,
                    )
                    .await;

                    // Once lookups recover, a new reader sees the pointer the catalog actually applied,
                    // not a storage listing or the writer's cached metadata.
                    let location = published.lock().expect("published pointer").clone();
                    assert!(location.is_some(), "the pointer update took effect");
                    let session = SessionContext::new();
                    let table_url = Url::parse(TABLE).expect("table URL");
                    session
                        .runtime_env()
                        .register_object_store(&table_url, store);
                    let cache = crate::cache::IcebergMetadataCache::new(&Default::default());
                    let recovered = crate::table::Table::load_with_metadata_location(
                        session.runtime_env().as_ref(),
                        &cache,
                        table_url,
                        location,
                    )
                    .await
                    .expect("read the committed catalog pointer");
                    let files = IcebergCommitExec::current_live_files(
                        recovered.store_context(),
                        recovered.metadata(),
                    )
                    .await
                    .expect("read the committed manifest list and manifests");
                    assert_eq!(
                        files
                            .iter()
                            .map(|file| file.file_path())
                            .collect::<Vec<_>>(),
                        vec![DATA_FILE],
                        "the committed snapshot still references the written data"
                    );
                    assert!(
                        attempts == 1
                            && kept
                            && if answer == AfterRefusal::Answers {
                                error.is_none()
                            } else {
                                error.as_ref().is_some_and(may_have_committed)
                            },
                        "committed first-snapshot CAS must succeed or report unknown: {commit:?}, \
                 initializes: {initializes}, update outcome unknown: {update_outcome_unknown}, gzip: {gzip}, retries: {retries}, {answer:?}, attempts: {attempts}, kept: {kept}, error: {error:?}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn a_catalog_retry_never_uses_an_unreferenced_storage_snapshot() {
    for (pointer, commit) in [
        (
            MetadataPointerAuthority::IcebergRest,
            CommitAuthority::IcebergRestCommit,
        ),
        (
            MetadataPointerAuthority::CatalogPropertyCas,
            CommitAuthority::IcebergMetadataLocationCas,
        ),
        (
            MetadataPointerAuthority::StorageDiscovery,
            CommitAuthority::Filesystem,
        ),
    ] {
        // m1 is the catalog's snapshot 17. m2 is a later, unreferenced object in storage,
        // holding snapshot 42, which must never become the parent of this write.
        let mut fixture = table(true, 1).await;
        let parents = Arc::new(Mutex::new(Vec::new()));
        fixture.parents = Some(Arc::clone(&parents));
        let mut unreferenced = fixture.metadata.clone();
        unreferenced.snapshots[0].snapshot_id = 42;
        unreferenced.current_snapshot_id = Some(42);
        unreferenced
            .refs
            .get_mut(MAIN_BRANCH)
            .expect("main")
            .snapshot_id = 42;
        unreferenced.snapshot_log[0].snapshot_id = 42;
        fixture
            .store
            .put(
                &Path::from("table/metadata/v2.metadata.json"),
                PutPayload::from(unreferenced.to_json().expect("m2 metadata")),
            )
            .await
            .expect("unreferenced storage metadata");
        let (kept, error, attempts) = refused_write(
            fixture,
            [AfterRefusal::Answers, AfterRefusal::AnswersWithoutLocation],
            lakehouse_table(pointer, commit),
            false,
        )
        .await;
        assert!(
            attempts == 1
                && !kept
                && error.as_ref().is_some_and(|e| !may_have_committed(e))
                && *parents.lock().expect("attempted parents") == vec![17],
            "catalog retry must not submit storage snapshot 42: {commit:?}, attempts: {attempts}, \
             kept: {kept}, error: {error:?}, parents: {:?}",
            *parents.lock().expect("attempted parents"),
        );
    }
}

#[tokio::test]
async fn a_refused_pointer_initialization_distinguishes_absence_from_unreadability() {
    for (pointer, commit) in [
        (
            MetadataPointerAuthority::CatalogPropertyCas,
            CommitAuthority::IcebergMetadataLocationCas,
        ),
        (
            MetadataPointerAuthority::StorageDiscovery,
            CommitAuthority::Filesystem,
        ),
    ] {
        for (retries, gzip) in [(0, false), (1, false), (0, true), (1, true)] {
            for answer in AFTER_REFUSAL {
                let mut properties = table_properties(retries);
                if gzip {
                    properties.push((
                        "write.metadata.compression-codec".to_string(),
                        "gzip".to_string(),
                    ));
                }
                let mut fixture = table_with_properties(false, properties).await;
                fixture.initializes = true;
                let (kept, error, attempts) = refused_write(
                    fixture,
                    [answer; 2],
                    lakehouse_table(pointer, commit),
                    false,
                )
                .await;
                let unknown = !answer.tells();
                assert!(
                    attempts == 1
                        && kept
                        && error
                            .as_ref()
                            .is_some_and(|error| may_have_committed(error) == unknown),
                    "refused pointer initialization must distinguish absent and unreadable tables: \
                     {commit:?}, gzip: {gzip}, retries: {retries}, {answer:?}, attempts: {attempts}, kept: {kept}, error: {error:?}",
                );
            }
        }
    }
}

#[tokio::test]
async fn an_unknown_first_snapshot_cas_keeps_its_error_when_the_snapshot_is_absent() {
    for initializes in [false, true] {
        let mut fixture = table(false, 0).await;
        fixture.initializes = initializes;
        fixture.update_outcome_unknown = true;
        let (kept, error, attempts) = refused_write(
            fixture,
            [AfterRefusal::Answers; 2],
            lakehouse_table(
                MetadataPointerAuthority::CatalogPropertyCas,
                CommitAuthority::IcebergMetadataLocationCas,
            ),
            false,
        )
        .await;
        assert!(
            kept && attempts == 1
                && error.as_ref().is_some_and(|error| may_have_committed(error)
                    && error
                        .to_string()
                        .contains("the metadata update did not answer")),
            "an unresolved update must preserve the catalog's unknown error: \
             initializes: {initializes}, attempts: {attempts}, kept: {kept}, error: {error:?}",
        );
    }
}
