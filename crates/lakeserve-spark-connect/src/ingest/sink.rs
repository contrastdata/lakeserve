//! The tables that ingest publishes to: Iceberg tables of the server's catalogs, written through
//! a session as an `INSERT` is.

use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result as DataFusionResult};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::manager::drops::DropListeners;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::ActivityTracker;
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_iceberg::physical_plan::{
    CommitReport, IcebergCommitExec, PropertySwap, PropertySwapConflict,
};
use lakeserve_iceberg::{CurrentTable, load_current_table};
use lakeserve_ingest::{IngestError, IngestSink, TableId};
use lakeserve_memory::InArea;
use lakeserve_plan::resolve_and_execute_plan;
use lakeserve_session::session_manager::SessionManager;
use uuid::Uuid;

use crate::session::SparkSession;

/// The table property that holds the journal sequence of the last append that ingest committed
/// to the table. Every commit of ingest moves it in the metadata update that adds the commit's
/// snapshot, so the rows and the sequence are in the table together or not at all, and the
/// commits of other writers, which do not touch it, carry it along.
pub const SEQUENCE_PROPERTY: &str = "lakeserve.ingest.sequence";

/// The user that the session of ingest belongs to.
const USER_ID: &str = "ingest";

/// Told of a publication once it is committed: the table's name (catalog, database, table), and
/// how many data files of how many bytes the commit added.
pub type CommitObserver = Arc<dyn Fn(&TableId, u64, u64) + Send + Sync>;

/// Publishes to the Iceberg tables of a server's catalogs through a session of its own.
///
/// A table of ingest is one table of a catalog for as long as it exists: its [`TableId`] is the
/// table's full name followed by the table's UUID. A table that is dropped and created again
/// under its name is another table, with a journal of its own, and the old one answers
/// [`IngestError::TableNotFound`].
pub(crate) struct SessionSink {
    sessions: SessionManager,
    session_id: Mutex<String>,
    observer: Option<CommitObserver>,
    #[cfg(test)]
    pub(crate) pauses: Pauses,
}

/// Where a test holds an append: before it writes, and after its commit, before the publisher
/// learns of it.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Pauses {
    pub(crate) before_write: Mutex<Option<Pause>>,
    pub(crate) after_commit: Mutex<Option<Pause>>,
}

#[cfg(test)]
pub(crate) type Pause = Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

#[cfg(test)]
async fn pause(at: &Mutex<Option<Pause>>) {
    let pause = at.lock().unwrap_or_else(PoisonError::into_inner).clone();
    if let Some(pause) = pause {
        pause().await;
    }
}

impl SessionSink {
    pub(crate) fn new(sessions: SessionManager, observer: Option<CommitObserver>) -> Self {
        Self {
            sessions,
            session_id: Mutex::new(Uuid::new_v4().to_string()),
            observer,
            #[cfg(test)]
            pauses: Pauses::default(),
        }
    }

    /// The session that ingest reads and writes tables in. The server closes a session that is
    /// idle for long, or to make room for another, and does not start one again under its ID:
    /// then ingest takes a new one.
    async fn session(&self) -> Result<SessionContext, IngestError> {
        let current = || {
            self.session_id
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        };
        let id = current();
        let sessions = &self.sessions;
        match sessions
            .get_or_create_session_context(id.clone(), USER_ID.to_string())
            .await
        {
            Ok(ctx) => Ok(ctx),
            Err(_) => {
                let fresh = Uuid::new_v4().to_string();
                {
                    let mut held = self
                        .session_id
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    if *held == id {
                        held.clone_from(&fresh);
                    }
                }
                sessions
                    .get_or_create_session_context(current(), USER_ID.to_string())
                    .await
                    .map_err(IngestError::sink)
            }
        }
    }

    /// The listeners of the drops that the sessions of the server make.
    pub(crate) async fn drop_listeners(&self) -> Result<Arc<DropListeners>, IngestError> {
        let ctx = self.session().await?;
        let manager = ctx
            .extension::<CatalogManager>()
            .map_err(IngestError::sink)?;
        Ok(Arc::clone(manager.drop_listeners()))
    }

    /// The table that `name` names now, as SQL resolves the name in a new session.
    pub(crate) async fn resolve(&self, name: &[String]) -> Result<TableId, IngestError> {
        InArea::outside(async {
            let ctx = self.session().await?;
            match load_current_table(&ctx, name).await {
                Ok(Some(table)) => table_id(&table),
                Ok(None) => Err(IngestError::TableNotFound(TableId::new(name.to_vec())?)),
                Err(error @ DataFusionError::Plan(_)) => {
                    Err(IngestError::InvalidInput(plain(&error)))
                }
                Err(error) => Err(IngestError::sink(error)),
            }
        })
        .await
    }

    /// The table of `id` as its catalog has it now, if it still is that table.
    async fn current(
        &self,
        ctx: &SessionContext,
        id: &TableId,
    ) -> Result<CurrentTable, IngestError> {
        let table = load_current_table(ctx, table_name(id))
            .await
            .map_err(IngestError::sink)?;
        match table {
            Some(table) if table.uuid == table_uuid(id) => Ok(table),
            _ => Err(IngestError::TableNotFound(id.clone())),
        }
    }

    /// Whether the table of `id` is gone: dropped, or replaced by another of its name.
    pub(crate) async fn is_gone(&self, id: &TableId) -> Result<bool, IngestError> {
        InArea::outside(async {
            let ctx = self.session().await?;
            match self.current(&ctx, id).await {
                Ok(_) => Ok(false),
                Err(IngestError::TableNotFound(_)) => Ok(true),
                Err(error) => Err(error),
            }
        })
        .await
    }

    /// Plans the append as the `INSERT INTO ... BY NAME` of the batches, and gives its commit
    /// the move of the sequence. Returns the plan and where its commit reports what it added.
    async fn plan(
        &self,
        ctx: &SessionContext,
        id: &TableId,
        batches: &[RecordBatch],
        swap: PropertySwap,
    ) -> DataFusionResult<(Arc<dyn ExecutionPlan>, Arc<CommitReport>)> {
        let insert = spec::CommandNode::InsertInto {
            input: Box::new(spec::QueryPlan::new(spec::QueryNode::LocalRelation {
                data: Some(encode(batches)?),
                schema: None,
            })),
            table: spec::ObjectName::from(table_name(id).to_vec()),
            mode: spec::InsertMode::InsertByName { overwrite: false },
            partition: vec![],
            if_not_exists: false,
        };
        let config = ctx
            .extension::<SparkSession>()?
            .plan_config()
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let plan = spec::Plan::Command(spec::CommandPlan::new(insert));
        let plan = resolve_and_execute_plan(ctx, config, plan)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let report = Arc::new(CommitReport::default());
        let mut commits = 0;
        let plan = plan
            .transform_down(|node| {
                let Some(found) = node.downcast_ref::<IcebergCommitExec>() else {
                    return Ok(Transformed::no(node));
                };
                commits += 1;
                let commit = found
                    .clone()
                    .with_property_swap(Some(swap.clone()))
                    .with_report(Some(Arc::clone(&report)));
                Ok(Transformed::yes(Arc::new(commit) as Arc<dyn ExecutionPlan>))
            })?
            .data;
        match commits {
            1 => Ok((plan, report)),
            _ => Err(DataFusionError::Plan(format!(
                "ingest writes to Iceberg tables only: the write to {} plans {commits} Iceberg \
                 commits",
                display_name(id)
            ))),
        }
    }
}

#[tonic::async_trait]
impl IngestSink for SessionSink {
    // What the catalog's reads of a table leave in its caches is the catalog's, not ingest's.

    async fn schema(&self, table: &TableId) -> Result<SchemaRef, IngestError> {
        InArea::outside(async {
            let ctx = self.session().await?;
            Ok(self.current(&ctx, table).await?.schema)
        })
        .await
    }

    async fn committed_sequence(&self, table: &TableId) -> Result<Option<u64>, IngestError> {
        InArea::outside(async {
            let ctx = self.session().await?;
            let current = self.current(&ctx, table).await?;
            sequence_of(table, current.properties.get(SEQUENCE_PROPERTY))
        })
        .await
    }

    async fn append(
        &self,
        table: &TableId,
        batches: Vec<RecordBatch>,
        after: Option<u64>,
        through: u64,
    ) -> Result<(), IngestError> {
        let ctx = self.session().await?;
        // The session counts as running an operation, so the server does not close it under
        // the commit.
        let _running = ctx
            .extension::<ActivityTracker>()
            .ok()
            .map(|tracker| tracker.begin_operation());
        let swap = PropertySwap {
            key: SEQUENCE_PROPERTY.to_string(),
            expected: after.map(|sequence| sequence.to_string()),
            value: through.to_string(),
            table_uuid: table_uuid(table),
        };
        #[cfg(test)]
        pause(&self.pauses.before_write).await;
        let run = async {
            let (plan, report) = self.plan(&ctx, table, &batches, swap).await?;
            let jobs = ctx.extension::<JobService>()?;
            let stream = jobs.runner().execute(&ctx, plan).await?;
            stream.try_collect::<Vec<_>>().await?;
            Ok::<_, DataFusionError>(report)
        };
        let report = match run.await {
            Ok(report) => report,
            Err(error) => {
                return Err(match PropertySwapConflict::of(&error) {
                    Some(conflict) if conflict.replaced => {
                        IngestError::TableNotFound(table.clone())
                    }
                    Some(conflict) => IngestError::SequenceConflict {
                        table: table.clone(),
                        expected: after,
                        committed: sequence_of(table, conflict.found.as_ref())?,
                    },
                    // A table that is gone fails the write wherever the write first looks for it.
                    None => match self.current(&ctx, table).await {
                        Err(gone @ IngestError::TableNotFound(_)) => gone,
                        _ => IngestError::sink(error),
                    },
                });
            }
        };
        #[cfg(test)]
        pause(&self.pauses.after_commit).await;
        if let Some(observer) = &self.observer {
            let name = TableId::new(table_name(table).to_vec())?;
            observer(&name, report.data_files(), report.bytes());
        }
        Ok(())
    }
}

/// The batches as one Arrow IPC stream, which a local relation of a plan holds.
fn encode(batches: &[RecordBatch]) -> DataFusionResult<Vec<u8>> {
    let Some(first) = batches.first() else {
        return Err(DataFusionError::Internal(
            "an ingest publication has no batches".to_string(),
        ));
    };
    let mut writer = StreamWriter::try_new(Vec::new(), &first.schema())?;
    for batch in batches {
        writer.write(batch)?;
    }
    Ok(writer.into_inner()?)
}

/// The sequence that the table's property holds.
fn sequence_of(table: &TableId, value: Option<&String>) -> Result<Option<u64>, IngestError> {
    value
        .map(|value| {
            value.parse().map_err(|_| IngestError::Unavailable {
                table: table.clone(),
                message: format!(
                    "the table property {SEQUENCE_PROPERTY} is {value:?}, which is not a sequence"
                ),
            })
        })
        .transpose()
}

/// The table of ingest that `table` is: its name, then its UUID.
fn table_id(table: &CurrentTable) -> Result<TableId, IngestError> {
    let Some(uuid) = table.uuid else {
        return Err(IngestError::InvalidInput(format!(
            "{} has no table UUID, which ingest tells a table from a later one of its name by",
            table.name.join(".")
        )));
    };
    let mut parts = table.name.clone();
    parts.push(uuid.to_string());
    TableId::new(parts)
}

/// The name of a table of ingest in its catalog: the catalog, the database and the table.
pub(crate) fn table_name(id: &TableId) -> &[String] {
    let parts = id.parts();
    match table_uuid(id) {
        Some(_) => &parts[..parts.len() - 1],
        None => parts,
    }
}

fn table_uuid(id: &TableId) -> Option<Uuid> {
    id.parts()
        .last()
        .filter(|_| id.parts().len() > 1)
        .and_then(|uuid| Uuid::parse_str(uuid).ok())
}

/// The name as SQL writes it.
pub(crate) fn display_name(id: &TableId) -> String {
    match TableId::new(table_name(id).to_vec()) {
        Ok(name) => name.to_string(),
        Err(_) => id.to_string(),
    }
}

/// The message of a planning error without DataFusion's prefix.
fn plain(error: &DataFusionError) -> String {
    match error {
        DataFusionError::Plan(message) => message.clone(),
        other => other.to_string(),
    }
}
