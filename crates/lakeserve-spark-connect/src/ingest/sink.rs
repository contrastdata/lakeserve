//! The tables that ingest publishes to: Iceberg tables of the server's catalogs, appended
//! directly through `lakeserve_iceberg::live_files::plan_direct_append` (no Arrow IPC re-encoding).

use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::DataFusionError;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::manager::drops::DropListeners;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::ActivityTracker;
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_iceberg::live_files::{CurrentTable, load_current_table, plan_direct_append};
use lakeserve_iceberg::physical_plan::{PropertySwap, PropertySwapConflict};
use lakeserve_ingest::{IngestError, IngestSink, TableId};
use lakeserve_session::session_manager::SessionManager;
use uuid::Uuid;

/// Iceberg table property holding the highest journal sequence atomically committed by ingest.
pub const SEQUENCE_PROPERTY: &str = "lakeserve.ingest.sequence";

const USER_ID: &str = "ingest";

/// Publishes buffered batches to Iceberg tables through an internal server session.
pub(crate) struct SessionSink {
    sessions: SessionManager,
    session_id: Mutex<String>,
    #[cfg(test)]
    pub(crate) pauses: Pauses,
}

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
    pub(crate) fn new(sessions: SessionManager) -> Self {
        Self {
            sessions,
            session_id: Mutex::new(Uuid::new_v4().to_string()),
            #[cfg(test)]
            pauses: Pauses::default(),
        }
    }

    async fn session(&self) -> Result<SessionContext, IngestError> {
        let current = || {
            self.session_id
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        };
        let id = current();
        match self
            .sessions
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
                self.sessions
                    .get_or_create_session_context(current(), USER_ID.to_string())
                    .await
                    .map_err(IngestError::sink)
            }
        }
    }

    pub(crate) async fn drop_listeners(&self) -> Result<Arc<DropListeners>, IngestError> {
        let ctx = self.session().await?;
        let manager = ctx
            .extension::<CatalogManager>()
            .map_err(IngestError::sink)?;
        Ok(Arc::clone(manager.drop_listeners()))
    }

    pub(crate) async fn resolve(&self, name: &[String]) -> Result<TableId, IngestError> {
        let ctx = self.session().await?;
        match load_current_table(&ctx, name).await {
            Ok(Some(table)) => table_id(&table),
            Ok(None) => Err(IngestError::TableNotFound(TableId::new(name.to_vec())?)),
            Err(error @ DataFusionError::Plan(_)) => Err(IngestError::InvalidInput(plain(&error))),
            Err(error) => Err(IngestError::sink(error)),
        }
    }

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

    pub(crate) async fn is_gone(&self, id: &TableId) -> Result<bool, IngestError> {
        let ctx = self.session().await?;
        match self.current(&ctx, id).await {
            Ok(_) => Ok(false),
            Err(IngestError::TableNotFound(_)) => Ok(true),
            Err(error) => Err(error),
        }
    }
}

#[tonic::async_trait]
impl IngestSink for SessionSink {
    async fn schema(&self, table: &TableId) -> Result<SchemaRef, IngestError> {
        let ctx = self.session().await?;
        Ok(self.current(&ctx, table).await?.schema)
    }

    async fn committed_sequence(&self, table: &TableId) -> Result<Option<u64>, IngestError> {
        let ctx = self.session().await?;
        let current = self.current(&ctx, table).await?;
        sequence_of(table, current.properties.get(SEQUENCE_PROPERTY))
    }

    async fn append(
        &self,
        table: &TableId,
        batches: Vec<RecordBatch>,
        after: Option<u64>,
        through: u64,
    ) -> Result<(), IngestError> {
        let ctx = self.session().await?;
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
            let plan = plan_direct_append(&ctx, table_name(table), batches, swap).await?;
            let jobs = ctx.extension::<JobService>()?;
            let stream = jobs.runner().execute(&ctx, plan).await?;
            stream.try_collect::<Vec<_>>().await?;
            Ok::<_, DataFusionError>(())
        };
        if let Err(error) = run.await {
            return Err(match PropertySwapConflict::of(&error) {
                Some(conflict) if conflict.replaced => IngestError::TableNotFound(table.clone()),
                Some(conflict) => IngestError::SequenceConflict {
                    table: table.clone(),
                    expected: after,
                    committed: sequence_of(table, conflict.found.as_ref())?,
                },
                None => match self.current(&ctx, table).await {
                    Err(gone @ IngestError::TableNotFound(_)) => gone,
                    _ => IngestError::sink(error),
                },
            });
        }
        #[cfg(test)]
        pause(&self.pauses.after_commit).await;
        Ok(())
    }
}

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

fn plain(error: &DataFusionError) -> String {
    match error {
        DataFusionError::Plan(message) => message.clone(),
        other => other.to_string(),
    }
}
