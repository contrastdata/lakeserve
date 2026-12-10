//! SQL in this process, without a listener: `lakeserve local` runs statements through the same
//! service that Spark Connect and HTTP clients use, with its sessions and admission, and takes the
//! rows of each result as Arrow batches.

use std::io::Cursor;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::ipc::reader::StreamReader;
use futures::StreamExt;
use lakeserve_common::actor::ActorSystem;
use lakeserve_common::config::AppConfig;
use lakeserve_ingest::BufferStats;
use tonic::Status;
use uuid::Uuid;

use crate::entrypoint::ServerServices;
use crate::local_insert::LocalInserts;
use crate::server::SparkConnectServer;
use crate::session_manager::create_spark_session_manager;
use crate::spark::connect::execute_plan_response::{ResponseType, SqlCommandResult};
use crate::spark::connect::{LocalRelation, Relation, relation};

/// The user that local statements run as.
const USER_ID: &str = "local";

/// One session of a server that serves no clients: statements run one after another in it, so
/// that `USE`, `SET` and temporary views carry over from one to the next.
pub struct LocalServer {
    server: SparkConnectServer,
    inserts: Arc<LocalInserts>,
    system: ActorSystem,
    session: String,
}

impl LocalServer {
    /// A server with `services`, whose password, if any, is not used: nothing connects to it.
    pub fn try_new(
        config: Arc<AppConfig>,
        services: ServerServices,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let ServerServices {
            runtime,
            resources,
            job_runners,
            admission,
            queries,
            ..
        } = services;
        let inserts = LocalInserts::new(&config.insert);
        let mut system = ActorSystem::new();
        let sessions = create_spark_session_manager(
            config,
            runtime,
            resources,
            job_runners,
            None,
            &mut system,
        )?;
        let server = SparkConnectServer::new(sessions, admission, queries);
        Ok(Self {
            server,
            inserts,
            system,
            session: Uuid::new_v4().to_string(),
        })
    }

    /// Statistics for local insert buffering in this session.
    pub fn insert_stats(&self) -> BufferStats {
        self.inserts.stats()
    }

    /// Runs the statement `sql` and gives each batch of its result to `rows` as it arrives: the
    /// rows of a query, or the result of a command, which runs to its end first, but for the
    /// `value = true` that commands such as `CREATE TABLE` answer with. A failure is the message a
    /// Spark Connect client would get.
    pub async fn run<F>(&self, sql: String, mut rows: F) -> Result<(), String>
    where
        F: FnMut(RecordBatch) -> Result<(), String>,
    {
        let message = |status: Status| status.message().to_string();
        let ctx = self
            .server
            .session_manager()
            .get_or_create_session_context(self.session.clone(), USER_ID.to_string())
            .await
            .map_err(|e| e.to_string())?;
        {
            let state_ref = ctx.state_ref();
            let mut state = state_ref.write();
            if state.config().get_extension::<LocalInserts>().is_none() {
                state.config_mut().set_extension(Arc::clone(&self.inserts));
            }
        }
        self.inserts.prepare_for_statement(&ctx, &sql).await?;
        let mut responses = self
            .server
            .execute_sql(self.session.clone(), USER_ID.to_string(), sql, None)
            .await
            .map_err(|e| message(e.into()))?;
        while let Some(response) = responses.next().await {
            let response = response.map_err(message)?;
            let (data, command) = match response.response_type {
                Some(ResponseType::ArrowBatch(batch)) => (batch.data, false),
                Some(ResponseType::SqlCommandResult(SqlCommandResult {
                    relation:
                        Some(Relation {
                            rel_type:
                                Some(relation::RelType::LocalRelation(LocalRelation {
                                    data: Some(data),
                                    ..
                                })),
                            ..
                        }),
                })) => (data, true),
                _ => continue,
            };
            let reader =
                StreamReader::try_new(Cursor::new(data), None).map_err(|e| e.to_string())?;
            if command && is_acknowledgment(&reader.schema()) {
                continue;
            }
            for batch in reader {
                rows(batch.map_err(|e| e.to_string())?)?;
            }
        }
        Ok(())
    }

    /// Ends the session, flushing any buffered inserts, and waits for background work to stop.
    pub async fn shutdown(mut self) -> Result<(), Box<dyn std::error::Error>> {
        let flush = self.inserts.flush_on_exit().await;
        let session = self.server.session_manager().shutdown().await;
        self.system.join().await;
        flush.map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        session?;
        Ok(())
    }
}

/// Whether a command's result of `schema` only says that it ran: one boolean column, `value`.
fn is_acknowledgment(schema: &Schema) -> bool {
    matches!(schema.fields().as_ref(), [field]
        if field.name() == "value" && field.data_type() == &DataType::Boolean)
}
