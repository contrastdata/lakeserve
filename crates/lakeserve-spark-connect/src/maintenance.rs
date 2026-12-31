//! The server's table maintenance: the service of `lakeserve-maintenance-service` started over
//! a session of the server's own, and its status at `GET /v1/maintenance`.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::{Response, StatusCode};
use lakeserve_common::config::AppConfig;
use lakeserve_common_datafusion::session::activity::SessionLease;
use lakeserve_iceberg::file_counts::FileCounts;
use lakeserve_maintenance_service::{
    MaintenanceOptions, MaintenanceService, Sessions, SystemClock,
};
use lakeserve_session::session_manager::SessionManager;
use serde_json::json;
use tokio::sync::Mutex;
use uuid::Uuid;

/// The user that maintenance runs its statements as.
const USER_ID: &str = "lakeserve-maintenance";

/// Starts table maintenance if the configuration turns it on.
pub(crate) fn start(
    config: &AppConfig,
    sessions: SessionManager,
    counts: Arc<FileCounts>,
) -> Option<Arc<MaintenanceService>> {
    if !config.maintenance.enabled {
        return None;
    }
    let options = MaintenanceOptions {
        catalogs: config.maintenance.catalogs(&config.catalog),
        concurrency: config.maintenance.concurrency,
        startup_delay: std::time::Duration::from_secs(config.maintenance.startup_delay_secs),
        shutdown_grace: std::time::Duration::from_secs(config.maintenance.shutdown_grace_secs),
    };
    Some(MaintenanceService::start(
        options,
        Arc::new(ServerSessions::new(sessions)),
        counts,
        Arc::new(SystemClock),
    ))
}

/// A session of the server's own, held open by a lease, and opened again if the server closed it.
pub struct ServerSessions {
    sessions: SessionManager,
    user: &'static str,
    held: Mutex<Option<(SessionContext, SessionLease)>>,
}

impl ServerSessions {
    pub fn new(sessions: SessionManager) -> Self {
        Self::for_user(sessions.for_background_jobs(), USER_ID)
    }

    pub(crate) fn for_user(sessions: SessionManager, user: &'static str) -> Self {
        Self {
            sessions,
            user,
            held: Mutex::new(None),
        }
    }

    pub(crate) async fn context(&self) -> lakeserve_session::error::SessionResult<SessionContext> {
        let mut held = self.held.lock().await;
        if let Some((ctx, lease)) = held.as_ref()
            && !lease.is_closed()
        {
            return Ok(ctx.clone());
        }
        let (ctx, lease) = self
            .sessions
            .lease_session(Uuid::new_v4().to_string(), self.user.to_string())
            .await?;
        *held = Some((ctx.clone(), lease));
        Ok(ctx)
    }
}

#[async_trait]
impl Sessions for ServerSessions {
    async fn session(&self) -> Result<SessionContext> {
        self.context()
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))
    }
}

/// `GET /v1/maintenance`: the status of table maintenance as JSON.
pub fn status(service: Option<&MaintenanceService>) -> Response<Full<Bytes>> {
    let value = match service {
        Some(service) => serde_json::to_value(service.status())
            .unwrap_or_else(|error| json!({ "error": error.to_string() })),
        None => json!({ "enabled": false, "catalogs": [], "running": 0, "tables": [] }),
    };
    crate::http::json_response(StatusCode::OK, value)
}
