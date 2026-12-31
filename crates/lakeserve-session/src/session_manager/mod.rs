mod actor;
mod session;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use datafusion::prelude::SessionContext;
use lakeserve_common::actor::{ActorHandle, ActorSystem};
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common::telemetry::{SpanAttribute, span_with_parent_or_root};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::{ActivityTracker, SessionLease};
use lakeserve_telemetry::telemetry::global_system_event_reporter;
use tokio::sync::oneshot;

use crate::error::{SessionError, SessionResult};
use crate::session_factory::{ServerSessionInfo, SessionFactory, SessionJobRunnerFactory};
pub(crate) use crate::session_manager::actor::{SessionManagerActor, SessionManagerMessage};
pub use crate::session_manager::actor::{SessionManagerComponents, SessionManagerOptions};
use crate::session_manager::session::{Evicted, Sessions};

/// The sessions of a server. A request creates the session it needs in its own task, so that
/// sessions are created side by side, and the actor keeps them from then on. At most
/// `max_sessions` run at once: a new session beyond them closes the one idle the longest, if it
/// has been idle for a minute with no operation running.
#[derive(Clone)]
pub struct SessionManager {
    handle: ActorHandle<SessionManagerActor>,
    sessions: Sessions,
    max_sessions: Option<usize>,
    server_owned: bool,
    session_factory: Arc<dyn SessionFactory<ServerSessionInfo>>,
    job_runner_factory: Arc<dyn SessionJobRunnerFactory>,
}

impl fmt::Debug for SessionManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionManager").finish()
    }
}

impl SessionManager {
    pub fn try_new(
        options: SessionManagerOptions,
        components: SessionManagerComponents,
        system: &mut ActorSystem,
    ) -> SessionResult<Self> {
        let SessionManagerComponents {
            session_factory,
            job_runner_factory,
            event_reporter,
        } = components;
        let sessions = Sessions::default();
        let max_sessions = options.max_sessions;
        let handle =
            system.spawn::<SessionManagerActor>((options, event_reporter, Arc::clone(&sessions)));
        Ok(Self {
            handle,
            sessions,
            max_sessions: Some(max_sessions),
            server_owned: false,
            session_factory: Arc::from(session_factory),
            job_runner_factory: Arc::from(job_runner_factory),
        })
    }

    /// A handle whose sessions count against the same limit but cannot be addressed by clients.
    pub fn server_owned(&self) -> Self {
        Self {
            server_owned: true,
            ..self.clone()
        }
    }

    /// A private handle for background jobs that do not occupy a client session.
    pub fn for_background_jobs(&self) -> Self {
        Self {
            max_sessions: None,
            ..self.server_owned()
        }
    }

    fn session_key(&self, id: String) -> SessionResult<String> {
        const PREFIX: &str = "lakeserve-internal-";
        if self.server_owned {
            Ok(format!("{PREFIX}{id}"))
        } else if id.starts_with(PREFIX) {
            Err(SessionError::invalid("reserved server session ID"))
        } else {
            Ok(id)
        }
    }

    /// The context of the session, created if there is none. Requests that race to create the
    /// same session all get the one that is kept first. A session that fails to be created leaves
    /// nothing behind, and none is created for the ID of a session that was closed and is still
    /// remembered, or while `max_sessions` run and none of them may be closed to make room.
    pub async fn get_or_create_session_context(
        &self,
        session_id: String,
        user_id: String,
    ) -> SessionResult<SessionContext> {
        let (context, _) = self.session_context(session_id, user_id, false).await?;
        Ok(context)
    }

    /// The context of the session, created as [`Self::get_or_create_session_context`] creates
    /// it, and a lease that holds it open until dropped, for a connection that lives as long as
    /// its session: the session is neither closed by its idle timeout nor to make room for a new
    /// one meanwhile. Closing it on purpose, as [`Self::delete_session`] does, still closes it,
    /// which the lease tells.
    pub async fn lease_session(
        &self,
        session_id: String,
        user_id: String,
    ) -> SessionResult<(SessionContext, SessionLease)> {
        let (context, lease) = self.session_context(session_id, user_id, true).await?;
        let lease = lease.ok_or_else(|| {
            SessionError::internal("the session has no activity tracker to lease it by")
        })?;
        Ok((context, lease))
    }

    /// The context of the session, created if there is none, and a lease on it if `lease`, taken
    /// while no other request can close it.
    async fn session_context(
        &self,
        session_id: String,
        user_id: String,
        lease: bool,
    ) -> SessionResult<(SessionContext, Option<SessionLease>)> {
        let session_id = self.session_key(session_id)?;
        let leased = |context: SessionContext| {
            let lease = lease
                .then(|| context.extension::<ActivityTracker>().ok())
                .flatten()
                .map(|tracker| tracker.lease());
            (context, lease)
        };
        {
            let sessions = self.sessions.lock()?;
            if let Some(context) = sessions.use_context(&session_id) {
                return context.map(leased);
            }
            if let Some(limit) = self.max_sessions {
                sessions.check_room(limit)?;
            }
        }
        // TODO: The session ID is used in various storage paths, so it is assumed to be unique
        //   across all session managers, and it should contain only valid characters for a
        //   path segment. Right now the session ID is generated as a UUID by the Spark client,
        //   so this is true in practice, but we may still want some validation here.
        let context = {
            let span = span_with_parent_or_root("SessionManager::create_session_context")
                .with_property(|| (SpanAttribute::SESSION_ID, session_id.clone()));
            let _guard = span.set_local_parent();
            let info = ServerSessionInfo {
                session_id: session_id.clone(),
                user_id: user_id.clone(),
                session_manager: self.handle.clone(),
                job_runner: Some(self.job_runner_factory.create(session_id.clone())?),
            };
            self.session_factory.create(info)?
        };
        let created_at = Utc::now();
        let (active_at, evicted, lease) = {
            let mut sessions = self.sessions.lock()?;
            if let Some(context) = sessions.use_context(&session_id) {
                return context.map(leased);
            }
            let evicted = match self.max_sessions {
                Some(limit) => sessions.make_room(limit)?,
                None => None,
            };
            sessions.insert(
                session_id.clone(),
                context.clone(),
                self.max_sessions.is_none(),
            );
            let active_at = context
                .extension::<ActivityTracker>()
                .and_then(|tracker| tracker.track_activity())
                .ok();
            let (_, lease) = leased(context.clone());
            (active_at, evicted, lease)
        };
        let evicted = evicted.map(
            |Evicted {
                 session_id,
                 context,
                 forgotten,
             }| SessionManagerMessage::SessionEvicted {
                session_id,
                context,
                forgotten,
            },
        );
        let created = SessionManagerMessage::SessionCreated {
            session_id,
            user_id,
            created_at,
            active_at,
        };
        self.deliver(evicted.into_iter().chain([created])).await?;
        Ok((context, lease))
    }

    /// Sends the actor `messages`, in turn, also if the request that sends them is cancelled
    /// meanwhile, as when its client goes away: an evicted session still has to be closed, and a
    /// new one recorded and probed. They are sent at once while the mailbox has room, as it has
    /// but for a server that opens sessions faster than it records them, and from a task of
    /// their own, which waits for room, if not.
    async fn deliver(
        &self,
        messages: impl IntoIterator<Item = SessionManagerMessage>,
    ) -> SessionResult<()> {
        let mut messages = messages.into_iter();
        while let Some(message) = messages.next() {
            let Some(waiting) = self.handle.try_send(message)? else {
                continue;
            };
            let handle = self.handle.clone();
            let waiting = std::iter::once(waiting).chain(messages).collect::<Vec<_>>();
            return tokio::spawn(async move {
                for message in waiting {
                    handle.send(message).await?;
                }
                SessionResult::Ok(())
            })
            .await
            .map_err(|e| SessionError::internal(format!("failed to record session: {e}")))?;
        }
        Ok(())
    }

    /// Closes the session, whose ID the server then remembers, so that a later request that names
    /// it is refused. Succeeds without effect for a session that is not running.
    pub async fn delete_session(&self, session_id: String) -> SessionResult<()> {
        let session_id = self.session_key(session_id)?;
        let (tx, rx) = oneshot::channel();
        let message = SessionManagerMessage::DeleteSession {
            session_id,
            result: tx,
        };
        self.handle.send(message).await?;
        rx.await
            .map_err(|e| SessionError::internal(format!("failed to delete session: {e}")))?
    }

    /// Closes the session if no later request may need it, see [`ActivityTracker::kept`], and
    /// does nothing otherwise. The server does not remember it as closed: a later request that
    /// names it gets a new session under its ID, in which it finds nothing missing.
    pub async fn release_session(&self, session_id: String) -> SessionResult<()> {
        let session_id = self.session_key(session_id)?;
        let Some(context) = self.sessions.lock()?.release(&session_id) else {
            return Ok(());
        };
        self.deliver([SessionManagerMessage::SessionReleased {
            session_id,
            context,
        }])
        .await
    }

    /// The contexts of the sessions that are running.
    pub fn running_contexts(&self) -> SessionResult<Vec<SessionContext>> {
        Ok(self.sessions.lock()?.contexts().cloned().collect())
    }

    /// Shut down the session manager and all resources it owns.
    pub async fn shutdown(&self) -> SessionResult<()> {
        let (tx, rx) = oneshot::channel();
        self.handle
            .send(SessionManagerMessage::Shutdown { result: tx })
            .await?;
        rx.await.map_err(|e| {
            SessionError::internal(format!("failed to shut down session manager: {e}"))
        })?;
        Ok(())
    }
}

/// Creates the session manager. Sessions execute plans with job runners from
/// `job_runner_factory`.
pub fn create_session_manager(
    config: &AppConfig,
    runtime: RuntimeHandle,
    session_factory: Box<dyn SessionFactory<ServerSessionInfo>>,
    job_runner_factory: Box<dyn SessionJobRunnerFactory>,
    system: &mut ActorSystem,
) -> SessionResult<SessionManager> {
    let options = SessionManagerOptions::new(runtime)
        .with_session_timeout(Duration::from_secs(config.spark.session_timeout_secs))
        .with_max_sessions(config.spark.max_sessions)
        .with_options(
            config
                .raw()
                .map_err(|e| SessionError::internal(e.to_string()))?,
        );
    let components = SessionManagerComponents {
        session_factory,
        job_runner_factory,
        event_reporter: global_system_event_reporter().ok_or_else(|| {
            SessionError::internal("telemetry is not initialized for system store")
        })?,
    };
    SessionManager::try_new(options, components, system)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use datafusion::common::{Result, internal_err};
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionConfig;
    use futures::FutureExt;
    use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
    use lakeserve_common_datafusion::session::activity::ActivityTracker;
    use lakeserve_common_datafusion::session::job::{JobAnalysis, JobRunner};
    use lakeserve_common_datafusion::session::topology::{
        Classification, ProcessResources, Topology,
    };
    use lakeserve_telemetry::events::SystemEventReporter;
    use opentelemetry::InstrumentationScope;
    use opentelemetry::logs::{AnyValue, LoggerProvider};
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::logs::{LogProcessor, SdkLogRecord, SdkLoggerProvider};
    use tokio::runtime::Handle;

    use super::*;
    use crate::session_manager::session::{CLOSED_SESSIONS_KEPT, EVICTABLE_AFTER_IDLE};

    const TIMEOUT: Duration = Duration::from_secs(900);

    struct Sessions;

    impl SessionFactory<ServerSessionInfo> for Sessions {
        fn create(&self, _: ServerSessionInfo) -> Result<SessionContext> {
            Ok(SessionContext::new_with_config(
                SessionConfig::new().with_extension(Arc::new(ActivityTracker::new())),
            ))
        }
    }

    /// Fails to create the first session, and creates the others.
    #[derive(Default)]
    struct FailingOnce {
        failed: AtomicBool,
    }

    impl SessionFactory<ServerSessionInfo> for FailingOnce {
        fn create(&self, info: ServerSessionInfo) -> Result<SessionContext> {
            if self.failed.swap(true, Ordering::SeqCst) {
                Sessions.create(info)
            } else {
                internal_err!("no session in this test")
            }
        }
    }

    struct Runners;

    impl SessionJobRunnerFactory for Runners {
        fn create(&self, _: String) -> SessionResult<Box<dyn JobRunner>> {
            Ok(Box::new(Idle))
        }
    }

    struct Idle;

    #[async_trait::async_trait]
    impl JobRunner for Idle {
        async fn execute(
            &self,
            _: &SessionContext,
            _: Arc<dyn ExecutionPlan>,
        ) -> Result<SendableRecordBatchStream> {
            internal_err!("no execution in this test")
        }

        async fn execute_analyzed(
            &self,
            _: &SessionContext,
            _: Arc<dyn ExecutionPlan>,
            _: Arc<JobAnalysis>,
        ) -> Result<SendableRecordBatchStream> {
            internal_err!("no execution in this test")
        }

        fn explain(&self, _: &SessionContext, _: Arc<dyn ExecutionPlan>) -> Result<Option<String>> {
            Ok(None)
        }

        fn topology(&self) -> Arc<Topology> {
            Arc::new(Topology::local(ProcessResources::with_cores(4), 0))
        }

        fn classify(
            &self,

            _: &Arc<dyn ExecutionPlan>,

            _: &SessionConfig,
        ) -> Result<Classification> {
            Ok(Classification::local())
        }

        async fn stop(&self) {}
    }

    /// Keeps the events that a session manager reports.
    #[derive(Debug, Default, Clone)]
    struct Events(Arc<std::sync::Mutex<Vec<String>>>);

    impl LogProcessor for Events {
        fn emit(&self, record: &mut SdkLogRecord, _: &InstrumentationScope) {
            if let Some(AnyValue::String(body)) = record.body() {
                self.0.lock().unwrap().push(body.to_string());
            }
        }

        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }
    }

    fn manager(system: &mut ActorSystem) -> SessionManager {
        manager_with(system, Box::new(Sessions), usize::MAX)
    }

    fn manager_with(
        system: &mut ActorSystem,
        session_factory: Box<dyn SessionFactory<ServerSessionInfo>>,
        max_sessions: usize,
    ) -> SessionManager {
        manager_that_reports(system, session_factory, max_sessions, Events::default())
    }

    fn manager_that_reports(
        system: &mut ActorSystem,
        session_factory: Box<dyn SessionFactory<ServerSessionInfo>>,
        max_sessions: usize,
        events: Events,
    ) -> SessionManager {
        let runtime = RuntimeHandle::new(Handle::current(), Handle::current());
        let options = SessionManagerOptions::new(runtime)
            .with_session_timeout(TIMEOUT)
            .with_max_sessions(max_sessions);
        let components = SessionManagerComponents {
            session_factory,
            job_runner_factory: Box::new(Runners),
            event_reporter: SystemEventReporter::new(
                (SdkLoggerProvider::builder()
                    .with_log_processor(events)
                    .build())
                .logger("test"),
            ),
        };
        SessionManager::try_new(options, components, system).unwrap()
    }

    async fn session(manager: &SessionManager) -> SessionResult<SessionContext> {
        named(manager, "session").await
    }

    async fn named(manager: &SessionManager, session_id: &str) -> SessionResult<SessionContext> {
        manager
            .get_or_create_session_context(session_id.to_string(), "user".to_string())
            .await
    }

    #[tokio::test]
    async fn server_owned_sessions_have_separate_handles() {
        let mut system = ActorSystem::new();
        let public = manager(&mut system);
        let internal = session(&public.server_owned()).await.unwrap();
        let client = session(&public).await.unwrap();
        assert!(!Arc::ptr_eq(&internal.state_ref(), &client.state_ref()));
        assert!(named(&public, "lakeserve-internal-session").await.is_err());
        assert!(
            public
                .delete_session("lakeserve-internal-session".into())
                .await
                .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_in_use_stays_and_goes_once_idle_for_the_timeout() {
        let mut system = ActorSystem::new();
        let manager = manager(&mut system);
        let created = session(&manager).await.unwrap();
        for _ in 0..3 {
            tokio::time::sleep(TIMEOUT / 2).await;
            let used = session(&manager).await.unwrap();
            assert!(Arc::ptr_eq(&created.state_ref(), &used.state_ref()));
        }
        tokio::time::sleep(TIMEOUT - Duration::from_secs(1)).await;
        assert!(session(&manager).await.is_ok());
        tokio::time::sleep(TIMEOUT + Duration::from_secs(1)).await;
        let error = session(&manager).await.err().unwrap().to_string();
        assert!(error.contains("INVALID_HANDLE.SESSION_CLOSED"), "{error}");
        assert!(manager.running_contexts().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_leased_session_is_neither_timed_out_nor_closed_for_a_new_one() {
        let mut system = ActorSystem::new();
        let manager = manager_with(&mut system, Box::new(Sessions), 1);
        let (context, lease) = manager
            .lease_session("pg".to_string(), "user".to_string())
            .await
            .unwrap();
        // Idle far beyond the timeout and the eviction delay, it stays.
        tokio::time::sleep(TIMEOUT * 3).await;
        let error = named(&manager, "other").await.err().unwrap();
        assert!(is_full(&error), "{error}");
        let used = named(&manager, "pg").await.unwrap();
        assert!(Arc::ptr_eq(&context.state_ref(), &used.state_ref()));
        assert!(!lease.is_closed());
        // Released, it times out as any other session.
        drop(lease);
        tokio::time::sleep(TIMEOUT + Duration::from_secs(1)).await;
        let error = named(&manager, "pg").await.err().unwrap().to_string();
        assert!(error.contains("INVALID_HANDLE.SESSION_CLOSED"), "{error}");

        // A leased session closed on purpose tells its lease.
        let (_, lease) = manager
            .lease_session("closed".to_string(), "user".to_string())
            .await
            .unwrap();
        manager.delete_session("closed".to_string()).await.unwrap();
        assert!(lease.is_closed());
        assert!(
            manager
                .lease_session("closed".to_string(), "user".to_string())
                .await
                .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_has_one_idle_probe_however_often_it_is_used() {
        let mut system = ActorSystem::new();
        let manager = manager(&mut system);
        let metrics = Handle::current().metrics();
        session(&manager).await.unwrap();
        let tasks = metrics.num_alive_tasks();
        for _ in 0..100 {
            session(&manager).await.unwrap();
        }
        assert_eq!(metrics.num_alive_tasks(), tasks);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn requests_that_race_to_create_a_session_get_the_same_one() {
        let mut system = ActorSystem::new();
        let manager = manager(&mut system);
        let requests: Vec<_> = (0..16)
            .map(|_| {
                let manager = manager.clone();
                tokio::spawn(async move { session(&manager).await.unwrap() })
            })
            .collect();
        let mut sessions = vec![];
        for request in requests {
            sessions.push(request.await.unwrap());
        }
        for used in &sessions {
            assert!(Arc::ptr_eq(&sessions[0].state_ref(), &used.state_ref()));
        }
        assert!(Arc::ptr_eq(
            &sessions[0].state_ref(),
            &session(&manager).await.unwrap().state_ref()
        ));
    }

    #[tokio::test]
    async fn a_session_that_failed_to_be_created_leaves_nothing_behind() {
        let mut system = ActorSystem::new();
        let manager = manager_with(&mut system, Box::<FailingOnce>::default(), usize::MAX);
        let error = session(&manager).await.err().unwrap().to_string();
        assert!(error.contains("no session in this test"), "{error}");
        assert!(manager.running_contexts().unwrap().is_empty());
        assert!(session(&manager).await.is_ok());
    }

    #[tokio::test]
    async fn a_closed_session_is_refused_while_the_server_remembers_it() {
        let mut system = ActorSystem::new();
        let manager = manager(&mut system);
        for n in 0..=CLOSED_SESSIONS_KEPT {
            let session_id = n.to_string();
            named(&manager, &session_id).await.unwrap();
            manager.delete_session(session_id).await.unwrap();
        }
        assert!(manager.running_contexts().unwrap().is_empty());
        // The most recently closed are refused.
        for n in [1, CLOSED_SESSIONS_KEPT] {
            let error = named(&manager, &n.to_string())
                .await
                .err()
                .unwrap()
                .to_string();
            assert!(error.contains("INVALID_HANDLE.SESSION_CLOSED"), "{error}");
        }
        // As in Spark Connect, releasing a closed or unknown session succeeds and creates none.
        manager.delete_session("1".to_string()).await.unwrap();
        manager.delete_session("unknown".to_string()).await.unwrap();
        assert!(manager.running_contexts().unwrap().is_empty());
        let error = named(&manager, "1").await.err().unwrap().to_string();
        assert!(error.contains("INVALID_HANDLE.SESSION_CLOSED"), "{error}");
        // The oldest is forgotten, and its ID starts a new session.
        assert!(named(&manager, "0").await.is_ok());
    }

    /// Whether `error` refuses a new session because every one that runs is in use.
    fn is_full(error: &SessionError) -> bool {
        matches!(error, SessionError::Unavailable(message)
            if message.contains("spark.max_sessions") && message.contains("in the last minute"))
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_session_beyond_the_most_that_may_run_closes_the_one_idle_the_longest() {
        let mut system = ActorSystem::new();
        let manager = manager_with(&mut system, Box::new(Sessions), 2);
        named(&manager, "a").await.unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
        named(&manager, "b").await.unwrap();
        tokio::time::sleep(EVICTABLE_AFTER_IDLE).await;
        named(&manager, "c").await.unwrap();
        assert_eq!(manager.running_contexts().unwrap().len(), 2);
        let error = named(&manager, "a").await.err().unwrap().to_string();
        assert!(error.contains("INVALID_HANDLE.SESSION_CLOSED"), "{error}");
        assert!(named(&manager, "b").await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_used_in_the_last_minute_is_not_closed_for_a_new_one() {
        let mut system = ActorSystem::new();
        let manager = manager_with(&mut system, Box::new(Sessions), 2);
        named(&manager, "a").await.unwrap();
        named(&manager, "b").await.unwrap();
        tokio::time::sleep(EVICTABLE_AFTER_IDLE - Duration::from_secs(1)).await;
        let error = named(&manager, "c").await.err().unwrap();
        assert!(is_full(&error), "{error}");
        assert_eq!(manager.running_contexts().unwrap().len(), 2);
        // A session that was closed makes room as well.
        manager.delete_session("b".to_string()).await.unwrap();
        assert!(named(&manager, "c").await.is_ok());
        let error = named(&manager, "d").await.err().unwrap();
        assert!(is_full(&error), "{error}");
        // Once idle for a minute, the one idle the longest is closed for the next.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(named(&manager, "d").await.is_ok());
        let error = named(&manager, "a").await.err().unwrap().to_string();
        assert!(error.contains("INVALID_HANDLE.SESSION_CLOSED"), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_with_an_operation_running_is_neither_closed_for_a_new_one_nor_idle() {
        let mut system = ActorSystem::new();
        let manager = manager_with(&mut system, Box::new(Sessions), 1);
        let context = named(&manager, "a").await.unwrap();
        let tracker = context.extension::<ActivityTracker>().unwrap();
        let operation = tracker.begin_operation();
        tokio::time::sleep(TIMEOUT * 3).await;
        let error = named(&manager, "b").await.err().unwrap();
        assert!(is_full(&error), "{error}");
        assert_eq!(manager.running_contexts().unwrap().len(), 1);
        assert_eq!(tracker.running_operations(), 1);
        // Its idle time counts from when the operation ends.
        drop(operation);
        tokio::time::sleep(EVICTABLE_AFTER_IDLE - Duration::from_secs(1)).await;
        let error = named(&manager, "b").await.err().unwrap();
        assert!(is_full(&error), "{error}");
        tokio::time::sleep(TIMEOUT).await;
        assert!(manager.running_contexts().unwrap().is_empty());
        let error = named(&manager, "a").await.err().unwrap().to_string();
        assert!(error.contains("INVALID_HANDLE.SESSION_CLOSED"), "{error}");
        assert!(named(&manager, "b").await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_released_session_makes_room_and_its_id_starts_a_new_one() {
        let mut system = ActorSystem::new();
        let manager = manager_with(&mut system, Box::new(Sessions), 1);
        for n in 0..CLOSED_SESSIONS_KEPT + 10 {
            let session_id = n.to_string();
            named(&manager, &session_id).await.unwrap();
            manager.release_session(session_id).await.unwrap();
        }
        assert!(manager.running_contexts().unwrap().is_empty());
        let first = named(&manager, "0").await.unwrap();
        // It is an ordinary session from here on, as a request named it again.
        let again = named(&manager, "0").await.unwrap();
        assert!(Arc::ptr_eq(&first.state_ref(), &again.state_ref()));
        manager.release_session("0".to_string()).await.unwrap();
        assert_eq!(manager.running_contexts().unwrap().len(), 1);
        manager
            .release_session("unknown".to_string())
            .await
            .unwrap();
    }

    /// A request that is cancelled while it waits for the record of its session would release the
    /// session before that, and leave it recorded as running.
    #[tokio::test]
    async fn a_session_is_recorded_and_released_without_a_wait() {
        let mut system = ActorSystem::new();
        let manager = manager(&mut system);
        for _ in 0..3 {
            assert!(session(&manager).now_or_never().unwrap().is_ok());
            let released = manager.release_session("session".to_string());
            assert!(released.now_or_never().unwrap().is_ok());
        }
    }

    /// Clients that go away while the mailbox is full release their sessions before those are
    /// recorded.
    #[tokio::test]
    async fn a_session_released_before_its_record_is_not_recorded_as_running() {
        let mut system = ActorSystem::new();
        let events = Events::default();
        let manager =
            manager_that_reports(&mut system, Box::new(Sessions), usize::MAX, events.clone());
        for (session_id, running) in [("kept", true), ("released", false)] {
            named(&manager, session_id).await.unwrap();
            if !running {
                let released = manager.release_session(session_id.to_string());
                released.await.unwrap();
            }
            // A message that is answered comes after those before it.
            let _ = manager.delete_session("none".to_string()).await;
            events.0.lock().unwrap().clear();
            let created = SessionManagerMessage::SessionCreated {
                session_id: session_id.to_string(),
                user_id: "user".to_string(),
                created_at: Utc::now(),
                active_at: None,
            };
            assert!(manager.handle.send(created).await.is_ok());
            let _ = manager.delete_session("none".to_string()).await;
            let recorded = events
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.contains("RUNNING"));
            assert_eq!(recorded, running, "{session_id}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn releasing_sessions_does_not_forget_the_closed_ones() {
        let mut system = ActorSystem::new();
        let manager = manager(&mut system);
        named(&manager, "closed").await.unwrap();
        manager.delete_session("closed".to_string()).await.unwrap();
        for n in 0..=CLOSED_SESSIONS_KEPT {
            named(&manager, &n.to_string()).await.unwrap();
            manager.release_session(n.to_string()).await.unwrap();
        }
        let error = named(&manager, "closed").await.err().unwrap().to_string();
        assert!(error.contains("INVALID_HANDLE.SESSION_CLOSED"), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_that_was_changed_or_is_leased_is_not_released() {
        let mut system = ActorSystem::new();
        let manager = manager(&mut system);
        let changed = named(&manager, "changed").await.unwrap();
        changed.extension::<ActivityTracker>().unwrap().keep();
        manager
            .release_session("changed".to_string())
            .await
            .unwrap();
        let used = named(&manager, "changed").await.unwrap();
        assert!(Arc::ptr_eq(&changed.state_ref(), &used.state_ref()));
        let (_, lease) = manager
            .lease_session("leased".to_string(), "user".to_string())
            .await
            .unwrap();
        manager.release_session("leased".to_string()).await.unwrap();
        assert!(!lease.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn a_closed_session_leaves_no_task_waiting_to_probe_it() {
        let mut system = ActorSystem::new();
        let manager = manager(&mut system);
        let metrics = Handle::current().metrics();
        session(&manager).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let tasks = metrics.num_alive_tasks();
        for n in 0..100 {
            let id = n.to_string();
            named(&manager, &id).await.unwrap();
            if n % 2 == 0 {
                manager.release_session(id).await.unwrap();
            } else {
                manager.delete_session(id).await.unwrap();
            }
        }
        // Far less than the timeout, after which the probes would have ended by themselves.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(metrics.num_alive_tasks(), tasks);
        // The session that still runs keeps its probe.
        tokio::time::sleep(TIMEOUT).await;
        assert!(manager.running_contexts().unwrap().is_empty());
    }
}
