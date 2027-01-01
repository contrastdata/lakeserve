use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::common::{Result, internal_datafusion_err};
use lakeserve_common::spec;
use lakeserve_common::utils::datetime::get_system_timezone;
use lakeserve_common_datafusion::extension::SessionExtension;
use lakeserve_common_datafusion::session::config::SessionConfigProvider;
use lakeserve_plan::config::PlanConfig;

use crate::config::{ConfigKeyValue, SparkRuntimeConfig};
use crate::error::{SparkError, SparkResult};
use crate::executor::Executor;
use crate::spark::config::SparkConfigKey;
use crate::spark::connect::relation::RelType;

#[derive(Debug, Clone)]
pub(crate) struct SparkSessionOptions {
    pub execution_heartbeat_interval: Duration,
    /// How long an execution that can be reattached waits for its client after it went away.
    pub reattach_timeout: Duration,
}

/// The most parsed queries a session keeps for the requests that run them.
const MAX_PARSED_QUERIES: usize = 16;
/// The most IDs of ended operations a session remembers, so that an `ExecutePlan` sent again with
/// one of them is refused rather than run twice (Spark keeps such IDs the same way).
const MAX_ENDED_OPERATIONS: usize = 10_000;

/// A Spark session extension to the DataFusion [`SessionContext`].
///
/// [`SessionContext`]: datafusion::prelude::SessionContext
pub(crate) struct SparkSession {
    session_id: String,
    /// Identifies this session on this server, unlike the client's `session_id`: a session that
    /// the server lost, by a restart or idle timeout, and made again has another, by which the
    /// client learns that its earlier requests may not be known here.
    server_side_session_id: String,
    user_id: String,
    options: SparkSessionOptions,
    state: Mutex<SparkSessionState>,
}

impl Debug for SparkSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SparkSession")
            .field("session_id", &self.session_id)
            .field("user_id", &self.user_id)
            .field("options", &self.options)
            .finish()
    }
}

impl SessionExtension for SparkSession {
    fn name() -> &'static str {
        "spark session"
    }
}

impl SessionConfigProvider for SparkSession {
    fn session_user(&self) -> Option<&str> {
        Some(self.user_id())
    }

    fn get_options(&self, keys: &[&str]) -> Result<Vec<Option<String>>> {
        let state = self
            .state
            .lock()
            .map_err(|e| internal_datafusion_err!("{e}"))?;
        Ok(keys
            .iter()
            .map(|key| state.config.get_option(key).map(str::to_owned))
            .collect())
    }
}

impl SparkSession {
    pub(crate) fn try_new(
        session_id: String,
        user_id: String,
        options: SparkSessionOptions,
    ) -> SparkResult<Self> {
        let extension = Self {
            session_id,
            server_side_session_id: uuid::Uuid::new_v4().to_string(),
            user_id,
            options,
            state: Mutex::new(SparkSessionState::try_new()?),
        };
        let time_zone = get_system_timezone().to_string();
        extension.set_config(vec![ConfigKeyValue {
            key: SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE.to_string(),
            value: Some(time_zone.clone()),
        }])?;
        extension.derive_plan_config(|config| initial_plan_config(config, &time_zone))?;
        Ok(extension)
    }

    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }

    pub(crate) fn server_side_session_id(&self) -> &str {
        &self.server_side_session_id
    }

    /// Refuses a request from a client that saw another server-side session: one this server
    /// lost, with the operations the client may have started in it. Running the request in this
    /// session instead could repeat a write the lost session made.
    pub(crate) fn check_observed_server_side_session_id(
        &self,
        observed: Option<&str>,
    ) -> SparkResult<()> {
        match observed {
            Some(observed) if observed != self.server_side_session_id => {
                Err(SparkError::invalid(format!(
                    "[INVALID_HANDLE.SESSION_CHANGED] The handle {} is invalid. The existing \
                     Spark server driver instance has restarted. Please reconnect.",
                    self.session_id
                )))
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn user_id(&self) -> &str {
        &self.user_id
    }

    pub(crate) fn options(&self) -> &SparkSessionOptions {
        &self.options
    }

    pub(crate) fn plan_config(&self) -> SparkResult<Arc<PlanConfig>> {
        self.derive_plan_config(|config| PlanConfig::try_from(config))
    }

    /// The plan configuration of the session, from `derive` if its configuration changed since
    /// it was derived last.
    fn derive_plan_config(
        &self,
        derive: impl FnOnce(&SparkRuntimeConfig) -> SparkResult<PlanConfig>,
    ) -> SparkResult<Arc<PlanConfig>> {
        let mut state = self.state.lock()?;
        if let Some(config) = &state.plan_config {
            return Ok(Arc::clone(config));
        }
        let mut config = derive(&state.config)?;
        config.session_user_id = self.user_id().to_string();
        let config = Arc::new(config);
        state.plan_config = Some(Arc::clone(&config));
        Ok(config)
    }

    pub(crate) fn get_config(&self, key: &str) -> SparkResult<Option<String>> {
        let state = self.state.lock()?;
        Ok(state.config.get(key)?.map(ToString::to_string))
    }

    pub(crate) fn get_config_option(&self, key: &str) -> SparkResult<Option<String>> {
        let state = self.state.lock()?;
        Ok(state.config.get_option(key).map(ToString::to_string))
    }

    pub(crate) fn get_config_with_default(
        &self,
        key: &str,
        default: Option<&str>,
    ) -> SparkResult<Option<String>> {
        let state = self.state.lock()?;
        Ok(state
            .config
            .get_with_default(key, default)
            .map(ToString::to_string))
    }

    /// Sets every pair of `kv`, or none of them when one cannot be set.
    pub(crate) fn set_config(&self, kv: Vec<ConfigKeyValue>) -> SparkResult<()> {
        let kv = kv
            .into_iter()
            .map(|ConfigKeyValue { key, value }| match value {
                Some(value) => Ok((key, value)),
                None => Err(SparkError::invalid(format!(
                    "value is required for configuration: {key}"
                ))),
            })
            .collect::<SparkResult<Vec<_>>>()?;
        let mut state = self.state.lock()?;
        state.config.set_all(kv)?;
        state.plan_config = None;
        Ok(())
    }

    pub(crate) fn unset_config(&self, keys: Vec<String>) -> SparkResult<()> {
        let mut state = self.state.lock()?;
        state.plan_config = None;
        for key in keys {
            state.config.unset(&key)?
        }
        Ok(())
    }

    pub(crate) fn get_all_config(&self, prefix: Option<&str>) -> SparkResult<Vec<ConfigKeyValue>> {
        let state = self.state.lock()?;
        state.config.get_all(prefix)
    }

    pub(crate) fn add_native_config_key(&self, key: String) -> SparkResult<()> {
        self.state.lock()?.native_config_keys.insert(key);
        Ok(())
    }

    pub(crate) fn remove_native_config_key(&self, key: &str) -> SparkResult<()> {
        self.state.lock()?.native_config_keys.remove(key);
        Ok(())
    }

    pub(crate) fn native_config_keys(&self) -> SparkResult<Vec<String>> {
        Ok(self
            .state
            .lock()?
            .native_config_keys
            .iter()
            .cloned()
            .collect())
    }

    pub(crate) fn get_config_warnings(&self, kv: &[ConfigKeyValue]) -> SparkResult<Vec<String>> {
        let state = self.state.lock()?;
        Ok(state.config.get_warnings(kv))
    }

    pub(crate) fn get_config_warnings_by_keys(&self, keys: &[String]) -> SparkResult<Vec<String>> {
        let state = self.state.lock()?;
        Ok(state.config.get_warnings_by_keys(keys))
    }

    pub(crate) fn is_config_modifiable(&self, key: &str) -> SparkResult<bool> {
        let state = self.state.lock()?;
        Ok(state.config.is_modifiable(key))
    }

    /// Keeps the `query` parsed from `relation` for the request that runs the relation: a client
    /// sends a SQL query as a command first, and then the relation that the command returns.
    pub(crate) fn keep_parsed_query(
        &self,
        relation: RelType,
        query: spec::QueryNode,
    ) -> SparkResult<()> {
        let mut state = self.state.lock()?;
        if state.parsed_queries.len() == MAX_PARSED_QUERIES {
            state.parsed_queries.pop_front();
        }
        state.parsed_queries.push_back((relation, query));
        Ok(())
    }

    /// Takes the query kept for `relation`, if any.
    pub(crate) fn take_parsed_query(
        &self,
        relation: &RelType,
    ) -> SparkResult<Option<spec::QueryNode>> {
        let mut state = self.state.lock()?;
        let position = state
            .parsed_queries
            .iter()
            .position(|(kept, _)| kept == relation);
        Ok(position
            .and_then(|position| state.parsed_queries.remove(position))
            .map(|(_, query)| query))
    }

    /// Adds an execution to the session, unless its operation ID is that of an execution the
    /// session has or had: a client sends an `ExecutePlan` again with the same ID when it does
    /// not know whether the first one ran, and running it twice would repeat its writes.
    pub(crate) fn add_executor(&self, executor: Executor) -> SparkResult<Arc<Executor>> {
        let mut state = self.state.lock()?;
        let id = executor.metadata.operation_id.clone();
        if state.executors.contains_key(&id) || state.ended_operations.contains(&id) {
            return Err(SparkError::invalid(format!(
                "[INVALID_HANDLE.OPERATION_ALREADY_EXISTS] The handle {id} is invalid. \
                 Operation already exists."
            )));
        }
        let executor = Arc::new(executor);
        state.executors.insert(id, Arc::clone(&executor));
        Ok(executor)
    }

    pub(crate) fn get_executor(&self, id: &str) -> SparkResult<Option<Arc<Executor>>> {
        let state = self.state.lock()?;
        Ok(state.executors.get(id).cloned())
    }

    pub(crate) fn remove_executor(&self, id: &str) -> SparkResult<Option<Arc<Executor>>> {
        let mut state = self.state.lock()?;
        let removed = state.executors.remove_entry(id);
        if let Some((id, _)) = &removed {
            state.operation_ended(id.clone());
        }
        Ok(removed.map(|(_, executor)| executor))
    }

    /// Removes `executor`, unless another execution has its operation ID. The session keeps the
    /// ID from being run again if the execution `ran` its plan and so may have had effects.
    pub(crate) fn discard_executor(&self, executor: &Arc<Executor>, ran: bool) -> SparkResult<()> {
        let mut state = self.state.lock()?;
        let id = executor.metadata.operation_id.as_str();
        if state
            .executors
            .get(id)
            .is_some_and(|x| Arc::ptr_eq(x, executor))
        {
            state.executors.remove(id);
            if ran {
                state.operation_ended(id.to_string());
            }
        }
        Ok(())
    }

    pub(crate) fn executors(&self) -> SparkResult<Vec<Arc<Executor>>> {
        let state = self.state.lock()?;
        Ok(state.executors.values().cloned().collect())
    }

    pub(crate) fn executors_with_tag(&self, tag: &str) -> SparkResult<Vec<Arc<Executor>>> {
        let state = self.state.lock()?;
        Ok(state
            .executors
            .values()
            .filter(|executor| executor.metadata.tags.iter().any(|x| x == tag))
            .cloned()
            .collect())
    }
}

struct SparkSessionState {
    config: SparkRuntimeConfig,
    /// The plan configuration of `config`, until `config` changes.
    plan_config: Option<Arc<PlanConfig>>,
    native_config_keys: BTreeSet<String>,
    executors: HashMap<String, Arc<Executor>>,
    /// SQL relations with the queries parsed from them, oldest first.
    parsed_queries: VecDeque<(RelType, spec::QueryNode)>,
    /// The IDs of operations that left the session, oldest first in `ended_order`.
    ended_operations: HashSet<String>,
    ended_order: VecDeque<String>,
}

impl SparkSessionState {
    fn try_new() -> SparkResult<Self> {
        Ok(Self {
            config: SparkRuntimeConfig::try_new()?,
            plan_config: None,
            native_config_keys: BTreeSet::new(),
            executors: HashMap::new(),
            parsed_queries: VecDeque::new(),
            ended_operations: HashSet::new(),
            ended_order: VecDeque::new(),
        })
    }

    fn operation_ended(&mut self, id: String) {
        if self.ended_operations.insert(id.clone()) {
            self.ended_order.push_back(id);
        }
        if self.ended_order.len() > MAX_ENDED_OPERATIONS
            && let Some(oldest) = self.ended_order.pop_front()
        {
            self.ended_operations.remove(&oldest);
        }
    }
}

/// The plan configuration of a new session, whose `config` sets the system's `time_zone` alone:
/// derived from Spark's defaults for the first session, and copied for those after it. A client
/// that names no session makes one with every request.
fn initial_plan_config(config: &SparkRuntimeConfig, time_zone: &str) -> SparkResult<PlanConfig> {
    static INITIAL: Mutex<Option<PlanConfig>> = Mutex::new(None);
    let mut initial = INITIAL.lock()?;
    if let Some(initial) = &*initial
        && *initial.session_timezone == *time_zone
    {
        return Ok(initial.clone());
    }
    let derived = PlanConfig::try_from(config)?;
    *initial = Some(derived.clone());
    Ok(derived)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spark::connect::Sql;

    fn session() -> SparkResult<SparkSession> {
        SparkSession::try_new(
            "session".to_string(),
            "user".to_string(),
            SparkSessionOptions {
                execution_heartbeat_interval: Duration::from_secs(1),
                reattach_timeout: Duration::from_secs(1),
            },
        )
    }

    fn sql(query: &str) -> RelType {
        RelType::Sql(Sql {
            query: query.to_string(),
            ..Default::default()
        })
    }

    fn query() -> spec::QueryNode {
        spec::QueryNode::Empty {
            produce_one_row: true,
        }
    }

    fn executor(operation_id: &str) -> Executor {
        Executor::planning(crate::executor::ExecutorMetadata {
            operation_id: operation_id.to_string(),
            tags: vec![],
            reattachable: true,
            execution: std::sync::Weak::new(),
        })
    }

    fn already_exists(result: SparkResult<Arc<Executor>>) -> bool {
        matches!(result, Err(e) if e.to_string().contains("INVALID_HANDLE.OPERATION_ALREADY_EXISTS"))
    }

    #[test]
    fn an_operation_id_runs_once_while_it_is_known() -> SparkResult<()> {
        let session = session()?;
        let first = session.add_executor(executor("op"))?;
        // An ExecutePlan sent again while the first runs, or after it ended, would run it twice.
        assert!(already_exists(session.add_executor(executor("op"))));
        session.discard_executor(&first, true)?;
        assert!(already_exists(session.add_executor(executor("op"))));
        // One that failed before it ran its plan may be sent again.
        let unplanned = session.add_executor(executor("unplanned"))?;
        session.discard_executor(&unplanned, false)?;
        session.add_executor(executor("unplanned"))?;
        let other = session.add_executor(executor("other"))?;
        session.remove_executor("other")?;
        assert!(already_exists(session.add_executor(executor("other"))));
        drop(other);
        // The session forgets the oldest ended operations first.
        for index in 0..MAX_ENDED_OPERATIONS {
            let id = format!("op-{index}");
            session.add_executor(executor(&id))?;
            session.remove_executor(&id)?;
        }
        session.add_executor(executor("op"))?;
        assert!(already_exists(session.add_executor(executor("op-1"))));
        Ok(())
    }

    #[test]
    fn a_client_that_saw_another_server_session_is_refused() -> SparkResult<()> {
        let session = session()?;
        let id = session.server_side_session_id().to_string();
        assert_ne!(id, session.session_id());
        session.check_observed_server_side_session_id(None)?;
        session.check_observed_server_side_session_id(Some(&id))?;
        // The same client session made again, as after a restart, is another server session.
        let again = super::tests::session()?;
        let refused = again.check_observed_server_side_session_id(Some(&id));
        assert!(
            matches!(&refused, Err(e) if e.to_string().contains("INVALID_HANDLE.SESSION_CHANGED")),
            "{refused:?}"
        );
        Ok(())
    }

    #[test]
    fn a_parsed_query_is_taken_once_by_its_relation() -> SparkResult<()> {
        let session = session()?;
        session.keep_parsed_query(sql("SELECT 1"), query())?;
        assert_eq!(session.take_parsed_query(&sql("SELECT 2"))?, None);
        assert_eq!(session.take_parsed_query(&sql("SELECT 1"))?, Some(query()));
        assert_eq!(session.take_parsed_query(&sql("SELECT 1"))?, None);
        Ok(())
    }

    #[test]
    fn the_oldest_parsed_query_gives_way_to_a_new_one() -> SparkResult<()> {
        let session = session()?;
        for index in 0..=MAX_PARSED_QUERIES {
            session.keep_parsed_query(sql(&format!("SELECT {index}")), query())?;
        }
        assert_eq!(session.take_parsed_query(&sql("SELECT 0"))?, None);
        assert_eq!(session.take_parsed_query(&sql("SELECT 1"))?, Some(query()));
        Ok(())
    }

    #[test]
    fn a_new_session_plans_as_its_configuration_says() -> SparkResult<()> {
        for _ in 0..2 {
            let session = session()?;
            let mut derived = PlanConfig::try_from(&session.state.lock()?.config)?;
            derived.session_user_id = "user".to_string();
            assert_eq!(*session.plan_config()?, derived);
        }
        Ok(())
    }

    #[test]
    fn the_plan_config_follows_every_config_change() -> SparkResult<()> {
        let session = session()?;
        let initial = session.plan_config()?;
        assert!(initial.ansi_mode);
        session.set_config(vec![ConfigKeyValue {
            key: SparkConfigKey::SPARK_SQL_ANSI_ENABLED.to_string(),
            value: Some("false".to_string()),
        }])?;
        assert!(!session.plan_config()?.ansi_mode);
        session.set_config(vec![ConfigKeyValue {
            key: SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE.to_string(),
            value: Some("Asia/Tokyo".to_string()),
        }])?;
        let changed = session.plan_config()?;
        assert!(!changed.ansi_mode);
        assert_eq!(changed.session_timezone.as_ref(), "Asia/Tokyo");
        session.unset_config(vec![SparkConfigKey::SPARK_SQL_ANSI_ENABLED.to_string()])?;
        assert!(session.plan_config()?.ansi_mode);
        assert_eq!(session.plan_config()?.session_user_id, "user");
        assert_eq!(session.session_user(), Some("user"));
        Ok(())
    }

    fn set(session: &SparkSession, key: &str, value: &str) -> SparkResult<()> {
        session.set_config(vec![ConfigKeyValue {
            key: key.to_string(),
            value: Some(value.to_string()),
        }])
    }

    #[test]
    fn a_refused_setting_leaves_the_session_able_to_plan() -> SparkResult<()> {
        let session = session()?;
        let key = SparkConfigKey::SPARK_SQL_ANSI_ENABLED;
        set(&session, key, "false")?;
        assert!(!session.plan_config()?.ansi_mode);
        let refused = set(&session, key, "maybe");
        assert!(
            matches!(&refused, Err(e) if e.to_string().contains("[INVALID_CONF_VALUE.TYPE_MISMATCH]")),
            "{refused:?}"
        );
        assert_eq!(session.get_config(key)?.as_deref(), Some("false"));
        assert!(!session.plan_config()?.ansi_mode);
        Ok(())
    }

    #[test]
    fn booleans_are_set_in_any_case() -> SparkResult<()> {
        let session = session()?;
        let key = SparkConfigKey::SPARK_SQL_CASE_SENSITIVE;
        for (value, expected) in [
            ("TRUE", true),
            ("false", false),
            ("True", true),
            ("fAlSe", false),
        ] {
            set(&session, key, value)?;
            assert_eq!(session.get_config(key)?.as_deref(), Some(value));
            assert_eq!(session.plan_config()?.case_sensitive, expected, "{value}");
        }
        Ok(())
    }

    #[test]
    fn a_set_with_one_invalid_value_changes_nothing() -> SparkResult<()> {
        let session = session()?;
        let result = session.set_config(vec![
            ConfigKeyValue {
                key: SparkConfigKey::SPARK_SQL_ANSI_ENABLED.to_string(),
                value: Some("false".to_string()),
            },
            ConfigKeyValue {
                key: SparkConfigKey::SPARK_SQL_MAP_KEY_DEDUP_POLICY.to_string(),
                value: Some("first_win".to_string()),
            },
        ]);
        assert!(result.is_err());
        let key = SparkConfigKey::SPARK_SQL_ANSI_ENABLED;
        assert_eq!(session.get_config(key)?.as_deref(), Some("true"));
        assert!(session.plan_config()?.ansi_mode);
        Ok(())
    }
}
