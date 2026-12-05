//! A connection's session settings, as PostgreSQL's `SET` and `SHOW` see them, and the session
//! and transaction commands the endpoint answers itself.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono_tz::Tz;

use crate::error::{PgError, code};
use crate::lexer::{Kind, Token, significant};

/// The version the endpoint reports, so that clients send the catalog queries of PostgreSQL 16.
pub(crate) const SERVER_VERSION: &str = "16.6";
pub(crate) const SERVER_VERSION_NUM: &str = "160006";

/// The settings that a client is told of when they change (`GUC_REPORT`).
const REPORTED: &[&str] = &[
    "application_name",
    "client_encoding",
    "DateStyle",
    "default_transaction_read_only",
    "in_hot_standby",
    "integer_datetimes",
    "IntervalStyle",
    "is_superuser",
    "server_encoding",
    "server_version",
    "session_authorization",
    "standard_conforming_strings",
    "TimeZone",
];

/// The settings the endpoint knows, with their defaults and descriptions. Most change nothing:
/// clients set them on connecting and expect them to be taken.
const SETTINGS: &[(&str, &str, &str)] = &[
    (
        "application_name",
        "",
        "Sets the application name to be reported in statistics and logs.",
    ),
    ("bytea_output", "hex", "Sets the output format for bytea."),
    (
        "default_table_access_method",
        "heap",
        "Sets the default table access method for new tables.",
    ),
    (
        "default_tablespace",
        "",
        "Sets the default tablespace to create tables and indexes in.",
    ),
    (
        "client_encoding",
        "UTF8",
        "Sets the client's character set encoding.",
    ),
    (
        "client_min_messages",
        "notice",
        "Sets the message levels that are sent to the client.",
    ),
    (
        "DateStyle",
        "ISO, MDY",
        "Sets the display format for date and time values.",
    ),
    (
        "default_transaction_deferrable",
        "off",
        "Sets the default deferrable status of new transactions.",
    ),
    (
        "default_transaction_isolation",
        "read committed",
        "Sets the transaction isolation level of each new transaction.",
    ),
    (
        "default_transaction_read_only",
        "off",
        "Sets the default read-only status of new transactions.",
    ),
    (
        "default_with_oids",
        "off",
        "WITH OIDS is no longer supported; this can only be false.",
    ),
    (
        "escape_string_warning",
        "on",
        "Warn about backslash escapes in ordinary string literals.",
    ),
    (
        "extra_float_digits",
        "1",
        "Sets the number of digits displayed for floating-point values.",
    ),
    (
        "idle_in_transaction_session_timeout",
        "0",
        "Sets the maximum allowed idle time between queries, when in a transaction.",
    ),
    (
        "idle_session_timeout",
        "0",
        "Sets the maximum allowed idle time between queries, when not in a transaction.",
    ),
    (
        "in_hot_standby",
        "off",
        "Shows whether hot standby is currently active.",
    ),
    (
        "integer_datetimes",
        "on",
        "Shows whether datetimes are integer based.",
    ),
    (
        "IntervalStyle",
        "postgres",
        "Sets the display format for interval values.",
    ),
    (
        "is_superuser",
        "off",
        "Shows whether the current user is a superuser.",
    ),
    ("jit", "off", "Allow JIT compilation."),
    ("lc_collate", "C", "Shows the collation order locale."),
    (
        "lc_ctype",
        "C",
        "Shows the character classification and case conversion locale.",
    ),
    (
        "lc_messages",
        "C",
        "Sets the language in which messages are displayed.",
    ),
    (
        "lc_monetary",
        "C",
        "Sets the locale for formatting monetary amounts.",
    ),
    ("lc_numeric", "C", "Sets the locale for formatting numbers."),
    (
        "lc_time",
        "C",
        "Sets the locale for formatting date and time values.",
    ),
    (
        "lock_timeout",
        "0",
        "Sets the maximum allowed duration of any wait for a lock.",
    ),
    (
        "max_connections",
        "1024",
        "Sets the maximum number of concurrent connections.",
    ),
    (
        "max_identifier_length",
        "63",
        "Shows the maximum identifier length.",
    ),
    (
        "max_index_keys",
        "32",
        "Shows the maximum number of index keys.",
    ),
    (
        "password_encryption",
        "scram-sha-256",
        "Chooses the algorithm for encrypting passwords.",
    ),
    (
        "plan_cache_mode",
        "auto",
        "Controls the planner's selection of custom or generic plan.",
    ),
    ("row_security", "on", "Enable row security."),
    (
        "search_path",
        "\"$user\", public",
        "Sets the schema search order for names that are not schema-qualified.",
    ),
    (
        "server_encoding",
        "UTF8",
        "Shows the server (database) character set encoding.",
    ),
    (
        "server_version",
        SERVER_VERSION,
        "Shows the server version.",
    ),
    (
        "server_version_num",
        SERVER_VERSION_NUM,
        "Shows the server version as an integer.",
    ),
    (
        "session_authorization",
        "lakeserve",
        "Sets the session user name.",
    ),
    ("ssl", "off", "Shows whether SSL connections are enabled."),
    (
        "standard_conforming_strings",
        "on",
        "Causes '...' strings to treat backslashes literally.",
    ),
    (
        "statement_timeout",
        "0",
        "Sets the maximum allowed duration of any statement.",
    ),
    (
        "synchronous_commit",
        "on",
        "Sets the current transaction's synchronization level.",
    ),
    (
        "temp_tablespaces",
        "",
        "Sets the tablespace(s) to use for temporary tables and sort files.",
    ),
    (
        "TimeZone",
        "UTC",
        "Sets the time zone for displaying and interpreting time stamps.",
    ),
    (
        "timezone_abbreviations",
        "Default",
        "Selects a file of time zone abbreviations.",
    ),
    (
        "transaction_deferrable",
        "off",
        "Whether to defer a read-only serializable transaction until it can be executed with no possible serialization failures.",
    ),
    (
        "transaction_isolation",
        "read committed",
        "Sets the current transaction's isolation level.",
    ),
    (
        "transaction_read_only",
        "off",
        "Sets the current transaction's read-only status.",
    ),
    (
        "work_mem",
        "4MB",
        "Sets the maximum memory to be used for query workspaces.",
    ),
    (
        "xmloption",
        "content",
        "Sets whether XML data in implicit parsing and serialization operations is to be considered as documents or content fragments.",
    ),
];

/// The canonical name of the setting `name`, in any case.
fn canonical(name: &str) -> Option<&'static str> {
    // The engine's settings of the session's time zone are PostgreSQL's, so that the two never
    // differ.
    let name = if name.eq_ignore_ascii_case("timezone") || is_engine_time_zone(name) {
        "TimeZone"
    } else {
        name
    };
    SETTINGS
        .iter()
        .map(|(n, _, _)| *n)
        .find(|n| n.eq_ignore_ascii_case(name))
}

/// Spark's name of the session's time zone.
const SPARK_TIME_ZONE: &str = "spark.sql.session.timeZone";
/// DataFusion's name of the session's time zone, which Lakeserve takes as Spark's.
const DATAFUSION_TIME_ZONE: &str = "datafusion.execution.time_zone";

/// Whether `name` is one of the engine's names of the session's time zone.
pub(crate) fn is_engine_time_zone(name: &str) -> bool {
    name.eq_ignore_ascii_case(SPARK_TIME_ZONE) || name.eq_ignore_ascii_case(DATAFUSION_TIME_ZONE)
}

/// The settings whose values only the endpoint can change.
const FIXED: &[&str] = &[
    "server_version",
    "server_version_num",
    "server_encoding",
    "integer_datetimes",
    "lc_collate",
    "lc_ctype",
    "max_identifier_length",
    "max_index_keys",
    "max_connections",
    "in_hot_standby",
    "is_superuser",
    "ssl",
];

/// The values of the settings by name, shared between the snapshots that hold them, so that a
/// savepoint or a statement's rollback point copies none of them.
type Values = Arc<BTreeMap<&'static str, String>>;

/// The most savepoints a transaction block may hold at once.
const MAX_SAVEPOINTS: usize = 10_000;

/// The longest value a setting may take, in bytes.
const MAX_SETTING_BYTES: usize = 64 << 10;

/// The values of the settings, and what Lakeserve takes from them.
#[derive(Clone, Debug, PartialEq)]
struct Snapshot {
    values: Values,
    time_zone: Tz,
    statement_timeout: Option<Duration>,
    /// The session's current database in Lakeserve, which `search_path` and `USE` set.
    database: String,
}

/// A transaction's characteristics: whether it is read-only, and its isolation level.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Characteristics {
    read_only: bool,
    isolation: &'static str,
}

/// The settings of a transaction block: what its end restores, and its savepoints.
#[derive(Clone, Debug)]
struct Scope {
    /// What `ROLLBACK` restores.
    at_begin: Snapshot,
    /// What `COMMIT` keeps: the session's settings with what `SET` changed in the block, but
    /// not `SET LOCAL`.
    session: Snapshot,
    characteristics: Characteristics,
    savepoints: Vec<Savepoint>,
    /// Whether a query has run in the block, after which its characteristics are fixed.
    queried: bool,
}

#[derive(Clone, Debug)]
struct Savepoint {
    name: String,
    /// Whether the block had written when the savepoint was set.
    wrote: bool,
    current: Snapshot,
    session: Snapshot,
    characteristics: Characteristics,
}

/// The settings of a connection, scoped as PostgreSQL scopes them: `SET` lasts for the session
/// unless its transaction rolls back, `SET LOCAL` until its transaction ends, and `RESET`
/// returns to the value the client connected with.
#[derive(Clone, Debug)]
pub(crate) struct Settings {
    values: Values,
    pub time_zone: Tz,
    pub statement_timeout: Option<Duration>,
    /// The session's current database, which the session in Lakeserve must have: what
    /// `search_path` or `USE` made current last, scoped as a setting.
    database: String,
    /// What `RESET` returns to: the defaults, with what the client set on connecting.
    reset_values: Values,
    /// The database the session started in, which a `search_path` without a database of its
    /// own makes current.
    startup_database: Option<String>,
    scope: Option<Box<Scope>>,
}

/// What setting a value changed: whether the client must be told, and what Lakeserve must be
/// told.
#[derive(Debug, Default)]
pub(crate) struct Changed {
    /// The setting and its new value, if clients are told of it.
    pub report: Option<(&'static str, String)>,
    /// The session's time zone in Lakeserve, if it changed.
    pub time_zone: Option<String>,
    /// The database that `search_path` makes current, if it was set.
    pub database: Option<String>,
    /// A warning for the client, when the command took no effect.
    pub notice: Option<PgError>,
}

/// The modes of `BEGIN`, `START TRANSACTION` and `SET TRANSACTION`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TransactionModes {
    pub read_only: Option<bool>,
    pub isolation: Option<&'static str>,
}

/// What `DISCARD` discards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Discard {
    All,
    Plans,
    Sequences,
    /// `DISCARD TEMP`: the session's temporary views, its only temporary objects.
    Temp,
}

fn read_only_value(read_only: bool) -> String {
    if read_only { "on" } else { "off" }.to_string()
}

/// A boolean setting's value, as PostgreSQL takes it.
fn parse_bool(name: &str, value: &str) -> Result<bool, PgError> {
    let lower = value.trim().to_ascii_lowercase();
    match lower.as_str() {
        "on" | "true" | "yes" | "1" | "t" | "y" => Ok(true),
        "off" | "false" | "no" | "0" | "f" | "n" => Ok(false),
        _ => Err(PgError::new(
            code::INVALID_PARAMETER_VALUE,
            format!("parameter \"{name}\" requires a Boolean value"),
        )),
    }
}

/// An isolation level that Lakeserve gives: each statement reads what has committed when it
/// starts, which is PostgreSQL's `read committed`.
fn parse_isolation(value: &str) -> Result<&'static str, PgError> {
    let normalized = value.split_whitespace().collect::<Vec<_>>().join(" ");
    match normalized.to_ascii_lowercase().as_str() {
        "read committed" | "default" => Ok("read committed"),
        // PostgreSQL runs read uncommitted as read committed.
        "read uncommitted" => Ok("read uncommitted"),
        "repeatable read" | "serializable" => Err(PgError::unsupported(format!(
            "transaction isolation level {normalized} is not supported by Lakeserve"
        ))
        .with_hint(
            "Lakeserve commits each statement on its own: each reads what has committed when it starts, as READ COMMITTED does",
        )),
        _ => Err(PgError::new(
            code::INVALID_PARAMETER_VALUE,
            format!("invalid value for parameter \"transaction_isolation\": \"{value}\""),
        )),
    }
}

/// The schemas of a `search_path`, as PostgreSQL splits it: at commas outside double quotes,
/// with a quoted name taken as written and an unquoted one folded to lower case.
fn search_path_schemas(value: &str) -> Vec<String> {
    let mut schemas = Vec::new();
    let mut chars = value.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let mut schema = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            while let Some(c) = chars.next() {
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        chars.next();
                    } else {
                        break;
                    }
                }
                schema.push(c);
            }
            while chars.peek().is_some_and(|c| *c != ',') {
                chars.next();
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == ',' {
                    break;
                }
                schema.push(c);
                chars.next();
            }
            schema = schema.trim().to_lowercase();
        }
        schemas.push(schema);
        if chars.next().is_none() {
            return schemas;
        }
    }
}

/// The database that a `search_path` names first, if any.
fn search_path_database(value: &str) -> Option<String> {
    search_path_schemas(value).into_iter().find(|schema| {
        !schema.is_empty()
            && schema != "$user"
            && schema != "public"
            && schema != "pg_catalog"
            && schema != "information_schema"
    })
}

/// `name` as an element of a list setting such as `search_path`: in double quotes unless it
/// is a plain lower-case name, as PostgreSQL writes it.
fn quote_list_element(name: &str) -> String {
    let plain = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '$');
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// `DateStyle` as Lakeserve gives it: dates written in ISO style, and read month before day.
fn parse_date_style(value: &str) -> Result<String, PgError> {
    let invalid = || {
        PgError::new(
            code::INVALID_PARAMETER_VALUE,
            format!("invalid value for parameter \"DateStyle\": \"{value}\""),
        )
    };
    let mut style = None;
    let mut order = None;
    for word in value
        .split(|c: char| c == ',' || c.is_whitespace())
        .filter(|w| !w.is_empty())
    {
        let (is_style, word) = match word.to_ascii_uppercase().as_str() {
            "ISO" => (true, "ISO"),
            "SQL" => (true, "SQL"),
            "POSTGRES" => (true, "Postgres"),
            "GERMAN" => (true, "German"),
            "MDY" | "US" | "NONEURO" | "NONEUROPEAN" => (false, "MDY"),
            "DMY" | "EURO" | "EUROPEAN" => (false, "DMY"),
            "YMD" => (false, "YMD"),
            "DEFAULT" => continue,
            _ => return Err(invalid()),
        };
        let slot = if is_style { &mut style } else { &mut order };
        if slot.is_some_and(|s| s != word) {
            return Err(invalid().with_hint("Conflicting \"datestyle\" specifications."));
        }
        *slot = Some(word);
    }
    if style.is_some_and(|s| s != "ISO") {
        return Err(PgError::unsupported(format!(
            "DateStyle {value} is not supported: Lakeserve writes dates in ISO style"
        )));
    }
    if order.is_some_and(|o| o != "MDY") {
        return Err(PgError::unsupported(format!(
            "DateStyle {value} is not supported: Lakeserve reads dates with the month before the day (MDY)"
        )));
    }
    Ok("ISO, MDY".to_string())
}

fn invalid_value(name: &str, value: &str) -> PgError {
    PgError::new(
        code::INVALID_PARAMETER_VALUE,
        format!("invalid value for parameter \"{name}\": \"{value}\""),
    )
}

fn read_only_transaction() -> PgError {
    PgError::new(
        "25006",
        "cannot execute this statement in a read-only transaction",
    )
}

fn no_savepoint(name: &str) -> PgError {
    PgError::new("3B001", format!("savepoint \"{name}\" does not exist"))
}

impl Settings {
    /// The settings of a session of `user` in the server's time zone, which is the one a new
    /// session of Lakeserve starts in, so that the client and Lakeserve agree on it.
    pub fn new(user: &str) -> Self {
        Self::in_time_zone(
            user,
            lakeserve_common::utils::datetime::get_system_timezone(),
        )
    }

    /// The settings of a session of `user` that starts in `time_zone`, or in UTC if
    /// PostgreSQL does not know it.
    pub fn in_time_zone(user: &str, time_zone: &str) -> Self {
        let (time_zone, name) =
            parse_time_zone(time_zone).unwrap_or_else(|_| (chrono_tz::UTC, "UTC".to_string()));
        let mut values: BTreeMap<&'static str, String> = SETTINGS
            .iter()
            .map(|(name, default, _)| (*name, (*default).to_string()))
            .collect();
        values.insert("session_authorization", user.to_string());
        values.insert("TimeZone", name);
        let values = Arc::new(values);
        Self {
            reset_values: values.clone(),
            values,
            time_zone,
            statement_timeout: None,
            database: String::new(),
            startup_database: None,
            scope: None,
        }
    }

    /// Takes the current values as those `RESET` returns to, and `database` as the one the
    /// session started in: the client has connected.
    pub fn connected(&mut self, database: String) {
        self.reset_values = self.values.clone();
        self.database = database.clone();
        self.startup_database = Some(database);
    }

    /// The session's current database, which the session in Lakeserve must have.
    pub fn database(&self) -> &str {
        &self.database
    }

    /// Takes `database` as the session's current database, as `USE` made it in Lakeserve: as
    /// a `SET` of the session, it lasts unless the transaction block rolls back. Whether it
    /// changed.
    pub fn used(&mut self, database: String) -> bool {
        if self.database == database {
            return false;
        }
        if let Some(scope) = &mut self.scope {
            scope.session.database = database.clone();
        }
        self.database = database;
        true
    }

    /// Shows `value` for `name`, a setting that the server sets, such as `max_connections`.
    pub fn show_server_setting(&mut self, name: &'static str, value: String) {
        Arc::make_mut(&mut self.values).insert(name, value);
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        let name = canonical(name)?;
        match (name, &self.scope) {
            ("transaction_read_only", Some(scope)) => Some(if scope.characteristics.read_only {
                "on"
            } else {
                "off"
            }),
            ("transaction_isolation", Some(scope)) => Some(scope.characteristics.isolation),
            ("transaction_read_only", None) => self.get("default_transaction_read_only"),
            ("transaction_isolation", None) => self.get("default_transaction_isolation"),
            _ => self.values.get(name).map(String::as_str),
        }
    }

    /// Whether a statement may not write: in a read-only transaction, or outside a block when
    /// `default_transaction_read_only` is on.
    pub fn read_only(&self) -> bool {
        match &self.scope {
            Some(scope) => scope.characteristics.read_only,
            None => self.get("default_transaction_read_only") == Some("on"),
        }
    }

    /// The error of a write that [`Settings::read_only`] refuses.
    pub fn read_only_error() -> PgError {
        read_only_transaction()
    }

    /// The settings that a client is told of when it connects.
    pub fn reported(&self) -> Vec<(&'static str, String)> {
        REPORTED
            .iter()
            .filter_map(|name| self.get(name).map(|value| (*name, value.to_string())))
            .collect()
    }

    /// Every setting, with its value and description, as `SHOW ALL` lists them.
    pub fn all(&self) -> Vec<(&'static str, String, &'static str)> {
        SETTINGS
            .iter()
            .map(|(name, _, description)| {
                (
                    *name,
                    self.get(name).unwrap_or_default().to_string(),
                    *description,
                )
            })
            .collect()
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            values: self.values.clone(),
            time_zone: self.time_zone,
            statement_timeout: self.statement_timeout,
            database: self.database.clone(),
        }
    }

    /// Restores `snapshot`, and tells what changed.
    fn restore(&mut self, snapshot: Snapshot) -> Vec<Changed> {
        let mut changes = Vec::new();
        for (name, value) in snapshot.values.iter() {
            if self.values.get(name) == Some(value) {
                continue;
            }
            let mut changed = Changed::default();
            if REPORTED.contains(name) {
                changed.report = Some((name, value.clone()));
            }
            if *name == "TimeZone" {
                changed.time_zone = Some(snapshot.time_zone.name().to_string());
            }
            changes.push(changed);
        }
        if snapshot.database != self.database {
            changes.push(Changed {
                database: Some(snapshot.database.clone()),
                ..Changed::default()
            });
        }
        self.values = snapshot.values;
        self.time_zone = snapshot.time_zone;
        self.statement_timeout = snapshot.statement_timeout;
        self.database = snapshot.database;
        changes
    }

    fn database_of(&self, search_path: &str) -> Option<String> {
        search_path_database(search_path).or_else(|| self.startup_database.clone())
    }

    /// Sets `name` to `value` for the session, or to the value it connected with if `None`.
    pub fn set(&mut self, name: &str, value: Option<&str>) -> Result<Changed, PgError> {
        self.set_scoped(name, value, false)
    }

    /// Sets `name` to `value`, or to the value it connected with if `None`: until the
    /// transaction ends if `local`, as `SET LOCAL` does, or for the session. A transaction that
    /// rolls back undoes either. This is the one way that settings change, which `SET` and
    /// `RESET` both take.
    pub fn set_scoped(
        &mut self,
        name: &str,
        value: Option<&str>,
        local: bool,
    ) -> Result<Changed, PgError> {
        let Some(name) = canonical(name) else {
            return Err(PgError::new(
                code::UNDEFINED_OBJECT,
                format!("unrecognized configuration parameter \"{name}\""),
            ));
        };
        if FIXED.contains(&name) {
            return Err(PgError::new(
                "55P02",
                format!("parameter \"{name}\" cannot be changed"),
            ));
        }
        if name == "transaction_read_only" || name == "transaction_isolation" {
            let value = value.map_or_else(
                || self.reset_values.get(name).cloned().unwrap_or_default(),
                str::to_string,
            );
            let modes = if name == "transaction_read_only" {
                TransactionModes {
                    read_only: Some(parse_bool(name, &value)?),
                    isolation: None,
                }
            } else {
                TransactionModes {
                    read_only: None,
                    isolation: Some(parse_isolation(&value)?),
                }
            };
            return self.set_transaction(&modes);
        }
        if local && self.scope.is_none() {
            return Ok(Changed {
                notice: Some(PgError::warning(
                    "SET LOCAL can only be used in transaction blocks",
                )),
                ..Changed::default()
            });
        }
        let value = match value {
            Some(value) => value.trim().to_string(),
            None => self.reset_values.get(name).cloned().unwrap_or_default(),
        };
        if value.len() > MAX_SETTING_BYTES {
            return Err(PgError::new(
                code::INVALID_PARAMETER_VALUE,
                format!(
                    "the value of parameter \"{name}\" is too long: Lakeserve takes at most {MAX_SETTING_BYTES} bytes"
                ),
            ));
        }
        let mut target = self.snapshot();
        let mut changed = self.normalize(&mut target, name, value)?;
        let value = target.values.get(name).cloned().unwrap_or_default();
        if REPORTED.contains(&name) && self.values.get(name) != Some(&value) {
            changed.report = Some((name, value.clone()));
        }
        if !local && let Some(mut session) = self.scope.as_ref().map(|s| s.session.clone()) {
            self.normalize(&mut session, name, value)?;
            if let Some(scope) = &mut self.scope {
                scope.session = session;
            }
        }
        self.values = target.values;
        self.time_zone = target.time_zone;
        self.statement_timeout = target.statement_timeout;
        self.database = target.database;
        Ok(changed)
    }

    /// Checks `value` for `name` and sets it in `target`, with what it changes in Lakeserve.
    fn normalize(
        &self,
        target: &mut Snapshot,
        name: &'static str,
        value: String,
    ) -> Result<Changed, PgError> {
        let mut changed = Changed::default();
        let value = match name {
            "client_encoding" => {
                // PostgreSQL compares encoding names by their letters and digits alone, so that
                // `'utf-8'`, quotes included, names UTF8.
                let normalized: String = value
                    .chars()
                    .filter(char::is_ascii_alphanumeric)
                    .map(|c| c.to_ascii_uppercase())
                    .collect();
                if !matches!(normalized.as_str(), "UTF8" | "UNICODE") {
                    return Err(PgError::unsupported(format!(
                        "the encoding {value} is not supported: Lakeserve sends UTF8 only"
                    )));
                }
                "UTF8".to_string()
            }
            "DateStyle" => parse_date_style(&value)?,
            "idle_session_timeout" | "idle_in_transaction_session_timeout" | "lock_timeout" => {
                parse_duration_ms(&value)?;
                value
            }
            "IntervalStyle" => {
                if !value.eq_ignore_ascii_case("postgres") {
                    return Err(PgError::unsupported(format!(
                        "IntervalStyle {value} is not supported: Lakeserve writes intervals in postgres style"
                    )));
                }
                value
            }
            "bytea_output" => {
                if !value.eq_ignore_ascii_case("hex") {
                    return Err(PgError::unsupported(
                        "bytea_output must be hex in Lakeserve",
                    ));
                }
                value
            }
            "standard_conforming_strings" => {
                if !parse_bool(name, &value)? {
                    return Err(PgError::unsupported(
                        "standard_conforming_strings = off is not supported by Lakeserve",
                    )
                    .with_hint("write backslash escapes in E'...' strings"));
                }
                "on".to_string()
            }
            "session_authorization" => {
                let user = self.reset_values.get(name).cloned().unwrap_or_default();
                if value != user && !value.eq_ignore_ascii_case("default") {
                    return Err(PgError::unsupported(format!(
                        "changing the session's user is not supported by Lakeserve: it is \"{user}\""
                    )));
                }
                user
            }
            "default_transaction_read_only" => read_only_value(parse_bool(name, &value)?),
            "default_transaction_isolation" => parse_isolation(&value)?.to_string(),
            "TimeZone" => {
                let (tz, spark) = parse_time_zone(&value)?;
                target.time_zone = tz;
                changed.time_zone = Some(spark);
                value
            }
            "statement_timeout" => {
                let timeout = parse_duration_ms(&value)?;
                target.statement_timeout = (!timeout.is_zero()).then_some(timeout);
                value
            }
            "search_path" => {
                if let Some(database) = self.database_of(&value) {
                    target.database = database.clone();
                    changed.database = Some(database);
                }
                value
            }
            "plan_cache_mode" => {
                let lower = value.to_ascii_lowercase();
                if !matches!(
                    lower.as_str(),
                    "auto" | "force_generic_plan" | "force_custom_plan"
                ) {
                    return Err(invalid_value(name, &value).with_hint(
                        "Available values: auto, force_generic_plan, force_custom_plan.",
                    ));
                }
                lower
            }
            "default_table_access_method" => {
                if !value.eq_ignore_ascii_case("heap") {
                    return Err(invalid_value(name, &value).with_hint(format!(
                        "Table access method \"{value}\" does not exist: Lakeserve has only heap."
                    )));
                }
                "heap".to_string()
            }
            "default_tablespace" | "temp_tablespaces" => {
                if !matches!(value.as_str(), "" | "pg_default") {
                    return Err(invalid_value(name, &value).with_hint(format!(
                        "Tablespace \"{value}\" does not exist: Lakeserve has only pg_default."
                    )));
                }
                value
            }
            "default_with_oids" => {
                if parse_bool(name, &value)? {
                    return Err(PgError::unsupported(
                        "tables declared WITH OIDS are not supported",
                    ));
                }
                "off".to_string()
            }
            "escape_string_warning"
            | "default_transaction_deferrable"
            | "transaction_deferrable" => read_only_value(parse_bool(name, &value)?),
            "password_encryption" => {
                let lower = value.to_ascii_lowercase();
                if !matches!(lower.as_str(), "scram-sha-256" | "md5") {
                    return Err(invalid_value(name, &value)
                        .with_hint("Available values: md5, scram-sha-256."));
                }
                lower
            }
            _ => value,
        };
        Arc::make_mut(&mut target.values).insert(name, value);
        Ok(changed)
    }

    /// Returns every setting to the value it connected with, as `RESET ALL` does.
    pub fn reset_all(&mut self) -> Vec<Changed> {
        let mut target = self.snapshot();
        target.values = Arc::clone(&self.reset_values);
        if let Some(database) = self
            .reset_values
            .get("search_path")
            .and_then(|path| self.database_of(path))
        {
            target.database = database;
        }
        if let Some(value) = self.reset_values.get("TimeZone")
            && let Ok((tz, _)) = parse_time_zone(value)
        {
            target.time_zone = tz;
        }
        target.statement_timeout = self
            .reset_values
            .get("statement_timeout")
            .and_then(|value| parse_duration_ms(value).ok())
            .filter(|timeout| !timeout.is_zero());
        if let Some(scope) = &mut self.scope {
            scope.session = target.clone();
        }
        self.restore(target)
    }

    /// Returns every setting to the value it connected with, for a new session in Lakeserve,
    /// which must be told the time zone and database again: `DISCARD ALL`.
    pub fn discard_all(&mut self) -> Vec<Changed> {
        let mut changes = self.reset_all();
        changes.retain(|changed| changed.report.is_some());
        changes.push(Changed {
            time_zone: Some(self.time_zone.name().to_string()),
            database: Some(self.database.clone()),
            ..Changed::default()
        });
        changes
    }

    /// Starts a transaction block with `modes`.
    pub fn begin(&mut self, modes: &TransactionModes) {
        let characteristics = Characteristics {
            read_only: modes
                .read_only
                .unwrap_or(self.get("default_transaction_read_only") == Some("on")),
            isolation: modes.isolation.unwrap_or_else(|| {
                if self.get("default_transaction_isolation") == Some("read uncommitted") {
                    "read uncommitted"
                } else {
                    "read committed"
                }
            }),
        };
        let snapshot = self.snapshot();
        self.scope = Some(Box::new(Scope {
            at_begin: snapshot.clone(),
            session: snapshot,
            characteristics,
            savepoints: Vec::new(),
            queried: false,
        }));
    }

    /// Ends the transaction block, keeping what it set for the session if `commit`; with
    /// `chain`, starts another of the same characteristics. Tells what changed.
    pub fn end(&mut self, commit: bool, chain: bool) -> Vec<Changed> {
        let Some(scope) = self.scope.take() else {
            return Vec::new();
        };
        let Scope {
            at_begin,
            session,
            characteristics,
            ..
        } = *scope;
        let changes = self.restore(if commit { session } else { at_begin });
        if chain {
            self.begin(&TransactionModes {
                read_only: Some(characteristics.read_only),
                isolation: Some(characteristics.isolation),
            });
        }
        changes
    }

    /// `SET TRANSACTION`: the characteristics of the block.
    pub fn set_transaction(&mut self, modes: &TransactionModes) -> Result<Changed, PgError> {
        let Some(scope) = &mut self.scope else {
            return Ok(Changed {
                notice: Some(PgError::warning(
                    "SET TRANSACTION can only be used in transaction blocks",
                )),
                ..Changed::default()
            });
        };
        let in_savepoint = !scope.savepoints.is_empty();
        if modes.read_only == Some(false) && scope.characteristics.read_only {
            if scope
                .savepoints
                .last()
                .is_some_and(|s| s.characteristics.read_only)
            {
                return Err(PgError::new(
                    "25001",
                    "cannot set transaction read-write mode inside a read-only transaction",
                ));
            }
            if scope.queried {
                return Err(PgError::new(
                    "25001",
                    "transaction read-write mode must be set before any query",
                ));
            }
        }
        if let Some(isolation) = modes.isolation
            && isolation != scope.characteristics.isolation
        {
            if scope.queried {
                return Err(PgError::new(
                    "25001",
                    "SET TRANSACTION ISOLATION LEVEL must be called before any query",
                ));
            }
            if in_savepoint {
                return Err(PgError::new(
                    "25001",
                    "SET TRANSACTION ISOLATION LEVEL must not be called in a subtransaction",
                ));
            }
        }
        if let Some(read_only) = modes.read_only {
            scope.characteristics.read_only = read_only;
        }
        if let Some(isolation) = modes.isolation {
            scope.characteristics.isolation = isolation;
        }
        Ok(Changed::default())
    }

    /// Notes that a query has run in the transaction block, if one is open: its read-write
    /// mode and isolation level can no longer change.
    pub fn statement_ran(&mut self) {
        if let Some(scope) = &mut self.scope {
            scope.queried = true;
        }
    }

    /// Whether the transaction block has run a query, after which its read-write mode and
    /// isolation level are fixed.
    pub fn queried(&self) -> bool {
        self.scope.as_ref().is_some_and(|scope| scope.queried)
    }

    /// `SET SESSION CHARACTERISTICS AS TRANSACTION`: the defaults of later blocks.
    pub fn set_session_characteristics(
        &mut self,
        modes: &TransactionModes,
    ) -> Result<Vec<Changed>, PgError> {
        let mut changes = Vec::new();
        if let Some(read_only) = modes.read_only {
            changes.push(self.set(
                "default_transaction_read_only",
                Some(&read_only_value(read_only)),
            )?);
        }
        if let Some(isolation) = modes.isolation {
            changes.push(self.set("default_transaction_isolation", Some(isolation))?);
        }
        Ok(changes)
    }

    /// `SAVEPOINT name`, which the block sets after a write if `wrote`. A savepoint shares
    /// the settings it restores with the session, and a block holds at most [`MAX_SAVEPOINTS`].
    pub fn savepoint(&mut self, name: &str, wrote: bool) -> Result<(), PgError> {
        let current = self.snapshot();
        if let Some(scope) = &mut self.scope {
            if scope.savepoints.len() >= MAX_SAVEPOINTS {
                return Err(PgError::new(
                    code::PROGRAM_LIMIT_EXCEEDED,
                    format!(
                        "too many savepoints: a transaction block holds at most {MAX_SAVEPOINTS}"
                    ),
                )
                .with_hint("release savepoints that are no longer needed"));
            }
            scope.savepoints.push(Savepoint {
                name: name.to_string(),
                wrote,
                current,
                session: scope.session.clone(),
                characteristics: scope.characteristics.clone(),
            });
        }
        Ok(())
    }

    /// `RELEASE SAVEPOINT name`: forgets it and the savepoints after it.
    pub fn release(&mut self, name: &str) -> Result<(), PgError> {
        let scope = self.scope.as_mut().ok_or_else(|| no_savepoint(name))?;
        let at = scope
            .savepoints
            .iter()
            .rposition(|s| s.name == name)
            .ok_or_else(|| no_savepoint(name))?;
        scope.savepoints.truncate(at);
        Ok(())
    }

    /// `ROLLBACK TO SAVEPOINT name`, in a block that has written if `wrote`: restores the
    /// settings as they were at the savepoint, and tells what changed. A write since the
    /// savepoint has committed and cannot be undone, which fails instead.
    pub fn rollback_to(&mut self, name: &str, wrote: bool) -> Result<Vec<Changed>, PgError> {
        let scope = self.scope.as_mut().ok_or_else(|| no_savepoint(name))?;
        let at = scope
            .savepoints
            .iter()
            .rposition(|s| s.name == name)
            .ok_or_else(|| no_savepoint(name))?;
        let savepoint = &scope.savepoints[at];
        if wrote && !savepoint.wrote {
            return Err(PgError::unsupported(format!(
                "cannot roll back to savepoint \"{name}\": the write after it has already committed"
            ))
            .with_hint(
                "Lakeserve commits each write as it runs; roll back the transaction instead",
            ));
        }
        scope.savepoints.truncate(at + 1);
        let savepoint = scope.savepoints[at].clone();
        scope.session = savepoint.session;
        scope.characteristics = savepoint.characteristics;
        Ok(self.restore(savepoint.current))
    }
}

/// A time zone as PostgreSQL takes it, and as Spark's `spark.sql.session.timeZone` takes it.
fn parse_time_zone(value: &str) -> Result<(Tz, String), PgError> {
    let trimmed = value.trim().trim_matches('\'');
    if trimmed.eq_ignore_ascii_case("utc")
        || trimmed.eq_ignore_ascii_case("gmt")
        || trimmed.eq_ignore_ascii_case("z")
        || trimmed.eq_ignore_ascii_case("zulu")
        || trimmed.eq_ignore_ascii_case("default")
        || trimmed.is_empty()
    {
        return Ok((chrono_tz::UTC, "UTC".into()));
    }
    if let Ok(tz) = trimmed.parse::<Tz>() {
        return Ok((tz, tz.name().to_string()));
    }
    // A case-insensitive match, as PostgreSQL's.
    if let Some(tz) = chrono_tz::TZ_VARIANTS
        .iter()
        .find(|tz| tz.name().eq_ignore_ascii_case(trimmed))
    {
        return Ok((*tz, tz.name().to_string()));
    }
    Err(PgError::new(
        code::INVALID_PARAMETER_VALUE,
        format!("invalid value for parameter \"TimeZone\": \"{trimmed}\""),
    )
    .with_hint("give a name of the IANA time zone database, such as Europe/Paris, or UTC"))
}

/// A duration as PostgreSQL's time settings take it: milliseconds, or a number with a unit.
pub(crate) fn parse_duration_ms(value: &str) -> Result<Duration, PgError> {
    let invalid = || {
        PgError::new(
            code::INVALID_PARAMETER_VALUE,
            format!("invalid value for a time setting: \"{value}\""),
        )
        .with_hint(
            "Valid units for this parameter are \"us\", \"ms\", \"s\", \"min\", \"h\", and \"d\".",
        )
    };
    let value = value.trim().trim_matches('\'');
    let split = value
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(split);
    let number: f64 = number.parse().map_err(|_| invalid())?;
    let millis = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "ms" => number,
        "us" => number / 1000.0,
        "s" => number * 1000.0,
        "min" => number * 60_000.0,
        "h" => number * 3_600_000.0,
        "d" => number * 86_400_000.0,
        _ => return Err(invalid()),
    };
    if !millis.is_finite() || millis < 0.0 {
        return Err(invalid());
    }
    Ok(Duration::from_micros((millis * 1000.0) as u64))
}

/// A statement that the endpoint runs itself, without Lakeserve.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SessionCommand {
    Set {
        name: String,
        value: Option<String>,
        /// `SET LOCAL`, which lasts until the transaction ends.
        local: bool,
    },
    Reset(Option<String>),
    Show(String),
    ShowAll,
    Begin(TransactionModes),
    /// `COMMIT [AND CHAIN]`.
    Commit {
        chain: bool,
    },
    /// `ROLLBACK [AND CHAIN]`.
    Rollback {
        chain: bool,
    },
    Savepoint(String),
    Release(String),
    RollbackTo(String),
    /// `SET TRANSACTION ...`.
    SetTransaction(TransactionModes),
    /// `SET SESSION CHARACTERISTICS AS TRANSACTION ...`.
    SetSessionCharacteristics(TransactionModes),
    /// `SET ROLE`, `SET SESSION AUTHORIZATION` and `RESET ROLE`: the role, or `None` for the
    /// session's own.
    SetRole(Option<String>),
    Discard(Discard),
    Deallocate(Option<String>),
    /// `CLOSE ALL`, which closes the connection's portals, as drivers send it to reset a pooled
    /// connection.
    CloseAll,
    /// `UNLISTEN *`, which has nothing to undo, as Lakeserve listens to no channels, but which
    /// drivers send to reset a pooled connection: its tag.
    Nothing(&'static str),
}

impl SessionCommand {
    /// The tag that completes it.
    pub fn tag(&self) -> &'static str {
        match self {
            SessionCommand::Set { .. }
            | SessionCommand::SetTransaction(_)
            | SessionCommand::SetSessionCharacteristics(_)
            | SessionCommand::SetRole(_) => "SET",
            SessionCommand::Reset(_) => "RESET",
            SessionCommand::Show(_) | SessionCommand::ShowAll => "SHOW",
            SessionCommand::Begin(_) => "BEGIN",
            SessionCommand::Commit { .. } => "COMMIT",
            SessionCommand::Rollback { .. } | SessionCommand::RollbackTo(_) => "ROLLBACK",
            SessionCommand::Savepoint(_) => "SAVEPOINT",
            SessionCommand::Release(_) => "RELEASE",
            SessionCommand::Discard(Discard::All) => "DISCARD ALL",
            SessionCommand::Discard(Discard::Plans) => "DISCARD PLANS",
            SessionCommand::Discard(Discard::Sequences) => "DISCARD SEQUENCES",
            SessionCommand::Discard(Discard::Temp) => "DISCARD TEMP",
            SessionCommand::CloseAll => "CLOSE CURSOR ALL",
            SessionCommand::Deallocate(None) => "DEALLOCATE ALL",
            SessionCommand::Deallocate(Some(_)) => "DEALLOCATE",
            SessionCommand::Nothing(tag) => tag,
        }
    }
}

/// Spark's `SHOW` commands, which Lakeserve answers.
const SPARK_SHOW: &[&str] = &[
    "tables",
    "databases",
    "schemas",
    "namespaces",
    "views",
    "columns",
    "create",
    "functions",
    "user",
    "system",
    "partitions",
    "tblproperties",
    "catalogs",
    "current",
    "table",
];

/// The transaction modes in `tokens`, as `BEGIN`, `START TRANSACTION` and `SET TRANSACTION`
/// take them, separated by commas or not.
fn transaction_modes(tokens: &[Token<'_>]) -> Result<TransactionModes, PgError> {
    let word = |i: usize, w: &str| tokens.get(i).is_some_and(|t| t.is(w));
    let mut modes = TransactionModes::default();
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i].kind == Kind::Comma && i > 0 {
            i += 1;
            continue;
        }
        if word(i, "isolation") && word(i + 1, "level") {
            let level: Vec<String> = tokens[i + 2..]
                .iter()
                .take_while(|t| t.kind == Kind::Word)
                .take(if word(i + 2, "serializable") { 1 } else { 2 })
                .map(|t| t.text.to_ascii_lowercase())
                .collect();
            i += 2 + level.len();
            modes.isolation = Some(parse_isolation(&level.join(" "))?);
        } else if word(i, "read") && word(i + 1, "only") {
            modes.read_only = Some(true);
            i += 2;
        } else if word(i, "read") && word(i + 1, "write") {
            modes.read_only = Some(false);
            i += 2;
        } else if word(i, "deferrable") {
            // Without SERIALIZABLE, which Lakeserve refuses, it has no effect in PostgreSQL.
            i += 1;
        } else if word(i, "not") && word(i + 1, "deferrable") {
            i += 2;
        } else if word(i, "snapshot") {
            return Err(PgError::unsupported(
                "SET TRANSACTION SNAPSHOT is not supported by Lakeserve",
            ));
        } else {
            return Err(PgError::syntax(format!(
                "syntax error at or near \"{}\"",
                tokens[i].text
            )));
        }
    }
    Ok(modes)
}

/// Whether `tokens` end in `AND CHAIN` (`true`), `AND NO CHAIN` or nothing (`false`).
fn chain(tokens: &[Token<'_>]) -> Result<bool, PgError> {
    let words: Vec<String> = tokens.iter().map(|t| t.text.to_ascii_lowercase()).collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    match words.as_slice() {
        [] | ["and", "no", "chain"] => Ok(false),
        ["and", "chain"] => Ok(true),
        _ => Err(PgError::syntax(format!(
            "syntax error at or near \"{}\"",
            tokens[0].text
        ))),
    }
}

/// The name of a savepoint in `tokens`, which is all they hold.
fn savepoint_name(tokens: &[Token<'_>]) -> Result<String, PgError> {
    match tokens {
        [name] if name.is_identifier() => Ok(name.value().into_owned()),
        _ => Err(PgError::syntax("a savepoint needs a name")),
    }
}

/// The dotted name `a.b.c` of words at `start` in `tokens`, as written, and the index after
/// it, if it has more than one part.
fn dotted_name(tokens: &[Token<'_>], start: usize) -> Option<(String, usize)> {
    let mut name = String::new();
    let mut j = start;
    loop {
        let token = tokens.get(j).filter(|t| t.kind == Kind::Word)?;
        name.push_str(token.text);
        if tokens.get(j + 1).is_some_and(|t| t.kind == Kind::Period) {
            name.push('.');
            j += 2;
        } else {
            break;
        }
    }
    (j > start).then_some((name, j + 1))
}

/// The session command that `sql` is, if it is one; `None` for what Lakeserve runs, such as
/// Spark's `SET key=value` with a dotted key.
pub(crate) fn parse_session_command(sql: &str) -> Result<Option<SessionCommand>, PgError> {
    let tokens = significant(sql)?;
    let Some(first) = tokens.first() else {
        return Ok(None);
    };
    let word = |i: usize, w: &str| tokens.get(i).is_some_and(|t| t.is(w));
    let first = first.text.to_ascii_lowercase();
    Ok(Some(match first.as_str() {
        "begin" | "start" => {
            if first == "start" && !word(1, "transaction") {
                return Ok(None);
            }
            let skip = if word(1, "work") || word(1, "transaction") {
                2
            } else {
                1
            };
            SessionCommand::Begin(transaction_modes(&tokens[skip..])?)
        }
        "commit" | "end" | "abort" | "rollback" => {
            if word(1, "prepared") {
                return Err(PgError::unsupported(
                    "two-phase commit is not supported by Lakeserve",
                ));
            }
            let mut i = 1;
            if word(i, "work") || word(i, "transaction") {
                i += 1;
            }
            let commit = first == "commit" || first == "end";
            if !commit && word(i, "to") {
                i += 1;
                if word(i, "savepoint") {
                    i += 1;
                }
                SessionCommand::RollbackTo(savepoint_name(&tokens[i..])?)
            } else if commit {
                SessionCommand::Commit {
                    chain: chain(&tokens[i..])?,
                }
            } else {
                SessionCommand::Rollback {
                    chain: chain(&tokens[i..])?,
                }
            }
        }
        "savepoint" => SessionCommand::Savepoint(savepoint_name(&tokens[1..])?),
        "release" => {
            let skip = if word(1, "savepoint") { 2 } else { 1 };
            SessionCommand::Release(savepoint_name(&tokens[skip..])?)
        }
        "discard" => match tokens.get(1).map(|t| t.text.to_ascii_lowercase()) {
            Some(target) if tokens.len() == 2 => match target.as_str() {
                "all" => SessionCommand::Discard(Discard::All),
                "plans" => SessionCommand::Discard(Discard::Plans),
                "sequences" => SessionCommand::Discard(Discard::Sequences),
                "temp" | "temporary" => SessionCommand::Discard(Discard::Temp),
                _ => {
                    return Err(PgError::syntax(format!(
                        "syntax error at or near \"{target}\""
                    )));
                }
            },
            _ => {
                return Err(PgError::syntax(
                    "DISCARD needs ALL, PLANS, SEQUENCES or TEMP",
                ));
            }
        },
        "close" if tokens.len() == 2 && word(1, "all") => SessionCommand::CloseAll,
        "unlisten" if tokens.len() == 2 && tokens[1].text == "*" => {
            SessionCommand::Nothing("UNLISTEN")
        }
        "deallocate" => {
            let mut i = 1;
            if word(i, "prepare") {
                i += 1;
            }
            match tokens.get(i) {
                Some(t) if t.is("all") => SessionCommand::Deallocate(None),
                Some(t) => SessionCommand::Deallocate(Some(t.value().into_owned())),
                None => return Err(PgError::syntax("DEALLOCATE needs a name")),
            }
        }
        "show" => {
            let Some(name) = tokens.get(1) else {
                return Ok(None);
            };
            if word(1, "all") && tokens.len() == 2 {
                SessionCommand::ShowAll
            } else if word(1, "transaction") && word(2, "isolation") {
                SessionCommand::Show("transaction_isolation".into())
            } else if word(1, "time") && word(2, "zone") {
                SessionCommand::Show("TimeZone".into())
            } else if name.kind == Kind::Word
                && SPARK_SHOW.contains(&name.text.to_ascii_lowercase().as_str())
            {
                return Ok(None);
            } else if tokens.len() == 2 && name.is_identifier() {
                SessionCommand::Show(name.value().into_owned())
            } else {
                return Ok(None);
            }
        }
        "reset" => match tokens.get(1) {
            None => {
                return Err(PgError::unsupported(
                    "RESET without a name is not supported: it would reset Spark's settings, the session's time zone among them, apart from PostgreSQL's",
                )
                .with_hint("use RESET ALL, or RESET a setting by name"));
            }
            Some(_) if dotted_name(&tokens, 1).is_some_and(|(n, _)| is_engine_time_zone(&n)) => {
                if dotted_name(&tokens, 1).is_some_and(|(_, end)| end == tokens.len()) {
                    SessionCommand::Reset(Some("TimeZone".into()))
                } else {
                    return Err(PgError::syntax("RESET takes only the name of a setting"));
                }
            }
            Some(t) if t.is("all") && tokens.len() == 2 => SessionCommand::Reset(None),
            Some(t) if t.is("role") && tokens.len() == 2 => SessionCommand::SetRole(None),
            Some(t) if t.is("session") && word(2, "authorization") && tokens.len() == 3 => {
                SessionCommand::SetRole(None)
            }
            Some(t) if t.is("time") && word(2, "zone") && tokens.len() == 3 => {
                SessionCommand::Reset(Some("TimeZone".into()))
            }
            Some(t) if tokens.len() == 2 && t.is_identifier() => {
                SessionCommand::Reset(Some(t.value().into_owned()))
            }
            _ => return Ok(None),
        },
        "set" => {
            let mut i = 1;
            if word(i, "session") && word(i + 1, "characteristics") {
                if !(word(i + 2, "as") && word(i + 3, "transaction")) {
                    return Err(PgError::syntax(
                        "SET SESSION CHARACTERISTICS needs AS TRANSACTION",
                    ));
                }
                return Ok(Some(SessionCommand::SetSessionCharacteristics(
                    transaction_modes(&tokens[i + 4..])?,
                )));
            }
            let local = word(i, "local");
            if (word(i, "session") && !word(i + 1, "authorization")) || local {
                i += 1;
            }
            if word(i, "transaction") {
                return Ok(Some(SessionCommand::SetTransaction(transaction_modes(
                    &tokens[i + 1..],
                )?)));
            }
            if word(i, "role") || (word(i, "session") && word(i + 1, "authorization")) {
                let at = if word(i, "role") { i + 1 } else { i + 2 };
                let role = match &tokens[at.min(tokens.len())..] {
                    [t] if t.is("none") || t.is("default") => None,
                    [t] if t.is_identifier() || t.kind == Kind::String => {
                        Some(t.value().into_owned())
                    }
                    _ => return Err(PgError::syntax("SET ROLE needs a role")),
                };
                return Ok(Some(SessionCommand::SetRole(role)));
            }
            if let Some((dotted, after)) = dotted_name(&tokens, i)
                && is_engine_time_zone(&dotted)
            {
                // Spark's `SET spark.sql.session.timeZone = zone`, and DataFusion's
                // `SET datafusion.execution.time_zone = zone`, set PostgreSQL's TimeZone.
                let Some(equals) = tokens
                    .get(after)
                    .filter(|t| t.kind == Kind::Operator && t.text == "=")
                else {
                    return Ok(None);
                };
                let value = match &tokens[after + 1..] {
                    [] => return Err(PgError::syntax(format!("{dotted} needs a value"))),
                    [t] if t.kind == Kind::String => t.value().into_owned(),
                    _ => sql[equals.start + 1..]
                        .trim()
                        .trim_end_matches(';')
                        .trim()
                        .to_string(),
                };
                return Ok(Some(SessionCommand::Set {
                    name: "TimeZone".into(),
                    value: Some(value),
                    local,
                }));
            }
            let (name, value_start) = if word(i, "time") && word(i + 1, "zone") {
                ("TimeZone".to_string(), i + 2)
            } else {
                let Some(name) = tokens.get(i) else {
                    return Ok(None);
                };
                // A dotted key is Spark's or Lakeserve's.
                if !name.is_identifier()
                    || tokens.get(i + 1).is_some_and(|t| t.kind == Kind::Period)
                {
                    return Ok(None);
                }
                let mut j = i + 1;
                if word(j, "to")
                    || tokens
                        .get(j)
                        .is_some_and(|t| t.kind == Kind::Operator && t.text == "=")
                {
                    j += 1;
                } else {
                    return Ok(None);
                }
                (name.value().into_owned(), j)
            };
            let values = &tokens[value_start.min(tokens.len())..];
            let value = if values.len() == 1 && (values[0].is("default") || values[0].is("local")) {
                None
            } else {
                // A list of names keeps their quotes, as PostgreSQL's `search_path` does, so that
                // `"a, b"` stays one name.
                let list = name.eq_ignore_ascii_case("search_path");
                let mut parts: Vec<String> = Vec::new();
                let mut current = String::new();
                for token in values {
                    match token.kind {
                        Kind::Comma => parts.push(std::mem::take(&mut current)),
                        Kind::String | Kind::QuotedIdent if list => {
                            current.push_str(&quote_list_element(&token.value()));
                        }
                        Kind::Word if list => current.push_str(&token.value()),
                        Kind::String | Kind::QuotedIdent => current.push_str(&token.value()),
                        _ => current.push_str(token.text),
                    }
                }
                parts.push(current);
                if values.first().is_some_and(|t| t.is("interval")) {
                    return Err(PgError::unsupported(
                        "SET TIME ZONE INTERVAL is not supported",
                    ));
                }
                Some(parts.join(", "))
            };
            SessionCommand::Set { name, value, local }
        }
        _ => return Ok(None),
    }))
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn session_commands_are_recognised() {
        assert_eq!(
            parse_session_command("SET search_path TO public, \"my schema\"").unwrap(),
            Some(SessionCommand::Set {
                name: "search_path".into(),
                value: Some("public, \"my schema\"".into()),
                local: false
            })
        );
        assert_eq!(
            parse_session_command("set statement_timeout = '5s'").unwrap(),
            Some(SessionCommand::Set {
                name: "statement_timeout".into(),
                value: Some("5s".into()),
                local: false
            })
        );
        assert_eq!(
            parse_session_command("SET TIME ZONE 'Europe/Paris'").unwrap(),
            Some(SessionCommand::Set {
                name: "TimeZone".into(),
                value: Some("Europe/Paris".into()),
                local: false
            })
        );
        assert_eq!(
            parse_session_command("SET spark.sql.ansi.enabled = true").unwrap(),
            None
        );
        assert_eq!(parse_session_command("SHOW TABLES").unwrap(), None);
        assert_eq!(
            parse_session_command("SHOW server_version").unwrap(),
            Some(SessionCommand::Show("server_version".into()))
        );
        // Lakeserve gives READ COMMITTED, and refuses the levels it cannot give.
        assert_eq!(
            parse_session_command("begin isolation level read committed").unwrap(),
            Some(SessionCommand::Begin(TransactionModes {
                read_only: None,
                isolation: Some("read committed"),
            }))
        );
        assert_eq!(
            parse_session_command("begin isolation level serializable")
                .unwrap_err()
                .code,
            code::FEATURE_NOT_SUPPORTED
        );
        assert_eq!(
            parse_session_command("ROLLBACK TO SAVEPOINT a").unwrap(),
            Some(SessionCommand::RollbackTo("a".into()))
        );
    }

    #[test]
    fn settings_validate_and_report() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        let changed = settings.set("timezone", Some("america/new_york")).unwrap();
        assert_eq!(changed.time_zone.as_deref(), Some("America/New_York"));
        assert_eq!(
            changed.report,
            Some(("TimeZone", "america/new_york".to_string()))
        );
        settings.set("statement_timeout", Some("1.5s")).unwrap();
        assert_eq!(
            settings.statement_timeout,
            Some(Duration::from_millis(1500))
        );
        settings.set("statement_timeout", Some("0")).unwrap();
        assert_eq!(settings.statement_timeout, None);
        assert!(settings.set("client_encoding", Some("LATIN1")).is_err());
        assert!(settings.set("no_such_setting", Some("1")).is_err());
        assert_eq!(
            settings
                .set("search_path", Some("\"$user\", analytics"))
                .unwrap()
                .database
                .as_deref(),
            Some("analytics")
        );
        assert_eq!(parse_duration_ms("2min").unwrap(), Duration::from_secs(120));
    }

    #[test]
    fn transaction_commands_parse_their_modes_names_and_chains() {
        let parse = |sql: &str| parse_session_command(sql).unwrap().unwrap();
        assert_eq!(
            parse("BEGIN READ ONLY"),
            SessionCommand::Begin(TransactionModes {
                read_only: Some(true),
                isolation: None
            })
        );
        assert_eq!(
            parse("START TRANSACTION ISOLATION LEVEL READ UNCOMMITTED, READ WRITE, NOT DEFERRABLE"),
            SessionCommand::Begin(TransactionModes {
                read_only: Some(false),
                isolation: Some("read uncommitted")
            })
        );
        assert_eq!(
            parse("SET TRANSACTION READ ONLY"),
            SessionCommand::SetTransaction(TransactionModes {
                read_only: Some(true),
                isolation: None
            })
        );
        assert_eq!(
            parse("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"),
            SessionCommand::SetSessionCharacteristics(TransactionModes {
                read_only: Some(true),
                isolation: None
            })
        );
        assert_eq!(
            parse("COMMIT AND CHAIN"),
            SessionCommand::Commit { chain: true }
        );
        assert_eq!(
            parse("end work and no chain"),
            SessionCommand::Commit { chain: false }
        );
        assert_eq!(
            parse("ROLLBACK AND CHAIN"),
            SessionCommand::Rollback { chain: true }
        );
        assert_eq!(
            parse("SAVEPOINT \"Sp\""),
            SessionCommand::Savepoint("Sp".into())
        );
        assert_eq!(
            parse("RELEASE SAVEPOINT sp"),
            SessionCommand::Release("sp".into())
        );
        assert_eq!(parse("RELEASE sp"), SessionCommand::Release("sp".into()));
        assert_eq!(
            parse("ROLLBACK TO sp"),
            SessionCommand::RollbackTo("sp".into())
        );
        assert_eq!(
            parse("SET LOCAL statement_timeout = 10"),
            SessionCommand::Set {
                name: "statement_timeout".into(),
                value: Some("10".into()),
                local: true
            }
        );
        assert_eq!(parse("SET ROLE NONE"), SessionCommand::SetRole(None));
        assert_eq!(parse("RESET ROLE"), SessionCommand::SetRole(None));
        assert_eq!(
            parse("SET SESSION AUTHORIZATION 'bob'"),
            SessionCommand::SetRole(Some("bob".into()))
        );
        assert_eq!(parse("DISCARD ALL"), SessionCommand::Discard(Discard::All));
        assert_eq!(
            parse("DISCARD TEMP"),
            SessionCommand::Discard(Discard::Temp)
        );
        assert_eq!(
            parse("discard temporary"),
            SessionCommand::Discard(Discard::Temp)
        );
        assert_eq!(parse("CLOSE ALL"), SessionCommand::CloseAll);
        assert_eq!(parse("CLOSE ALL").tag(), "CLOSE CURSOR ALL");
        assert_eq!(parse("UNLISTEN *").tag(), "UNLISTEN");
        assert_eq!(parse_session_command("UNLISTEN orders").unwrap(), None);
        for (sql, code) in [
            (
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                code::FEATURE_NOT_SUPPORTED,
            ),
            ("SET TRANSACTION SNAPSHOT '1'", code::FEATURE_NOT_SUPPORTED),
            ("BEGIN READ SOMETIMES", code::SYNTAX_ERROR),
            ("COMMIT AND", code::SYNTAX_ERROR),
            ("SAVEPOINT", code::SYNTAX_ERROR),
        ] {
            let error = parse_session_command(sql).unwrap_err();
            assert_eq!(error.code, code, "{sql}");
        }
    }

    #[test]
    fn transactions_scope_settings_and_end_them() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        settings.set("application_name", Some("startup")).unwrap();
        settings.connected("default".into());
        // SET LOCAL outside a block warns and changes nothing.
        let changed = settings
            .set_scoped("application_name", Some("x"), true)
            .unwrap();
        assert!(changed.notice.is_some());
        assert_eq!(settings.get("application_name"), Some("startup"));

        // SET LOCAL lasts until the block ends; SET survives COMMIT.
        settings.begin(&TransactionModes::default());
        settings
            .set_scoped("statement_timeout", Some("1s"), true)
            .unwrap();
        settings.set("application_name", Some("kept")).unwrap();
        assert_eq!(settings.statement_timeout, Some(Duration::from_secs(1)));
        let changes = settings.end(true, false);
        assert_eq!(settings.statement_timeout, None);
        assert_eq!(settings.get("statement_timeout"), Some("0"));
        assert_eq!(settings.get("application_name"), Some("kept"));
        assert!(changes.iter().all(|c| c.report.is_none()));

        // ROLLBACK undoes SET, and tells the client and Lakeserve.
        settings.begin(&TransactionModes::default());
        settings.set("application_name", Some("lost")).unwrap();
        settings.set("TimeZone", Some("Europe/Paris")).unwrap();
        let changes = settings.end(false, false);
        assert_eq!(settings.get("application_name"), Some("kept"));
        assert_eq!(settings.time_zone, chrono_tz::UTC);
        assert!(
            changes
                .iter()
                .any(|c| c.report == Some(("application_name", "kept".into())))
        );
        assert!(
            changes
                .iter()
                .any(|c| c.time_zone.as_deref() == Some("UTC"))
        );

        // RESET returns to the value the client connected with.
        settings.reset_all();
        assert_eq!(settings.get("application_name"), Some("startup"));
    }

    #[test]
    fn read_only_transactions_and_chains_keep_their_characteristics() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        settings.connected("default".into());
        assert!(!settings.read_only());
        settings.begin(&TransactionModes {
            read_only: Some(true),
            isolation: None,
        });
        assert!(settings.read_only());
        assert_eq!(settings.get("transaction_read_only"), Some("on"));
        settings.end(true, true);
        assert!(settings.read_only(), "AND CHAIN keeps READ ONLY");
        settings.end(true, false);
        assert!(!settings.read_only());
        assert_eq!(settings.get("transaction_read_only"), Some("off"));
        // SET TRANSACTION outside a block warns.
        assert!(
            settings
                .set_transaction(&TransactionModes {
                    read_only: Some(true),
                    isolation: None
                })
                .unwrap()
                .notice
                .is_some()
        );
        assert!(!settings.read_only());
        settings
            .set("default_transaction_read_only", Some("on"))
            .unwrap();
        assert!(settings.read_only());
        settings.begin(&TransactionModes {
            read_only: Some(false),
            isolation: None,
        });
        assert!(!settings.read_only());
        settings.set("transaction_read_only", Some("true")).unwrap();
        assert!(settings.read_only());
        assert_eq!(
            settings
                .set("default_transaction_isolation", Some("serializable"))
                .unwrap_err()
                .code,
            code::FEATURE_NOT_SUPPORTED
        );
    }

    #[test]
    fn savepoints_roll_back_only_what_they_can() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        settings.connected("default".into());
        assert_eq!(settings.release("a").unwrap_err().code, "3B001");
        settings.begin(&TransactionModes::default());
        settings.savepoint("a", false).unwrap();
        settings.set("application_name", Some("inner")).unwrap();
        settings.savepoint("b", false).unwrap();
        // Nothing was written after `a`: rolling back to it is exact, settings included.
        let changes = settings.rollback_to("a", false).unwrap();
        assert_eq!(settings.get("application_name"), Some(""));
        assert_eq!(changes.len(), 1);
        // `b` is gone; `a` remains.
        assert_eq!(settings.rollback_to("b", false).unwrap_err().code, "3B001");
        settings.rollback_to("a", false).unwrap();
        // A write after the savepoint has committed: rolling back to it fails.
        let error = settings.rollback_to("a", true).unwrap_err();
        assert_eq!(error.code, code::FEATURE_NOT_SUPPORTED);
        // A savepoint set after the write can be rolled back to.
        settings.savepoint("c", true).unwrap();
        settings.rollback_to("c", true).unwrap();
        settings.release("a").unwrap();
        assert_eq!(settings.rollback_to("c", true).unwrap_err().code, "3B001");
    }

    #[test]
    fn search_path_reset_and_unsupported_modes() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        settings.connected("start".into());
        assert_eq!(
            settings
                .set("search_path", Some("analytics"))
                .unwrap()
                .database
                .as_deref(),
            Some("analytics")
        );
        // RESET, and a path without a database, return to the database the session started in.
        assert_eq!(
            settings
                .set("search_path", None)
                .unwrap()
                .database
                .as_deref(),
            Some("start")
        );
        settings.set("search_path", Some("analytics")).unwrap();
        let changes = settings.reset_all();
        assert!(
            changes
                .iter()
                .any(|c| c.database.as_deref() == Some("start"))
        );
        settings.set("search_path", Some("analytics")).unwrap();
        let changes = settings.discard_all();
        assert!(
            changes
                .iter()
                .any(|c| c.database.as_deref() == Some("start"))
        );
        assert!(
            changes
                .iter()
                .any(|c| c.time_zone.as_deref() == Some("UTC"))
        );
        assert_eq!(settings.get("search_path"), Some("\"$user\", public"));

        let error = settings
            .set("standard_conforming_strings", Some("off"))
            .unwrap_err();
        assert_eq!(error.code, code::FEATURE_NOT_SUPPORTED);
        assert_eq!(settings.get("standard_conforming_strings"), Some("on"));
        settings
            .set("standard_conforming_strings", Some("on"))
            .unwrap();
        assert!(settings.set("session_authorization", Some("me")).is_ok());
        assert_eq!(
            settings
                .set("session_authorization", Some("bob"))
                .unwrap_err()
                .code,
            code::FEATURE_NOT_SUPPORTED
        );
        assert_eq!(
            settings.set("server_version", Some("1")).unwrap_err().code,
            "55P02"
        );
    }

    #[test]
    fn encoding_names_compare_by_their_letters_and_digits() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        for name in ["'utf-8'", "utf8", "UTF_8", "\"Unicode\""] {
            settings.set("client_encoding", Some(name)).unwrap();
            assert_eq!(settings.get("client_encoding"), Some("UTF8"), "{name}");
        }
        assert_eq!(
            settings
                .set("client_encoding", Some("'latin-1'"))
                .unwrap_err()
                .code,
            code::FEATURE_NOT_SUPPORTED
        );
    }

    #[test]
    fn a_quoted_search_path_keeps_its_names_whole() {
        let parse = |sql: &str| match parse_session_command(sql).unwrap().unwrap() {
            SessionCommand::Set { value, .. } => value.unwrap(),
            other => panic!("{other:?}"),
        };
        let value = parse("SET search_path TO \"east, west\"");
        assert_eq!(value, "\"east, west\"");
        assert_eq!(
            parse("SET search_path = 'east, west', public"),
            "\"east, west\", public"
        );
        assert_eq!(
            parse("SET search_path TO Analytics, \"Mixed\""),
            "analytics, \"Mixed\""
        );
        let mut settings = Settings::in_time_zone("me", "UTC");
        settings.connected("start".into());
        let changed = settings.set("search_path", Some(&value)).unwrap();
        assert_eq!(changed.database.as_deref(), Some("east, west"));
        assert_eq!(settings.get("search_path"), Some("\"east, west\""));
        assert_eq!(
            search_path_schemas("\"$user\", Public, \"a\"\"b\""),
            vec!["$user", "public", "a\"b"]
        );
    }

    #[test]
    fn settings_refuse_what_they_would_not_honor() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        for (name, value) in [
            ("idle_session_timeout", "nonsense"),
            ("idle_in_transaction_session_timeout", "5 fortnights"),
        ] {
            assert_eq!(
                settings.set(name, Some(value)).unwrap_err().code,
                code::INVALID_PARAMETER_VALUE,
                "{name}"
            );
            assert_eq!(settings.get(name), Some("0"));
        }
        settings.set("idle_session_timeout", Some("5s")).unwrap();
        assert_eq!(
            settings
                .set("DateStyle", Some("ISO, DMY"))
                .unwrap_err()
                .code,
            code::FEATURE_NOT_SUPPORTED
        );
        assert_eq!(
            settings
                .set("DateStyle", Some("ISO, MDY, DMY"))
                .unwrap_err()
                .code,
            code::INVALID_PARAMETER_VALUE
        );
        settings.set("DateStyle", Some("us, iso")).unwrap();
        assert_eq!(settings.get("DateStyle"), Some("ISO, MDY"));
        let long = "x".repeat(MAX_SETTING_BYTES + 1);
        assert!(settings.set("application_name", Some(&long)).is_err());
    }

    #[test]
    fn spark_s_time_zone_is_postgresql_s() {
        assert_eq!(
            parse_session_command("SET spark.sql.session.timeZone = America/New_York").unwrap(),
            Some(SessionCommand::Set {
                name: "TimeZone".into(),
                value: Some("America/New_York".into()),
                local: false
            })
        );
        assert_eq!(
            parse_session_command("set spark.sql.session.timezone='UTC'").unwrap(),
            Some(SessionCommand::Set {
                name: "TimeZone".into(),
                value: Some("UTC".into()),
                local: false
            })
        );
        assert_eq!(
            parse_session_command("RESET spark.sql.session.timeZone").unwrap(),
            Some(SessionCommand::Reset(Some("TimeZone".into())))
        );
        assert_eq!(
            parse_session_command("RESET").unwrap_err().code,
            code::FEATURE_NOT_SUPPORTED
        );
        assert_eq!(
            parse_session_command("SET spark.sql.ansi.enabled = true").unwrap(),
            None
        );
        let mut settings = Settings::in_time_zone("me", "UTC");
        let changed = settings
            .set("spark.sql.session.timeZone", Some("Asia/Tokyo"))
            .unwrap();
        assert_eq!(changed.time_zone.as_deref(), Some("Asia/Tokyo"));
        assert_eq!(settings.get("TimeZone"), Some("Asia/Tokyo"));
        // A session starts in the zone it is given, which Lakeserve's session starts in too.
        let settings = Settings::in_time_zone("me", "America/New_York");
        assert_eq!(settings.get("TimeZone"), Some("America/New_York"));
        assert_eq!(settings.time_zone, chrono_tz::America::New_York);
        assert_eq!(
            Settings::in_time_zone("me", "Not/AZone").get("TimeZone"),
            Some("UTC")
        );
    }

    #[test]
    fn a_transaction_s_characteristics_are_fixed_once_it_queries() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        settings.connected("default".into());
        let read_only = TransactionModes {
            read_only: Some(true),
            isolation: None,
        };
        let read_write = TransactionModes {
            read_only: Some(false),
            isolation: None,
        };
        settings.begin(&read_only);
        // Before any query the mode may change.
        settings.set_transaction(&read_write).unwrap();
        settings.set_transaction(&read_only).unwrap();
        settings.statement_ran();
        assert_eq!(
            settings.set_transaction(&read_write).unwrap_err().code,
            "25001"
        );
        assert_eq!(
            settings
                .set("transaction_read_only", Some("off"))
                .unwrap_err()
                .code,
            "25001"
        );
        assert!(settings.read_only());
        assert_eq!(
            settings
                .set_transaction(&TransactionModes {
                    read_only: None,
                    isolation: Some("read uncommitted"),
                })
                .unwrap_err()
                .code,
            "25001"
        );
        settings.end(false, false);
        // Inside a savepoint of a read-only block, read-write is refused.
        settings.begin(&read_only);
        settings.savepoint("s", false).unwrap();
        assert_eq!(
            settings.set_transaction(&read_write).unwrap_err().code,
            "25001"
        );
        settings.end(false, false);
        // A new block starts afresh.
        settings.begin(&read_only);
        settings.set_transaction(&read_write).unwrap();
        assert!(!settings.read_only());
    }

    #[test]
    fn savepoints_share_their_settings_and_are_bounded() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        settings.connected("default".into());
        settings.begin(&TransactionModes::default());
        for i in 0..MAX_SAVEPOINTS {
            settings.savepoint(&format!("s{i}"), false).unwrap();
        }
        let scope = settings.scope.as_ref().unwrap();
        // Every savepoint shares the one copy of the values.
        assert!(
            scope
                .savepoints
                .iter()
                .all(|s| Arc::ptr_eq(&s.current.values, &settings.values))
        );
        assert_eq!(
            settings.savepoint("one_more", false).unwrap_err().code,
            code::PROGRAM_LIMIT_EXCEEDED
        );
        settings.release("s1").unwrap();
        settings.savepoint("again", false).unwrap();
        settings.set("application_name", Some("x")).unwrap();
        settings.rollback_to("s0", false).unwrap();
        assert_eq!(settings.get("application_name"), Some(""));
    }

    #[test]
    fn datafusion_s_time_zone_is_postgresql_s_too() {
        for sql in [
            "SET datafusion.execution.time_zone = America/New_York",
            "set DataFusion.Execution.Time_Zone = 'America/New_York'",
        ] {
            assert_eq!(
                parse_session_command(sql).unwrap(),
                Some(SessionCommand::Set {
                    name: "TimeZone".into(),
                    value: Some("America/New_York".into()),
                    local: false
                }),
                "{sql}"
            );
        }
        assert_eq!(
            parse_session_command("RESET datafusion.execution.time_zone").unwrap(),
            Some(SessionCommand::Reset(Some("TimeZone".into())))
        );
        let mut settings = Settings::in_time_zone("me", "UTC");
        let changed = settings
            .set("datafusion.execution.time_zone", Some("Asia/Tokyo"))
            .unwrap();
        assert_eq!(changed.time_zone.as_deref(), Some("Asia/Tokyo"));
        assert_eq!(settings.get("TimeZone"), Some("Asia/Tokyo"));
    }

    #[test]
    fn the_database_use_made_current_is_scoped_as_a_setting() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        settings.connected("start".into());
        assert!(settings.used("used".into()));
        assert!(!settings.used("used".into()));
        assert_eq!(settings.database(), "used");
        // A failed change is made on a copy, which leaves the database `USE` made current.
        let mut staged = settings.clone();
        staged.set("search_path", Some("other")).unwrap();
        assert_eq!(staged.database(), "other");
        assert_eq!(settings.database(), "used");
        // A block that rolls back returns to the database current when it began, not to the
        // one the session started in, and one that commits keeps what `USE` made current.
        settings.begin(&TransactionModes::default());
        settings.set("search_path", Some("other")).unwrap();
        let changes = settings.end(false, false);
        assert_eq!(
            changes
                .iter()
                .filter_map(|c| c.database.as_deref())
                .collect::<Vec<_>>(),
            vec!["used"]
        );
        assert_eq!(settings.database(), "used");
        settings.begin(&TransactionModes::default());
        settings.used("third".into());
        let changes = settings.end(true, false);
        assert!(changes.iter().all(|c| c.database.is_none()));
        assert_eq!(settings.database(), "third");
        settings.begin(&TransactionModes::default());
        settings.used("fourth".into());
        let changes = settings.end(false, false);
        assert_eq!(
            changes
                .iter()
                .filter_map(|c| c.database.as_deref())
                .collect::<Vec<_>>(),
            vec!["third"]
        );
        // RESET ALL returns to the database the session started in.
        let changes = settings.reset_all();
        assert!(
            changes
                .iter()
                .any(|c| c.database.as_deref() == Some("start"))
        );
        assert_eq!(settings.database(), "start");
    }

    #[test]
    fn settings_that_clients_read_are_taken_or_refused_as_postgresql_does() {
        let mut settings = Settings::in_time_zone("me", "UTC");
        for (name, value, shown) in [
            ("plan_cache_mode", "force_custom_plan", "force_custom_plan"),
            ("plan_cache_mode", "AUTO", "auto"),
            ("default_tablespace", "", ""),
            ("default_tablespace", "pg_default", "pg_default"),
            ("temp_tablespaces", "", ""),
            ("default_table_access_method", "HEAP", "heap"),
            ("default_with_oids", "false", "off"),
            ("escape_string_warning", "off", "off"),
            ("default_transaction_deferrable", "true", "on"),
            ("password_encryption", "md5", "md5"),
        ] {
            settings.set(name, Some(value)).unwrap();
            assert_eq!(settings.get(name), Some(shown), "{name} = {value}");
        }
        assert_eq!(settings.get("ssl"), Some("off"));
        for (name, value, code) in [
            (
                "plan_cache_mode",
                "sometimes",
                code::INVALID_PARAMETER_VALUE,
            ),
            (
                "default_tablespace",
                "fast_ssd",
                code::INVALID_PARAMETER_VALUE,
            ),
            (
                "default_table_access_method",
                "columnar",
                code::INVALID_PARAMETER_VALUE,
            ),
            ("default_with_oids", "on", code::FEATURE_NOT_SUPPORTED),
            ("ssl", "on", "55P02"),
        ] {
            let error = settings.set(name, Some(value)).unwrap_err();
            assert_eq!(error.code, code, "{name} = {value}");
        }
        assert_eq!(settings.get("default_table_access_method"), Some("heap"));
        assert_eq!(settings.get("default_tablespace"), Some("pg_default"));
    }
}
