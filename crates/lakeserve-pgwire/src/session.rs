//! A connection's session settings, as PostgreSQL's `SET` and `SHOW` see them, and the session
//! and transaction commands the endpoint answers itself.

use std::collections::BTreeMap;
use std::time::Duration;

use chrono_tz::Tz;

use crate::error::{PgError, code};
use crate::lexer::{Kind, significant};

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
    let name = if name.eq_ignore_ascii_case("timezone") {
        "TimeZone"
    } else {
        name
    };
    SETTINGS
        .iter()
        .map(|(n, _, _)| *n)
        .find(|n| n.eq_ignore_ascii_case(name))
}

/// The settings of a connection.
pub(crate) struct Settings {
    values: BTreeMap<&'static str, String>,
    pub time_zone: Tz,
    pub statement_timeout: Option<Duration>,
}

/// What setting a value changed: whether the client must be told, and what Lakeserve must be
/// told.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Changed {
    /// The setting and its new value, if clients are told of it.
    pub report: Option<(&'static str, String)>,
    /// The session's time zone in Lakeserve, if it changed.
    pub time_zone: Option<String>,
    /// The database that `search_path` names first, if any.
    pub database: Option<String>,
}

impl Settings {
    pub fn new(user: &str) -> Self {
        let mut values: BTreeMap<&'static str, String> = SETTINGS
            .iter()
            .map(|(name, default, _)| (*name, (*default).to_string()))
            .collect();
        values.insert("session_authorization", user.to_string());
        Self {
            values,
            time_zone: chrono_tz::UTC,
            statement_timeout: None,
        }
    }

    /// Shows `value` for `name`, a setting that the server sets, such as `max_connections`.
    pub fn show_server_setting(&mut self, name: &'static str, value: String) {
        self.values.insert(name, value);
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        canonical(name).and_then(|name| self.values.get(name).map(String::as_str))
    }

    /// The settings that a client is told of when it connects.
    pub fn reported(&self) -> Vec<(&'static str, String)> {
        REPORTED
            .iter()
            .filter_map(|name| self.values.get(name).map(|value| (*name, value.clone())))
            .collect()
    }

    /// Every setting, with its value and description, as `SHOW ALL` lists them.
    pub fn all(&self) -> Vec<(&'static str, String, &'static str)> {
        SETTINGS
            .iter()
            .map(|(name, _, description)| {
                (
                    *name,
                    self.values.get(name).cloned().unwrap_or_default(),
                    *description,
                )
            })
            .collect()
    }

    /// Sets `name` to `value`, or to its default if `None`.
    pub fn set(&mut self, name: &str, value: Option<&str>) -> Result<Changed, PgError> {
        let Some(name) = canonical(name) else {
            return Err(PgError::new(
                code::UNDEFINED_OBJECT,
                format!("unrecognized configuration parameter \"{name}\""),
            ));
        };
        let default = SETTINGS
            .iter()
            .find(|(n, _, _)| *n == name)
            .map_or("", |(_, d, _)| *d);
        let value = value.unwrap_or(default).trim().to_string();
        let mut changed = Changed::default();
        let value = match name {
            "client_encoding" | "server_encoding" => {
                let normalized = value.to_ascii_uppercase().replace(['-', '_'], "");
                if !matches!(normalized.as_str(), "UTF8" | "UNICODE") {
                    return Err(PgError::unsupported(format!(
                        "the encoding {value} is not supported: Lakeserve sends UTF8 only"
                    )));
                }
                "UTF8".to_string()
            }
            "DateStyle" => {
                if !value.to_ascii_uppercase().contains("ISO") && !value.is_empty() {
                    return Err(PgError::unsupported(format!(
                        "DateStyle {value} is not supported: Lakeserve writes dates in ISO style"
                    )));
                }
                "ISO, MDY".to_string()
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
            "TimeZone" => {
                let (tz, spark) = parse_time_zone(&value)?;
                self.time_zone = tz;
                changed.time_zone = Some(spark);
                value
            }
            "statement_timeout" => {
                let timeout = parse_duration_ms(&value)?;
                self.statement_timeout = (!timeout.is_zero()).then_some(timeout);
                value
            }
            "search_path" => {
                changed.database = value
                    .split(',')
                    .map(|schema| schema.trim().trim_matches('"').to_string())
                    .find(|schema| {
                        !schema.is_empty()
                            && schema != "$user"
                            && schema != "public"
                            && schema != "pg_catalog"
                            && schema != "information_schema"
                    });
                value
            }
            "server_version"
            | "server_version_num"
            | "integer_datetimes"
            | "lc_collate"
            | "lc_ctype"
            | "max_identifier_length"
            | "in_hot_standby"
            | "is_superuser" => {
                return Err(PgError::new(
                    "55P02",
                    format!("parameter \"{name}\" cannot be changed"),
                ));
            }
            _ => value,
        };
        if REPORTED.contains(&name) && self.values.get(name) != Some(&value) {
            changed.report = Some((name, value.clone()));
        }
        self.values.insert(name, value);
        Ok(changed)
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
    },
    Reset(Option<String>),
    Show(String),
    ShowAll,
    Begin,
    Commit,
    Rollback,
    Savepoint,
    Release,
    RollbackTo,
    /// `SET TRANSACTION ...` and `SET SESSION CHARACTERISTICS AS TRANSACTION ...`.
    SetTransaction,
    Discard,
    Deallocate(Option<String>),
}

impl SessionCommand {
    /// The tag that completes it.
    pub fn tag(&self) -> &'static str {
        match self {
            SessionCommand::Set { .. } | SessionCommand::SetTransaction => "SET",
            SessionCommand::Reset(_) => "RESET",
            SessionCommand::Show(_) | SessionCommand::ShowAll => "SHOW",
            SessionCommand::Begin => "BEGIN",
            SessionCommand::Commit => "COMMIT",
            SessionCommand::Rollback | SessionCommand::RollbackTo => "ROLLBACK",
            SessionCommand::Savepoint => "SAVEPOINT",
            SessionCommand::Release => "RELEASE",
            SessionCommand::Discard => "DISCARD ALL",
            SessionCommand::Deallocate(None) => "DEALLOCATE ALL",
            SessionCommand::Deallocate(Some(_)) => "DEALLOCATE",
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
            SessionCommand::Begin
        }
        "commit" | "end" => {
            if word(1, "prepared") {
                return Err(PgError::unsupported(
                    "two-phase commit is not supported by Lakeserve",
                ));
            }
            SessionCommand::Commit
        }
        "abort" | "rollback" => {
            if word(1, "prepared") {
                return Err(PgError::unsupported(
                    "two-phase commit is not supported by Lakeserve",
                ));
            }
            if tokens.iter().any(|t| t.is("to")) {
                SessionCommand::RollbackTo
            } else {
                SessionCommand::Rollback
            }
        }
        "savepoint" => SessionCommand::Savepoint,
        "release" => SessionCommand::Release,
        "discard" => SessionCommand::Discard,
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
            Some(t) if t.is("all") => SessionCommand::Reset(None),
            Some(t) if tokens.len() == 2 && t.is_identifier() => {
                SessionCommand::Reset(Some(t.value().into_owned()))
            }
            _ => return Ok(None),
        },
        "set" => {
            let mut i = 1;
            if word(i, "session") && word(i + 1, "characteristics") {
                return Ok(Some(SessionCommand::SetTransaction));
            }
            if word(i, "session") || word(i, "local") {
                i += 1;
            }
            if word(i, "transaction") {
                return Ok(Some(SessionCommand::SetTransaction));
            }
            if word(i, "role") || (word(i, "session") && word(i + 1, "authorization")) {
                return Ok(Some(SessionCommand::SetTransaction));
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
                let mut parts: Vec<String> = Vec::new();
                let mut current = String::new();
                for token in values {
                    match token.kind {
                        Kind::Comma => parts.push(std::mem::take(&mut current)),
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
            SessionCommand::Set { name, value }
        }
        _ => return Ok(None),
    }))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn session_commands_are_recognised() {
        assert_eq!(
            parse_session_command("SET search_path TO public, \"my schema\"").unwrap(),
            Some(SessionCommand::Set {
                name: "search_path".into(),
                value: Some("public, my schema".into())
            })
        );
        assert_eq!(
            parse_session_command("set statement_timeout = '5s'").unwrap(),
            Some(SessionCommand::Set {
                name: "statement_timeout".into(),
                value: Some("5s".into())
            })
        );
        assert_eq!(
            parse_session_command("SET TIME ZONE 'Europe/Paris'").unwrap(),
            Some(SessionCommand::Set {
                name: "TimeZone".into(),
                value: Some("Europe/Paris".into())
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
        assert_eq!(
            parse_session_command("begin isolation level serializable").unwrap(),
            Some(SessionCommand::Begin)
        );
        assert_eq!(
            parse_session_command("ROLLBACK TO SAVEPOINT a").unwrap(),
            Some(SessionCommand::RollbackTo)
        );
    }

    #[test]
    fn settings_validate_and_report() {
        let mut settings = Settings::new("me");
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
}
