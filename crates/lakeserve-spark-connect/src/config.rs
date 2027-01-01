use std::collections::HashMap;
use std::sync::Arc;

use lakeserve_plan::config::{
    DefaultTimestampType, MapKeyDedupPolicy, PlanConfig, StoreAssignmentPolicy,
};
use log::warn;

use crate::error::{SparkError, SparkResult};
use crate::spark::config::{SPARK_CONFIG_V4_2, SparkConfigKey};
use crate::spark::connect;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ConfigKeyValue {
    pub key: String,
    pub value: Option<String>,
}

impl From<connect::KeyValue> for ConfigKeyValue {
    fn from(kv: connect::KeyValue) -> Self {
        Self {
            key: kv.key,
            value: kv.value,
        }
    }
}

impl From<ConfigKeyValue> for connect::KeyValue {
    fn from(kv: ConfigKeyValue) -> Self {
        Self {
            key: kv.key,
            value: kv.value,
        }
    }
}

/// The prefix of the read-only settings that tell clients what the server supports. Each one the
/// server has reads `"true"`, without being set, and no client can set or unset one: a client
/// treats anything else, such as the error a server gives for a key it does not know, as "not
/// supported".
pub const LAKESERVE_CAPABILITIES_PREFIX: &str = "lakeserve.capabilities.";

/// That `CREATE TEMPORARY VIEW ... USING iceberg OPTIONS (...)` reads the view's table with the
/// storage credentials its options give (`s3.*`, `gcs.oauth2.token`, `adls.*`), and with them
/// alone.
pub const VIEW_STORAGE_CREDENTIALS_CAPABILITY: &str =
    "lakeserve.capabilities.view_storage_credentials";

/// The capabilities of this server.
const CAPABILITIES: [&str; 1] = [VIEW_STORAGE_CREDENTIALS_CAPABILITY];

fn check_not_capability(key: &str) -> SparkResult<()> {
    if key.starts_with(LAKESERVE_CAPABILITIES_PREFIX) {
        return Err(SparkError::invalid(format!(
            "{key} is read-only: it reports a capability of the server"
        )));
    }
    Ok(())
}

pub(crate) struct SparkRuntimeConfig {
    entries:
        &'static phf::Map<&'static str, &'static crate::spark::config::SparkConfigEntry<'static>>,
    config: HashMap<String, String>,
}

impl SparkRuntimeConfig {
    pub(crate) fn try_new() -> SparkResult<Self> {
        let entries = &SPARK_CONFIG_V4_2;
        Ok(Self {
            entries,
            config: HashMap::new(),
        })
    }

    fn validate_removed_key(&self, key: &str, value: &str) -> SparkResult<()> {
        if let Some(entry) = self.entries.get(key)
            && entry.removed.is_some()
            && entry.default_value != Some(value)
        {
            return Err(SparkError::invalid(format!(
                "configuration has been removed: {key}"
            )));
        }
        Ok(())
    }

    fn get_by_key(&self, key: &str) -> Option<&str> {
        // TODO: Spark allows variable substitution via Java system properties, environment variables,
        //   or other configuration values. This is not supported here.
        if CAPABILITIES.contains(&key) {
            return Some("true");
        }
        if let Some(value) = self.config.get(key) {
            return Some(value.as_str());
        }
        let entry = self.entries.get(key);
        for alt in entry.map(|x| x.alternatives).unwrap_or(&[]) {
            if let Some(value) = self.config.get(*alt) {
                return Some(value.as_str());
            }
        }
        None
    }

    pub(crate) fn get(&self, key: &str) -> SparkResult<Option<&str>> {
        if let Some(value) = self.get_by_key(key) {
            return Ok(Some(value));
        }
        let entry = self.entries.get(key);
        if let Some(fallback) = entry.and_then(|x| x.fallback) {
            return self.get(fallback);
        }
        if let Some(entry) = entry {
            return Ok(entry.default_value);
        }
        Err(SparkError::unknown_setting(key))
    }

    pub(crate) fn get_option(&self, key: &str) -> Option<&str> {
        if let Some(value) = self.get_by_key(key) {
            return Some(value);
        }
        let entry = self.entries.get(key);
        if let Some(fallback) = entry.and_then(|x| x.fallback) {
            return self.get_option(fallback);
        }
        entry.and_then(|x| x.default_value)
    }

    pub(crate) fn get_with_default<'a>(
        &'a self,
        key: &'a str,
        default: Option<&'a str>,
    ) -> Option<&'a str> {
        if let Some(value) = self.get_by_key(key) {
            return Some(value);
        }
        let entry = self.entries.get(key);
        if let Some(fallback) = entry.and_then(|x| x.fallback) {
            return self.get_with_default(fallback, default);
        }
        default
    }

    /// Sets every pair of `kv`, or none of them when one cannot be set: a read-only or removed
    /// key, or a value that Lakeserve cannot read for its key, fails the whole set.
    pub(crate) fn set_all(&mut self, kv: Vec<(String, String)>) -> SparkResult<()> {
        for (key, value) in &kv {
            check_not_capability(key)?;
            self.validate_removed_key(key, value)?;
            check_value(key, value)?;
        }
        self.config.extend(kv);
        Ok(())
    }

    pub(crate) fn unset(&mut self, key: &str) -> SparkResult<()> {
        check_not_capability(key)?;
        self.config.remove(key);
        Ok(())
    }

    pub(crate) fn get_all(&self, prefix: Option<&str>) -> SparkResult<Vec<ConfigKeyValue>> {
        let iter: Box<dyn Iterator<Item = _>> = match prefix {
            None => Box::new(self.config.iter()),
            Some(prefix) => Box::new(
                self.config
                    .iter()
                    .filter(move |(k, _)| k.starts_with(prefix)),
            ),
        };
        Ok(iter
            .map(|(k, v)| ConfigKeyValue {
                key: k.to_string(),
                value: Some(v.to_string()),
            })
            .collect())
    }

    pub(crate) fn is_modifiable(&self, key: &str) -> bool {
        self.entries
            .get(key)
            .map(|entry| !entry.is_static && entry.removed.is_none())
            .unwrap_or(false)
    }

    fn get_warning(&self, key: &str) -> Option<&str> {
        self.entries
            .get(key)
            .and_then(|entry| entry.deprecated.as_ref())
            .map(|x| x.comment)
    }

    pub(crate) fn get_warnings(&self, kv: &[ConfigKeyValue]) -> Vec<String> {
        kv.iter()
            .flat_map(|x| self.get_warning(x.key.as_str()))
            .map(|x| x.to_string())
            .collect()
    }

    pub(crate) fn get_warnings_by_keys(&self, keys: &[String]) -> Vec<String> {
        keys.iter()
            .flat_map(|x| self.get_warning(x.as_str()))
            .map(|x| x.to_string())
            .collect()
    }
}

/// The Spark version whose configuration and semantics the server implements.
/// Reported to clients through `AnalyzePlan(SparkVersion)`.
pub(crate) const SPARK_VERSION: &str = "4.2.0";

// We use `get_option` when extracting values from `SparkRuntimeConfig`
// since not all configuration keys are in the Spark configuration table.

/// Iceberg's settings of a session, each with the option of a read or write that it sets.
const ICEBERG_SETTINGS: [(&str, &str); 8] = [
    ("spark.wap.branch", "wap-branch"),
    ("spark.wap.id", "wap-id"),
    ("spark.sql.iceberg.distribution-mode", "distribution-mode"),
    ("spark.sql.iceberg.compression-codec", "compression-codec"),
    ("spark.sql.iceberg.compression-level", "compression-level"),
    ("spark.sql.iceberg.merge-schema", "merge-schema"),
    ("spark.sql.iceberg.shred-variants", "shred-variants"),
    (
        "spark.sql.iceberg.variant-inference-buffer-size",
        "variant-inference-buffer-size",
    ),
];

/// The settings that start with this are options that start with `snapshot-property.`.
const ICEBERG_SNAPSHOT_PROPERTY: &str = "spark.sql.iceberg.snapshot-property.";

/// Lakeserve's session option to answer as Spark does where a faster algorithm would differ.
pub const EXACT_SPARK_COMPATIBILITY: &str = "spark.lakeserve.sql.exactSparkCompatibility";

/// The Spark settings that Lakeserve reads as booleans, with [`parse_bool`].
const BOOLEAN_KEYS: &[&str] = &[
    SparkConfigKey::SPARK_SQL_EXECUTION_ARROW_USE_LARGE_VAR_TYPES,
    SparkConfigKey::SPARK_SQL_ANSI_ENABLED,
    SparkConfigKey::SPARK_SQL_LEGACY_TYPE_COERCION_DATETIME_TO_STRING_ENABLED,
    EXACT_SPARK_COMPATIBILITY,
    SparkConfigKey::SPARK_SQL_CROSS_JOIN_ENABLED,
    SparkConfigKey::SPARK_SQL_ANALYZER_STRICT_DATA_FRAME_COLUMN_RESOLUTION,
    SparkConfigKey::SPARK_SQL_GROUP_BY_ALIASES,
    SparkConfigKey::SPARK_SQL_GROUP_BY_ORDINAL,
    SparkConfigKey::SPARK_SQL_ORDER_BY_ORDINAL,
    SparkConfigKey::SPARK_SQL_CASE_SENSITIVE,
    SparkConfigKey::SPARK_SQL_SOURCES_PARTITION_COLUMN_TYPE_INFERENCE_ENABLED,
    SparkConfigKey::SPARK_SQL_LEGACY_ALLOW_PARAMETERLESS_COUNT,
    SparkConfigKey::SPARK_SQL_LEGACY_SIZE_OF_NULL,
];

/// Fails for a `value` that Lakeserve cannot read for the Spark setting `key`, with the parser
/// that reads it, so that a value is refused when set rather than when a statement is planned.
/// The keys that Lakeserve does not interpret take any value.
pub(crate) fn check_value(key: &str, value: &str) -> SparkResult<()> {
    if BOOLEAN_KEYS.contains(&key) {
        parse_bool(key, value)?;
        return Ok(());
    }
    match key {
        SparkConfigKey::SPARK_SQL_TIMESTAMP_TYPE => {
            parse_timestamp_type(key, value)?;
        }
        SparkConfigKey::SPARK_SQL_STORE_ASSIGNMENT_POLICY => {
            parse_store_assignment_policy(key, value)?;
        }
        SparkConfigKey::SPARK_SQL_SOURCES_PARTITION_OVERWRITE_MODE => {
            parse_dynamic_partition_overwrite(key, value)?;
        }
        SparkConfigKey::SPARK_SQL_MAP_KEY_DEDUP_POLICY => {
            parse_map_key_dedup_policy(key, value)?;
        }
        SparkConfigKey::SPARK_SQL_PIVOT_MAX_VALUES
        | SparkConfigKey::SPARK_SQL_TRANSPOSE_MAX_VALUES => {
            parse_count(key, value)?;
        }
        SparkConfigKey::SPARK_SQL_CTE_RECURSION_LEVEL_LIMIT
        | SparkConfigKey::SPARK_SQL_CTE_RECURSION_ROW_LIMIT => {
            parse_limit(key, value)?;
        }
        SparkConfigKey::SPARK_SQL_SHUFFLE_PARTITIONS => {
            parse_shuffle_partitions(key, value)?;
        }
        _ => {}
    }
    Ok(())
}

/// Reads a boolean setting as Spark's `ConfigHelpers.toBoolean` does: `true` or `false` in any
/// case, around spaces.
fn parse_bool(key: &str, value: &str) -> SparkResult<bool> {
    match value.trim().to_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(not_of_type(key, value, "boolean")),
    }
}

/// The error for a `value` of `key` that is none of `choices`.
fn not_one_of(key: &str, choices: &[&str], value: &str) -> SparkError {
    let choices = choices.join(", ");
    SparkError::setting(
        key,
        value,
        "OUT_OF_RANGE_OF_OPTIONS",
        &[("confOptions", &choices)],
    )
}

/// The error for a `value` of `key` that is no `name`, as Spark calls the type.
fn not_of_type(key: &str, value: &str, name: &str) -> SparkError {
    SparkError::setting(key, value, "TYPE_MISMATCH", &[("confType", name)])
}

/// The error for a `value` of `key` that does not meet `requirement`.
fn does_not_meet(key: &str, value: &str, requirement: &str) -> SparkError {
    let requirement = format!("The value of {key} {requirement}");
    SparkError::setting(
        key,
        value,
        "REQUIREMENT",
        &[("confRequirement", &requirement)],
    )
}

/// Reads `spark.sql.timestampType`, in any case; an empty value is `TIMESTAMP_LTZ`.
fn parse_timestamp_type(key: &str, value: &str) -> SparkResult<DefaultTimestampType> {
    match value.to_uppercase().trim() {
        "TIMESTAMP_NTZ" => Ok(DefaultTimestampType::TimestampNtz),
        "" | "TIMESTAMP_LTZ" => Ok(DefaultTimestampType::TimestampLtz),
        _ => Err(not_one_of(key, &["TIMESTAMP_LTZ", "TIMESTAMP_NTZ"], value)),
    }
}

/// Reads `spark.sql.storeAssignmentPolicy`, in any case.
fn parse_store_assignment_policy(key: &str, value: &str) -> SparkResult<StoreAssignmentPolicy> {
    match value.trim().to_ascii_uppercase().as_str() {
        "ANSI" => Ok(StoreAssignmentPolicy::Ansi),
        "STRICT" => Ok(StoreAssignmentPolicy::Strict),
        "LEGACY" => Ok(StoreAssignmentPolicy::Legacy),
        _ => Err(not_one_of(key, &["ANSI", "LEGACY", "STRICT"], value)),
    }
}

/// Reads `spark.sql.sources.partitionOverwriteMode`, in any case: whether it is `DYNAMIC`.
fn parse_dynamic_partition_overwrite(key: &str, value: &str) -> SparkResult<bool> {
    match value.trim().to_ascii_uppercase().as_str() {
        "STATIC" => Ok(false),
        "DYNAMIC" => Ok(true),
        _ => Err(not_one_of(key, &["STATIC", "DYNAMIC"], value)),
    }
}

/// Reads `spark.sql.mapKeyDedupPolicy`, in any case.
fn parse_map_key_dedup_policy(key: &str, value: &str) -> SparkResult<MapKeyDedupPolicy> {
    match value.trim().to_ascii_uppercase().as_str() {
        "EXCEPTION" => Ok(MapKeyDedupPolicy::Exception),
        "LAST_WIN" => Ok(MapKeyDedupPolicy::LastWin),
        _ => Err(not_one_of(key, &["EXCEPTION", "LAST_WIN"], value)),
    }
}

/// Reads a setting that is a count, zero or more, around spaces.
fn parse_count(key: &str, value: &str) -> SparkResult<usize> {
    value
        .trim()
        .parse::<usize>()
        .map_err(|_| does_not_meet(key, value, "must be an integer that is not negative"))
}

/// Reads a setting that is a limit, or -1 for none.
fn parse_limit(key: &str, value: &str) -> SparkResult<Option<usize>> {
    match value.trim() {
        "-1" => Ok(None),
        value => value
            .parse::<u32>()
            .map(|limit| Some(limit as usize))
            .map_err(|_| {
                let requirement = "must be an integer that is not negative, or -1";
                does_not_meet(key, value, requirement)
            }),
    }
}

/// Checks `spark.sql.shuffle.partitions` as Spark checks it, though nothing reads it: a
/// repartition without a count is into the query's partitions, which follow the cores of the
/// processes that run it. Spark limits it to Int32; Lakeserve accepts any positive 64-bit count.
fn parse_shuffle_partitions(key: &str, value: &str) -> SparkResult<i64> {
    let partitions = value
        .trim()
        .parse::<i64>()
        .map_err(|_| not_of_type(key, value, "int"))?;
    if partitions <= 0 {
        return Err(does_not_meet(key, value, "must be positive"));
    }
    Ok(partitions)
}

/// The value of the setting `key` read with `parse`, if the session has one. A value that does
/// not parse is left out with a warning, so that no stored value stops the session from planning
/// its statements; [`check_value`] refuses such a value when it is set.
fn read<T>(
    config: &SparkRuntimeConfig,
    key: &str,
    parse: fn(&str, &str) -> SparkResult<T>,
) -> Option<T> {
    let value = config.get_option(key)?;
    parse(key, value)
        .inspect_err(|e| warn!("the session uses the default of {key}: {e}"))
        .ok()
}

impl TryFrom<&SparkRuntimeConfig> for PlanConfig {
    type Error = SparkError;

    fn try_from(config: &SparkRuntimeConfig) -> SparkResult<Self> {
        let mut output = PlanConfig::new()?;
        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_REDACTION_OPTIONS_REGEX) {
            output.redaction_options_regex = value.to_string();
        }
        if let Some(value) = config.get_option("spark.redaction.regex") {
            output.redaction_regex = value.to_string();
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE)
            .map(|x| x.to_string())
        {
            output.session_timezone = Arc::from(value);
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_EXECUTION_ARROW_USE_LARGE_VAR_TYPES,
            parse_bool,
        ) {
            output.arrow_use_large_var_types = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_SOURCES_DEFAULT)
            .map(|x| x.to_string())
        {
            output.default_table_file_format = value;
        }

        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_WAREHOUSE_DIR) {
            output.default_warehouse_directory = value.to_string();
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_TIMESTAMP_TYPE,
            parse_timestamp_type,
        ) {
            output.default_timestamp_type = value;
        }

        if let Some(value) = read(config, SparkConfigKey::SPARK_SQL_ANSI_ENABLED, parse_bool) {
            output.ansi_mode = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_LEGACY_TYPE_COERCION_DATETIME_TO_STRING_ENABLED,
            parse_bool,
        ) {
            output.legacy_type_coercion_datetime_to_string = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_STORE_ASSIGNMENT_POLICY,
            parse_store_assignment_policy,
        ) {
            output.store_assignment_policy = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_DEFAULT_COLUMN_USE_NULLS_FOR_MISSING_DEFAULT_VALUES,
            parse_bool,
        ) {
            output.missing_columns_are_null = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_SOURCES_PARTITION_OVERWRITE_MODE,
            parse_dynamic_partition_overwrite,
        ) {
            output.dynamic_partition_overwrite = value;
        }

        let mut iceberg_options: Vec<_> = ICEBERG_SETTINGS
            .iter()
            .filter_map(|(key, option)| {
                let value = config.get_option(key).filter(|value| !value.is_empty())?;
                Some((option.to_string(), value.to_string()))
            })
            .chain(config.config.iter().filter_map(|(key, value)| {
                let property = key.strip_prefix(ICEBERG_SNAPSHOT_PROPERTY)?;
                Some((format!("snapshot-property.{property}"), value.clone()))
            }))
            .collect();
        // The settings have no order, and equal plans need equal options.
        iceberg_options.sort_unstable();
        output.iceberg_options = iceberg_options;

        if let Some(value) = read(config, EXACT_SPARK_COMPATIBILITY, parse_bool) {
            output.exact_spark_compatibility = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_MAP_KEY_DEDUP_POLICY,
            parse_map_key_dedup_policy,
        ) {
            output.map_key_dedup_policy = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_CROSS_JOIN_ENABLED,
            parse_bool,
        ) {
            output.cross_join_enabled = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_ANALYZER_STRICT_DATA_FRAME_COLUMN_RESOLUTION,
            parse_bool,
        ) {
            output.strict_dataframe_columns = value;
        }
        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_GROUP_BY_ALIASES,
            parse_bool,
        ) {
            output.group_by_aliases = value;
        }
        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_GROUP_BY_ORDINAL,
            parse_bool,
        ) {
            output.group_by_ordinal = value;
        }
        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_ORDER_BY_ORDINAL,
            parse_bool,
        ) {
            output.order_by_ordinal = value;
        }
        if let Some(value) = read(config, SparkConfigKey::SPARK_SQL_CASE_SENSITIVE, parse_bool) {
            output.case_sensitive = value;
        }
        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_SOURCES_PARTITION_COLUMN_TYPE_INFERENCE_ENABLED,
            parse_bool,
        ) {
            output.infer_partition_types = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_PIVOT_MAX_VALUES,
            parse_count,
        ) {
            output.pivot_max_values = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_TRANSPOSE_MAX_VALUES,
            parse_count,
        ) {
            output.transpose_max_values = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_CTE_RECURSION_LEVEL_LIMIT,
            parse_limit,
        ) {
            output.cte_recursion_level_limit = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_CTE_RECURSION_ROW_LIMIT,
            parse_limit,
        ) {
            output.cte_recursion_row_limit = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_LEGACY_ALLOW_PARAMETERLESS_COUNT,
            parse_bool,
        ) {
            output.legacy_allow_parameterless_count = value;
        }

        if let Some(value) = read(
            config,
            SparkConfigKey::SPARK_SQL_LEGACY_SIZE_OF_NULL,
            parse_bool,
        ) {
            output.legacy_size_of_null = value;
        }

        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(config: &mut SparkRuntimeConfig, key: &str, value: &str) -> SparkResult<()> {
        config.set_all(vec![(key.to_string(), value.to_string())])
    }

    fn message(result: SparkResult<()>) -> String {
        match result {
            Ok(()) => String::new(),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn booleans_are_true_or_false_in_any_case() -> SparkResult<()> {
        let key = SparkConfigKey::SPARK_SQL_ANSI_ENABLED;
        for value in ["true", "TRUE", "True", " tRuE "] {
            assert!(parse_bool(key, value)?, "{value}");
        }
        for value in ["false", "FALSE", "False", "fAlSe\n"] {
            assert!(!parse_bool(key, value)?, "{value}");
        }
        for value in ["maybe", "", "1", "0", "yes", "t"] {
            assert!(parse_bool(key, value).is_err(), "{value}");
        }
        assert!(message(check_value(key, "maybe")).contains("[INVALID_CONF_VALUE.TYPE_MISMATCH]"));
        Ok(())
    }

    #[test]
    fn choices_are_read_in_any_case() -> SparkResult<()> {
        let key = SparkConfigKey::SPARK_SQL_TIMESTAMP_TYPE;
        assert_eq!(
            parse_timestamp_type(key, "timestamp_ntz")?,
            DefaultTimestampType::TimestampNtz
        );
        assert_eq!(
            parse_timestamp_type(key, " TIMESTAMP_LTZ ")?,
            DefaultTimestampType::TimestampLtz
        );
        assert_eq!(
            parse_timestamp_type(key, "")?,
            DefaultTimestampType::TimestampLtz
        );
        assert!(parse_timestamp_type(key, "TIMESTAMP").is_err());
        let key = SparkConfigKey::SPARK_SQL_STORE_ASSIGNMENT_POLICY;
        assert_eq!(
            parse_store_assignment_policy(key, "strict")?,
            StoreAssignmentPolicy::Strict
        );
        assert!(
            message(check_value(key, "loose"))
                .contains("[INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS]")
        );
        let key = SparkConfigKey::SPARK_SQL_SOURCES_PARTITION_OVERWRITE_MODE;
        assert!(parse_dynamic_partition_overwrite(key, "Dynamic")?);
        assert!(!parse_dynamic_partition_overwrite(key, "static")?);
        assert!(parse_dynamic_partition_overwrite(key, "all").is_err());
        let key = SparkConfigKey::SPARK_SQL_MAP_KEY_DEDUP_POLICY;
        assert_eq!(
            parse_map_key_dedup_policy(key, "last_win")?,
            MapKeyDedupPolicy::LastWin
        );
        assert!(parse_map_key_dedup_policy(key, "first_win").is_err());
        Ok(())
    }

    #[test]
    fn counts_are_integers() -> SparkResult<()> {
        let key = SparkConfigKey::SPARK_SQL_PIVOT_MAX_VALUES;
        assert_eq!(parse_count(key, " 20 ")?, 20);
        assert_eq!(parse_count(key, "0")?, 0);
        for value in ["-1", "10k", "", "many"] {
            assert!(parse_count(key, value).is_err(), "{value}");
        }
        let key = SparkConfigKey::SPARK_SQL_CTE_RECURSION_LEVEL_LIMIT;
        assert_eq!(parse_limit(key, " 20 ")?, Some(20));
        assert_eq!(parse_limit(key, "0")?, Some(0));
        assert_eq!(parse_limit(key, "-1")?, None);
        for value in ["-2", "10k", "", "many"] {
            assert!(parse_limit(key, value).is_err(), "{value}");
        }
        let key = SparkConfigKey::SPARK_SQL_SHUFFLE_PARTITIONS;
        assert_eq!(parse_shuffle_partitions(key, "8")?, 8);
        assert!(parse_shuffle_partitions(key, "0").is_err());
        assert!(parse_shuffle_partitions(key, "eight").is_err());
        Ok(())
    }

    #[test]
    fn an_invalid_boolean_is_refused_and_the_value_kept() -> SparkResult<()> {
        let mut config = SparkRuntimeConfig::try_new()?;
        for key in BOOLEAN_KEYS {
            set(&mut config, key, "False")?;
            assert!(set(&mut config, key, "maybe").is_err(), "{key}");
            assert_eq!(config.get_option(key), Some("False"), "{key}");
        }
        let plan = PlanConfig::try_from(&config)?;
        assert!(!plan.ansi_mode);
        assert!(!plan.case_sensitive);
        Ok(())
    }

    #[test]
    fn every_value_of_a_set_is_checked_before_any_is_stored() -> SparkResult<()> {
        let mut config = SparkRuntimeConfig::try_new()?;
        let result = config.set_all(vec![
            (
                SparkConfigKey::SPARK_SQL_CASE_SENSITIVE.to_string(),
                "true".to_string(),
            ),
            (
                SparkConfigKey::SPARK_SQL_PIVOT_MAX_VALUES.to_string(),
                "lots".to_string(),
            ),
        ]);
        assert!(result.is_err());
        assert!(config.get_all(None)?.is_empty());
        Ok(())
    }

    #[test]
    fn keys_that_lakeserve_does_not_read_take_any_value() -> SparkResult<()> {
        let mut config = SparkRuntimeConfig::try_new()?;
        // A boolean of Spark's that Lakeserve does not read stays a string, as it is given.
        for key in [
            "spark.sql.parser.escapedStringLiterals",
            SparkConfigKey::SPARK_SQL_TVF_ALLOW_MULTIPLE_TABLE_ARGUMENTS_ENABLED,
            "spark.custom.flag",
        ] {
            set(&mut config, key, "maybe")?;
            assert_eq!(config.get_option(key), Some("maybe"));
        }
        Ok(())
    }

    #[test]
    fn a_stored_value_that_does_not_parse_leaves_the_default() -> SparkResult<()> {
        let mut config = SparkRuntimeConfig::try_new()?;
        for key in BOOLEAN_KEYS {
            config.config.insert(key.to_string(), "maybe".to_string());
        }
        config.config.insert(
            SparkConfigKey::SPARK_SQL_MAP_KEY_DEDUP_POLICY.to_string(),
            "first_win".to_string(),
        );
        let plan = PlanConfig::try_from(&config)?;
        let default = PlanConfig::new()?;
        assert_eq!(plan.ansi_mode, default.ansi_mode);
        assert_eq!(plan.map_key_dedup_policy, default.map_key_dedup_policy);
        Ok(())
    }

    #[test]
    fn iceberg_settings_are_options_of_its_reads_and_writes() -> SparkResult<()> {
        let mut config = SparkRuntimeConfig::try_new()?;
        assert!(PlanConfig::try_from(&config)?.iceberg_options.is_empty());
        set(&mut config, "spark.wap.branch", "audit")?;
        set(&mut config, "spark.wap.id", "")?;
        assert_eq!(
            PlanConfig::try_from(&config)?.iceberg_options,
            [("wap-branch".to_string(), "audit".to_string())]
        );
        config.unset("spark.wap.branch")?;
        set(&mut config, "spark.sql.iceberg.snapshot-property.job", "7")?;
        set(&mut config, "spark.sql.iceberg.compression-codec", "gzip")?;
        assert_eq!(
            PlanConfig::try_from(&config)?.iceberg_options,
            [
                ("compression-codec".to_string(), "gzip".to_string()),
                ("snapshot-property.job".to_string(), "7".to_string()),
            ]
        );
        config.unset("spark.sql.iceberg.snapshot-property.job")?;
        config.unset("spark.sql.iceberg.compression-codec")?;
        assert!(PlanConfig::try_from(&config)?.iceberg_options.is_empty());
        Ok(())
    }
}
