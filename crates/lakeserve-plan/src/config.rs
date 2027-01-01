use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;

use fancy_regex::Regex;
use lakeserve_common_datafusion::utils::datetime::arrow_timezone_label;

use crate::error::{PlanError, PlanResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum DefaultTimestampType {
    TimestampLtz,
    TimestampNtz,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum StoreAssignmentPolicy {
    Ansi,
    Strict,
    Legacy,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum MapKeyDedupPolicy {
    #[default]
    Exception,
    LastWin,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct PlanConfig {
    /// The time zone of the session.
    pub session_timezone: Arc<str>,
    /// The locale of the session.
    pub session_locale: Arc<str>,
    /// The default timestamp type.
    pub default_timestamp_type: DefaultTimestampType,
    /// Whether to use large variable types in Arrow.
    pub arrow_use_large_var_types: bool,
    /// The default table file format.
    pub default_table_file_format: String,
    /// The default location for managed databases and tables.
    pub default_warehouse_directory: String,
    pub session_user_id: String,
    pub ansi_mode: bool,
    /// Whether legacy non-ANSI ordering comparisons cast date/timestamp values to strings.
    pub legacy_type_coercion_datetime_to_string: bool,
    /// Whether size/cardinality return -1 for null input when ANSI mode is disabled.
    pub legacy_size_of_null: bool,
    /// Type coercion policy for values written into table columns.
    pub store_assignment_policy: StoreAssignmentPolicy,
    /// Whether a column without a default that an `INSERT` does not name is NULL.
    pub missing_columns_are_null: bool,
    /// Policy for duplicate keys created by map functions.
    pub map_key_dedup_policy: MapKeyDedupPolicy,
    /// Whether to allow cartesian products (cross joins) without explicit `CROSS JOIN` syntax.
    pub cross_join_enabled: bool,
    /// Whether identifiers (e.g. column names) are matched case-sensitively.
    /// Spark defaults to case-insensitive matching (`spark.sql.caseSensitive=false`).
    pub case_sensitive: bool,
    /// Whether a partition column of files read by their path gets a type after its values
    /// (`spark.sql.sources.partitionColumnTypeInference.enabled`), and is not just a string.
    pub infer_partition_types: bool,
    /// Whether a column of a DataFrame, such as `df["a"]`, can only be a column that comes from that
    /// DataFrame, and not another one of its name
    /// (`spark.sql.analyzer.strictDataFrameColumnResolution`).
    pub strict_dataframe_columns: bool,
    pub group_by_aliases: bool,
    pub group_by_ordinal: bool,
    pub order_by_ordinal: bool,
    /// Default for partition overwrite writes; operation options take precedence.
    pub dynamic_partition_overwrite: bool,
    /// The options that the session's settings give every read and write of an Iceberg table, such as
    /// `wap-branch`. Those of a statement take precedence.
    pub iceberg_options: Vec<(String, String)>,
    /// Patterns used to redact sensitive table property keys and values.
    pub redaction_options_regex: String,
    pub redaction_regex: String,
    /// The maximum number of distinct values collected for a pivot without an explicit
    /// value list (`spark.sql.pivotMaxValues`, default 10000). Exceeding it is an error.
    pub pivot_max_values: usize,
    /// The most rows of a DataFrame that `transpose` makes columns of
    /// (`spark.sql.transposeMaxValues`, default 500).
    pub transpose_max_values: usize,
    /// The most levels of a recursive CTE that may return rows, unless its `MAX RECURSION LEVEL`
    /// says otherwise (`spark.sql.cteRecursionLevelLimit`, default 100), or no limit.
    pub cte_recursion_level_limit: Option<usize>,
    /// The number of rows at which a recursive CTE fails, unless a `LIMIT` on it says how many it
    /// returns (`spark.sql.cteRecursionRowLimit`, default 1000000), or no limit.
    pub cte_recursion_row_limit: Option<usize>,
    /// Whether functions that have a faster algorithm than Spark's use Spark's instead, so that
    /// their answers are Spark's exactly (`spark.lakeserve.sql.exactSparkCompatibility`, default
    /// false). It applies to approximate aggregates such as `approx_percentile`, whose fast
    /// algorithm answers within the same error but not always with the same value. It also
    /// selects Spark 4.1 decimal abs rounding for negative values wider than 34 digits.
    pub exact_spark_compatibility: bool,
    /// Whether `COUNT()` is accepted with no arguments. Spark's legacy behavior returns zero;
    /// it does not interpret the call as `COUNT(*)`.
    pub legacy_allow_parameterless_count: bool,
}

/// A setting that says what the query of a stored view means, by Spark's name.
struct ViewSetting {
    key: &'static str,
    get: fn(&PlanConfig) -> String,
    /// Sets it, unless the value is not one of its.
    set: fn(&mut PlanConfig, &str) -> Option<()>,
}

macro_rules! view_switch {
    ($key:literal, $field:ident) => {
        ViewSetting {
            key: $key,
            get: |config| config.$field.to_string(),
            set: |config, value| {
                config.$field = value.to_ascii_lowercase().parse().ok()?;
                Some(())
            },
        }
    };
}

const VIEW_SETTINGS: [ViewSetting; 12] = [
    view_switch!("spark.sql.ansi.enabled", ansi_mode),
    view_switch!("spark.sql.caseSensitive", case_sensitive),
    view_switch!("spark.sql.crossJoin.enabled", cross_join_enabled),
    view_switch!("spark.sql.groupByAliases", group_by_aliases),
    view_switch!("spark.sql.groupByOrdinal", group_by_ordinal),
    view_switch!("spark.sql.orderByOrdinal", order_by_ordinal),
    view_switch!("spark.sql.legacy.sizeOfNull", legacy_size_of_null),
    view_switch!(
        "spark.sql.legacy.typeCoercion.datetimeToString.enabled",
        legacy_type_coercion_datetime_to_string
    ),
    view_switch!(
        "spark.sql.legacy.allowParameterlessCount",
        legacy_allow_parameterless_count
    ),
    ViewSetting {
        key: "spark.sql.session.timeZone",
        get: |config| config.session_timezone.to_string(),
        set: |config, value| {
            config.session_timezone = Arc::from(value);
            Some(())
        },
    },
    ViewSetting {
        key: "spark.sql.timestampType",
        get: |config| match config.default_timestamp_type {
            DefaultTimestampType::TimestampLtz => "TIMESTAMP_LTZ".to_string(),
            DefaultTimestampType::TimestampNtz => "TIMESTAMP_NTZ".to_string(),
        },
        set: |config, value| {
            config.default_timestamp_type = match value {
                "TIMESTAMP_LTZ" => DefaultTimestampType::TimestampLtz,
                "TIMESTAMP_NTZ" => DefaultTimestampType::TimestampNtz,
                _ => return None,
            };
            Some(())
        },
    },
    ViewSetting {
        key: "spark.sql.mapKeyDedupPolicy",
        get: |config| match config.map_key_dedup_policy {
            MapKeyDedupPolicy::Exception => "EXCEPTION".to_string(),
            MapKeyDedupPolicy::LastWin => "LAST_WIN".to_string(),
        },
        set: |config, value| {
            config.map_key_dedup_policy = match value {
                "EXCEPTION" => MapKeyDedupPolicy::Exception,
                "LAST_WIN" => MapKeyDedupPolicy::LastWin,
                _ => return None,
            };
            Some(())
        },
    },
];

impl PlanConfig {
    /// The settings that a view created now keeps.
    pub(crate) fn view_settings(&self) -> Vec<(String, String)> {
        let setting = |setting: &ViewSetting| (setting.key.to_string(), (setting.get)(self));
        VIEW_SETTINGS.iter().map(setting).collect()
    }

    /// The settings of the session with those that a view keeps in their place.
    pub(crate) fn with_view_settings(&self, settings: &[(String, String)]) -> Self {
        let mut config = self.clone();
        for (key, value) in settings {
            if let Some(setting) = VIEW_SETTINGS.iter().find(|setting| setting.key == key) {
                let _ = (setting.set)(&mut config, value);
            }
        }
        config
    }

    pub fn new() -> PlanResult<Self> {
        Ok(Self::default())
    }

    /// Hides the values of properties or settings that may be secret, as Spark's
    /// `SQLConf.redactOptions`: both patterns apply to keys and to values.
    pub fn redact(&self, properties: &mut BTreeMap<String, String>) -> PlanResult<()> {
        for pattern in [&self.redaction_options_regex, &self.redaction_regex] {
            let pattern = Regex::new(pattern).map_err(|error| {
                PlanError::invalid(format!("invalid property redaction pattern: {error}"))
            })?;
            for (key, value) in properties.iter_mut() {
                let is_match = |text: &str| {
                    pattern.is_match(text).map_err(|error| {
                        PlanError::invalid(format!("property redaction failed: {error}"))
                    })
                };
                if is_match(key)? || is_match(value)? {
                    *value = "*********(redacted)".to_string();
                }
            }
        }
        Ok(())
    }

    /// The time zone label of the TIMESTAMP values that Lakeserve creates in the session time zone.
    /// The session time zone is spelled as Spark accepts it, which Arrow may not parse.
    pub fn session_timezone_label(&self) -> Arc<str> {
        match arrow_timezone_label(&self.session_timezone) {
            Cow::Borrowed(label) if label == self.session_timezone.as_ref() => {
                Arc::clone(&self.session_timezone)
            }
            label => Arc::from(label.as_ref()),
        }
    }
}

impl Default for PlanConfig {
    fn default() -> Self {
        Self {
            session_timezone: Arc::from("UTC"),
            session_locale: Arc::from("en-US"),
            default_timestamp_type: DefaultTimestampType::TimestampLtz,
            arrow_use_large_var_types: false,
            default_table_file_format: "PARQUET".to_string(),
            default_warehouse_directory: "spark-warehouse".to_string(),
            session_user_id: "".to_string(),
            ansi_mode: true,
            legacy_type_coercion_datetime_to_string: false,
            legacy_size_of_null: true,
            store_assignment_policy: StoreAssignmentPolicy::Ansi,
            missing_columns_are_null: true,
            map_key_dedup_policy: MapKeyDedupPolicy::Exception,
            cross_join_enabled: true,
            case_sensitive: false,
            infer_partition_types: true,
            strict_dataframe_columns: true,
            group_by_aliases: true,
            group_by_ordinal: true,
            order_by_ordinal: true,
            dynamic_partition_overwrite: false,
            iceberg_options: vec![],
            redaction_options_regex: "(?i)url".to_string(),
            redaction_regex: "(?i)secret|password|token|access[.]?key".to_string(),
            pivot_max_values: 10000,
            transpose_max_values: 500,
            cte_recursion_level_limit: Some(100),
            cte_recursion_row_limit: Some(1_000_000),
            legacy_allow_parameterless_count: false,
            exact_spark_compatibility: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_view_keeps_the_settings_it_was_created_with() {
        let created = PlanConfig {
            session_timezone: Arc::from("Asia/Tokyo"),
            default_timestamp_type: DefaultTimestampType::TimestampNtz,
            ansi_mode: false,
            legacy_type_coercion_datetime_to_string: true,
            legacy_size_of_null: false,
            map_key_dedup_policy: MapKeyDedupPolicy::LastWin,
            cross_join_enabled: false,
            case_sensitive: true,
            group_by_aliases: false,
            group_by_ordinal: false,
            order_by_ordinal: false,
            legacy_allow_parameterless_count: true,
            ..PlanConfig::default()
        };
        let session = PlanConfig {
            session_user_id: "me".to_string(),
            ..PlanConfig::default()
        };
        let read = session.with_view_settings(&created.view_settings());
        let expected = PlanConfig {
            session_user_id: "me".to_string(),
            ..created
        };
        assert_eq!(read, expected);
        let settings = [
            ("spark.sql.ansi.enabled".to_string(), "maybe".to_string()),
            ("spark.sql.other".to_string(), "1".to_string()),
        ];
        assert_eq!(session.with_view_settings(&settings), session);
    }
}
