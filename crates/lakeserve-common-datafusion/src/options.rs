//! The options of a server's sessions: the defaults that `RESET` restores, and the entries of
//! DataFusion's options and of their extensions by full key.

use std::borrow::Cow;
use std::cell::Cell;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::common::{Result, config_datafusion_err, config_err, extensions_options};
use datafusion::config::{ConfigEntry, ConfigExtension, ConfigField, ConfigOptions};

use crate::extension::SessionExtension;
use crate::session::topology::Deployment;

pub const SINGLE_DISTINCT_TO_GROUP_BY: &str =
    "datafusion.optimizer.enable_single_distinct_to_group_by";

/// Installed only when the server leaves the distinct rewrite on automatic. An explicit
/// session SET uses the native boolean for all queries until RESET restores automatic scope.
#[derive(Debug)]
pub struct AutoDistinctRewrite {
    /// Whether the server places queries on workers, from the job runner's
    /// [`Topology`](crate::session::topology::Topology).
    pub deployment: Deployment,
    explicit: AtomicBool,
}

impl AutoDistinctRewrite {
    pub fn new(deployment: Deployment) -> Self {
        Self {
            deployment,
            explicit: AtomicBool::new(false),
        }
    }

    pub fn record_set(&self, set: bool) {
        self.explicit.store(set, Ordering::Relaxed);
    }

    pub fn is_automatic(&self) -> bool {
        !self.explicit.load(Ordering::Relaxed)
    }
}

impl SessionExtension for AutoDistinctRewrite {
    fn name() -> &'static str {
        "AutoDistinctRewrite"
    }
}

extensions_options! {
    /// What the processes that run a query's operators have, for the rules that plan it, which
    /// see only its options. [`planning_state`](crate::session::parallelism::planning_state) adds
    /// it to those of the query; a session has no such options to set.
    pub struct PlanResources {
        /// The query memory of the smallest process for each partition it runs; `None` if it is
        /// unlimited or unknown.
        pub memory_per_partition: Option<u64>, default = None
        /// The cores that the query has beside those that run, where this process runs it alone;
        /// `None` if others do too or it is unknown.
        pub local_cores: Option<usize>, default = None
    }
}

impl ConfigExtension for PlanResources {
    const PREFIX: &'static str = "lakeserve_plan_resources";
}

impl PlanResources {
    /// The cores that the query planned with `options` has where one process runs it alone, and
    /// otherwise its partitions. They change with the load, so a plan whose rules asked for them
    /// holds for as many only (see [`free_cores_reads`]): ask last, and only if it matters.
    pub fn local_cores(options: &ConfigOptions) -> usize {
        count_free_cores_read();
        options
            .extensions
            .get::<Self>()
            .and_then(|resources| resources.local_cores)
            .unwrap_or(options.execution.target_partitions)
    }

    /// Whether the processes that run a query planned with `options` have at least `bytes` of
    /// memory for each of its partitions, as far as is known.
    pub fn have_memory_per_partition(options: &ConfigOptions, bytes: u64) -> bool {
        options
            .extensions
            .get::<Self>()
            .and_then(|resources| resources.memory_per_partition)
            .is_none_or(|memory| memory >= bytes)
    }
}

/// `options` without what follows the load of the server rather than its configuration or the
/// session: the options that queries share.
pub fn without_load(options: &ConfigOptions) -> Cow<'_, ConfigOptions> {
    let resources = options.extensions.get::<PlanResources>();
    if resources.is_none_or(|resources| resources.local_cores.is_none()) {
        return Cow::Borrowed(options);
    }
    let mut options = options.clone();
    if let Some(resources) = options.extensions.get_mut::<PlanResources>() {
        resources.local_cores = None;
    }
    Cow::Owned(options)
}

thread_local! {
    static FREE_CORES_READS: Cell<u64> = const { Cell::new(0) };
}

/// How often this thread has asked for the cores that a query has beside those that run: a plan
/// made while the count changed may be another under another load.
pub fn free_cores_reads() -> u64 {
    FREE_CORES_READS.get()
}

/// Counts that planning asked for the cores that its query has beside those that run.
pub fn count_free_cores_read() {
    FREE_CORES_READS.set(FREE_CORES_READS.get().wrapping_add(1));
}

/// The options a server's sessions start with, which `RESET` restores: a session extension.
#[derive(Debug)]
pub struct SessionDefaults(ConfigOptions);

impl SessionDefaults {
    pub fn new(options: ConfigOptions) -> Self {
        Self(options)
    }

    pub fn options(&self) -> &ConfigOptions {
        &self.0
    }

    /// Sets the option at `key` of `options` back to its value here.
    pub fn reset(&self, options: &mut ConfigOptions, key: &str) -> Result<()> {
        let default = option_entries(&self.0)
            .find(|entry| entry.key == key)
            .ok_or_else(|| config_datafusion_err!("no option {key}"))?;
        match default.value {
            Some(value) => options.set(key, &value),
            None => unset_option(options, key),
        }
    }
}

impl SessionExtension for SessionDefaults {
    fn name() -> &'static str {
        "SessionDefaults"
    }
}

/// Sets the option at `key` to none, which `ConfigOptions::set` cannot: the Parquet options below
/// default to a value, and the others reset to none.
pub fn unset_option(options: &mut ConfigOptions, key: &str) -> Result<()> {
    let parquet = &mut options.execution.parquet;
    match key.strip_prefix("datafusion.execution.parquet.") {
        Some("metadata_size_hint") => parquet.metadata_size_hint = None,
        Some("compression") => parquet.compression = None,
        Some("dictionary_enabled") => parquet.dictionary_enabled = None,
        Some("statistics_enabled") => parquet.statistics_enabled = None,
        Some("column_index_truncate_length") => parquet.column_index_truncate_length = None,
        Some("statistics_truncate_length") => parquet.statistics_truncate_length = None,
        _ => {
            options.reset(key)?;
            if option_entries(options).any(|entry| entry.key == key && entry.value.is_some()) {
                return config_err!("option {key} cannot be unset");
            }
        }
    }
    Ok(())
}

/// The prefix of the options of Lakeserve. Planning reads those that it needs by their keys, as
/// the crate of the options is above this one.
const LAKESERVE: &str = "lakeserve";

/// The option of the staleness that a session allows the tables its queries read, in seconds.
pub const MAX_STALENESS_OPTION: &str = "lakeserve.max_staleness_secs";

/// The option of whether the queries of a session reuse what earlier queries computed.
pub(crate) const REUSE_OPTION: &str = "lakeserve.reuse.enabled";

/// The value of the option of Lakeserve at the full key `key`, if `options` have the options of
/// Lakeserve and the option is set. It formats that option alone: planning asks for some of them
/// at every scan of a query.
fn lakeserve_option(options: &ConfigOptions, key: &str) -> Option<String> {
    let key = key.strip_prefix(LAKESERVE)?.strip_prefix('.')?;
    let mut extensions = options.extensions.iter();
    let (_, lakeserve) = extensions.find(|(prefix, _)| *prefix == LAKESERVE)?;
    lakeserve.entry(key)?.value
}

/// The value of the option of Lakeserve at the full key `key`, such as
/// `lakeserve.reuse.scan_files`, for the crates below the one of the options; `default` if
/// `options` do not have the options of Lakeserve, or the option is not set.
pub fn lakeserve_option_or<T: FromStr>(options: &ConfigOptions, key: &str, default: T) -> T {
    let value = lakeserve_option(options, key);
    value
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// The staleness that a session with `options` allows the tables its queries read, if any.
pub fn max_staleness(options: &ConfigOptions) -> Result<Option<std::time::Duration>> {
    lakeserve_option(options, MAX_STALENESS_OPTION)
        .map(|seconds| match seconds.parse() {
            Ok(seconds) => Ok(std::time::Duration::from_secs(seconds)),
            Err(_) => config_err!("{MAX_STALENESS_OPTION} is {seconds}, not a number of seconds"),
        })
        .transpose()
}

/// Whether the queries of a session with `options` reuse what earlier queries computed.
pub fn reuses(options: &ConfigOptions) -> bool {
    lakeserve_option_or(options, REUSE_OPTION, false)
}

/// The entries of `options`, extensions' included, by the full keys `ConfigOptions::set` takes.
pub fn option_entries(options: &ConfigOptions) -> impl Iterator<Item = ConfigEntry> {
    // `ConfigOptions::entries` names the entries of extensions without their prefix.
    let datafusion = options
        .entries()
        .into_iter()
        .filter(|entry| entry.key.starts_with("datafusion."));
    let extensions = options.extensions.iter().flat_map(|(prefix, extension)| {
        extension
            .entries()
            .into_iter()
            .map(move |entry| ConfigEntry {
                key: format!("{prefix}.{}", entry.key),
                ..entry
            })
    });
    datafusion.chain(extensions)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::common::config_namespace;

    use super::*;

    extensions_options! {
        struct TestOptions {
            threshold: u64, default = 128
        }
    }

    impl ConfigExtension for TestOptions {
        const PREFIX: &'static str = "test";
    }

    fn options() -> ConfigOptions {
        let mut options = ConfigOptions::default();
        options.extensions.insert(TestOptions::default());
        options
    }

    config_namespace! {
        struct NestedOptions {
            enabled: bool, default = true
            limit: Option<usize>, default = None
        }
    }

    extensions_options! {
        struct LakeserveTestOptions {
            nested: NestedOptions, default = NestedOptions::default()
        }
    }

    impl ConfigExtension for LakeserveTestOptions {
        const PREFIX: &'static str = LAKESERVE;
    }

    #[test]
    fn options_of_lakeserve_are_read_by_their_keys() {
        let (enabled, limit) = ("lakeserve.nested.enabled", "lakeserve.nested.limit");
        let mut options = options();
        assert!(!lakeserve_option_or(&options, enabled, false));
        options.extensions.insert(LakeserveTestOptions::default());
        assert!(lakeserve_option_or(&options, enabled, false));
        assert_eq!(lakeserve_option_or(&options, limit, 3), 3);
        options.set(enabled, "false").unwrap();
        options.set(limit, "7").unwrap();
        assert!(!lakeserve_option_or(&options, enabled, true));
        assert_eq!(lakeserve_option_or(&options, limit, 3), 7);
        // Neither a key without its prefix nor that of another extension is one of Lakeserve's.
        assert!(lakeserve_option_or(&options, "nested.enabled", true));
        assert_eq!(lakeserve_option_or(&options, "test.threshold", 1), 1);
    }

    #[test]
    fn options_are_reset_to_the_session_defaults() {
        let mut defaults = options();
        let threshold = "test.threshold";
        defaults.set(threshold, "1024").unwrap();
        defaults.execution.parquet.statistics_truncate_length = None;
        let defaults = SessionDefaults::new(defaults);
        let mut options = options();
        options.set(threshold, "2048").unwrap();
        defaults.reset(&mut options, threshold).unwrap();
        let truncate = "datafusion.execution.parquet.statistics_truncate_length";
        defaults.reset(&mut options, truncate).unwrap();
        let test = options.extensions.get::<TestOptions>().unwrap();
        assert_eq!(test.threshold, 1024);
        assert_eq!(options.execution.parquet.statistics_truncate_length, None);
        // Options whose default is none are reset to none.
        options.execution.time_zone = Some("+01:00".parse().unwrap());
        unset_option(&mut options, "datafusion.execution.time_zone").unwrap();
        assert_eq!(options.execution.time_zone, None);
        assert!(unset_option(&mut options, "datafusion.execution.batch_size").is_err());
    }
}
