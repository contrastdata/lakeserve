//! The configuration of a node: the sections of `application.yaml` and the node's own, from one
//! TOML file and the `LAKESERVE_` environment variables.

use std::error::Error;
use std::path::Path;

use figment::Figment;
use lakeserve_common::config::{AppConfig, ENV_VAR_PREFIX};
use lakeserve_execution::admission::AdmissionConfig;
use lakeserve_mesh::MeshConfig;
use lakeserve_pgwire::PasswordAuth;
use lakeserve_storage::BlockCacheConfig;
use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::banner::BannerConfig;
use crate::budget::MemoryConfig;

/// The sections that the server reads besides those of `application.yaml`.
const SECTIONS: [&str; 6] = ["memory", "block_cache", "admission", "mesh", "banner", "pg"];

#[derive(Debug)]
pub(crate) struct Config {
    /// The sections of `application.yaml`.
    pub app: AppConfig,
    pub memory: MemoryConfig,
    pub block_cache: BlockCacheConfig,
    pub admission: AdmissionConfig,
    pub mesh: MeshConfig,
    pub banner: BannerConfig,
    pub pg: PgConfig,
}

/// The PostgreSQL endpoint's settings, besides its address and TLS files on the command line.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct PgConfig {
    /// How clients present the password, when the server has one: `scram` (SCRAM-SHA-256) or
    /// `password`, in clear, for clients without SCRAM.
    pub password_auth: PasswordAuth,
    /// The most PostgreSQL connections open at once.
    pub max_connections: usize,
    /// Whether PostgreSQL clients must connect over TLS, which needs the TLS files.
    pub require_tls: bool,
}

impl Default for PgConfig {
    fn default() -> Self {
        Self {
            password_auth: PasswordAuth::Scram,
            max_connections: 256,
            require_tls: false,
        }
    }
}

impl Config {
    /// The configuration: the defaults, then `defaults` (pairs of a dotted key and its value),
    /// then the TOML `file` if any, then the environment.
    pub(crate) fn load(
        file: Option<&Path>,
        defaults: &[(&str, String)],
    ) -> Result<Self, Box<dyn Error>> {
        let figment = AppConfig::figment(ENV_VAR_PREFIX, &SECTIONS, defaults, file)?;
        Ok(Self {
            app: AppConfig::from_figment(&figment)?,
            memory: section(&figment, "memory")?,
            block_cache: section(&figment, "block_cache")?,
            admission: section(&figment, "admission")?,
            mesh: section(&figment, "mesh")?,
            banner: section(&figment, "banner")?,
            pg: section(&figment, "pg")?,
        })
    }
}

/// The section `name` of `figment`, with the defaults of what it leaves out.
fn section<T: DeserializeOwned + Default>(
    figment: &Figment,
    name: &str,
) -> Result<T, Box<dyn Error>> {
    if figment.contains(name) {
        Ok(figment.extract_inner(name)?)
    } else {
        Ok(T::default())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
#[expect(
    clippy::result_large_err,
    reason = "the closure type of figment's jail"
)]
pub(crate) mod tests {
    use figment::Jail;
    use lakeserve_mesh::MeshCompression;

    use super::*;
    use crate::huge_pages::HugePages;

    /// The configuration that the environment gives, loaded in a jail as the tests that set
    /// variables load theirs, so that none of their variables is set meanwhile.
    pub(crate) fn load() -> Config {
        let mut config = None;
        Jail::expect_with(|_| {
            config = Some(Config::load(None, &[]).map_err(|e| e.to_string())?);
            Ok(())
        });
        config.unwrap()
    }

    /// Loads the configuration in a jail, with a TOML file of `contents`.
    fn load_with_file(jail: &Jail, contents: &str) -> Result<Config, Box<dyn Error>> {
        jail.create_file("lakeserve.toml", contents).unwrap();
        Config::load(Some(Path::new("lakeserve.toml")), &[])
    }

    #[test]
    fn defaults_set_the_memory_share_below_a_file() {
        Jail::expect_with(|jail| {
            let defaults = [("memory.fraction", "0.5".to_string())];
            let config = Config::load(None, &defaults).map_err(|e| e.to_string())?;
            assert_eq!(config.memory.fraction, 0.5);
            jail.create_file("lakeserve.toml", "memory.fraction = 0.7")?;
            let config = Config::load(Some(Path::new("lakeserve.toml")), &defaults)
                .map_err(|e| e.to_string())?;
            assert_eq!(config.memory.fraction, 0.7);
            Ok(())
        });
    }

    #[test]
    fn a_file_sets_the_keys_of_every_section() {
        Jail::expect_with(|jail| {
            let config = load_with_file(
                jail,
                r#"
                admission.background_max_running = 2
                admission.memory = "off"
                memory.fraction = 0.5
                block_cache.disk.path = "/data/cache"
                mesh.compression = "lz4"
                [session.lakeserve.distributed]
                single_worker_threshold = 1024
                "#,
            )
            .unwrap();
            assert_eq!(config.memory.fraction, 0.5);
            assert_eq!(config.block_cache.disk.path.as_deref(), Some("/data/cache"));
            // No size of its own: the cache keeps to a share of its disk.
            assert_eq!(config.block_cache.disk.size, u64::MAX);
            assert!(config.block_cache.disk.paths.is_empty());
            assert_eq!(config.mesh.compression, MeshCompression::Lz4);
            assert_eq!(config.admission.background_max_running, 2);
            assert_eq!(
                config.admission.memory,
                lakeserve_execution::admission::MemoryAdmissionMode::Off
            );
            assert_eq!(config.admission.queue_timeout_ms, None);
            assert_eq!(config.admission.max_wait_ms, 300_000);
            assert_eq!(
                config
                    .app
                    .session
                    .get("lakeserve.distributed.single_worker_threshold"),
                Some(&"1024".to_string())
            );
            Ok(())
        });
    }

    #[test]
    fn inflight_follows_result_reuse_by_default() {
        use lakeserve_execution::inflight::InflightMode;
        Jail::expect_with(|jail| {
            let default = load_with_file(jail, "").unwrap().admission.inflight;
            assert_eq!(default.mode, InflightMode::Auto);
            assert_eq!(default.max_size, 8 << 20);
            let disabled = load_with_file(jail, r#"admission.inflight.mode = "off""#).unwrap();
            assert_eq!(disabled.admission.inflight.mode, InflightMode::Off);
            let configured = load_with_file(
                jail,
                r#"
                [admission.inflight]
                mode = "exact"
                max_size = 1048576
            "#,
            )
            .unwrap();
            assert_eq!(configured.admission.inflight.mode, InflightMode::Exact);
            assert_eq!(configured.admission.inflight.max_size, 1 << 20);
            assert!(load_with_file(jail, r#"admission.inflight.mode = "always""#).is_err());
            Ok(())
        });
    }

    #[test]
    fn block_cache_prefetch_defaults_and_settings() {
        Jail::expect_with(|jail| {
            let config = load_with_file(jail, "").unwrap();
            let prefetch = &config.block_cache.prefetch;
            assert_eq!(prefetch.speculative_chunk_bytes, 8 << 20);
            assert_eq!(prefetch.read_ahead_bytes, 32 << 20);
            assert_eq!(prefetch.files_ahead, 2);
            assert!(prefetch.complete_blocks);
            let config = load_with_file(
                jail,
                r#"
                block_cache.prefetch.speculative_chunk_bytes = 0
                block_cache.prefetch.read_ahead_bytes = 1048576
                block_cache.prefetch.files_ahead = 1
                block_cache.prefetch.complete_blocks = false
                "#,
            )
            .unwrap();
            let prefetch = &config.block_cache.prefetch;
            assert_eq!(prefetch.speculative_chunk_bytes, 0);
            assert_eq!(prefetch.read_ahead_bytes, 1 << 20);
            assert_eq!(prefetch.files_ahead, 1);
            assert!(!prefetch.complete_blocks);
            assert!(load_with_file(jail, "block_cache.prefetch.ahead = 1").is_err());
            assert!(load_with_file(jail, "block_cache.prefetch.files_ahead = 0").is_err());
            Ok(())
        });
    }

    #[test]
    fn unknown_keys_and_invalid_values_of_lakeserve_sections_are_rejected() {
        Jail::expect_with(|jail| {
            assert!(load_with_file(jail, "block_cache.size = 1").is_err());
            assert!(load_with_file(jail, "block_cache.fetch_concurrency = 0").is_err());
            assert!(load_with_file(jail, "block_cache.disk.size = 1048576").is_err());
            assert!(load_with_file(jail, "block_cache.disk.index_share = 1.0").is_err());
            assert!(load_with_file(jail, "block_cache.disk.index_share = 0").is_err());
            assert!(load_with_file(jail, "memory.fraction = 1.5").is_err());
            assert!(load_with_file(jail, "memory.query_fraction = 0").is_err());
            assert!(load_with_file(jail, "memory.reuse_fraction = 1.5").is_err());
            let config = load_with_file(jail, "memory.reuse_fraction = 0").unwrap();
            assert_eq!(config.memory.reuse_fraction, 0.0);
            assert!(load_with_file(jail, r#"memory.huge_pages = "sometimes""#).is_err());
            assert!(load_with_file(jail, "memory.huge_page_slack_fraction = 0").is_err());
            Ok(())
        });
    }

    #[test]
    fn huge_pages_are_auto_unless_set() {
        Jail::expect_with(|jail| {
            let config = load_with_file(jail, "").unwrap();
            assert_eq!(config.memory.huge_pages, None);
            let config = load_with_file(jail, r#"memory.huge_pages = "advised""#).unwrap();
            assert_eq!(config.memory.huge_pages, Some(HugePages::Advised));
            jail.set_env("LAKESERVE_MEMORY__HUGE_PAGES", "never");
            let config = load_with_file(jail, "").unwrap();
            assert_eq!(config.memory.huge_pages, Some(HugePages::Never));
            Ok(())
        });
    }

    #[test]
    fn the_size_of_temporary_files_is_auto_or_bytes() {
        use lakeserve_common::config::TemporaryFilesMaxSize;
        Jail::expect_with(|jail| {
            let size = |jail: &Jail| {
                load_with_file(jail, "").map(|c| c.app.runtime.temporary_files.max_size)
            };
            assert_eq!(size(jail).unwrap(), TemporaryFilesMaxSize::Auto);
            jail.set_env("LAKESERVE_RUNTIME__TEMPORARY_FILES__MAX_SIZE", "1073741824");
            assert_eq!(size(jail).unwrap(), TemporaryFilesMaxSize::Bytes(1 << 30));
            jail.set_env("LAKESERVE_RUNTIME__TEMPORARY_FILES__MAX_SIZE", "0");
            assert_eq!(size(jail).unwrap(), TemporaryFilesMaxSize::Bytes(0));
            jail.set_env("LAKESERVE_RUNTIME__TEMPORARY_FILES__MAX_SIZE", "AUTO");
            assert_eq!(size(jail).unwrap(), TemporaryFilesMaxSize::Auto);
            jail.set_env("LAKESERVE_RUNTIME__TEMPORARY_FILES__MAX_SIZE", "lots");
            assert!(size(jail).is_err());
            Ok(())
        });
    }

    #[test]
    fn variables_set_keys_of_application_and_node_sections() {
        Jail::expect_with(|jail| {
            jail.set_env("LAKESERVE_CATALOG__DEFAULT_CATALOG", "glue");
            jail.set_env("LAKESERVE_BLOCK_CACHE__DISK__SIZE", "2147483648");
            jail.set_env(
                "LAKESERVE_BLOCK_CACHE__DISK__LARGE_SCAN_BYTES",
                "1073741824",
            );
            let config = Config::load(None, &[]).unwrap();
            assert_eq!(config.app.catalog.default_catalog.as_deref(), Some("glue"));
            assert_eq!(config.block_cache.disk.size, 2 << 30);
            assert_eq!(config.block_cache.disk.large_scan_threshold(), 1 << 30);
            Ok(())
        });
    }

    #[test]
    fn the_contrast_link_is_shown_unless_turned_off() {
        Jail::expect_with(|jail| {
            let config = load_with_file(jail, "").unwrap();
            assert!(config.banner.contrast_link);
            let config = load_with_file(jail, "banner.contrast_link = false").unwrap();
            assert!(!config.banner.contrast_link);
            Ok(())
        });
    }

    #[test]
    fn the_file_and_variables_override_given_defaults() {
        Jail::expect_with(|jail| {
            let defaults = [
                ("block_cache.disk.path", "/local/cache".to_string()),
                ("block_cache.disk.size", "2147483648".to_string()),
                ("memory.fraction", "0.5".to_string()),
            ];
            let config = Config::load(None, &defaults).unwrap();
            assert_eq!(
                config.block_cache.disk.path.as_deref(),
                Some("/local/cache")
            );
            assert_eq!(config.block_cache.disk.size, 2 << 30);
            assert_eq!(config.memory.fraction, 0.5);
            jail.create_file("lakeserve.toml", "memory.fraction = 0.25")
                .unwrap();
            jail.set_env("LAKESERVE_BLOCK_CACHE__DISK__SIZE", "3221225472");
            let config = Config::load(Some(Path::new("lakeserve.toml")), &defaults).unwrap();
            assert_eq!(
                config.block_cache.disk.path.as_deref(),
                Some("/local/cache")
            );
            assert_eq!(config.block_cache.disk.size, 3 << 30);
            assert_eq!(config.memory.fraction, 0.25);
            Ok(())
        });
    }
}
