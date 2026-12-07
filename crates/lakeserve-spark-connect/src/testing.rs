//! What the tests of this crate share.

use std::sync::OnceLock;

use lakeserve_common::config::AppConfig;
use lakeserve_telemetry::telemetry::init_telemetry;

/// Initializes the telemetry of the test process, which sessions need, when the first test asks:
/// it can be initialized once only, and the tests that run sessions share the process.
pub(crate) fn init_test_telemetry(config: &AppConfig) -> Result<(), String> {
    static INITIALIZED: OnceLock<Result<(), String>> = OnceLock::new();
    INITIALIZED
        .get_or_init(|| {
            init_telemetry(&config.telemetry, &config.catalog.system)
                .map_err(|error| error.to_string())
        })
        .clone()
}
