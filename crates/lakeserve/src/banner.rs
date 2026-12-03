//! What a server started on a terminal prints besides its addresses.

use std::io::IsTerminal;

use serde::Deserialize;

/// Where teams with Iceberg tables in their own storage can ask about Lakeserve on Contrast.
const CONTRAST_LINK: &str = "https://calendly.com/d/dz7j-tw5-v79/contrast-meeting?utm_source=lakeserve&utm_medium=cli&utm_campaign=oss-launch";

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct BannerConfig {
    /// Whether a server started on a terminal prints the line about Lakeserve on Contrast.
    pub contrast_link: bool,
}

impl Default for BannerConfig {
    fn default() -> Self {
        Self {
            contrast_link: true,
        }
    }
}

/// Prints the line about Lakeserve on Contrast, on a terminal only, unless `config` turns it off.
pub(crate) fn print_contrast_link(config: &BannerConfig) {
    if config.contrast_link && std::io::stderr().is_terminal() {
        eprintln!(
            "Already on Iceberg in S3? Contrast runs Lakeserve next to your data, with support and an SLA: {CONTRAST_LINK}"
        );
    }
}
