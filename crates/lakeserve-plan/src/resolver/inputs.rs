use std::any::Any;
use std::fmt;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion_expr::{TableScan, TableSource};
use lakeserve_source::datasource::{DataSourceRegistry, SourceInfo};

/// What a query's resolution read of the world outside its text and its session's settings, by
/// which a plan kept of it is known to hold for a later run.
#[derive(Debug, Default)]
pub(crate) struct PlanInputs {
    /// The reads of files by their paths, in the order they resolved.
    pub files: Vec<FileRead>,
    /// Whether it read anything else that may be another the next time: an entry of a catalog, a
    /// view, or a function whose value changes from run to run.
    pub others: bool,
}

/// A read of files by their paths: what was asked of the data source and what it gave.
pub(crate) struct FileRead {
    format: String,
    info: SourceInfo,
    source: Arc<dyn TableSource>,
}

impl FileRead {
    pub fn new(format: String, info: SourceInfo, source: Arc<dyn TableSource>) -> Self {
        Self {
            format,
            info,
            source,
        }
    }

    pub fn source(&self) -> &Arc<dyn TableSource> {
        &self.source
    }

    /// Whether the read can be kept: its data source tells its sources apart, and no path of it
    /// carries a secret, as a signed URL or one with a password does.
    pub fn can_be_kept(&self, registry: &DataSourceRegistry) -> bool {
        self.info.lakehouse_table.is_none()
            && !self.info.paths.iter().any(|path| may_hold_secret(path))
            && registry
                .get_data_source(&self.format)
                .is_ok_and(|data| data.plans_alike(&self.source, &self.source))
    }

    /// What tells whether `scan` of this read's source would be planned as before: see
    /// [`DataSource::planned_files`](lakeserve_source::datasource::DataSource::planned_files).
    pub async fn planned_files(
        &self,
        registry: &DataSourceRegistry,
        scan: &TableScan,
        session: &dyn Session,
    ) -> Option<Arc<dyn Any + Send + Sync>> {
        let data = registry.get_data_source(&self.format).ok()?;
        data.planned_files(scan, session).await.ok()?
    }

    /// Whether the read, asked again in `session`, gives a source that plans as the first did.
    /// A read that fails now gives none: the query then fails as it resolves.
    pub async fn is_current(&self, registry: &DataSourceRegistry, session: &dyn Session) -> bool {
        let Ok(data) = registry.get_data_source(&self.format) else {
            return false;
        };
        data.create_source(session, self.info.clone())
            .await
            .is_ok_and(|source| data.plans_alike(&self.source, &source))
    }
}

impl fmt::Debug for FileRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileRead")
            .field("format", &self.format)
            .finish_non_exhaustive()
    }
}

/// Whether `path` is a URL with a query, a fragment or user information.
fn may_hold_secret(path: &str) -> bool {
    path.split_once("://").is_some_and(|(_, rest)| {
        let authority = rest.split('/').next().unwrap_or_default();
        rest.contains(['?', '#']) || authority.contains('@')
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_with_signatures_and_passwords_may_hold_secrets() {
        for path in [
            "https://host/data.parquet?X-Amz-Signature=abc",
            "https://user:password@host/data.parquet",
            "s3://bucket/part-?.parquet",
        ] {
            assert!(may_hold_secret(path), "{path}");
        }
        for path in [
            "part-?.parquet",
            "/data/user@host/*.parquet",
            "s3://bucket/user@host/*.parquet",
            "https://host/data.parquet",
        ] {
            assert!(!may_hold_secret(path), "{path}");
        }
    }
}
