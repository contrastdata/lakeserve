use std::any::Any;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::prelude::SessionContext;
use datafusion_expr::{TableScan, TableSource};
use futures::{FutureExt, StreamExt, stream};
use lakeserve_common::spec::ReadNamedTable;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::{DataSourceRegistry, SourceInfo};

use crate::config::PlanConfig;
use crate::resolver::PlanResolver;

/// What a query's resolution read of the world outside its text and its session's settings, by
/// which a plan kept of it is known to hold for a later run.
#[derive(Debug, Default)]
pub(crate) struct PlanInputs {
    /// The reads of files by their paths, in the order they resolved.
    pub files: Vec<FileRead>,
    /// The reads of the tables of catalogs, each table once for each name and set of options.
    pub tables: Vec<TableRead>,
    /// Whether it read anything else that may be another the next time: a view, a relation of a
    /// table's metadata, or a function whose value changes from run to run.
    pub others: bool,
}

impl PlanInputs {
    /// Whether all that was read can be kept, with a plan made from it.
    pub fn can_be_kept(&self, registry: &DataSourceRegistry) -> bool {
        !self.others
            && self.files.iter().all(|file| file.can_be_kept(registry))
            && self.tables.iter().all(|table| table.can_be_kept(registry))
    }

    /// Whether everything that was read, asked again in the session of `ctx`, would give the same
    /// plan now.
    pub async fn are_current(&self, ctx: &SessionContext, config: &Arc<PlanConfig>) -> bool {
        let state = ctx.state();
        let Ok(registry) = state.extension::<DataSourceRegistry>() else {
            return false;
        };
        for file in &self.files {
            if !file.is_current(&registry, &state).await {
                return false;
            }
        }
        // Boxed before they are streamed: the compiler cannot tell that a closure's futures, which
        // borrow the tables, can be sent.
        let tables = self.tables.iter();
        let reads: Vec<_> = tables
            .map(|table| table.is_current(&registry, ctx, config).boxed())
            .collect();
        let mut reads = stream::iter(reads).buffer_unordered(MAX_READS);
        while let Some(current) = reads.next().await {
            if !current {
                return false;
            }
        }
        true
    }

    /// Whether `source` is that of one of the reads.
    pub fn have(&self, source: &Arc<dyn TableSource>) -> bool {
        let files = self.files.iter().map(FileRead::source);
        let tables = self.tables.iter().map(|table| &table.source);
        files.chain(tables).any(|read| Arc::ptr_eq(read, source))
    }

    /// What tells whether `scan`, of a source that a read gave or that the optimizer made of one,
    /// would be planned as before: see
    /// [`DataSource::planned_files`](lakeserve_source::datasource::DataSource::planned_files).
    pub async fn planned_files(
        &self,
        registry: &DataSourceRegistry,
        scan: &TableScan,
        session: &dyn Session,
    ) -> Option<Arc<dyn Any + Send + Sync>> {
        let files = self.files.iter().map(|read| read.format.as_str());
        let tables = self.tables.iter().map(|read| read.format.as_str());
        let formats: BTreeSet<_> = files.chain(tables).collect();
        // A data source gives none for the scans of another's sources.
        for format in formats {
            let data = registry.get_data_source(format).ok()?;
            if let Some(planned) = data.planned_files(scan, session).await.ok()? {
                return Some(planned);
            }
        }
        None
    }
}

/// The most tables that are read again at once.
const MAX_READS: usize = 8;

/// A read of a table that a catalog has: what was asked of the catalog and the source it led to.
pub(crate) struct TableRead {
    format: String,
    read: ReadNamedTable,
    source: Arc<dyn TableSource>,
    holds_secret: bool,
}

impl TableRead {
    /// The read `read` of a table that its catalog has at `location`, with files of `format`.
    pub fn new(
        format: String,
        read: ReadNamedTable,
        location: Option<&str>,
        source: Arc<dyn TableSource>,
    ) -> Self {
        Self {
            format,
            read,
            source,
            holds_secret: location.is_some_and(may_hold_secret),
        }
    }

    fn can_be_kept(&self, registry: &DataSourceRegistry) -> bool {
        !self.holds_secret && self.plans_as(&self.source, registry)
    }

    fn plans_as(&self, source: &Arc<dyn TableSource>, registry: &DataSourceRegistry) -> bool {
        registry
            .get_data_source(&self.format)
            .is_ok_and(|data| data.plans_alike(&self.source, source))
    }

    /// Whether the session of `ctx` finds the table again, may read it, and gets a source that
    /// plans as the first did: it resolves the read as a query that names the table does.
    async fn is_current(
        &self,
        registry: &DataSourceRegistry,
        ctx: &SessionContext,
        config: &Arc<PlanConfig>,
    ) -> bool {
        let resolver = PlanResolver::new(ctx, Arc::clone(config));
        match resolver.resolve_table_again(self.read.clone()).await {
            Ok(Some(again)) => {
                again.format == self.format && self.plans_as(&again.source, registry)
            }
            _ => false,
        }
    }
}

impl fmt::Debug for TableRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableRead")
            .field("format", &self.format)
            .field("name", &self.read.name)
            .finish_non_exhaustive()
    }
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

    fn source(&self) -> &Arc<dyn TableSource> {
        &self.source
    }

    /// Whether the read can be kept: its data source tells its sources apart, and no path of it
    /// carries a secret, as a signed URL or one with a password does.
    fn can_be_kept(&self, registry: &DataSourceRegistry) -> bool {
        self.info.lakehouse_table.is_none()
            && !self.info.paths.iter().any(|path| may_hold_secret(path))
            && registry
                .get_data_source(&self.format)
                .is_ok_and(|data| data.plans_alike(&self.source, &self.source))
    }

    /// Whether the read, asked again in `session`, gives a source that plans as the first did.
    /// A read that fails now gives none: the query then fails as it resolves.
    async fn is_current(&self, registry: &DataSourceRegistry, session: &dyn Session) -> bool {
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
