//! Iceberg `loadTable` results held across queries and revalidated on access.
//!
//! State younger than `revalidate_after` (the soft limit) is used as is. Past it and up to
//! `max_staleness` (the hard limit) it is used at once while one background request per table
//! revalidates it with `If-None-Match`, so a query after an idle gap does not wait for the
//! catalog; past the hard limit, queries share one synchronous revalidation. A final 401, 403 or
//! 404 clears the entry. Background failures are logged and defer further refreshes without
//! renewing the metadata age, so while the catalog cannot be reached, state is served until the
//! hard limit and refused after it. After a required read fails transiently, reads share a
//! retryable error for 250–500 ms. Commits always attempt validation, and the state a commit
//! returns is held as fresh.

use std::cmp::Ordering;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use lakeserve_catalog::error::{CatalogError, CatalogResult};
use lakeserve_catalog::provider::Namespace;
use lakeserve_common_datafusion::catalog::TableStatus;
use moka::sync::Cache;
use tokio::time::Instant;

use crate::TableMetadataFiles;
use crate::r#gen::{LoadTableResult, TableMetadata};

/// When held table state is revalidated, how stale it may be, and how many tables are held.
#[derive(Debug, Clone, Copy)]
pub struct TableStateOptions {
    /// The soft limit: held state younger than this is used without contacting the catalog,
    /// and older state is used while one background request revalidates it.
    pub revalidate_after: Duration,
    /// The hard limit: held state older than this is never used, so a query waits for the
    /// catalog, and fails if the catalog cannot be reached.
    pub max_staleness: Duration,
    /// The time limit for one catalog request.
    pub request_timeout: Duration,
    /// The most tables whose state is held: the least recently used is dropped first.
    pub max_tables: u64,
}

impl Default for TableStateOptions {
    fn default() -> Self {
        Self {
            revalidate_after: Duration::from_secs(10),
            max_staleness: Duration::from_secs(600),
            request_timeout: Duration::from_secs(10),
            max_tables: 4096,
        }
    }
}

/// The outcome of one catalog request for a table.
pub(crate) enum Fetched {
    Loaded {
        result: LoadTableResult,
        etag: Option<String>,
    },
    NotModified,
}

/// Why a catalog request failed, which decides what happens to held state.
pub(crate) enum FetchError {
    /// The table is gone or no longer readable: drop held state.
    Gone(CatalogError),
    /// The catalog could not answer: held state may be served until it is too stale.
    Unavailable(CatalogError),
    /// Any other failure: report it and keep held state.
    Failed(CatalogError),
}

impl FetchError {
    fn into_error(self) -> CatalogError {
        match self {
            FetchError::Gone(e) | FetchError::Unavailable(e) | FetchError::Failed(e) => e,
        }
    }
}

struct Held {
    result: Arc<LoadTableResult>,
    etag: Option<String>,
    validated_at: Instant,
    /// When the catalog last sent the result in full. A 304 or a commit keeps what was sent with
    /// it, such as vended credentials, so they keep this time.
    loaded_at: Instant,
}

impl Held {
    fn contains_snapshot(&self, id: i64) -> bool {
        self.result
            .metadata
            .snapshots
            .iter()
            .flatten()
            .rev()
            .any(|s| s.snapshot_id == id)
    }
}

#[derive(Default)]
struct RetryState {
    background: Option<Instant>,
    // Only a failed synchronous validation starts this short deadline. A stale-while-
    // revalidate failure must never delay the first authoritative attempt at expiry.
    unavailable: Option<Instant>,
}

#[derive(Default)]
struct TableEntry {
    held: Mutex<Option<Arc<Held>>>,
    /// Serializes catalog requests and holds the earliest next background retry.
    refresh: Arc<tokio::sync::Mutex<RetryState>>,
}

impl TableEntry {
    fn held(&self) -> Option<Arc<Held>> {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set(&self, held: Option<Arc<Held>>) {
        *self.held.lock().unwrap_or_else(PoisonError::into_inner) = held;
    }

    /// Applies a successful catalog response, keeping held state monotonic.
    fn apply(
        &self,
        fetched: Fetched,
        observed: Option<&Arc<Held>>,
        max_staleness: Duration,
        refresh_files: Option<&TableMetadataFiles>,
    ) -> Result<Arc<Held>, FetchError> {
        self.apply_loaded(fetched, observed, max_staleness, refresh_files, false)
    }

    /// [`Self::apply`], where `keeps_loaded` says that a loaded result is held state with new
    /// metadata, so it keeps the time the held state was loaded.
    fn apply_loaded(
        &self,
        fetched: Fetched,
        observed: Option<&Arc<Held>>,
        max_staleness: Duration,
        refresh_files: Option<&TableMetadataFiles>,
        keeps_loaded: bool,
    ) -> Result<Arc<Held>, FetchError> {
        let mut slot = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let previous = slot.as_ref();
        if let Some(observed) = observed {
            let Some(current) = previous else {
                return Err(FetchError::Unavailable(CatalogError::Unavailable(
                    "table state was invalidated during validation".into(),
                )));
            };
            // A response issued before a commit cannot validate or replace that commit.
            // A full response with strictly newer metadata can still advance the table.
            if !Arc::ptr_eq(current, observed)
                && !matches!(&fetched, Fetched::Loaded { result, .. } if version_order(result, &current.result) == Ordering::Greater)
            {
                if current.validated_at.elapsed() < max_staleness {
                    return Ok(Arc::clone(current));
                }
                return Err(FetchError::Unavailable(CatalogError::Unavailable(
                    "table changed during validation".into(),
                )));
            }
        }
        let now = Instant::now();
        let next = match (fetched, previous) {
            (Fetched::NotModified, Some(previous)) if previous.etag.is_some() => Held {
                result: Arc::clone(&previous.result),
                etag: previous.etag.clone(),
                validated_at: now,
                loaded_at: previous.loaded_at,
            },
            // A 304 answers an ETag, and without held state none was sent.
            (Fetched::NotModified, _) => {
                return Err(FetchError::Failed(CatalogError::Internal(
                    "catalog returned 304 without a matching validator".into(),
                )));
            }
            (Fetched::Loaded { result, .. }, Some(previous))
                if version_order(&result, &previous.result) == Ordering::Less =>
            {
                return Err(FetchError::Unavailable(CatalogError::Unavailable(
                    "catalog returned older table metadata".into(),
                )));
            }
            (Fetched::Loaded { result, etag }, previous) => Held {
                result: Arc::new(result),
                etag,
                validated_at: now,
                loaded_at: previous
                    .filter(|_| keeps_loaded)
                    .map_or(now, |previous| previous.loaded_at),
            },
        };
        let next = Arc::new(next);
        let previous = slot.replace(Arc::clone(&next));
        drop(slot);
        if let (Some(files), Some(previous)) = (refresh_files, previous)
            && !Arc::ptr_eq(&previous.result, &next.result)
            && let Err(error) =
                files.prefetch_changed_snapshot(&previous.result.metadata, &next.result)
        {
            log::warn!("cannot warm refreshed Iceberg snapshot: {error}");
        }
        Ok(next)
    }
}

/// The order of two versions of a table's metadata, `a` fetched and `b` held. A version's metadata
/// log names the versions before it, and its sequence number never goes down; `last-updated-ms`
/// comes from the clock of whichever engine wrote the version, so it orders versions only when
/// nothing else does: a writer whose clock is behind writes newer metadata with an older time,
/// which must not be taken for a stale answer. A table with another UUID replaced the one held,
/// as when another engine dropped and created it, and what the catalog answers for it is newer.
fn version_order(a: &LoadTableResult, b: &LoadTableResult) -> Ordering {
    if a.metadata.table_uuid != b.metadata.table_uuid {
        return Ordering::Greater;
    }
    fn lists(log_of: &LoadTableResult, location: Option<&String>) -> bool {
        let (Some(location), Some(log)) = (location, &log_of.metadata.metadata_log) else {
            return false;
        };
        log.0.iter().any(|entry| &entry.metadata_file == location)
    }
    if a.metadata_location.is_some() && a.metadata_location == b.metadata_location {
        return Ordering::Equal;
    }
    if lists(a, b.metadata_location.as_ref()) {
        return Ordering::Greater;
    }
    if lists(b, a.metadata_location.as_ref()) {
        return Ordering::Less;
    }
    a.metadata
        .last_sequence_number
        .cmp(&b.metadata.last_sequence_number)
        .then_with(|| a.metadata.last_updated_ms.cmp(&b.metadata.last_updated_ms))
}

fn retry_at(interval: Duration) -> Instant {
    let ceiling = interval.clamp(Duration::from_millis(500), Duration::from_secs(10));
    let millis = ceiling.as_millis() as u64;
    Instant::now() + Duration::from_millis(rand::random_range(millis / 2..=millis))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TableKey {
    pub namespace: String,
    pub table: String,
    pub data_access: Option<String>,
}

/// The held state of the tables a provider has loaded.
#[derive(Clone)]
pub(crate) struct TableStates {
    refresh_files: Option<Arc<TableMetadataFiles>>,
    entries: Cache<TableKey, Arc<TableEntry>>,
    options: TableStateOptions,
}

impl TableStates {
    pub fn new(options: TableStateOptions) -> Self {
        Self {
            refresh_files: None,
            entries: Cache::new(options.max_tables),
            options: TableStateOptions {
                revalidate_after: options.revalidate_after.min(options.max_staleness),
                ..options
            },
        }
    }

    pub fn with_refresh_files(mut self, files: Option<Arc<TableMetadataFiles>>) -> Self {
        self.refresh_files = files.filter(|files| files.prefetch_on_refresh);
        self
    }

    /// Returns held state that needs no catalog request.
    pub fn fresh(&self, key: &TableKey, snapshot_id: Option<i64>) -> Option<Arc<LoadTableResult>> {
        let held = self.entries.get(key)?.held()?;
        (held.validated_at.elapsed() < self.options.revalidate_after
            && snapshot_id.is_none_or(|id| held.contains_snapshot(id)))
        .then(|| Arc::clone(&held.result))
    }

    /// Holds the metadata a successful commit returned as fresh state, so that later queries see
    /// the commit without a request; held state that is newer already is kept.
    pub fn committed(
        &self,
        key: &TableKey,
        metadata_location: &str,
        metadata: &TableMetadata,
        etag: Option<String>,
    ) {
        let Some(entry) = self.entries.get(key) else {
            return;
        };
        let Some(previous) = entry.held() else {
            return;
        };
        let mut result = previous.result.as_ref().clone();
        result.metadata_location = Some(metadata_location.to_string());
        result.metadata = Box::new(metadata.clone());
        let _ = entry.apply_loaded(
            Fetched::Loaded { result, etag },
            Some(&previous),
            self.options.max_staleness,
            None,
            true,
        );
    }

    /// Drops held state, so that the next query loads the table from the catalog.
    pub fn invalidate(&self, key: &TableKey) {
        self.entries.invalidate(key);
    }

    /// When the catalog last sent `result` in full, if it is the state held for `key`.
    pub fn loaded_at(&self, key: &TableKey, result: &Arc<LoadTableResult>) -> Option<Instant> {
        let held = self.entries.get(key)?.held()?;
        Arc::ptr_eq(&held.result, result).then_some(held.loaded_at)
    }

    /// Returns the table's load result, from held state or from `fetch`.
    /// `fetch` receives the held ETag, if any, and must be callable from a background task.
    pub async fn get<F, Fut>(&self, key: TableKey, fetch: F) -> CatalogResult<Arc<LoadTableResult>>
    where
        F: Fn(Option<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Fetched, FetchError>> + Send + 'static,
    {
        self.get_for_snapshot(key, None, fetch).await
    }

    /// A cached snapshot miss waits for one validation, even within the fresh window.
    pub async fn get_for_snapshot<F, Fut>(
        &self,
        key: TableKey,
        snapshot_id: Option<i64>,
        fetch: F,
    ) -> CatalogResult<Arc<LoadTableResult>>
    where
        F: Fn(Option<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Fetched, FetchError>> + Send + 'static,
    {
        let entry = self.entries.get_with_by_ref(&key, Arc::default);
        if let Some(held) = entry.held() {
            if let Some(id) = snapshot_id
                && !held.contains_snapshot(id)
            {
                return self
                    .revalidate(&entry, &key, fetch, false, Some(&held))
                    .await;
            }
            let age = held.validated_at.elapsed();
            if age < self.options.revalidate_after {
                return Ok(Arc::clone(&held.result));
            }
            if age < self.options.max_staleness {
                self.revalidate_in_background(&entry, key, fetch, Arc::clone(&held));
                return Ok(Arc::clone(&held.result));
            }
        }
        self.revalidate(&entry, &key, fetch, false, None).await
    }

    /// Returns the table's load result after asking the catalog, conditionally on the held
    /// ETag, so that a commit builds on the catalog's current state.
    pub async fn current<F, Fut>(
        &self,
        key: TableKey,
        fetch: F,
    ) -> CatalogResult<Arc<LoadTableResult>>
    where
        F: Fn(Option<String>) -> Fut,
        Fut: Future<Output = Result<Fetched, FetchError>>,
    {
        let entry = self.entries.get_with_by_ref(&key, Arc::default);
        self.revalidate(&entry, &key, fetch, true, None).await
    }

    fn revalidate_in_background<F, Fut>(
        &self,
        entry: &Arc<TableEntry>,
        key: TableKey,
        fetch: F,
        observed: Arc<Held>,
    ) where
        F: Fn(Option<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Fetched, FetchError>> + Send + 'static,
    {
        let Ok(mut guard) = entry.refresh.clone().try_lock_owned() else {
            return;
        };
        if guard
            .background
            .is_some_and(|deadline| Instant::now() < deadline)
        {
            return;
        }
        let entry = Arc::clone(entry);
        let timeout = self.options.request_timeout;
        let interval = self.options.revalidate_after;
        let max_staleness = self.options.max_staleness;
        let refresh_files = self.refresh_files.clone();
        let entries = self.entries.clone();
        tokio::spawn(async move {
            let outcome = tokio::time::timeout(timeout, fetch(observed.etag.clone())).await;
            let refreshed = match outcome {
                Ok(Ok(fetched)) => {
                    // The table may have been invalidated or evicted during the request.
                    let files = refresh_files.as_deref().filter(|_| {
                        entries
                            .get(&key)
                            .is_some_and(|live| Arc::ptr_eq(&live, &entry))
                    });
                    entry
                        .apply(fetched, Some(&observed), max_staleness, files)
                        .is_ok()
                }
                Ok(Err(FetchError::Gone(e))) => {
                    log::info!("dropping state of {}.{}: {e}", key.namespace, key.table);
                    entry.set(None);
                    true
                }
                Ok(Err(FetchError::Unavailable(e) | FetchError::Failed(e))) => {
                    log::warn!("revalidating {}.{} failed: {e}", key.namespace, key.table);
                    false
                }
                Err(_) => {
                    log::warn!("revalidating {}.{} timed out", key.namespace, key.table);
                    false
                }
            };
            guard.background = (!refreshed).then(|| retry_at(interval));
            if refreshed {
                guard.unavailable = None;
            }
        });
    }

    async fn revalidate<F, Fut>(
        &self,
        entry: &Arc<TableEntry>,
        key: &TableKey,
        fetch: F,
        always: bool,
        missing_from: Option<&Arc<Held>>,
    ) -> CatalogResult<Arc<LoadTableResult>>
    where
        F: Fn(Option<String>) -> Fut,
        Fut: Future<Output = Result<Fetched, FetchError>>,
    {
        let mut guard = entry.refresh.lock().await;
        // Another query may have revalidated while this one waited.
        let previous = entry.held();
        if let Some(held) = &previous
            && !always
            && held.validated_at.elapsed() < self.options.max_staleness
            && missing_from.map_or_else(
                || held.validated_at.elapsed() < self.options.revalidate_after,
                |observed| !Arc::ptr_eq(held, observed),
            )
        {
            return Ok(Arc::clone(&held.result));
        }
        if !always
            && guard
                .unavailable
                .is_some_and(|until| Instant::now() < until)
        {
            return Err(CatalogError::Unavailable(format!(
                "catalog validation of {}.{} recently failed",
                key.namespace, key.table
            )));
        }
        let etag = previous.as_ref().and_then(|held| held.etag.clone());
        let outcome = match tokio::time::timeout(self.options.request_timeout, fetch(etag)).await {
            Ok(outcome) => outcome,
            Err(_) => Err(FetchError::Unavailable(CatalogError::External(format!(
                "catalog request for {}.{} timed out after {:?}",
                key.namespace, key.table, self.options.request_timeout
            )))),
        };
        let outcome = outcome.and_then(|fetched| {
            entry.apply(fetched, previous.as_ref(), self.options.max_staleness, None)
        });
        let unavailable = matches!(&outcome, Err(FetchError::Unavailable(_)));
        guard.unavailable = unavailable.then(|| retry_at(Duration::from_millis(500)));
        guard.background = matches!(
            &outcome,
            Err(FetchError::Unavailable(_) | FetchError::Failed(_))
        )
        .then(|| retry_at(self.options.revalidate_after));
        match outcome {
            Ok(held) => Ok(Arc::clone(&held.result)),
            Err(FetchError::Gone(e)) => {
                entry.set(None);
                // The empty entry can be reused. Removing by key could evict a
                // replacement created while this request was in flight.
                Err(e)
            }
            Err(FetchError::Unavailable(e)) => match entry.held() {
                Some(held)
                    if !always
                        && missing_from.is_none()
                        && held.validated_at.elapsed() < self.options.max_staleness =>
                {
                    log::warn!(
                        "serving held state of {}.{} after a catalog error: {e}",
                        key.namespace,
                        key.table
                    );
                    Ok(Arc::clone(&held.result))
                }
                _ => Err(CatalogError::Unavailable(format!(
                    "the catalog cannot be reached and no state of {}.{} is fresh enough: {e}",
                    key.namespace, key.table
                ))),
            },
            Err(e) => Err(e.into_error()),
        }
    }
}

/// The status of each table as converted from the held load result it came from, which every
/// query resolving the table would otherwise convert again.
#[derive(Clone)]
pub(crate) struct TableStatuses {
    statuses: Cache<(Namespace, String), Arc<ConvertedTableStatus>>,
}

/// A table status and the load result it was converted from. The weak reference keeps the
/// result's allocation, so no other result can have its address while the status is held.
struct ConvertedTableStatus {
    result: Weak<LoadTableResult>,
    status: TableStatus,
}

impl TableStatuses {
    pub fn new(max_tables: u64) -> Self {
        Self {
            statuses: Cache::new(max_tables),
        }
    }

    /// The status of the table as `convert` converts `result`, converted once per result.
    pub fn get(
        &self,
        database: &Namespace,
        table: &str,
        result: &Arc<LoadTableResult>,
        convert: impl FnOnce(&LoadTableResult) -> CatalogResult<TableStatus>,
    ) -> CatalogResult<TableStatus> {
        let key = (database.clone(), table.to_string());
        if let Some(converted) = self.statuses.get(&key)
            && std::ptr::eq(converted.result.as_ptr(), Arc::as_ptr(result))
        {
            return Ok(converted.status.clone());
        }
        let status = convert(result)?;
        self.statuses.insert(
            key,
            Arc::new(ConvertedTableStatus {
                result: Arc::downgrade(result),
                status: status.clone(),
            }),
        );
        Ok(status)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::expect_used)]
mod tests;
