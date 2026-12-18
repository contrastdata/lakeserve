//! Table state that catalogs load, held across queries and revalidated on access: the one way
//! every catalog of Iceberg tables (`iceberg_rest`, `iceberg_local`, `glue`) holds what it loads.
//! A catalog supplies how a table is fetched and what a version of it is ([`TableVersion`]);
//! when a request is made and what an answer may replace is decided here.
//!
//! State younger than `revalidate_after` (the soft limit) is used as is. Past it and up to
//! `max_staleness` (the hard limit) it is used at once while one background request per table
//! revalidates it, conditionally on the held validator (an ETag, or what the catalog has like
//! it), so a query after an idle gap does not wait for the catalog; past the hard limit, queries
//! share one synchronous revalidation. An answer that the table is gone or no longer readable
//! clears the entry. Background failures are logged and defer further refreshes without renewing
//! the state's age, so while the catalog cannot be reached, state is served until the hard limit
//! and refused after it. After a required read fails transiently, reads share a retryable error
//! for 250–500 ms. Commits always attempt validation, and the state a commit makes is held as
//! fresh.

use std::cmp::Ordering;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use lakeserve_common_datafusion::catalog::TableStatus;
use moka::sync::Cache;
use tokio::time::Instant;

use crate::error::{CatalogError, CatalogResult};
use crate::provider::Namespace;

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

/// A version of an Iceberg table as a catalog answers it: what orders two versions, and which
/// snapshots a version holds.
pub trait TableVersion: Send + Sync + 'static {
    /// Whether `other` is a version of the same table (Iceberg's table UUID): a table created
    /// again under the same name is another table.
    fn same_table(&self, other: &Self) -> bool;
    /// The location of the version's metadata file, if the catalog names it.
    fn metadata_location(&self) -> Option<&str>;
    /// Whether the version's metadata log lists the metadata file at `location`, that is,
    /// whether the version came after it.
    fn follows(&self, location: &str) -> bool;
    /// The version's last sequence number and last update time, which order versions when
    /// nothing else does.
    fn sequence(&self) -> (Option<i64>, Option<i64>);
    /// Whether the version holds the snapshot `id`.
    fn contains_snapshot(&self, id: i64) -> bool;
}

/// The order of two versions of a table, `a` fetched and `b` held. A version's metadata log
/// names the versions before it, and its sequence number never goes down; `last-updated-ms`
/// comes from the clock of whichever engine wrote the version, so it orders versions only when
/// nothing else does: a writer whose clock is behind writes newer metadata with an older time,
/// which must not be taken for a stale answer. A table with another UUID replaced the one held,
/// as when another engine dropped and created it, and what the catalog answers for it is newer.
pub fn version_order<T: TableVersion>(a: &T, b: &T) -> Ordering {
    if !a.same_table(b) {
        return Ordering::Greater;
    }
    let (a_location, b_location) = (a.metadata_location(), b.metadata_location());
    if a_location.is_some() && a_location == b_location {
        return Ordering::Equal;
    }
    if b_location.is_some_and(|location| a.follows(location)) {
        return Ordering::Greater;
    }
    if a_location.is_some_and(|location| b.follows(location)) {
        return Ordering::Less;
    }
    a.sequence().cmp(&b.sequence())
}

/// The outcome of one catalog request for a table.
pub enum Fetched<T> {
    /// The table's state, with the validator that a later request may send to learn that it
    /// has not changed.
    Loaded { result: T, etag: Option<String> },
    /// The table has not changed since the validator sent.
    NotModified,
}

/// Why a catalog request failed, which decides what happens to held state.
pub enum FetchError {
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

/// What runs when a background revalidation replaces held state with another version: the
/// held version, then the new one.
type OnChange<T> = Arc<dyn Fn(&T, &T) + Send + Sync>;

/// Only a current lookup can serve another queued current lookup. A commit
/// retains the previous load time because it carries the same access state.
enum Validation {
    Read,
    Current(Instant),
    Commit,
}

struct Held<T> {
    result: Arc<T>,
    etag: Option<String>,
    validated_at: Instant,
    /// Start of the authoritative lookup which supplied this particular answer.
    /// A commit or background refresh cannot satisfy a queued write lookup.
    current_since: Option<Instant>,
    /// When the catalog last sent the result in full. A not-modified answer or a commit keeps
    /// what was sent with it, such as vended credentials, so they keep this time.
    loaded_at: Instant,
}

#[derive(Default)]
struct RetryState {
    background: Option<Instant>,
    // Only a failed synchronous validation starts this short deadline. A stale-while-
    // revalidate failure must never delay the first authoritative attempt at expiry.
    unavailable: Option<Instant>,
}

struct TableEntry<T> {
    held: Mutex<Option<Arc<Held<T>>>>,
    /// Serializes catalog requests and holds the earliest next background retry.
    refresh: Arc<tokio::sync::Mutex<RetryState>>,
}

impl<T> Default for TableEntry<T> {
    fn default() -> Self {
        Self {
            held: Mutex::new(None),
            refresh: Arc::default(),
        }
    }
}

impl<T: TableVersion> TableEntry<T> {
    fn held(&self) -> Option<Arc<Held<T>>> {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set(&self, held: Option<Arc<Held<T>>>) {
        *self.held.lock().unwrap_or_else(PoisonError::into_inner) = held;
    }

    /// Applies a successful catalog response, keeping held state monotonic.
    /// A commit keeps the time the held state was loaded, including its credentials.
    fn apply(
        &self,
        fetched: Fetched<T>,
        observed: Option<&Arc<Held<T>>>,
        max_staleness: Duration,
        on_change: Option<&OnChange<T>>,
        validation: Validation,
    ) -> Result<Arc<Held<T>>, FetchError> {
        let current_since = match validation {
            Validation::Current(started) => Some(started),
            _ => None,
        };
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
                && !matches!(&fetched, Fetched::Loaded { result, .. } if version_order(result, current.result.as_ref()) == Ordering::Greater)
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
                current_since,
                loaded_at: previous.loaded_at,
            },
            // A not-modified answer answers a validator, and without held state none was sent.
            (Fetched::NotModified, _) => {
                return Err(FetchError::Failed(CatalogError::Internal(
                    "catalog answered not modified without a matching validator".into(),
                )));
            }
            (Fetched::Loaded { result, .. }, Some(previous))
                if version_order(&result, previous.result.as_ref()) == Ordering::Less =>
            {
                return Err(FetchError::Unavailable(CatalogError::Unavailable(
                    "catalog returned older table metadata".into(),
                )));
            }
            (Fetched::Loaded { result, etag }, previous) => Held {
                result: Arc::new(result),
                etag,
                validated_at: now,
                current_since,
                loaded_at: previous
                    .filter(|_| matches!(validation, Validation::Commit) && observed.is_some())
                    .map_or(now, |previous| previous.loaded_at),
            },
        };
        let next = Arc::new(next);
        let previous = slot.replace(Arc::clone(&next));
        drop(slot);
        if let (Some(on_change), Some(previous)) = (on_change, previous)
            && !Arc::ptr_eq(&previous.result, &next.result)
        {
            on_change(&previous.result, &next.result);
        }
        Ok(next)
    }
}

fn retry_at(interval: Duration) -> Instant {
    let ceiling = interval.clamp(Duration::from_millis(500), Duration::from_secs(10));
    let millis = ceiling.as_millis() as u64;
    Instant::now() + Duration::from_millis(rand::random_range(millis / 2..=millis))
}

/// A table whose state is held: its namespace as the catalog names it, its name, and how its
/// data is accessed where a catalog answers differently by it (vended credentials).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableKey {
    pub namespace: String,
    pub table: String,
    pub data_access: Option<String>,
}

/// The held state of the tables a catalog has loaded.
pub struct TableStates<T> {
    on_change: Option<OnChange<T>>,
    entries: Cache<TableKey, Arc<TableEntry<T>>>,
    options: TableStateOptions,
}

impl<T> Clone for TableStates<T> {
    fn clone(&self) -> Self {
        Self {
            on_change: self.on_change.clone(),
            entries: self.entries.clone(),
            options: self.options,
        }
    }
}

impl<T: TableVersion> TableStates<T> {
    pub fn new(options: TableStateOptions) -> Self {
        Self {
            on_change: None,
            entries: Cache::new(options.max_tables),
            options: TableStateOptions {
                revalidate_after: options.revalidate_after.min(options.max_staleness),
                ..options
            },
        }
    }

    /// Runs `on_change` when a background revalidation replaces held state with another
    /// version of a table still held, as to warm what the new version reads.
    pub fn with_on_change(mut self, on_change: impl Fn(&T, &T) + Send + Sync + 'static) -> Self {
        self.on_change = Some(Arc::new(on_change));
        self
    }

    /// Returns held state that needs no catalog request.
    pub fn fresh(&self, key: &TableKey, snapshot_id: Option<i64>) -> Option<Arc<T>> {
        let held = self.entries.get(key)?.held()?;
        (held.validated_at.elapsed() < self.options.revalidate_after
            && snapshot_id.is_none_or(|id| held.result.contains_snapshot(id)))
        .then(|| Arc::clone(&held.result))
    }

    /// Holds the state that a successful commit made as fresh: `commit` makes it from the
    /// state held, if any, or returns `None` when it cannot. Held state that is newer already
    /// is kept.
    pub fn committed(
        &self,
        key: &TableKey,
        etag: Option<String>,
        commit: impl FnOnce(Option<&T>) -> Option<T>,
    ) {
        let entry = self.entries.get(key);
        let previous = entry.as_ref().and_then(|entry| entry.held());
        let Some(result) = commit(previous.as_deref().map(|held| held.result.as_ref())) else {
            return;
        };
        // An entry is made only for state to hold: an empty one would take a held table's place.
        let entry = entry.unwrap_or_else(|| self.entries.get_with_by_ref(key, Arc::default));
        let _ = entry.apply(
            Fetched::Loaded { result, etag },
            previous.as_ref(),
            self.options.max_staleness,
            None,
            Validation::Commit,
        );
    }

    /// Drops held state, so that the next query loads the table from the catalog.
    pub fn invalidate(&self, key: &TableKey) {
        self.entries.invalidate(key);
    }

    /// When the catalog last sent `result` in full, if it is the state held for `key`.
    pub fn loaded_at(&self, key: &TableKey, result: &Arc<T>) -> Option<Instant> {
        let held = self.entries.get(key)?.held()?;
        Arc::ptr_eq(&held.result, result).then_some(held.loaded_at)
    }

    /// Returns the table's state, from held state or from `fetch`.
    /// `fetch` receives the held validator, if any, and must be callable from a background task.
    pub async fn get<F, Fut>(&self, key: TableKey, fetch: F) -> CatalogResult<Arc<T>>
    where
        F: Fn(Option<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Fetched<T>, FetchError>> + Send + 'static,
    {
        self.get_for_snapshot(key, None, fetch).await
    }

    /// A cached snapshot miss waits for one validation, even within the fresh window.
    pub async fn get_for_snapshot<F, Fut>(
        &self,
        key: TableKey,
        snapshot_id: Option<i64>,
        fetch: F,
    ) -> CatalogResult<Arc<T>>
    where
        F: Fn(Option<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Fetched<T>, FetchError>> + Send + 'static,
    {
        let entry = self.entries.get_with_by_ref(&key, Arc::default);
        if let Some(held) = entry.held() {
            if let Some(id) = snapshot_id
                && !held.result.contains_snapshot(id)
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

    /// Returns the table's state after asking the catalog, conditionally on the held
    /// validator, so that a commit builds on the catalog's current state. Queued
    /// callers may share an answer only if its request started after they arrived.
    pub async fn current<F, Fut>(&self, key: TableKey, fetch: F) -> CatalogResult<Arc<T>>
    where
        F: Fn(Option<String>) -> Fut,
        Fut: Future<Output = Result<Fetched<T>, FetchError>>,
    {
        let entry = self.entries.get_with_by_ref(&key, Arc::default);
        self.revalidate(&entry, &key, fetch, true, None).await
    }

    fn revalidate_in_background<F, Fut>(
        &self,
        entry: &Arc<TableEntry<T>>,
        key: TableKey,
        fetch: F,
        observed: Arc<Held<T>>,
    ) where
        F: Fn(Option<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Fetched<T>, FetchError>> + Send + 'static,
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
        let on_change = self.on_change.clone();
        let entries = self.entries.clone();
        tokio::spawn(async move {
            let outcome = tokio::time::timeout(timeout, fetch(observed.etag.clone())).await;
            let refreshed = match outcome {
                Ok(Ok(fetched)) => {
                    // The table may have been invalidated or evicted during the request.
                    let on_change = on_change.as_ref().filter(|_| {
                        entries
                            .get(&key)
                            .is_some_and(|live| Arc::ptr_eq(&live, &entry))
                    });
                    entry
                        .apply(
                            fetched,
                            Some(&observed),
                            max_staleness,
                            on_change,
                            Validation::Read,
                        )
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
        entry: &Arc<TableEntry<T>>,
        key: &TableKey,
        fetch: F,
        always: bool,
        missing_from: Option<&Arc<Held<T>>>,
    ) -> CatalogResult<Arc<T>>
    where
        F: Fn(Option<String>) -> Fut,
        Fut: Future<Output = Result<Fetched<T>, FetchError>>,
    {
        let arrived = Instant::now();
        let mut guard = entry.refresh.lock().await;
        // Another query may have revalidated while this one waited.
        let previous = entry.held();
        // A request already in flight on arrival could have observed an older
        // head. Never coalesce on completion time, the read TTL, or a failed
        // request. Equal timestamps conservatively require a fresh validation.
        if always
            && let Some(held) = &previous
            && held.current_since.is_some_and(|started| started > arrived)
        {
            return Ok(Arc::clone(&held.result));
        }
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
        let validation = if always {
            Validation::Current(Instant::now())
        } else {
            Validation::Read
        };
        let outcome = match tokio::time::timeout(self.options.request_timeout, fetch(etag)).await {
            Ok(outcome) => outcome,
            Err(_) => Err(FetchError::Unavailable(CatalogError::External(format!(
                "catalog request for {}.{} timed out after {:?}",
                key.namespace, key.table, self.options.request_timeout
            )))),
        };
        let outcome = outcome.and_then(|fetched| {
            entry.apply(
                fetched,
                previous.as_ref(),
                self.options.max_staleness,
                None,
                validation,
            )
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

/// The status of each table as converted from the held state it came from, which every query
/// resolving the table would otherwise convert again.
pub struct TableStatuses<T> {
    statuses: Cache<(Namespace, String), Arc<ConvertedTableStatus<T>>>,
}

/// A table status and the state it was converted from. The weak reference keeps the state's
/// allocation, so no other state can have its address while the status is held.
struct ConvertedTableStatus<T> {
    result: Weak<T>,
    status: TableStatus,
}

impl<T> Clone for TableStatuses<T> {
    fn clone(&self) -> Self {
        Self {
            statuses: self.statuses.clone(),
        }
    }
}

impl<T: Send + Sync + 'static> TableStatuses<T> {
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
        result: &Arc<T>,
        convert: impl FnOnce(&T) -> CatalogResult<TableStatus>,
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
