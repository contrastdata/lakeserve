// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

pub(crate) mod files;
pub mod metadata_loader;

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, SecondsFormat, TimeZone, Utc};
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, plan_err};
use lakeserve_common_datafusion::error::CommitValidationError;
use lakeserve_maintenance::TARGET_FILE_SIZE;
pub use metadata_loader::find_latest_metadata_file;
use url::Url;

use crate::cache::IcebergMetadataCache;
use crate::datasource::scan::IcebergScan;
use crate::equality_index::{INDEXED_TARGET_FILE_SIZE, IndexConfig};
use crate::io::StoreContext;
use crate::operations::CommitBranch;
use crate::operations::purge::is_not_found;
use crate::options::r#gen::IcebergReadOptions;
use crate::properties::write_audit_publish;
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::{Operation, PartitionSpec, Schema, Snapshot, TableMetadata};
use crate::utils::external_error;

/// High-level representation of an Iceberg table backed by ObjectStore + metadata.
/// The metadata file at the absolute `location`, whose object is `metadata_file` in `store`,
/// read once and held in `cache`.
///
/// A file that no longer exists fails as a commit conflict ([`metadata_file_gone`]): the
/// statement that knew the location read a state of the table that later commits replaced.
pub async fn load_table_metadata(
    store: &Arc<dyn object_store::ObjectStore>,
    cache: &IcebergMetadataCache,
    location: &str,
    metadata_file: &str,
) -> Result<Arc<TableMetadata>> {
    load_present_table_metadata(store, cache, location, metadata_file)
        .await?
        .ok_or_else(|| metadata_file_gone(location))
}

/// The metadata file at `location`, as [`load_table_metadata`] reads it, or `None` if the file
/// does not exist.
pub async fn load_present_table_metadata(
    store: &Arc<dyn object_store::ObjectStore>,
    cache: &IcebergMetadataCache,
    location: &str,
    metadata_file: &str,
) -> Result<Option<Arc<TableMetadata>>> {
    if let Some(metadata) = cache.table_metadata(location) {
        return Ok(Some(metadata));
    }
    let bytes = match metadata_loader::load_metadata_file_bytes(store, metadata_file).await {
        Ok(bytes) => bytes,
        Err(error) if is_not_found(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    cache.decode_table_metadata(location, &bytes).map(Some)
}

/// The error of a statement that needs the table's metadata file at `location` after later
/// commits replaced it and their clean-up (`write.metadata.delete-after-commit.enabled`)
/// deleted it: a commit conflict, which running the statement again resolves.
pub fn metadata_file_gone(location: &str) -> DataFusionError {
    DataFusionError::External(Box::new(CommitValidationError(format!(
        "Commit conflict: the table changed while the statement ran: its metadata file \
         {location} was replaced by later commits and deleted by their clean-up of old metadata \
         files (write.metadata.delete-after-commit.enabled); run the statement again"
    ))))
}

pub struct Table {
    table_url: Url,
    store_ctx: StoreContext,
    metadata_location: String,
    metadata: Arc<TableMetadata>,
    text_indexes: bool,
}

impl Table {
    /// Load table metadata and IO context using the provided execution session.
    pub async fn load(ctx: &dyn Session, table_url: Url) -> Result<Self> {
        let cache = IcebergMetadataCache::of(ctx.config())?;
        Self::load_with_metadata_location(ctx.runtime_env().as_ref(), &cache, table_url, None).await
    }

    /// Load table metadata from an explicit metadata location when one is provided, through
    /// `cache`.
    pub async fn load_with_metadata_location(
        runtime: &datafusion::execution::runtime_env::RuntimeEnv,
        cache: &IcebergMetadataCache,
        table_url: Url,
        metadata_location: Option<String>,
    ) -> Result<Self> {
        log::trace!(
            "Loading Iceberg table: table_url={}, metadata_location={:?}",
            table_url,
            metadata_location,
        );
        cache.check_serves(table_url.as_str())?;
        let object_store = runtime
            .object_store_registry
            .get_store(&table_url)
            .map_err(external_error)?;
        let store_ctx = StoreContext::new(object_store.clone(), &table_url)?;
        let (metadata_file, metadata_location) = match metadata_location {
            Some(location) => {
                let metadata_file =
                    metadata_loader::metadata_location_to_object_path_string(&location)?;
                let metadata_location = if crate::utils::parse_absolute_url(&location).is_some() {
                    location
                } else {
                    metadata_loader::table_metadata_location(&table_url, &metadata_file)?
                };
                (metadata_file, metadata_location)
            }
            None => {
                let metadata_file =
                    metadata_loader::find_latest_metadata_file(&object_store, &table_url).await?;
                let metadata_location =
                    metadata_loader::table_metadata_location(&table_url, &metadata_file)?;
                (metadata_file, metadata_location)
            }
        };
        log::trace!("Found Iceberg metadata file at {}", metadata_location);
        let metadata =
            load_table_metadata(&object_store, cache, &metadata_location, &metadata_file).await?;

        Ok(Self {
            table_url,
            store_ctx,
            metadata_location,
            metadata,
            text_indexes: cache.text_index_limit.is_some(),
        })
    }

    /// Return the canonical table URL.
    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    /// Access the object-store context for this table.
    pub fn store_context(&self) -> &StoreContext {
        &self.store_ctx
    }

    /// Access the loaded table metadata.
    pub fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    pub(crate) fn text_indexes_enabled(&self) -> bool {
        self.text_indexes
    }

    /// Rewrites and insert pressure must agree with the writer about when
    /// a file is finished. Keep the default out of committed metadata so a
    /// dropped, disabled or stale index leaves ordinary file sizing intact.
    pub(crate) fn maintenance_properties(&self) -> Cow<'_, HashMap<String, String>> {
        let properties = &self.metadata.properties;
        let mut effective = Cow::Borrowed(properties);
        if self.text_indexes
            && !properties.contains_key(TARGET_FILE_SIZE)
            && let Some(schema) = self.metadata.current_schema()
            && let Ok(Some(_)) = IndexConfig::resolve(properties, schema)
        {
            effective.to_mut().insert(
                TARGET_FILE_SIZE.into(),
                INDEXED_TARGET_FILE_SIZE.to_string(),
            );
        }
        effective
    }

    /// Return the metadata file used to load this table.
    pub fn metadata_location(&self) -> &str {
        &self.metadata_location
    }

    /// Prepare scan components (schema, snapshot, partition specs) for the given options.
    pub fn scan_state(
        &self,
        options: &IcebergReadOptions,
    ) -> Result<(Schema, Snapshot, Vec<PartitionSpec>)> {
        let (schema, snapshot) = self.select_snapshot(options)?.ok_or_else(|| {
            DataFusionError::Plan("No current snapshot found in table metadata".to_string())
        })?;
        Ok((schema, snapshot, self.metadata.partition_specs.clone()))
    }

    /// Build an Iceberg table scan that reflects the requested snapshot options.
    pub fn new_scan(&self, options: &IcebergReadOptions) -> Result<IcebergScan> {
        let specs = self.metadata.partition_specs.clone();
        let mut read_scan = match self.select_snapshot(options)? {
            Some((schema, snapshot)) => {
                let appends = (options.start_snapshot_id)
                    .map(|start| self.appends_after(start, &snapshot))
                    .transpose()?;
                IcebergScan::new(
                    self.table_url.to_string(),
                    schema,
                    snapshot,
                    specs,
                    self.metadata.default_spec_id,
                )?
                .with_appends(appends)
            }
            None => {
                let schema = self.metadata.current_schema().cloned().ok_or_else(|| {
                    DataFusionError::Plan("No current schema found in table metadata".to_string())
                })?;
                IcebergScan::new_empty(
                    self.table_url.to_string(),
                    schema,
                    specs,
                    self.metadata.default_spec_id,
                )?
            }
        };
        read_scan.set_table_metadata(&self.metadata, self.text_indexes)?;
        Ok(read_scan.made_from(&self.metadata))
    }

    /// The id of the snapshot that `options` name, or `None` if they leave it to be the current one.
    pub(crate) fn named_snapshot(&self, options: &IcebergReadOptions) -> Result<Option<i64>> {
        if !names_snapshot(options) {
            return Ok(None);
        }
        let snapshot = self.select_snapshot(options)?;
        Ok(snapshot.map(|(_, snapshot)| snapshot.snapshot_id()))
    }

    /// [`Self::new_scan`], with strings and binaries read as views if `string_views`. A read of the
    /// current snapshot starts from the scan that `cache`, which the table was loaded through,
    /// keeps with the metadata file.
    pub(crate) fn cached_scan(
        &self,
        cache: &IcebergMetadataCache,
        options: &IcebergReadOptions,
        string_views: bool,
    ) -> Result<IcebergScan> {
        let make = || Ok(self.new_scan(options)?.with_string_views(string_views));
        if names_snapshot(options) {
            return make();
        }
        cache.current_scan(
            &self.metadata_location,
            &self.metadata,
            &self.table_url,
            string_views,
            make,
        )
    }

    /// `options` with the session's write-audit-publish branch as the one to read, if the table
    /// takes part, has the branch, and `options` do not say what to read.
    pub(crate) fn audited(&self, mut options: IcebergReadOptions) -> IcebergReadOptions {
        if let Some(branch) = options.wap_branch.take()
            && write_audit_publish(&self.metadata.properties)
            && self.metadata.refs.contains_key(&branch)
            && !names_snapshot(&options)
        {
            options.use_ref = Some(branch);
        }
        options
    }

    /// Makes the head of `branch` the current snapshot of the table as the caller sees it.
    pub(crate) fn read_through(&mut self, branch: &CommitBranch) -> Result<()> {
        if let Cow::Owned(metadata) = branch.view(&self.metadata)? {
            self.metadata = Arc::new(metadata);
        }
        Ok(())
    }

    /// The snapshots after the one with id `start` up to `end` that only added files, newest first.
    fn appends_after(&self, start: i64, end: &Snapshot) -> Result<Arc<[Snapshot]>> {
        let by_id: HashMap<i64, &Snapshot> = (self.metadata.snapshots.iter())
            .map(|snapshot| (snapshot.snapshot_id(), snapshot))
            .collect();
        let mut appends = vec![];
        let mut next = Some(end);
        // A snapshot has one parent, so a walk longer than the table has snapshots is a cycle.
        for _ in 0..by_id.len() {
            let Some(snapshot) = next else {
                break;
            };
            if snapshot.summary().operation == Operation::Append {
                appends.push(snapshot.clone());
            }
            // The start itself may have expired.
            if snapshot.parent_snapshot_id() == Some(start) {
                return Ok(appends.into());
            }
            next = (snapshot.parent_snapshot_id()).and_then(|parent| by_id.get(&parent).copied());
        }
        plan_err!(
            "Starting snapshot (exclusive) {start} is not a parent ancestor of end snapshot {}",
            end.snapshot_id()
        )
    }

    fn select_snapshot(&self, options: &IcebergReadOptions) -> Result<Option<(Schema, Snapshot)>> {
        let (chosen_snapshot, use_snapshot_schema) = if let Some(id) = options.snapshot_id {
            (
                self.metadata
                    .snapshots
                    .iter()
                    .find(|s| s.snapshot_id() == id)
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!("Snapshot with id {} not found", id))
                    })?,
                true,
            )
        } else if let Some(id) = options.end_snapshot_id {
            let snapshot = (self.metadata.snapshots.iter()).find(|s| s.snapshot_id() == id);
            let missing = || DataFusionError::Plan(format!("Cannot find the end snapshot: {id}"));
            (snapshot.cloned().ok_or_else(missing)?, false)
        } else if let Some(ref_name) = options.use_ref.as_deref() {
            let (sid, use_snapshot_schema) = if ref_name == MAIN_BRANCH {
                (
                    self.metadata.current_snapshot_id.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata is missing current snapshot id".to_string(),
                        )
                    })?,
                    false,
                )
            } else {
                let reference = self.metadata.refs.get(ref_name).ok_or_else(|| {
                    DataFusionError::Plan(format!("Unknown Iceberg ref: {}", ref_name))
                })?;
                (reference.snapshot_id, !reference.is_branch())
            };
            (
                self.metadata
                    .snapshots
                    .iter()
                    .find(|s| s.snapshot_id() == sid)
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Snapshot for ref {} (id={}) not found",
                            ref_name, sid
                        ))
                    })?,
                use_snapshot_schema,
            )
        } else if let Some(ts_str) = options.timestamp_as_of.as_deref() {
            let ts_ms =
                parse_timestamp_to_ms(ts_str).map_err(|e| DataFusionError::Plan(e.to_string()))?;
            (
                find_snapshot_by_ts(&self.metadata, ts_ms)
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Cannot find a snapshot older than {}",
                            format_timestamp_ms(ts_ms)
                        ))
                    })?,
                true,
            )
        } else if let Some(ts_ms) = options.as_of_timestamp {
            (
                find_snapshot_by_ts(&self.metadata, ts_ms)
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Cannot find a snapshot older than {}",
                            format_timestamp_ms(ts_ms)
                        ))
                    })?,
                true,
            )
        } else {
            let Some(snapshot) = self.metadata.current_snapshot() else {
                return Ok(None);
            };
            (snapshot.clone(), false)
        };

        let schema = if use_snapshot_schema {
            if let Some(schema_id) = chosen_snapshot.schema_id() {
                self.metadata
                    .schemas
                    .iter()
                    .find(|s| s.schema_id() == schema_id)
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Schema with id {} not found for chosen snapshot",
                            schema_id
                        ))
                    })?
            } else {
                self.metadata.current_schema().cloned().ok_or_else(|| {
                    DataFusionError::Plan("No current schema found in table metadata".to_string())
                })?
            }
        } else {
            self.metadata.current_schema().cloned().ok_or_else(|| {
                DataFusionError::Plan("No current schema found in table metadata".to_string())
            })?
        };

        Ok(Some((schema, chosen_snapshot)))
    }
}

fn parse_timestamp_to_ms(s: &str) -> std::result::Result<i64, String> {
    let rfc3339_result = DateTime::parse_from_rfc3339(s);
    if let Ok(dt) = rfc3339_result {
        return Ok(dt.with_timezone(&Utc).timestamp_millis());
    }

    let mut last_error = rfc3339_result
        .err()
        .map(|e| format!("RFC3339 parsing error: {e}"));

    for format in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        match NaiveDateTime::parse_from_str(s, format) {
            Ok(naive) => return Ok(Utc.from_utc_datetime(&naive).timestamp_millis()),
            Err(e) => {
                last_error = Some(format!("Failed to parse with format '{format}': {e}"));
            }
        }
    }

    let detail = last_error
        .map(|e| format!(" Details: {e}"))
        .unwrap_or_default();
    Err(format!(
        "Invalid timestamp '{s}'. Supported formats are: RFC3339 (e.g. '2024-01-02T03:04:05Z'), '%Y-%m-%d %H:%M:%S%.f', '%Y-%m-%dT%H:%M:%S%.f', '%Y-%m-%d %H:%M:%S', '%Y-%m-%dT%H:%M:%S'.{detail}"
    ))
}

/// Renders milliseconds since the epoch as Iceberg Java's `DateTimeUtil.formatTimestampMillis`
/// does, as an ISO instant with the offset `+00:00`, or as the number when out of range.
fn format_timestamp_ms(ts_ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ts_ms)
        .map(|time| time.to_rfc3339_opts(SecondsFormat::AutoSi, false))
        .unwrap_or_else(|| ts_ms.to_string())
}

/// The snapshot current at `ts_ms`, as Iceberg Java's `SnapshotUtil.snapshotIdAsOfTime` finds
/// it: that of the last entry of the snapshot log, in log order, at or before the time. A table
/// without a snapshot log reads the latest snapshot committed at or before the time.
fn find_snapshot_by_ts(meta: &TableMetadata, ts_ms: i64) -> Option<&Snapshot> {
    if meta.snapshot_log.is_empty() {
        return meta
            .snapshots
            .iter()
            .filter(|s| s.timestamp_ms() <= ts_ms)
            .max_by(|a, b| {
                a.timestamp_ms()
                    .cmp(&b.timestamp_ms())
                    .then_with(|| a.snapshot_id().cmp(&b.snapshot_id()))
            });
    }
    let entry = meta
        .snapshot_log
        .iter()
        .rev()
        .find(|entry| entry.timestamp_ms <= ts_ms)?;
    meta.snapshots
        .iter()
        .find(|s| s.snapshot_id() == entry.snapshot_id)
}

/// Whether `options` name the snapshot to read.
fn names_snapshot(options: &IcebergReadOptions) -> bool {
    let IcebergReadOptions {
        snapshot_id,
        use_ref,
        timestamp_as_of,
        as_of_timestamp,
        start_snapshot_id,
        end_snapshot_id,
        metadata_as_data_read: _,
        wap_branch: _,
    } = options;
    snapshot_id.is_some()
        || use_ref.is_some()
        || timestamp_as_of.is_some()
        || as_of_timestamp.is_some()
        || start_snapshot_id.is_some()
        || end_snapshot_id.is_some()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::spec::metadata::table_metadata::SnapshotLog;
    use crate::spec::{FormatVersion, Operation, Summary};

    fn table(snapshot_log: &[(i64, i64)]) -> Result<TableMetadata, String> {
        let snapshots = [1, 2, 3]
            .into_iter()
            .map(|id| {
                Snapshot::builder()
                    .with_snapshot_id(id)
                    .with_sequence_number(id)
                    .with_timestamp_ms(id * 100)
                    .with_manifest_list(format!("file:///t/metadata/snap-{id}.avro"))
                    .with_summary(Summary::new(Operation::Append))
                    .build()
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: None,
            location: "file:///t".to_string(),
            last_sequence_number: 3,
            last_updated_ms: 1_000,
            last_column_id: 0,
            schemas: vec![],
            current_schema_id: 0,
            partition_specs: vec![],
            default_spec_id: 0,
            last_partition_id: 0,
            properties: HashMap::new(),
            current_snapshot_id: snapshot_log.last().map(|(_, id)| *id),
            next_row_id: None,
            encryption_keys: vec![],
            snapshots,
            snapshot_log: snapshot_log
                .iter()
                .map(|&(timestamp_ms, snapshot_id)| SnapshotLog {
                    timestamp_ms,
                    snapshot_id,
                })
                .collect(),
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
        })
    }

    fn snapshot_at(meta: &TableMetadata, ts_ms: i64) -> Option<i64> {
        find_snapshot_by_ts(meta, ts_ms).map(Snapshot::snapshot_id)
    }

    /// Reads of a table's current snapshot start from one scan while its metadata file is held
    /// decoded. Time travel, strings as views and a table at another location have their own.
    #[tokio::test]
    async fn reads_of_the_current_snapshot_start_from_one_scan() -> Result<()> {
        let snapshot = |id: i64| {
            serde_json::json!({
                "snapshot-id": id,
                "sequence-number": id,
                "timestamp-ms": 1000 + id,
                "manifest-list": format!("file:///t/metadata/snap-{id}.avro"),
                "summary": {"operation": "append"},
                "schema-id": 0,
            })
        };
        let json = serde_json::json!({
            "format-version": 2,
            "table-uuid": "2b974367-972e-436e-a89b-f0cb8f03ebce",
            "location": "file:///t",
            "last-sequence-number": 2,
            "last-updated-ms": 1002,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "name", "required": false, "type": "string"}
            ]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "properties": {},
            "current-snapshot-id": 2,
            "snapshots": [snapshot(1), snapshot(2)],
            "sort-orders": [{"order-id": 0, "fields": []}],
            "default-sort-order-id": 0,
        });
        let location = "file:///t/metadata/v1.metadata.json";
        let holding = || {
            let cache = IcebergMetadataCache::new(&Default::default());
            cache.decode_table_metadata(location, json.to_string().as_bytes())?;
            Ok::<_, DataFusionError>(cache)
        };
        let runtime = datafusion::execution::runtime_env::RuntimeEnv::default();
        let cache = holding()?;
        let load = |cache, table: &str| {
            let table = Url::parse(table).map_err(external_error);
            let location = Some(location.to_string());
            let runtime = &runtime;
            async move { Table::load_with_metadata_location(runtime, cache, table?, location).await }
        };
        let read = |snapshot_id| IcebergReadOptions {
            use_ref: None,
            snapshot_id,
            timestamp_as_of: None,
            metadata_as_data_read: false,
            as_of_timestamp: None,
            start_snapshot_id: None,
            end_snapshot_id: None,
            wap_branch: None,
        };
        let current = read(None);
        let first = load(&cache, "file:///t/")
            .await?
            .cached_scan(&cache, &current, false)?;
        let table = load(&cache, "file:///t/").await?;
        let same = |a: &IcebergScan, b: &IcebergScan| {
            Arc::ptr_eq(&a.schema(), &b.schema()) && a.plans_as(b)
        };
        let second = table.cached_scan(&cache, &current, false)?;
        assert!(same(&first, &second));
        let made = table.new_scan(&current)?;
        assert!(!same(&first, &made));
        assert_eq!(format!("{second:?}"), format!("{made:?}"));

        let earlier = table.cached_scan(&cache, &read(Some(1)), false)?;
        assert!(!earlier.plans_as(&second));
        assert!(format!("{earlier:?}").contains("snap-1.avro"));
        assert!(!format!("{second:?}").contains("snap-1.avro"));
        let views = table.cached_scan(&cache, &current, true)?;
        assert!(!same(&first, &views));
        assert_ne!(first.schema(), views.schema());
        let moved = load(&cache, "file:///u/").await?;
        let moved = moved.cached_scan(&cache, &current, true)?;
        assert_ne!(format!("{views:?}"), format!("{moved:?}"));
        // The file decoded again, here through another cache, is another.
        let other = holding()?;
        let again = load(&other, "file:///u/").await?;
        let again = again.cached_scan(&cache, &current, true)?;
        assert!(!same(&moved, &again));
        Ok(())
    }

    #[test]
    fn time_travel_reads_the_last_log_entry_at_or_before_the_time_in_log_order()
    -> Result<(), String> {
        // A log out of time order, as a clock that went back leaves it: the later entry wins.
        let out_of_order = table(&[(100, 1), (300, 3), (250, 2)])?;
        assert_eq!(snapshot_at(&out_of_order, 99), None);
        assert_eq!(snapshot_at(&out_of_order, 100), Some(1));
        assert_eq!(snapshot_at(&out_of_order, 260), Some(2));
        assert_eq!(snapshot_at(&out_of_order, 300), Some(2));
        // Two entries at one time: the later in the log wins, whatever the snapshot ids.
        let same_time = table(&[(100, 1), (200, 3), (200, 2)])?;
        assert_eq!(snapshot_at(&same_time, 199), Some(1));
        assert_eq!(snapshot_at(&same_time, 200), Some(2));
        // A time before the first entry finds nothing, though a snapshot was committed by then.
        let made_current_late = table(&[(150, 1)])?;
        assert_eq!(snapshot_at(&made_current_late, 120), None);
        // Without a log, the latest snapshot committed by the time.
        let without_log = table(&[])?;
        assert_eq!(snapshot_at(&without_log, 250), Some(2));
        assert_eq!(snapshot_at(&without_log, 99), None);
        Ok(())
    }

    #[test]
    fn a_time_is_rendered_as_iceberg_renders_it() {
        assert_eq!(format_timestamp_ms(0), "1970-01-01T00:00:00+00:00");
        assert_eq!(
            format_timestamp_ms(1_510_871_468_123),
            "2017-11-16T22:31:08.123+00:00"
        );
    }

    #[tokio::test]
    async fn a_metadata_file_that_is_gone_is_a_commit_conflict() {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let cache = IcebergMetadataCache::new(&Default::default());
        let location = "memory:///t/metadata/v3.metadata.json";
        let error = load_table_metadata(&store, &cache, location, "t/metadata/v3.metadata.json")
            .await
            .err();
        let conflict = error.as_ref().and_then(|error| match error {
            DataFusionError::External(error) => error.downcast_ref::<CommitValidationError>(),
            _ => None,
        });
        assert!(
            conflict.is_some_and(|conflict| conflict.0.contains(location)),
            "{error:?}"
        );
        assert!(matches!(
            load_present_table_metadata(&store, &cache, location, "t/metadata/v3.metadata.json")
                .await,
            Ok(None)
        ));
    }
}
