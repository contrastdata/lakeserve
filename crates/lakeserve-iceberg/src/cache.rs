//! Iceberg metadata decoded once and shared by the sessions of a server: metadata files,
//! snapshots' file lists, resolved manifests and position deletes, each keyed by its absolute
//! location. Sessions reach it as an extension of their configuration.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use datafusion::common::{Result, internal_datafusion_err};
use datafusion::physical_plan::fingerprint::Fingerprint;
use datafusion::prelude::SessionConfig;
use lakeserve_common::storage_credentials::is_scoped_scheme;
use lakeserve_common_datafusion::scan::FilterSample;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use url::Url;

use crate::datasource::equality_deletes::LastApplied;
use crate::datasource::position_deletes::{
    DeletedKeysCache, PositionDeleteCache, deleted_keys_cache, position_delete_cache,
};
use crate::datasource::scan::snapshot_files::{
    ManifestCache, SnapshotCache, SnapshotFiles, manifest_cache,
};
use crate::datasource::scan::{FrequentItems, IcebergScan};
use crate::operations::statistics_file::SnapshotSketches;
use crate::spec::TableMetadata;
use crate::utils::external_error;

/// How long the files a commit wrote are kept for the reads after it.
const WRITTEN_TTL: Duration = Duration::from_secs(300);

/// The share of the bytes of decoded metadata files that the scans made from them may take on top.
const CURRENT_SCANS_SHARE: u64 = 4;

/// The estimated bytes of a scan without its schemas, and of each field of a schema of its table.
const SCAN_BYTES: u64 = 4096;
const SCAN_BYTES_PER_FIELD: usize = 512;

/// How much Iceberg metadata a server keeps.
#[derive(Debug, Clone)]
pub struct IcebergMetadataCacheOptions {
    pub metadata_max_entries: u64,
    pub metadata_max_idle: Duration,
    /// The bytes of decoded metadata files, as measured when each was decoded.
    pub metadata_size_limit: u64,
    pub snapshot_max_entries: u64,
    pub snapshot_max_idle: Duration,
    /// The bytes of resolved manifests, as estimated.
    pub manifest_size_limit: u64,
    /// Whether scans and local commits warm all data manifests in the background.
    pub manifest_prefetch: bool,
    /// Whether a scan whose snapshot's files are not cached reads them as its plan lists them.
    pub stream_files: bool,
    /// The bytes of decoded position deletes, as estimated.
    pub position_delete_size_limit: u64,
    /// The bytes of the manifests and manifest lists that this process wrote, kept for the reads
    /// right after their commits.
    pub written_size_limit: u64,
    /// The bytes of each kind of statistics kept, as estimated: the frequent items sketches read
    /// from statistics files, the sketches of snapshots, and the samples of the rows that filters
    /// of scans of small tables keep.
    pub statistics_size_limit: u64,
    /// The bytes of checked text index directories, ranges and postings kept on demand.
    pub text_index_size_limit: u64,
    /// Whether this server creates, builds and probes experimental text indexes.
    pub text_indexes: bool,
    /// Whether writes keep the statistics of the snapshots they commit.
    pub statistics_on_write: bool,
    /// The most groups of columns whose combinations `compute_table_stats` counts per table when
    /// it adopts the groups that planning wanted; 0 adopts none.
    pub statistics_max_column_groups: usize,
}

impl Default for IcebergMetadataCacheOptions {
    fn default() -> Self {
        Self {
            metadata_max_entries: 4096,
            metadata_max_idle: Duration::from_secs(3600),
            metadata_size_limit: 256 << 20,
            snapshot_max_entries: 256,
            snapshot_max_idle: Duration::from_secs(3600),
            manifest_size_limit: 4 << 30,
            manifest_prefetch: false,
            stream_files: true,
            position_delete_size_limit: 256 << 20,
            written_size_limit: 64 << 20,
            statistics_size_limit: 64 << 20,
            text_index_size_limit: 64 << 20,
            text_indexes: true,
            statistics_on_write: true,
            statistics_max_column_groups: 8,
        }
    }
}

/// The data files whose equality deletes a cache finds again to apply the later ones only. It
/// holds the files' paths, not their deletes.
const LAST_APPLIED_FILES: u64 = 1 << 16;

/// How many times the bytes of the positions kept the deleted keys may take while they are looked
/// up: a data file whose keys did not fit would load them again.
const KEYS_PER_POSITIONS: u64 = 8;

/// A decoded metadata file together with its estimated memory footprint in bytes.
type CachedMetadata = (Arc<TableMetadata>, u64);

/// The scan of a table's current snapshot as its metadata file gives it (see
/// [`IcebergMetadataCache::current_scan`]).
struct CurrentScan {
    /// The decoded metadata file. Held weakly: no other can have its address while this is, and a
    /// file that is decoded again is another.
    metadata: Weak<TableMetadata>,
    table_url: Url,
    string_views: bool,
    scan: IcebergScan,
    bytes: u64,
}

/// The Iceberg metadata a server holds in memory.
pub struct IcebergMetadataCache {
    metadata: Cache<String, CachedMetadata>,
    metadata_size_limit: u64,
    metadata_used: Arc<AtomicU64>,
    /// The scans that reads of tables start from, by the location of the metadata file: every
    /// query of a table between two commits makes the same one.
    current_scans: Cache<String, Arc<CurrentScan>>,
    pub(crate) snapshots: SnapshotCache,
    /// Only snapshots that reached the minimum lookup count. Maintenance
    /// must not refresh the idle time of the snapshots it checks.
    pub(crate) overlapping: Cache<String, Weak<SnapshotFiles>>,
    pub(crate) manifests: ManifestCache,
    pub(crate) manifest_prefetch: bool,
    pub(crate) stream_files: bool,
    pub(crate) position_deletes: PositionDeleteCache,
    pub(crate) deleted_keys: DeletedKeysCache,
    pub(crate) last_applied_deletes: LastApplied,
    /// None disables the feature. A zero limit still permits lookups without retaining pages.
    pub(crate) text_index_limit: Option<u64>,
    text_index_cache: OnceLock<crate::equality_index::IndexCache>,
    /// The manifests and manifest lists that this process wrote, by their path in the store:
    /// the reads that follow a commit, such as loading the committed snapshot's files, find them
    /// without a request. Iceberg never writes a file of either kind twice under one name.
    written: Cache<String, bytes::Bytes>,
    /// The frequent items sketches of statistics files, by the file's location; Iceberg never
    /// writes a statistics file twice under one name.
    statistics: Cache<String, Arc<FrequentItems>>,
    /// The sketches of statistics files, by the file's location, which commits of appends merge
    /// their rows' sketches into.
    snapshot_sketches: Cache<String, Arc<SnapshotSketches>>,
    /// The samples of the rows that the filters of scans of small tables keep, by the files and
    /// the schema that the scans read, the filters and the sampled columns: data files never
    /// change, so a query that repeats a filter does not run it again.
    filter_samples: Cache<Fingerprint, Arc<FilterSample>>,
    statistics_on_write: bool,
    statistics_max_column_groups: usize,
    /// Whether the cache is of one read with storage credentials of its own, rather than the
    /// server's, shared by its sessions.
    private: bool,
}

impl std::fmt::Debug for IcebergMetadataCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergMetadataCache")
            .field("metadata", &self.metadata.entry_count())
            .field("snapshots", &self.snapshots.entry_count())
            .field("manifest_bytes", &self.manifests_memory_used())
            .field(
                "position_delete_bytes",
                &self.position_deletes_memory_used(),
            )
            .finish()
    }
}

impl IcebergMetadataCache {
    /// Warm a refreshed catalog head through the same snapshot and manifest caches as scans.
    pub fn prefetch_refreshed_snapshot(
        self: &Arc<Self>,
        table_url: Url,
        store: Arc<dyn object_store::ObjectStore>,
        manifest_list: &str,
        format_version: crate::spec::FormatVersion,
        schemas: Arc<[crate::spec::Schema]>,
    ) -> Result<()> {
        let context = crate::io::StoreContext::new(store, &table_url)?
            .with_metadata_cache(Some(Arc::clone(self)))
            .with_manifest_schemas(schemas);
        crate::datasource::scan::snapshot_files::load_snapshot_files_in_background(
            Arc::clone(self),
            table_url,
            context,
            manifest_list.to_owned(),
            format_version,
            true,
        );
        Ok(())
    }

    pub fn new(options: &IcebergMetadataCacheOptions) -> Self {
        let metadata_used = Arc::new(AtomicU64::default());
        Self {
            metadata: metadata_cache(options, Arc::clone(&metadata_used)),
            metadata_used,
            metadata_size_limit: if options.metadata_max_entries == 0 {
                0
            } else {
                options.metadata_size_limit
            },
            current_scans: Cache::builder()
                .name("iceberg-current-scans")
                .max_capacity(if options.metadata_max_entries == 0 {
                    0
                } else {
                    options.metadata_size_limit / CURRENT_SCANS_SHARE
                })
                .weigher(|_: &String, scan: &Arc<CurrentScan>| {
                    u32::try_from(scan.bytes).unwrap_or(u32::MAX)
                })
                .time_to_idle(options.metadata_max_idle)
                .build(),
            snapshots: moka::future::Cache::builder()
                .name("iceberg-snapshot-files")
                .max_capacity(options.snapshot_max_entries)
                .time_to_idle(options.snapshot_max_idle)
                .build()
                .into(),
            overlapping: Cache::builder()
                .max_capacity(options.snapshot_max_entries)
                .time_to_live(options.snapshot_max_idle)
                .build(),
            manifests: manifest_cache(options.manifest_size_limit),
            manifest_prefetch: options.manifest_prefetch,
            stream_files: options.stream_files,
            position_deletes: position_delete_cache(options.position_delete_size_limit),
            deleted_keys: deleted_keys_cache(
                (options.position_delete_size_limit).saturating_mul(KEYS_PER_POSITIONS),
            ),
            last_applied_deletes: Cache::new(LAST_APPLIED_FILES),
            text_index_limit: options
                .text_indexes
                .then_some(options.text_index_size_limit),
            text_index_cache: OnceLock::new(),
            written: Cache::builder()
                .name("iceberg-written-metadata")
                .max_capacity(options.written_size_limit)
                .weigher(|key: &String, bytes: &bytes::Bytes| {
                    u32::try_from(key.len() + bytes.len()).unwrap_or(u32::MAX)
                })
                .time_to_live(WRITTEN_TTL)
                .build(),
            statistics_on_write: options.statistics_on_write,
            statistics_max_column_groups: options.statistics_max_column_groups,
            private: false,
            snapshot_sketches: Cache::builder()
                .name("iceberg-snapshot-sketches")
                .max_capacity(options.statistics_size_limit)
                .weigher(|key: &String, sketches: &Arc<SnapshotSketches>| {
                    u32::try_from(key.len() + sketches.size()).unwrap_or(u32::MAX)
                })
                .build(),
            statistics: Cache::builder()
                .name("iceberg-frequent-items")
                .max_capacity(options.statistics_size_limit)
                .weigher(|key: &String, sketches: &Arc<FrequentItems>| {
                    let bytes = sketches
                        .values()
                        .map(|column| column.sketch.estimated_size())
                        .sum::<usize>();
                    u32::try_from(key.len() + bytes).unwrap_or(u32::MAX)
                })
                .build(),
            filter_samples: Cache::builder()
                .name("iceberg-filter-samples")
                .max_capacity(options.statistics_size_limit)
                .weigher(|_: &Fingerprint, sample: &Arc<FilterSample>| {
                    let bytes = size_of::<Fingerprint>() + sample.memory_size();
                    u32::try_from(bytes).unwrap_or(u32::MAX)
                })
                .build(),
        }
    }

    /// The cache of the session `config`, which every session of a server has.
    pub fn of(config: &SessionConfig) -> Result<Arc<Self>> {
        config
            .get_extension::<Self>()
            .ok_or_else(|| internal_datafusion_err!("the session has no Iceberg metadata cache"))
    }

    pub(crate) fn text_indexes_enabled(config: &SessionConfig) -> bool {
        Self::of(config).is_ok_and(|cache| cache.text_index_limit.is_some())
    }

    /// Only an eligible probe needs the cache. Listing an unindexed table, declaring an
    /// index or writing data should not start one on the coordinator or its workers.
    pub(crate) fn text_index_cache(&self) -> Option<crate::equality_index::IndexCache> {
        let limit = self.text_index_limit?;
        Some(Arc::clone(
            self.text_index_cache
                .get_or_init(|| crate::equality_index::index_cache(limit)),
        ))
    }

    /// The limit and estimated bytes held, once the coordinator has probed an index.
    pub fn text_index_memory(&self) -> (u64, u64) {
        self.text_index_cache.get().map_or((0, 0), |cache| {
            (
                self.text_index_limit.unwrap_or_default(),
                cache.weighted_size(),
            )
        })
    }

    /// The cache for reads of the table at `table_url`: the server's, or, for a table read with
    /// storage credentials of its own, an empty one of the caller's alone, so that nothing read
    /// with those credentials is shared with reads under others.
    pub fn for_table(config: &SessionConfig, table_url: &Url) -> Result<Arc<Self>> {
        Self::for_table_uri(config, table_url.as_str())
    }

    /// [`Self::for_table`] for the table at `table_uri`.
    pub fn for_table_uri(config: &SessionConfig, table_uri: &str) -> Result<Arc<Self>> {
        let scheme = table_uri.split_once(':').map(|(scheme, _)| scheme);
        if scheme.is_some_and(is_scoped_scheme) {
            Ok(Arc::new(Self::private()))
        } else {
            Self::of(config)
        }
    }

    /// A small cache for the reads of one table with storage credentials of its own, which
    /// prefetches nothing and keeps no statistics of writes.
    pub(crate) fn private() -> Self {
        // A session holds a bounded number of such reads; each keeps at most about 13 MiB.
        let mut cache = Self::new(&IcebergMetadataCacheOptions {
            metadata_max_entries: 4,
            metadata_size_limit: 4 << 20,
            snapshot_max_entries: 2,
            manifest_size_limit: 8 << 20,
            manifest_prefetch: false,
            position_delete_size_limit: 4 << 20,
            written_size_limit: 0,
            statistics_size_limit: 1 << 20,
            text_indexes: false,
            statistics_on_write: false,
            ..Default::default()
        });
        cache.private = true;
        cache
    }

    /// Whether the cache is of one read with storage credentials of its own.
    pub fn is_private(&self) -> bool {
        self.private
    }

    /// Fails if the cache is the server's and the table at `table_url` is read with storage
    /// credentials of its own: what such a read reads must never reach the shared cache.
    pub(crate) fn check_serves(&self, table_url: &str) -> Result<()> {
        let scoped = table_url
            .split_once(':')
            .is_some_and(|(scheme, _)| is_scoped_scheme(scheme));
        if scoped && !self.private {
            return Err(internal_datafusion_err!(
                "the server's Iceberg metadata cache cannot serve a read with storage credentials of its own"
            ));
        }
        Ok(())
    }

    /// Records the metadata file at the absolute `location`.
    pub fn insert_table_metadata(
        &self,
        location: String,
        metadata: Arc<TableMetadata>,
        json_bytes: usize,
    ) {
        let bytes = estimate_metadata_bytes(&metadata)
            .max(json_bytes as u64)
            .saturating_add(location.len() as u64);
        if bytes > self.metadata_size_limit {
            self.metadata.invalidate(&location);
            return;
        }
        self.metadata_used.fetch_add(bytes, Ordering::Relaxed);
        self.metadata.insert(location, (metadata, bytes));
    }

    /// Decodes `json`, the metadata file at the absolute `location`, and records it.
    pub fn decode_table_metadata(&self, location: &str, json: &[u8]) -> Result<Arc<TableMetadata>> {
        let metadata = Arc::new(TableMetadata::from_json(json).map_err(external_error)?);
        self.insert_table_metadata(location.to_string(), Arc::clone(&metadata), json.len());
        Ok(metadata)
    }

    /// Holds the metadata file this process just wrote at the absolute `location`, as a read
    /// of `json`, its contents, gives it: the commit that publishes it and the reads that follow
    /// find it without reading the file back.
    pub(crate) fn insert_written_metadata(&self, location: &str, json: &[u8]) {
        if let Err(error) = self.decode_table_metadata(location, json) {
            log::warn!("cannot hold the Iceberg metadata written at {location}: {error}")
        }
    }

    /// The metadata files held decoded.
    pub fn table_metadata_entries(&self) -> u64 {
        self.metadata.entry_count()
    }

    /// The bytes of the metadata files held decoded, as measured when each was decoded.
    pub fn table_metadata_memory_used(&self) -> u64 {
        self.metadata_used.load(Ordering::Relaxed)
    }

    /// The most bytes of decoded metadata files the cache holds.
    pub fn table_metadata_memory_limit(&self) -> u64 {
        self.metadata_size_limit
    }

    /// The snapshots whose files are held.
    pub fn snapshot_entries(&self) -> u64 {
        self.snapshots.entry_count()
    }

    /// Keeps the bytes of a manifest or manifest list that this process wrote at `path`.
    pub(crate) fn insert_written_object(&self, path: String, bytes: bytes::Bytes) {
        self.written.insert(path, bytes);
    }

    /// The bytes of the manifest or manifest list that this process wrote at `path`, if kept.
    pub(crate) fn written_object(&self, path: &str) -> Option<bytes::Bytes> {
        self.written.get(path)
    }

    /// The sketches of the statistics file at `location`, if held.
    pub(crate) fn snapshot_sketches(&self, location: &str) -> Option<Arc<SnapshotSketches>> {
        self.snapshot_sketches.get(location)
    }

    /// Holds the sketches of the statistics file at `location`.
    pub(crate) fn insert_snapshot_sketches(
        &self,
        location: String,
        sketches: Arc<SnapshotSketches>,
    ) {
        self.snapshot_sketches.insert(location, sketches);
    }

    /// Whether writes keep the statistics of the snapshots they commit.
    pub fn statistics_on_write(&self) -> bool {
        self.statistics_on_write
    }

    /// The most groups of columns that statistics count per table when they adopt the groups
    /// that planning wanted.
    pub fn statistics_max_column_groups(&self) -> usize {
        self.statistics_max_column_groups
    }

    /// The frequent items sketches of the statistics file at `location`, if held.
    pub(crate) fn frequent_items(&self, location: &str) -> Option<Arc<FrequentItems>> {
        self.statistics.get(location)
    }

    /// Holds the frequent items sketches of the statistics file at `location`.
    pub(crate) fn insert_frequent_items(&self, location: String, sketches: Arc<FrequentItems>) {
        self.statistics.insert(location, sketches);
    }

    /// The sample of the rows that a filter of a scan keeps, by `key`: the files and the
    /// schema that the scan reads, the filters and the sampled columns, if held.
    pub(crate) fn filter_sample(&self, key: Fingerprint) -> Option<Arc<FilterSample>> {
        self.filter_samples.get(&key)
    }

    /// Holds the sample of the rows that a filter of a scan keeps, by `key`.
    pub(crate) fn insert_filter_sample(&self, key: Fingerprint, sample: Arc<FilterSample>) {
        self.filter_samples.insert(key, sample);
    }

    pub(crate) fn table_metadata(&self, location: &str) -> Option<Arc<TableMetadata>> {
        self.metadata.get(location).map(|(metadata, _)| metadata)
    }

    /// The scan that `make` makes of the current snapshot of the table at `table_url` from
    /// `metadata`, its metadata file at `location`, with strings read as views or not: a copy of
    /// the one made before, while the decoded file is the same.
    pub(crate) fn current_scan(
        &self,
        location: &str,
        metadata: &Arc<TableMetadata>,
        table_url: &Url,
        string_views: bool,
        make: impl FnOnce() -> Result<IcebergScan>,
    ) -> Result<IcebergScan> {
        if let Some(kept) = self.current_scans.get(location)
            && std::ptr::eq(kept.metadata.as_ptr(), Arc::as_ptr(metadata))
            && kept.table_url == *table_url
            && kept.string_views == string_views
        {
            return Ok(kept.scan.clone());
        }
        let scan = make()?;
        // A scan has the schemas of the table, those as Arrow has them and little else.
        let fields: usize = metadata.schemas.iter().map(|s| s.fields().len()).sum();
        let bytes = SCAN_BYTES + (fields * SCAN_BYTES_PER_FIELD + location.len()) as u64;
        self.current_scans.insert(
            location.to_string(),
            Arc::new(CurrentScan {
                metadata: Arc::downgrade(metadata),
                table_url: table_url.clone(),
                string_views,
                scan: scan.clone(),
                bytes,
            }),
        );
        Ok(scan)
    }

    /// The bytes of resolved manifests held, as estimated.
    pub fn manifests_memory_used(&self) -> u64 {
        self.manifests.weighted_size()
    }

    /// The most bytes of resolved manifests the cache holds.
    pub fn manifests_memory_limit(&self) -> u64 {
        self.manifests.policy().max_capacity().unwrap_or(u64::MAX)
    }

    /// The bytes of decoded position deletes held, as estimated, and of the deleted keys that
    /// data files are looked up in.
    pub fn position_deletes_memory_used(&self) -> u64 {
        self.position_deletes.weighted_size() + self.deleted_keys.weighted_size()
    }

    /// The most bytes of decoded position deletes the cache holds.
    pub fn position_deletes_memory_limit(&self) -> u64 {
        self.position_deletes
            .policy()
            .max_capacity()
            .unwrap_or(u64::MAX)
    }
}

/// Cheaply estimates the heap footprint of a decoded `TableMetadata` so the cache can bound
/// memory without cloning or probing the allocator on every commit.
fn estimate_metadata_bytes(metadata: &TableMetadata) -> u64 {
    let snapshots: usize = metadata
        .snapshots
        .iter()
        .map(|s| {
            let summary_bytes: usize = s
                .summary()
                .additional_properties
                .iter()
                .map(|(k, v)| k.len() + v.len() + 64)
                .sum();
            256 + s.manifest_list().len() + summary_bytes
        })
        .sum();
    let properties: usize = metadata
        .properties
        .iter()
        .map(|(k, v)| k.len() + v.len() + 64)
        .sum();
    let logs = metadata.snapshot_log.len() * 24 + metadata.metadata_log.len() * 128;
    let schemas = metadata.schemas.len() * 2048;
    (1024 + metadata.location.len() + snapshots + properties + logs + schemas) as u64
}

/// The cache of decoded metadata files that `options` bound: by their bytes, and by their count
/// as each weighs at least its share of the bytes. A table that commits often writes a new
/// metadata file each time, so the cache evicts the least recently used first, which keeps the
/// newest versions of the tables in use.
fn metadata_cache(
    options: &IcebergMetadataCacheOptions,
    used: Arc<AtomicU64>,
) -> Cache<String, CachedMetadata> {
    let unit = options
        .metadata_size_limit
        .div_ceil(u64::from(u32::MAX - 1))
        .max(1);
    let capacity = if options.metadata_max_entries == 0 {
        0
    } else {
        options.metadata_size_limit / unit
    };
    let least = capacity.div_ceil(options.metadata_max_entries.max(1));
    Cache::builder()
        .name("iceberg-table-metadata")
        .max_capacity(capacity)
        .weigher(move |_: &String, (_, bytes): &CachedMetadata| {
            u32::try_from(bytes.div_ceil(unit).max(least)).unwrap_or(u32::MAX)
        })
        .eviction_listener(move |_, (_, bytes), _| {
            used.fetch_sub(bytes, Ordering::Relaxed);
        })
        .eviction_policy(EvictionPolicy::lru())
        .time_to_idle(options.metadata_max_idle)
        .build()
}

/// `config` with a cache of its own, as every session of a server has.
#[cfg(test)]
pub(crate) fn with_metadata_cache(config: SessionConfig) -> SessionConfig {
    config.with_extension(Arc::new(IcebergMetadataCache::new(
        &IcebergMetadataCacheOptions::default(),
    )))
}

/// `config` with a metadata cache whose scans choose their files at planning, which tests of
/// what planning does with them read.
#[cfg(test)]
pub(crate) fn with_planned_files(config: SessionConfig) -> SessionConfig {
    config.with_extension(Arc::new(IcebergMetadataCache::new(
        &IcebergMetadataCacheOptions {
            stream_files: false,
            ..Default::default()
        },
    )))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn only_a_probe_opens_the_shared_text_index_cache() {
        for limit in [0, 32 << 20] {
            let cache = IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
                text_index_size_limit: limit,
                ..Default::default()
            });
            assert_eq!(cache.text_index_memory(), (0, 0));
            let opened = cache.text_index_cache().unwrap();
            assert_eq!(opened.policy().max_capacity(), Some(limit));
            assert_eq!(cache.text_index_memory(), (limit, 0));
            assert!(Arc::ptr_eq(&opened, &cache.text_index_cache().unwrap()));
        }
        let disabled = IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
            text_indexes: false,
            ..Default::default()
        });
        assert!(disabled.text_index_cache().is_none());
        assert!(IcebergMetadataCache::private().text_index_cache().is_none());
    }

    /// A metadata file of a table with `snapshots` snapshots, each with a summary, as JSON.
    fn metadata_json(snapshots: i64) -> Vec<u8> {
        let entries = (1..=snapshots)
            .map(|id| {
                serde_json::json!({
                    "snapshot-id": id,
                    "sequence-number": id,
                    "timestamp-ms": 1000 + id,
                    "manifest-list": format!("file:///t/metadata/snap-{id}-1-00000000-0000-0000-0000-000000000000.avro"),
                    "summary": {
                        "operation": "append",
                        "added-data-files": "1",
                        "added-records": "2000",
                        "added-files-size": "1048576",
                        "total-records": (id * 2000).to_string(),
                        "total-files-size": (id * 1048576).to_string(),
                        "total-data-files": id.to_string(),
                        "lakeserve.ingest.sequence": id.to_string(),
                    },
                    "schema-id": 0,
                })
            })
            .collect::<Vec<_>>();
        let json = serde_json::json!({
            "format-version": 2,
            "table-uuid": "2b974367-972e-436e-a89b-f0cb8f03ebce",
            "location": "file:///t",
            "last-sequence-number": snapshots,
            "last-updated-ms": 1000 + snapshots,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": false, "type": "long"}
            ]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "current-snapshot-id": snapshots,
            "snapshots": entries,
            "snapshot-log": [],
            "metadata-log": [],
        });
        serde_json::to_vec(&json).unwrap()
    }

    fn location(version: usize) -> String {
        format!("file:///t/metadata/v{version}.metadata.json")
    }

    #[test]
    fn decoded_metadata_files_are_bounded_by_their_measured_bytes_keeping_the_newest() {
        let json = metadata_json(300);
        let cache = IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
            metadata_size_limit: 16 << 20,
            ..Default::default()
        });
        cache.decode_table_metadata(&location(0), &json).unwrap();
        cache.metadata.run_pending_tasks();
        let one = cache.table_metadata_memory_used();
        // What decoding left allocated: the snapshots and their summaries, at least a third of
        // the JSON they came from.
        assert!(one > json.len() as u64 / 3, "{one} of {}", json.len());
        // A table that commits every second writes a metadata file each time: far more of them
        // than fit.
        let versions = usize::try_from(4 * (16 << 20) / one).unwrap();
        for version in 1..=versions {
            cache
                .decode_table_metadata(&location(version), &json)
                .unwrap();
            assert!(cache.table_metadata(&location(version)).is_some());
        }
        cache.metadata.run_pending_tasks();
        assert!(cache.table_metadata_memory_used() <= 16 << 20);
        assert!(cache.table_metadata_entries() < versions as u64 / 2);
        assert!(cache.table_metadata(&location(versions)).is_some());
        assert!(cache.table_metadata(&location(0)).is_none());
    }

    #[test]
    fn review_metadata_entry_limit_handles_zero_and_large_budgets() {
        for (entries, expected) in [(0, 0), (1, 1)] {
            let cache = IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
                metadata_max_entries: entries,
                metadata_size_limit: 16 << 30,
                ..Default::default()
            });
            for version in 0..8 {
                cache
                    .decode_table_metadata(&location(version), &metadata_json(1))
                    .unwrap();
            }
            cache.metadata.run_pending_tasks();
            assert_eq!(cache.table_metadata_entries(), expected);
        }
    }

    #[test]
    fn review_metadata_usage_excludes_unused_entry_allowance() {
        let cache = IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
            metadata_max_entries: 1,
            metadata_size_limit: 64 << 20,
            ..Default::default()
        });
        cache
            .decode_table_metadata(&location(0), &metadata_json(1))
            .unwrap();
        cache.metadata.run_pending_tasks();
        assert!(cache.table_metadata_memory_used() < 64 << 10);
        cache.metadata.invalidate(&location(0));
        cache.metadata.run_pending_tasks();
        assert_eq!(cache.table_metadata_memory_used(), 0);
    }

    #[test]
    fn decoded_metadata_files_are_bounded_by_their_count_too() {
        let json = metadata_json(2);
        let cache = IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
            metadata_max_entries: 8,
            metadata_size_limit: 64 << 20,
            ..Default::default()
        });
        for version in 0..32 {
            cache
                .decode_table_metadata(&location(version), &json)
                .unwrap();
        }
        cache.metadata.run_pending_tasks();
        assert_eq!(cache.table_metadata_entries(), 8);
        assert!(cache.table_metadata(&location(31)).is_some());
    }

    #[test]
    fn review_metadata_written_locally_cannot_bypass_the_byte_limit() {
        let mut value: serde_json::Value = serde_json::from_slice(&metadata_json(1)).unwrap();
        value["schemas"][0]["fields"][0]["name"] = "x".repeat(128 << 10).into();
        let json = serde_json::to_vec(&value).unwrap();
        let metadata = Arc::new(TableMetadata::from_json(&json).unwrap());
        let cache = IcebergMetadataCache::new(&IcebergMetadataCacheOptions {
            metadata_size_limit: 64 << 10,
            ..Default::default()
        });
        cache.insert_table_metadata(location(1), metadata, json.len());
        cache.metadata.run_pending_tasks();
        assert!(cache.table_metadata(&location(1)).is_none());
    }

    #[test]
    fn a_copy_of_metadata_in_hand_weighs_what_it_holds() {
        let json = metadata_json(100);
        let metadata = Arc::new(TableMetadata::from_json(&json).unwrap());
        let cache = IcebergMetadataCache::new(&IcebergMetadataCacheOptions::default());
        cache.decode_table_metadata(&location(0), &json).unwrap();
        cache.insert_table_metadata(location(1), metadata, json.len());
        cache.metadata.run_pending_tasks();
        let both = cache.table_metadata_memory_used();
        cache.metadata.invalidate(&location(1));
        cache.metadata.run_pending_tasks();
        let decoded = cache.table_metadata_memory_used();
        let copied = both - decoded;
        assert!(
            copied > decoded / 2 && copied < decoded * 2,
            "{copied} {decoded}"
        );
    }
}
