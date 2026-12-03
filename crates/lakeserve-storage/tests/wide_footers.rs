//! Cold and warm scans of wide Parquet files: what a narrow projection pays for the width of the
//! files it reads. Each scan plans its files as an Iceberg scan does, then reads them through the
//! block cache from a store that waits on every request, as S3 does.
//!
//! Run with
//! `cargo test --profile fast-release -p lakeserve-storage --test wide_footers -- --ignored --nocapture`.
//! `WIDE_COLUMNS` (`10,100,500,1000`), `WIDE_ROW_GROUPS` (48), `WIDE_ROWS` (rows per row group,
//! 128), `WIDE_FILES` (4), `WIDE_PAGE_ROWS` (16; 0 for the writer's pages of up to 1 MiB),
//! `WIDE_RUNS` (1), `WIDE_WARM` (warm scans after each cold one, 1), `WIDE_CASES` (all),
//! `WIDE_LATENCY_MS` (10) and `WIDE_MB_PER_SECOND` (200, per request) change its shape;
//! `WIDE_DATA` names a directory that keeps the files between runs. Each line it prints is one
//! scan:
//! `width case state wall_ms cpu_ms allocations allocated_bytes gets get_bytes cache_bytes rows
//! checksum`.
#![expect(clippy::unwrap_used)]

use std::alloc::{GlobalAlloc, Layout};
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::common::config::{ConfigNonZeroUsize, TableParquetOptions};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::cache::cache_manager::{CacheManagerConfig, FileMetadataCache};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::Operator;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, col, lit};
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use lakeserve_common_datafusion::scan::{IndexHints, ParquetPlanning, plan_parquet_files};
use lakeserve_storage::{
    BlockCache, BlockCacheConfig, BlockCacheDiskConfig, CountingObjectStore, ObjectStoreCounters,
    parquet_reader_factory,
};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use tokio::runtime::Handle;

/// Counts the allocations of the process.
struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static ALLOCATED: AtomicU64 = AtomicU64::new(0);

// SAFETY: forwards to the allocator the server uses.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        ALLOCATED.fetch_add(layout.size() as u64, Ordering::Relaxed);
        // SAFETY: the caller's contract.
        unsafe { lakeserve_memory::mimalloc::MiMalloc.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract.
        unsafe { lakeserve_memory::mimalloc::MiMalloc.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        ALLOCATED.fetch_add(new_size as u64, Ordering::Relaxed);
        // SAFETY: the caller's contract.
        unsafe { lakeserve_memory::mimalloc::MiMalloc.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_list(name: &str, default: &str) -> Vec<String> {
    std::env::var(name)
        .unwrap_or_else(|_| default.to_string())
        .split(',')
        .map(str::to_string)
        .filter(|value| !value.is_empty())
        .collect()
}

/// The shape of the files of a run.
#[derive(Clone, Copy)]
struct Shape {
    columns: usize,
    row_groups: usize,
    rows: usize,
    files: usize,
    /// Rows per page; 0 for pages of up to the writer's 1 MiB.
    page_rows: usize,
}

/// Column `c{i}` is an Int64 for even `i` and a string for odd `i`. Column `c0` counts the rows,
/// so that a range of it falls in one row group; it alone has a Bloom filter.
fn schema(columns: usize) -> SchemaRef {
    Arc::new(Schema::new(
        (0..columns)
            .map(|i| match i % 2 {
                0 => Field::new(format!("c{i}"), DataType::Int64, true),
                _ => Field::new(format!("c{i}"), DataType::Utf8, true),
            })
            .collect::<Vec<_>>(),
    ))
}

fn parquet_file(shape: Shape, file: usize) -> Bytes {
    let schema = schema(shape.columns);
    let mut properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(shape.rows))
        .set_column_bloom_filter_enabled("c0".into(), true);
    properties = match shape.page_rows {
        // Pages of up to the writer's 1 MiB, however many rows.
        0 => properties.set_data_page_row_count_limit(usize::MAX),
        rows => properties
            .set_data_page_row_count_limit(rows)
            .set_write_batch_size(rows),
    };
    let properties = properties.build();
    let mut buffer = vec![];
    let mut writer =
        ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(properties)).unwrap();
    for group in 0..shape.row_groups {
        let first = ((file * shape.row_groups + group) * shape.rows) as i64;
        let rows = first..first + shape.rows as i64;
        let columns = (0..shape.columns)
            .map(|i| -> ArrayRef {
                match i % 2 {
                    0 => Arc::new(Int64Array::from_iter_values(
                        rows.clone().map(|row| row * (i as i64 + 1)),
                    )),
                    _ => Arc::new(StringArray::from_iter_values(
                        rows.clone().map(|row| format!("{:x}", row * i as i64)),
                    )),
                }
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        writer.write(&batch).unwrap();
    }
    writer.close().unwrap();
    Bytes::from(buffer)
}

/// The non-data bytes at the end of `file`, as Iceberg's manifests give them, when they are few
/// enough to read with the footer: see `DataFile::parquet_index_hint`.
fn index_hint(file: &Bytes) -> Option<usize> {
    let metadata = datafusion::parquet::file::metadata::ParquetMetaDataReader::new()
        .parse_and_finish(file)
        .unwrap();
    let chunks: u64 = (metadata.row_groups().iter())
        .flat_map(|group| group.columns())
        .map(|column| column.compressed_size() as u64)
        .sum();
    let remainder = file.len() as u64 - chunks;
    (8..=object_store::OBJECT_STORE_COALESCE_DEFAULT)
        .contains(&remainder)
        .then_some(remainder as usize)
}

/// A query of a run.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    /// Columns `c0` and `c1`, no filter.
    Narrow,
    /// Columns `c0` and `c1` of a range of `c0` within one row group: the page index prunes.
    Range,
    /// Columns `c0` and `c1` of one value of `c0`: the Bloom filters prune.
    Point,
    /// Every column, no filter.
    Full,
    /// Every other column of the range of `Range`.
    RangeHalf,
    /// Every fifth column of the range of `Range`.
    RangeFifth,
    /// Columns `c0` and `c1` of 4 rows of `c0` in every row group of every file: no row group
    /// is pruned, and the page index of every row group is read.
    Scatter,
    /// Every other column of `Scatter`.
    ScatterHalf,
    /// Every fifth column of `Scatter`.
    ScatterFifth,
}

impl Case {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "narrow" => Some(Self::Narrow),
            "range" => Some(Self::Range),
            "point" => Some(Self::Point),
            "full" => Some(Self::Full),
            "range-half" => Some(Self::RangeHalf),
            "range-fifth" => Some(Self::RangeFifth),
            "scatter" => Some(Self::Scatter),
            "scatter-half" => Some(Self::ScatterHalf),
            "scatter-fifth" => Some(Self::ScatterFifth),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Narrow => "narrow",
            Self::Range => "range",
            Self::Point => "point",
            Self::Full => "full",
            Self::RangeHalf => "range-half",
            Self::RangeFifth => "range-fifth",
            Self::Scatter => "scatter",
            Self::ScatterHalf => "scatter-half",
            Self::ScatterFifth => "scatter-fifth",
        }
    }

    fn projection(self, columns: usize) -> Vec<usize> {
        match self {
            Self::Full => (0..columns).collect(),
            Self::RangeHalf | Self::ScatterHalf => (0..columns).step_by(2).collect(),
            Self::RangeFifth | Self::ScatterFifth => (0..columns).step_by(5).collect(),
            _ => vec![0, 1],
        }
    }

    fn predicate(self, schema: &SchemaRef, shape: Shape) -> Option<Arc<dyn PhysicalExpr>> {
        let c0 = || col("c0", schema).unwrap();
        // The middle of the 11th row group of the 2nd file, or the last of either.
        let (file, group) = (shape.files.min(2) - 1, shape.row_groups.min(11) - 1);
        let start = ((file * shape.row_groups + group) * shape.rows + shape.rows / 2) as i64;
        match self {
            Self::Narrow | Self::Full => None,
            Self::Range | Self::RangeHalf | Self::RangeFifth => Some(Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(c0(), Operator::GtEq, lit(start))),
                Operator::And,
                Arc::new(BinaryExpr::new(c0(), Operator::Lt, lit(start + 16))),
            ))),
            Self::Point => Some(Arc::new(BinaryExpr::new(c0(), Operator::Eq, lit(start)))),
            Self::Scatter | Self::ScatterHalf | Self::ScatterFifth => {
                let groups = shape.files * shape.row_groups;
                (0..groups)
                    .map(|group| {
                        let start = (group * shape.rows + shape.rows / 2) as i64;
                        Arc::new(BinaryExpr::new(
                            Arc::new(BinaryExpr::new(c0(), Operator::GtEq, lit(start))),
                            Operator::And,
                            Arc::new(BinaryExpr::new(c0(), Operator::Lt, lit(start + 4))),
                        )) as Arc<dyn PhysicalExpr>
                    })
                    .reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::Or, b)))
            }
        }
    }
}

/// The files of a run and the caches its scans read them through.
struct Table {
    shape: Shape,
    schema: SchemaRef,
    objects: Arc<InMemory>,
    files: Vec<(Path, u64, Option<usize>)>,
}

struct Caches {
    ctx: SessionContext,
    block_cache: Arc<BlockCache>,
    store: Arc<dyn ObjectStore>,
    metadata_cache: Arc<FileMetadataCache>,
    counters: Arc<ObjectStoreCounters>,
    _dir: tempfile::TempDir,
}

impl Table {
    async fn new(shape: Shape, files: usize) -> Self {
        let objects = Arc::new(InMemory::new());
        let mut paths = vec![];
        // Files written once are kept for later runs in `WIDE_DATA`, if set.
        let data = std::env::var("WIDE_DATA")
            .ok()
            .map(std::path::PathBuf::from);
        for file in 0..files {
            let pages = match shape.page_rows {
                16 => String::new(),
                rows => format!("-p{rows}"),
            };
            let name = format!(
                "{}-{}-{}{pages}-{file}.parquet",
                shape.columns, shape.row_groups, shape.rows
            );
            let kept = data.as_ref().map(|dir| dir.join(name));
            let bytes = match kept.as_ref().and_then(|path| std::fs::read(path).ok()) {
                Some(bytes) => Bytes::from(bytes),
                None => {
                    let bytes = parquet_file(shape, file);
                    if let Some(path) = &kept {
                        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                        std::fs::write(path, &bytes).unwrap();
                    }
                    bytes
                }
            };
            let path = Path::from(format!("t/{file}.parquet"));
            let hint = index_hint(&bytes);
            let size = bytes.len() as u64;
            objects.put(&path, PutPayload::from(bytes)).await.unwrap();
            paths.push((path, size, hint));
        }
        Self {
            shape,
            schema: schema(shape.columns),
            objects,
            files: paths,
        }
    }

    /// Empty caches over the table's store, whose requests wait `latency` and read
    /// `bytes_per_second`.
    fn caches(&self, latency: Duration, bytes_per_second: f64) -> Caches {
        let throttled = ThrottledStore::new(
            Arc::clone(&self.objects) as Arc<dyn ObjectStore>,
            ThrottleConfig {
                wait_get_per_call: latency,
                wait_get_per_byte: Duration::from_secs_f64(1.0 / bytes_per_second),
                ..Default::default()
            },
        );
        let counters = Arc::new(ObjectStoreCounters::default());
        let counted = Arc::new(CountingObjectStore::new(
            Arc::new(throttled),
            Arc::clone(&counters),
        ));
        let dir = tempfile::tempdir().unwrap();
        let config = BlockCacheConfig {
            disk: BlockCacheDiskConfig {
                path: Some(dir.path().display().to_string()),
                size: 8 << 30,
                ..Default::default()
            },
            ..Default::default()
        };
        let block_cache = Arc::new(BlockCache::try_new(&config, None, Handle::current()).unwrap());
        let url = url::Url::parse("s3://bucket").unwrap();
        let store: Arc<dyn ObjectStore> = block_cache.serve(counted, &url);
        let runtime = RuntimeEnvBuilder::new()
            .with_cache_manager(CacheManagerConfig::default().with_metadata_cache_limit(8 << 30))
            .build_arc()
            .unwrap();
        let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
        ctx.register_object_store(&url, Arc::clone(&store));
        let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
        Caches {
            ctx,
            block_cache,
            store,
            metadata_cache,
            counters,
            _dir: dir,
        }
    }

    /// Plans and runs `case` as an Iceberg scan of the table does with Lakeserve's default
    /// Parquet options: its rows and their checksum.
    async fn scan(&self, caches: &Caches, case: Case) -> (usize, u64) {
        let predicate = case.predicate(&self.schema, self.shape);
        let mut options = TableParquetOptions::default();
        options.global.metadata_size_hint = Some(65536);
        options.global.enable_page_index = true;
        options.global.bloom_filter_on_read = true;
        options.global.pushdown_filters = false;
        options.global.adaptive_row_filters = true;
        let groups = self
            .files
            .iter()
            .map(|(path, size, hint)| {
                let mut file = PartitionedFile::new(path.to_string(), *size);
                // Iceberg gives a scan with filters the non-data bytes when they are few.
                if predicate.is_some() {
                    file.metadata_size_hint = *hint;
                }
                FileGroup::new(vec![file])
            })
            .collect::<Vec<_>>();
        let groups = plan_parquet_files(
            groups,
            &caches.store,
            &caches.metadata_cache,
            options.global.metadata_size_hint,
            ConfigNonZeroUsize::try_new(32).unwrap(),
            ParquetPlanning {
                field_id_schema: Some(Arc::clone(&self.schema)),
                index_hints: IndexHints::Read,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let factory = parquet_reader_factory(
            &caches.block_cache,
            Arc::clone(&caches.store),
            Arc::clone(&caches.metadata_cache),
            None,
            None,
            true,
        );
        let mut source = ParquetSource::new(Arc::clone(&self.schema))
            .with_table_parquet_options(options)
            .with_parquet_file_reader_factory(factory);
        if let Some(predicate) = predicate {
            source = source.with_predicate(predicate);
        }
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("s3://bucket").unwrap(),
            Arc::new(source),
        )
        .with_file_groups(groups)
        .with_projection_indices(Some(case.projection(self.shape.columns)))
        .unwrap()
        .build();
        let batches = collect(
            DataSourceExec::from_data_source(config),
            caches.ctx.task_ctx(),
        )
        .await
        .unwrap();
        let rows = batches.iter().map(RecordBatch::num_rows).sum();
        (rows, checksum(&batches))
    }

    /// The bytes of the table's metadata that `caches` hold.
    fn cache_bytes(&self, caches: &Caches) -> usize {
        self.files
            .iter()
            .filter_map(|(path, _, _)| caches.metadata_cache.get(path))
            .map(|entry| entry.file_metadata.memory_size())
            .sum()
    }
}

/// A checksum of the values of `batches` that their order does not change.
fn checksum(batches: &[RecordBatch]) -> u64 {
    let mut sum = 0u64;
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut hasher = std::hash::DefaultHasher::new();
            for (index, column) in batch.columns().iter().enumerate() {
                hasher.write_usize(index);
                if column.is_null(row) {
                    hasher.write_u8(0);
                } else if let Some(values) = column.as_primitive_opt::<Int64Type>() {
                    hasher.write_i64(values.value(row));
                } else {
                    hasher.write(column.as_string::<i32>().value(row).as_bytes());
                }
            }
            sum = sum.wrapping_add(hasher.finish());
        }
    }
    sum
}

/// The CPU time of the process.
fn cpu_time() -> Duration {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: `getrusage` fills `usage`.
    let usage = unsafe {
        libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr());
        usage.assume_init()
    };
    let time = |t: libc::timeval| {
        Duration::from_secs(t.tv_sec as u64) + Duration::from_micros(t.tv_usec as u64)
    };
    time(usage.ru_utime) + time(usage.ru_stime)
}

async fn measure(table: &Table, caches: &Caches, case: Case, state: &str) {
    let (gets, get_bytes) = {
        let snapshot = caches.counters.snapshot();
        (snapshot.get_requests, snapshot.get_bytes)
    };
    let (allocations, allocated) = (
        ALLOCATIONS.load(Ordering::Relaxed),
        ALLOCATED.load(Ordering::Relaxed),
    );
    let (cpu, start) = (cpu_time(), Instant::now());
    let (rows, checksum) = table.scan(caches, case).await;
    let wall = start.elapsed();
    let cpu = cpu_time() - cpu;
    // The checksum's own work is done once the counts are read.
    let (allocations, allocated) = (
        ALLOCATIONS.load(Ordering::Relaxed) - allocations,
        ALLOCATED.load(Ordering::Relaxed) - allocated,
    );
    let snapshot = caches.counters.snapshot();
    println!(
        "wide\t{}\t{}\t{state}\t{:.3}\t{:.3}\t{allocations}\t{allocated}\t{}\t{}\t{}\t{rows}\t{checksum:016x}",
        table.shape.columns,
        case.name(),
        wall.as_secs_f64() * 1e3,
        cpu.as_secs_f64() * 1e3,
        snapshot.get_requests - gets,
        snapshot.get_bytes - get_bytes,
        table.cache_bytes(caches),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a benchmark"]
async fn wide_footers() {
    let row_groups = env("WIDE_ROW_GROUPS", 48);
    let rows = env("WIDE_ROWS", 128);
    let files = env("WIDE_FILES", 4);
    let page_rows = env("WIDE_PAGE_ROWS", 16);
    let runs = env("WIDE_RUNS", 1);
    let warm = env("WIDE_WARM", 1);
    let latency = Duration::from_millis(env("WIDE_LATENCY_MS", 10));
    let bytes_per_second = env("WIDE_MB_PER_SECOND", 200.0) * 1e6;
    let cases = env_list(
        "WIDE_CASES",
        "narrow,range,point,full,range-half,range-fifth,scatter,scatter-half,scatter-fifth",
    );
    for columns in env_list("WIDE_COLUMNS", "10,100,500,1000") {
        let shape = Shape {
            columns: columns.parse().unwrap(),
            row_groups,
            rows,
            files,
            page_rows,
        };
        let table = Table::new(shape, files).await;
        for _ in 0..runs {
            for case in cases.iter().map(|name| Case::parse(name).unwrap()) {
                let caches = table.caches(latency, bytes_per_second);
                measure(&table, &caches, case, "cold").await;
                for _ in 0..warm {
                    measure(&table, &caches, case, "warm").await;
                }
            }
        }
    }
}
