//! `rewrite_data_files` of a partitioned table of large strings in a session whose memory is
//! limited: what its writers hold follows the rows they write, not the files they have open.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_common::Result as DataFusionResult;

use super::local_drop::local;
use super::tables::{Result, Tables, rows_of};

/// A pool of `limit` bytes that records the most it held.
#[derive(Debug)]
struct PeakPool {
    inner: GreedyMemoryPool,
    peak: AtomicUsize,
}

impl PeakPool {
    fn record(&self) {
        self.peak
            .fetch_max(self.inner.reserved(), Ordering::Relaxed);
    }
}

impl std::fmt::Display for PeakPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PeakPool({})", self.inner)
    }
}

impl MemoryPool for PeakPool {
    fn name(&self) -> &str {
        "PeakPool"
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.record();
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DataFusionResult<()> {
        self.inner.try_grow(reservation, additional)?;
        self.record();
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "a pool that wraps another reports the limit of the one it wraps"
    )]
    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

/// Columns of the shape of the ingest fuzz's tables: a payload of up to 50 KB and twenty more.
const COLUMNS: &str = "id BIGINT NOT NULL, v INT NOT NULL, client INT NOT NULL, seq BIGINT NOT NULL, \
    payload STRING, c1_map MAP<STRING, INT>, c2_ntz TIMESTAMP_NTZ, c3_ts TIMESTAMP, c4_int INT, \
    c5_str STRING, c6_big BIGINT, c7_struct STRUCT<x: INT, y: STRING>, c8_part4 INT, c9_flt FLOAT, \
    c10_bool BOOLEAN, c11_dec DECIMAL(18,4), c12_dbl DOUBLE, c13_bin BINARY, c14_list ARRAY<BIGINT>, \
    c15_long BIGINT, c16_pad STRING";

/// The rows `start..end`: payloads of up to 24 characters for two fifths of them, of up to 1,000
/// for a quarter, and of 1,000 to 50,000 for a sixth, as the fuzz sends them.
fn insert(start: u64, end: u64) -> String {
    let unit = "ab\"c\\\\d e\tf/z ";
    format!(
        "INSERT INTO t SELECT id, 1, 0, id, CASE \
           WHEN h % 100 < 40 THEN substr(concat(CAST(id AS STRING), ':'), 1, h % 25) \
           WHEN h % 100 < 68 THEN substr(concat(CAST(id AS STRING), ':', repeat('{unit}', 80)), 1, 24 + h % 977) \
           WHEN h % 100 < 83 THEN substr(concat(CAST(id AS STRING), ':', repeat('{unit}', 20)), 1, h % 200) \
           ELSE substr(concat(CAST(id AS STRING), ':', repeat('{unit}', 4000)), 1, 1000 + h % 49001) END, \
         map('k', CAST(id AS INT)), TIMESTAMP_NTZ '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 00:00:00', \
         CAST(id AS INT), CAST(id AS STRING), id, named_struct('x', CAST(id AS INT), 'y', CAST(id AS STRING)), \
         CAST(id % 4 AS INT), CAST(id AS FLOAT), id % 2 = 0, CAST(id AS DECIMAL(18,4)), CAST(id AS DOUBLE), \
         CAST(CAST(id AS STRING) AS BINARY), array(id, id), id, lpad(CAST(id AS STRING), 48, '0') \
         FROM (SELECT id, (id * 2654435761) % 4294967296 AS h FROM range({start}, {end}))"
    )
}

/// What tells the rows of `t` apart.
const CONTENT: &str = "SELECT count(*), count(DISTINCT id), sum(length(payload)), sum(c4_int), \
    sum(size(c14_list)) FROM t";

/// `tables` with its session's queries in a pool of `limit` bytes.
fn limited(tables: Tables, limit: usize) -> Result<(Tables, Arc<PeakPool>)> {
    let pool = Arc::new(PeakPool {
        inner: GreedyMemoryPool::new(limit),
        peak: AtomicUsize::new(0),
    });
    let runtime = RuntimeEnvBuilder::from_runtime_env(tables.session.runtime_env().as_ref())
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let state = SessionStateBuilder::new_from_existing(tables.session.state())
        .with_runtime_env(runtime)
        .build();
    let Tables {
        dir, catalog, pins, ..
    } = tables;
    Ok((
        Tables {
            session: SessionContext::new_with_state(state),
            dir,
            catalog,
            pins,
        },
        pool,
    ))
}

#[tokio::test]
async fn a_rewrite_of_many_partitions_of_large_strings_fits_a_small_pool() -> Result<()> {
    let tables = local().await?;
    tables
        .sql(&format!(
            "CREATE TABLE t ({COLUMNS}) USING iceberg PARTITIONED BY (bucket(16, id)) \
             TBLPROPERTIES ('format-version' = '2')"
        ))
        .await?;
    // Small appends, as ingest commits them: each leaves a file in every bucket.
    for start in (0..6_000).step_by(750) {
        tables.sql(&insert(start, start + 750)).await?;
    }
    let before = rows_of(&tables.sql(CONTENT).await?)?;
    let (tables, pool) = limited(tables, 96 << 20)?;
    let rows = rows_of(
        &tables
            .sql(
                "CALL spark_catalog.system.rewrite_data_files(table => 't', \
                 options => map('min-input-files', '2', 'target-file-size-bytes', '536870912'))",
            )
            .await?,
    )?;
    assert!(
        rows.len() == 1 && rows[0].starts_with("128|16|"),
        "{rows:?}"
    );
    eprintln!(
        "peak reserved by the rewrite: {} MiB",
        pool.peak.load(Ordering::Relaxed) >> 20
    );
    assert_eq!(rows_of(&tables.sql(CONTENT).await?)?, before);
    Ok(())
}

#[tokio::test]
async fn a_sort_rewrite_of_large_strings_spills_in_a_small_pool() -> Result<()> {
    let tables = local().await?;
    tables
        .sql(&format!(
            "CREATE TABLE t ({COLUMNS}) USING iceberg TBLPROPERTIES ('format-version' = '2')"
        ))
        .await?;
    for start in (0..24_000).step_by(3_000) {
        tables.sql(&insert(start, start + 3_000)).await?;
    }
    let before = rows_of(&tables.sql(CONTENT).await?)?;
    let (tables, pool) = limited(tables, 64 << 20)?;
    let rows = rows_of(
        &tables
            .sql(
                "CALL spark_catalog.system.rewrite_data_files(table => 't', strategy => 'sort', \
                 sort_order => 'id DESC NULLS LAST', options => map('rewrite-all', 'true'))",
            )
            .await?,
    )?;
    eprintln!(
        "peak reserved by the sort rewrite: {} MiB",
        pool.peak.load(Ordering::Relaxed) >> 20
    );
    assert!(rows.len() == 1 && rows[0].starts_with("8|"), "{rows:?}");
    assert_eq!(rows_of(&tables.sql(CONTENT).await?)?, before);
    Ok(())
}

#[tokio::test]
async fn a_rewrite_that_runs_out_of_memory_returns_all_it_reserved() -> Result<()> {
    let tables = local().await?;
    tables
        .sql(&format!(
            "CREATE TABLE t ({COLUMNS}) USING iceberg TBLPROPERTIES ('format-version' = '2')"
        ))
        .await?;
    for start in (0..12_000).step_by(3_000) {
        tables.sql(&insert(start, start + 3_000)).await?;
    }
    let before = rows_of(&tables.sql(CONTENT).await?)?;
    let (tables, pool) = limited(tables, 4 << 20)?;
    let failed = tables
        .sql(
            "CALL spark_catalog.system.rewrite_data_files(table => 't', strategy => 'sort', \
             sort_order => 'id DESC NULLS LAST', options => map('rewrite-all', 'true'))",
        )
        .await;
    assert!(failed.is_err(), "the rewrite fit 4 MiB");
    assert_eq!(pool.inner.reserved(), 0);
    assert_eq!(rows_of(&tables.sql(CONTENT).await?)?, before);
    assert_eq!(pool.inner.reserved(), 0);
    Ok(())
}
