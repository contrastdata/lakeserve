//! An ingest load generator: seeded agent-trace rows sent to Lakeserve's `/v1/ingest` or
//! `/v1/query` (`INSERT`), or to ClickHouse's HTTP insert, in closed loop, open loop or a
//! seeded fuzzed mix, with acknowledgement latency, visibility lag and the sums of every
//! acknowledged row for the correctness check.

pub mod data;
pub mod target;

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hdrhistogram::Histogram;

use self::data::{Corpus, Rng, SpanGen, Sums, Width, mix, ndjson_row, sql_row};
use self::target::{Conn, SendOutcome, Target, TargetKind};

#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum)]
pub enum WidthArg {
    Wide,
    Narrow,
    /// Each row wide or narrow, half and half.
    Mixed,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum)]
pub enum Mode {
    /// Each client sends its next request when the previous one is answered.
    Closed,
    /// Requests are due at a fixed rate (`--rates`, rows per second, one step each), served by
    /// `--clients` connections; latency counts from when a request was due.
    Open,
    /// A seeded random mix: batch sizes 1 to 5,000, random widths, bursts, idle gaps, and
    /// clients joining and leaving.
    Fuzz,
}

#[derive(clap::Args)]
pub struct IngestArgs {
    #[arg(long, value_enum)]
    target: TargetKind,
    /// `http://127.0.0.1:15080` for Lakeserve, `http://127.0.0.1:8123` for ClickHouse.
    #[arg(long)]
    url: String,
    #[arg(long, default_value = "spans")]
    table: String,
    /// `wait=published` for Lakeserve ingest; `wait_for_async_insert=1` for ClickHouse.
    #[arg(long)]
    wait: bool,
    #[arg(long, value_enum, default_value = "wide")]
    width: WidthArg,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Index of the first row; continue a table with the `next_index` of the previous run.
    #[arg(long, default_value_t = 0)]
    row_offset: u64,
    /// Simulated time of row 0 in seconds since the epoch. Default: now minus
    /// `row_offset / density`.
    #[arg(long)]
    t0: Option<f64>,
    /// Rows per simulated second.
    #[arg(long, default_value_t = 2000.0)]
    density: f64,
    #[arg(long, default_value_t = 1)]
    clients: usize,
    /// Rows per request (closed and open modes).
    #[arg(long, default_value_t = 100)]
    batch: usize,
    #[arg(long, value_enum, default_value = "closed")]
    mode: Mode,
    /// Open loop: offered rates in rows per second, one step each.
    #[arg(long, value_delimiter = ',')]
    rates: Vec<f64>,
    /// Seconds per step (closed and fuzz: the whole measured run).
    #[arg(long, default_value_t = 30.0)]
    duration: f64,
    /// Stop once this many rows were taken from the row counter (closed and open modes).
    #[arg(long)]
    total_rows: Option<u64>,
    /// Seconds of load before measuring; its rows count for the correctness sums.
    #[arg(long, default_value_t = 0.0)]
    warmup: f64,
    /// A batch whose body would pass this many bytes is sent as several requests.
    #[arg(long, default_value_t = 15 << 20)]
    max_body_bytes: usize,
    #[arg(long, default_value_t = 120.0)]
    timeout: f64,
    /// Send a one-row probe this often and time until a query sees it; 0 for none.
    #[arg(long, default_value_t = 0)]
    probe_interval_ms: u64,
    #[arg(long, default_value_t = 20)]
    probe_poll_ms: u64,
    /// Open loop: stop the ramp after a step with this P99 (ms), from due time.
    #[arg(long, default_value_t = 10_000.0)]
    stop_p99_ms: f64,
    /// Open loop: stop the ramp after a step whose failed share of requests passes this.
    #[arg(long, default_value_t = 0.01)]
    stop_error_share: f64,
    /// Open loop: end a step when this many seconds of requests wait for a connection.
    #[arg(long, default_value_t = 10.0)]
    max_backlog_seconds: f64,
    /// Retries of a request refused with a retry delay (429, Lakeserve 503 with a delay).
    #[arg(long, default_value_t = 50)]
    max_retries: u32,
    /// Fuzz: most clients at once.
    #[arg(long, default_value_t = 64)]
    fuzz_max_clients: usize,
    /// Fuzz: largest batch.
    #[arg(long, default_value_t = 5000)]
    fuzz_max_batch: u64,
    /// Seconds between time-series lines (closed and fuzz modes); 0 for none.
    #[arg(long, default_value_t = 60.0)]
    report_every: f64,
    #[arg(long, default_value_t = 64 << 20)]
    corpus_bytes: usize,
    /// JSON lines are appended here.
    #[arg(long)]
    out: PathBuf,
    #[arg(long, default_value = "")]
    label: String,
}

struct Chunk {
    body: bytes::Bytes,
    sums: Sums,
}

/// Builds the requests for rows `first..first + rows`.
fn build_batch(
    generator: &SpanGen,
    kind: TargetKind,
    table: &str,
    first: u64,
    rows: u64,
    width: WidthArg,
    max_body: usize,
) -> Vec<Chunk> {
    let mut chunks = Vec::new();
    let mut body = Vec::with_capacity(64 * 1024);
    let mut sums = Sums::default();
    let mut row = Vec::with_capacity(4096);
    let mut scratch = Vec::with_capacity(4096);
    let insert = kind == TargetKind::LsInsert;
    let head = format!(
        "{{\"sql\":\"INSERT INTO {table} ({}) VALUES ",
        data::COLUMNS
    );
    let tail = b"\"}";
    for index in first..first + rows {
        let row_width = match width {
            WidthArg::Wide => Width::Wide,
            WidthArg::Narrow => Width::Narrow,
            WidthArg::Mixed => {
                if mix(index ^ 0x77).is_multiple_of(2) {
                    Width::Wide
                } else {
                    Width::Narrow
                }
            }
        };
        let span = generator.span(index, row_width);
        row.clear();
        let ndjson_len = if insert {
            scratch.clear();
            ndjson_row(&mut scratch, &span);
            sql_row(&mut row, &span);
            scratch.len()
        } else {
            ndjson_row(&mut row, &span);
            row.len()
        };
        let extra = if insert {
            head.len() + tail.len() + 1
        } else {
            0
        };
        if sums.rows > 0 && body.len() + row.len() + extra > max_body {
            if insert {
                body.extend_from_slice(tail);
            }
            chunks.push(Chunk {
                body: bytes::Bytes::from(std::mem::take(&mut body)),
                sums: std::mem::take(&mut sums),
            });
        }
        if insert {
            if body.is_empty() {
                body.extend_from_slice(head.as_bytes());
            } else {
                body.push(b',');
            }
        }
        body.extend_from_slice(&row);
        sums.count(&span, ndjson_len);
    }
    if sums.rows > 0 {
        if insert {
            body.extend_from_slice(tail);
        }
        chunks.push(Chunk {
            body: bytes::Bytes::from(body),
            sums,
        });
    }
    chunks
}

fn probe_chunk(
    generator: &SpanGen,
    kind: TargetKind,
    table: &str,
    run: u64,
    k: u64,
) -> (Chunk, String) {
    let span = generator.probe(run, k);
    let mut ndjson = Vec::new();
    ndjson_row(&mut ndjson, &span);
    let mut sums = Sums::default();
    sums.count(&span, ndjson.len());
    let body = if kind == TargetKind::LsInsert {
        let mut body = format!(
            "{{\"sql\":\"INSERT INTO {table} ({}) VALUES ",
            data::COLUMNS
        )
        .into_bytes();
        sql_row(&mut body, &span);
        body.extend_from_slice(b"\"}");
        body
    } else {
        ndjson
    };
    (
        Chunk {
            body: bytes::Bytes::from(body),
            sums,
        },
        span.span_id,
    )
}

/// CPU seconds this process has used (user and system), from /proc/self/stat.
fn own_cpu_seconds() -> f64 {
    let Ok(stat) = std::fs::read_to_string("/proc/self/stat") else {
        return 0.0;
    };
    let fields: Vec<&str> = stat
        .rsplit(')')
        .next()
        .unwrap_or_default()
        .split_whitespace()
        .collect();
    let ticks = |i: usize| {
        fields
            .get(i)
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
    };
    (ticks(11) + ticks(12)) / 100.0
}

fn histogram() -> Histogram<u64> {
    // Microseconds, up to one hour.
    #[expect(clippy::unwrap_used)]
    Histogram::<u64>::new_with_bounds(1, 3_600_000_000, 3).unwrap()
}

/// What happened in one measured interval.
struct Stats {
    started: Instant,
    cpu_at_start: f64,
    requests: u64,
    accepted_unpublished: u64,
    rows: u64,
    ndjson_bytes: u64,
    body_bytes: u64,
    retries: u64,
    failed_requests: u64,
    failed_rows: u64,
    unknown_requests: u64,
    errors: BTreeMap<String, u64>,
    first_errors: Vec<String>,
    latency: Histogram<u64>,
    lag: Histogram<u64>,
    probe_timeouts: u64,
    probe_errors: u64,
}

impl Stats {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            cpu_at_start: own_cpu_seconds(),
            requests: 0,
            accepted_unpublished: 0,
            rows: 0,
            ndjson_bytes: 0,
            body_bytes: 0,
            retries: 0,
            failed_requests: 0,
            failed_rows: 0,
            unknown_requests: 0,
            errors: BTreeMap::new(),
            first_errors: Vec::new(),
            latency: histogram(),
            lag: histogram(),
            probe_timeouts: 0,
            probe_errors: 0,
        }
    }

    fn rows_per_s(&self) -> f64 {
        self.rows as f64 / self.started.elapsed().as_secs_f64().max(1e-9)
    }

    fn error(&mut self, key: String, message: &str) {
        *self.errors.entry(key).or_default() += 1;
        if self.first_errors.len() < 5 {
            self.first_errors.push(message.to_string());
        }
    }

    fn line(&self, label: &str, kind: &str, extra: &str) -> String {
        let seconds = self.started.elapsed().as_secs_f64();
        let ms = |h: &Histogram<u64>, q: f64| {
            if h.is_empty() {
                -1.0
            } else {
                h.value_at_quantile(q) as f64 / 1000.0
            }
        };
        let max = |h: &Histogram<u64>| {
            if h.is_empty() {
                -1.0
            } else {
                h.max() as f64 / 1000.0
            }
        };
        let errors = serde_json::to_string(&self.errors).unwrap_or_default();
        let first = serde_json::to_string(&self.first_errors).unwrap_or_default();
        format!(
            "{{\"type\":\"{kind}\",\"label\":{label},{extra}\"seconds\":{seconds:.3},\"gen_cores\":{:.3},\"requests\":{},\"accepted_unpublished\":{},\"rows\":{},\"rows_per_s\":{:.1},\"ndjson_mb_per_s\":{:.3},\"body_mb_per_s\":{:.3},\"ndjson_bytes\":{},\"retries\":{},\"failed_requests\":{},\"failed_rows\":{},\"unknown_requests\":{},\"errors\":{errors},\"first_errors\":{first},\"lat_p50_ms\":{:.2},\"lat_p90_ms\":{:.2},\"lat_p99_ms\":{:.2},\"lat_p999_ms\":{:.2},\"lat_max_ms\":{:.2},\"lat_n\":{},\"lag_n\":{},\"lag_p50_ms\":{:.1},\"lag_p99_ms\":{:.1},\"lag_max_ms\":{:.1},\"probe_timeouts\":{},\"probe_errors\":{}}}",
            (own_cpu_seconds() - self.cpu_at_start) / seconds,
            self.requests,
            self.accepted_unpublished,
            self.rows,
            self.rows as f64 / seconds,
            self.ndjson_bytes as f64 / seconds / 1e6,
            self.body_bytes as f64 / seconds / 1e6,
            self.ndjson_bytes,
            self.retries,
            self.failed_requests,
            self.failed_rows,
            self.unknown_requests,
            ms(&self.latency, 0.5),
            ms(&self.latency, 0.9),
            ms(&self.latency, 0.99),
            ms(&self.latency, 0.999),
            max(&self.latency),
            self.latency.len(),
            self.lag.len(),
            ms(&self.lag, 0.5),
            ms(&self.lag, 0.99),
            max(&self.lag),
            self.probe_timeouts,
            self.probe_errors,
        )
    }
}

struct Shared {
    args: IngestArgs,
    generator: SpanGen,
    target: Target,
    next_index: AtomicU64,
    end_index: u64,
    stop: AtomicBool,
    stats: Mutex<Stats>,
    window: Mutex<Stats>,
    total: Mutex<Stats>,
    acked: Mutex<Sums>,
    unknown: Mutex<Sums>,
    measuring: AtomicBool,
    fuzz_target_clients: AtomicUsize,
    fuzz_burst: AtomicBool,
}

impl Shared {
    fn record<F: Fn(&mut Stats)>(&self, f: F) {
        if self.measuring.load(Ordering::Relaxed) {
            if let Ok(mut s) = self.stats.lock() {
                f(&mut s);
            }
            if let Ok(mut s) = self.window.lock() {
                f(&mut s);
            }
        }
        if let Ok(mut s) = self.total.lock() {
            f(&mut s);
        }
    }

    /// Sends one chunk with retries; returns whether it was acknowledged.
    async fn send_chunk(&self, client: &Conn, chunk: &Chunk) -> bool {
        let mut attempts = 0;
        loop {
            match self.target.send(client, chunk.body.clone()).await {
                SendOutcome::Ack { published } => {
                    if let Ok(mut a) = self.acked.lock() {
                        a.add(&chunk.sums);
                    }
                    let (rows, nd, body) = (
                        chunk.sums.rows,
                        chunk.sums.ndjson_bytes,
                        chunk.body.len() as u64,
                    );
                    self.record(|s| {
                        s.requests += 1;
                        s.rows += rows;
                        s.ndjson_bytes += nd;
                        s.body_bytes += body;
                        s.retries += attempts;
                        if !published {
                            s.accepted_unpublished += 1;
                        }
                    });
                    return true;
                }
                SendOutcome::Retry {
                    status,
                    after,
                    message,
                } if attempts < u64::from(self.args.max_retries) => {
                    attempts += 1;
                    let key = format!("retry:{status}");
                    self.record(|s| {
                        *s.errors.entry(key.clone()).or_default() += 1;
                        if s.first_errors.len() < 5 {
                            s.first_errors.push(message.clone());
                        }
                    });
                    tokio::time::sleep(after).await;
                }
                SendOutcome::Retry {
                    status, message, ..
                }
                | SendOutcome::Rejected { status, message } => {
                    let rows = chunk.sums.rows;
                    let key = format!("failed:{status}");
                    self.record(|s| {
                        s.failed_requests += 1;
                        s.failed_rows += rows;
                        s.retries += attempts;
                        s.error(key.clone(), &message);
                    });
                    return false;
                }
                SendOutcome::Unknown { message } => {
                    if let Ok(mut u) = self.unknown.lock() {
                        u.add(&chunk.sums);
                    }
                    let rows = chunk.sums.rows;
                    self.record(|s| {
                        s.unknown_requests += 1;
                        s.failed_rows += rows;
                        s.error("unknown".to_string(), &message);
                    });
                    return false;
                }
            }
        }
    }

    /// Takes the next `rows` row indexes, fewer at the end; none once the end is reached.
    fn take_rows(&self, rows: u64) -> Option<(u64, u64)> {
        let first = self.next_index.fetch_add(rows, Ordering::Relaxed);
        if first >= self.end_index {
            return None;
        }
        Some((first, rows.min(self.end_index - first)))
    }

    /// Sends one batch; returns the time it took or None if any part failed.
    async fn send_batch(&self, client: &Conn, first: u64, rows: u64, width: WidthArg) -> bool {
        let chunks = build_batch(
            &self.generator,
            self.target.kind,
            &self.args.table,
            first,
            rows,
            width,
            self.args.max_body_bytes,
        );
        let mut ok = true;
        for chunk in &chunks {
            ok &= self.send_chunk(client, chunk).await;
        }
        ok
    }
}

async fn closed_client(shared: Arc<Shared>) -> Result<(), reqwest::Error> {
    let client = Conn::new()?;
    while !shared.stop.load(Ordering::Relaxed) {
        let Some((first, rows)) = shared.take_rows(shared.args.batch as u64) else {
            break;
        };
        let started = Instant::now();
        if shared
            .send_batch(&client, first, rows, shared.args.width)
            .await
        {
            let us = started.elapsed().as_micros().max(1) as u64;
            shared.record(|s| {
                let _ = s.latency.record(us);
            });
        }
    }
    Ok(())
}

async fn open_client(
    shared: Arc<Shared>,
    queue: Arc<tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<Instant>>>,
    taken: Arc<AtomicU64>,
) -> Result<(), reqwest::Error> {
    let client = Conn::new()?;
    loop {
        let due = {
            let mut q = queue.lock().await;
            match q.recv().await {
                Some(due) => due,
                None => break,
            }
        };
        taken.fetch_add(1, Ordering::Relaxed);
        let Some((first, rows)) = shared.take_rows(shared.args.batch as u64) else {
            continue;
        };
        if shared
            .send_batch(&client, first, rows, shared.args.width)
            .await
        {
            let us = due.elapsed().as_micros().max(1) as u64;
            shared.record(|s| {
                let _ = s.latency.record(us);
            });
        }
    }
    Ok(())
}

async fn fuzz_client(
    shared: Arc<Shared>,
    id: usize,
    generation: u64,
) -> Result<(), reqwest::Error> {
    let client = Conn::new()?;
    let mut rng = Rng::new(mix(shared.args.seed
        ^ mix(id as u64)
        ^ mix(generation << 20)));
    while !shared.stop.load(Ordering::Relaxed)
        && id < shared.fuzz_target_clients.load(Ordering::Relaxed)
    {
        let batch = rng.log_uniform(1, shared.args.fuzz_max_batch);
        let width = match rng.below(5) {
            0 | 1 => WidthArg::Narrow,
            2 | 3 => WidthArg::Wide,
            _ => WidthArg::Mixed,
        };
        let Some((first, rows)) = shared.take_rows(batch) else {
            break;
        };
        let started = Instant::now();
        if shared.send_batch(&client, first, rows, width).await {
            let us = started.elapsed().as_micros().max(1) as u64;
            shared.record(|s| {
                let _ = s.latency.record(us);
            });
        }
        if shared.fuzz_burst.load(Ordering::Relaxed) {
            continue;
        }
        let pause = match rng.below(10) {
            0..=2 => 0.0,
            3..=8 => -0.2 * rng.f64().max(1e-9).ln(),
            _ => 1.0 + 9.0 * rng.f64(),
        };
        let deadline = Instant::now() + Duration::from_secs_f64(pause);
        while Instant::now() < deadline && !shared.stop.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(50).min(deadline - Instant::now())).await;
        }
    }
    Ok(())
}

async fn prober(shared: Arc<Shared>) -> Result<(), reqwest::Error> {
    let client = Conn::new()?;
    let run = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64)
        & 0xffff_ffff;
    let interval = Duration::from_millis(shared.args.probe_interval_ms);
    let poll = Duration::from_millis(shared.args.probe_poll_ms);
    let mut k = 0u64;
    while !shared.stop.load(Ordering::Relaxed) {
        tokio::time::sleep(interval).await;
        if shared.stop.load(Ordering::Relaxed) {
            break;
        }
        k += 1;
        let (chunk, span_id) = probe_chunk(
            &shared.generator,
            shared.target.kind,
            &shared.args.table,
            run,
            k,
        );
        if !shared.send_chunk(&client, &chunk).await {
            continue;
        }
        let acked = Instant::now();
        let sql = shared.target.probe_sql(&span_id);
        loop {
            let asked = Instant::now();
            match shared.target.scalar(&client, &sql).await {
                Ok(n) if n.trim() == "1" => {
                    let us = asked.saturating_duration_since(acked).as_micros().max(1) as u64;
                    shared.record(|s| {
                        let _ = s.lag.record(us);
                    });
                    break;
                }
                Ok(_) => {}
                Err(e) => {
                    shared.record(|s| {
                        s.probe_errors += 1;
                        if s.first_errors.len() < 5 {
                            s.first_errors.push(format!("probe: {e}"));
                        }
                    });
                    break;
                }
            }
            if acked.elapsed() > Duration::from_secs(120) {
                shared.record(|s| s.probe_timeouts += 1);
                break;
            }
            tokio::time::sleep(poll).await;
        }
    }
    Ok(())
}

fn now_epoch() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

struct Output {
    file: std::fs::File,
    label: String,
}

impl Output {
    fn write(&mut self, line: &str) -> std::io::Result<()> {
        eprintln!("{line}");
        writeln!(self.file, "{line}")?;
        self.file.flush()
    }
}

fn take(stats: &Mutex<Stats>) -> Stats {
    match stats.lock() {
        Ok(mut s) => std::mem::replace(&mut *s, Stats::new()),
        Err(_) => Stats::new(),
    }
}

/// Repeats until `stop`, writing one time-series line every `report_every` seconds.
async fn report_loop(shared: Arc<Shared>, out: Arc<Mutex<Output>>, every: f64) {
    if every <= 0.0 {
        return;
    }
    let mut n = 0;
    while !shared.stop.load(Ordering::Relaxed) {
        let deadline = Instant::now() + Duration::from_secs_f64(every);
        while Instant::now() < deadline && !shared.stop.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        if shared.stop.load(Ordering::Relaxed) || !shared.measuring.load(Ordering::Relaxed) {
            continue;
        }
        n += 1;
        let stats = take(&shared.stats);
        let extra = format!(
            "\"interval\":{n},\"epoch\":{:.3},\"fuzz_clients\":{},",
            now_epoch(),
            shared.fuzz_target_clients.load(Ordering::Relaxed)
        );
        if let Ok(mut o) = out.lock() {
            let label = o.label.clone();
            let _ = o.write(&stats.line(&label, "interval", &extra));
        }
    }
}

pub async fn run(args: IngestArgs) -> Result<(), Box<dyn std::error::Error>> {
    let t0 = args
        .t0
        .unwrap_or_else(|| now_epoch() - args.row_offset as f64 / args.density);
    let generator = SpanGen {
        seed: args.seed,
        corpus: Corpus::new(args.seed, args.corpus_bytes),
        t0_us: (t0 * 1e6) as i64,
        density: args.density,
    };
    let target = Target::new(
        args.target,
        &args.url,
        &args.table,
        args.wait,
        Duration::from_secs_f64(args.timeout),
    );
    let label = serde_json::to_string(&args.label)?;
    let config = format!(
        "\"config\":{{\"target\":\"{:?}\",\"wait\":{},\"width\":\"{:?}\",\"mode\":\"{:?}\",\"clients\":{},\"batch\":{},\"seed\":{},\"row_offset\":{},\"t0\":{t0:.3},\"density\":{},\"max_body_bytes\":{},\"probe_interval_ms\":{}}},",
        args.target,
        args.wait,
        args.width,
        args.mode,
        args.clients,
        args.batch,
        args.seed,
        args.row_offset,
        args.density,
        args.max_body_bytes,
        args.probe_interval_ms
    );
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&args.out)?;
    let out = Arc::new(Mutex::new(Output {
        file,
        label: label.clone(),
    }));
    let end_index = args.total_rows.map_or(u64::MAX, |n| args.row_offset + n);
    let mode = args.mode;
    let shared = Arc::new(Shared {
        next_index: AtomicU64::new(args.row_offset),
        end_index,
        stop: AtomicBool::new(false),
        stats: Mutex::new(Stats::new()),
        window: Mutex::new(Stats::new()),
        total: Mutex::new(Stats::new()),
        acked: Mutex::new(Sums::default()),
        unknown: Mutex::new(Sums::default()),
        measuring: AtomicBool::new(args.warmup <= 0.0),
        fuzz_target_clients: AtomicUsize::new(0),
        fuzz_burst: AtomicBool::new(false),
        generator,
        target,
        args,
    });
    let started_epoch = now_epoch();
    {
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            if let Ok(mut term) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                term.recv().await;
                eprintln!("SIGTERM: finishing");
                shared.stop.store(true, Ordering::Relaxed);
            }
        });
    }
    let probe =
        (shared.args.probe_interval_ms > 0).then(|| tokio::spawn(prober(Arc::clone(&shared))));
    match mode {
        Mode::Closed => {
            let reporter = tokio::spawn(report_loop(
                Arc::clone(&shared),
                Arc::clone(&out),
                shared.args.report_every,
            ));
            let workers: Vec<_> = (0..shared.args.clients)
                .map(|_| tokio::spawn(closed_client(Arc::clone(&shared))))
                .collect();
            if shared.args.warmup > 0.0 {
                tokio::time::sleep(Duration::from_secs_f64(shared.args.warmup)).await;
                let _ = take(&shared.stats);
                let _ = take(&shared.window);
                shared.measuring.store(true, Ordering::Relaxed);
            }
            let deadline = Instant::now() + Duration::from_secs_f64(shared.args.duration);
            while Instant::now() < deadline && !workers.iter().all(|w| w.is_finished()) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            shared.measuring.store(false, Ordering::Relaxed);
            let stats = take(&shared.window);
            let extra = format!("{config}\"step\":0,");
            if let Ok(mut o) = out.lock() {
                o.write(&stats.line(&label, "step", &extra))?;
            }
            shared.stop.store(true, Ordering::Relaxed);
            for w in workers {
                let _ = w.await;
            }
            let _ = reporter.await;
        }
        Mode::Open => {
            let rates = shared.args.rates.clone();
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Instant>();
            let queue = Arc::new(tokio::sync::Mutex::new(rx));
            let taken = Arc::new(AtomicU64::new(0));
            let workers: Vec<_> = (0..shared.args.clients)
                .map(|_| {
                    tokio::spawn(open_client(
                        Arc::clone(&shared),
                        Arc::clone(&queue),
                        Arc::clone(&taken),
                    ))
                })
                .collect();
            let mut queued = 0u64;
            let batch = shared.args.batch as f64;
            let mut warm = shared.args.warmup > 0.0;
            let mut steps: Vec<(Option<f64>, f64)> = Vec::new();
            if warm {
                steps.push((None, shared.args.warmup));
            }
            for r in &rates {
                steps.push((Some(*r), shared.args.duration));
            }
            let mut ticker = tokio::time::interval(Duration::from_millis(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
            for (step_no, (rate, seconds)) in steps.into_iter().enumerate() {
                let rate_v = rate.unwrap_or(rates.first().copied().unwrap_or(1000.0));
                let per_request = batch / rate_v;
                let total = (seconds / per_request).round() as u64;
                let start = Instant::now();
                let mut sent = 0u64;
                let mut overloaded = false;
                if !warm {
                    let _ = take(&shared.window);
                    shared.measuring.store(true, Ordering::Relaxed);
                }
                while sent < total
                    && shared.next_index.load(Ordering::Relaxed) < end_index
                    && !shared.stop.load(Ordering::Relaxed)
                {
                    ticker.tick().await;
                    let due_now = ((start.elapsed().as_secs_f64() / per_request).floor() as u64
                        + 1)
                    .min(total);
                    while sent < due_now {
                        let _ = tx.send(start + Duration::from_secs_f64(sent as f64 * per_request));
                        sent += 1;
                        queued += 1;
                    }
                    let backlog = queued.saturating_sub(taken.load(Ordering::Relaxed));
                    if backlog as f64 * per_request > shared.args.max_backlog_seconds {
                        overloaded = true;
                        break;
                    }
                }
                if warm {
                    warm = false;
                    continue;
                }
                let stats = take(&shared.window);
                let backlog = queued.saturating_sub(taken.load(Ordering::Relaxed));
                let extra = format!(
                    "{config}\"step\":{step_no},\"offered_rows_per_s\":{rate_v},\"due_requests\":{total},\"queued_requests\":{sent},\"overloaded\":{overloaded},\"backlog_at_end\":{backlog},"
                );
                let line = stats.line(&label, "step", &extra);
                let failed_share = (stats.failed_requests + stats.unknown_requests) as f64
                    / (stats.requests + stats.failed_requests + stats.unknown_requests).max(1)
                        as f64;
                let p99 = if stats.latency.is_empty() {
                    f64::INFINITY
                } else {
                    stats.latency.value_at_quantile(0.99) as f64 / 1000.0
                };
                if let Ok(mut o) = out.lock() {
                    o.write(&line)?;
                }
                let short = stats.rows_per_s() < 0.9 * rate_v;
                if shared.stop.load(Ordering::Relaxed)
                    || overloaded
                    || short
                    || p99 > shared.args.stop_p99_ms
                    || failed_share > shared.args.stop_error_share
                {
                    eprintln!(
                        "stopping the ramp after {rate_v} rows/s: overloaded={overloaded} short={short} p99={p99:.1} ms failed={failed_share:.4}"
                    );
                    break;
                }
            }
            shared.measuring.store(false, Ordering::Relaxed);
            drop(tx);
            {
                // Requests still queued are not sent.
                let mut q = queue.lock().await;
                q.close();
                while q.try_recv().is_ok() {}
            }
            for w in workers {
                let _ = w.await;
            }
            shared.stop.store(true, Ordering::Relaxed);
        }
        Mode::Fuzz => {
            let reporter = tokio::spawn(report_loop(
                Arc::clone(&shared),
                Arc::clone(&out),
                shared.args.report_every,
            ));
            let mut rng = Rng::new(mix(shared.args.seed ^ 0xF022));
            let max = shared.args.fuzz_max_clients.max(1);
            let mut handles: Vec<Option<tokio::task::JoinHandle<Result<(), reqwest::Error>>>> =
                (0..max).map(|_| None).collect();
            let mut generation = 0u64;
            let mut target_clients = 1 + rng.below(max as u64 / 4 + 1) as usize;
            let mut phase_left = 0u32;
            let mut phase = 0u8;
            let deadline = Instant::now() + Duration::from_secs_f64(shared.args.duration);
            while Instant::now() < deadline && !shared.stop.load(Ordering::Relaxed) {
                if phase_left == 0 {
                    let roll = rng.below(100);
                    if roll < 6 {
                        phase = 1;
                        phase_left = 5 + rng.below(16) as u32;
                    } else if roll < 12 {
                        phase = 2;
                        phase_left = 2 + rng.below(29) as u32;
                    } else {
                        phase = 0;
                        phase_left = 5 + rng.below(20) as u32;
                        let step =
                            rng.below(2 * (max as u64 / 8 + 1) + 1) as i64 - (max as i64 / 8 + 1);
                        target_clients =
                            (target_clients as i64 + step).clamp(1, max as i64) as usize;
                        if rng.below(10) == 0 {
                            target_clients = 1 + rng.below(max as u64) as usize;
                        }
                    }
                }
                phase_left -= 1;
                let (clients, burst) = match phase {
                    1 => (max, true),
                    2 => (0, false),
                    _ => (target_clients, false),
                };
                shared.fuzz_target_clients.store(clients, Ordering::Relaxed);
                shared.fuzz_burst.store(burst, Ordering::Relaxed);
                for (id, handle) in handles.iter_mut().enumerate() {
                    let running = handle.as_ref().is_some_and(|h| !h.is_finished());
                    if id < clients && !running {
                        generation += 1;
                        *handle = Some(tokio::spawn(fuzz_client(
                            Arc::clone(&shared),
                            id,
                            generation,
                        )));
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            shared.stop.store(true, Ordering::Relaxed);
            for h in handles.into_iter().flatten() {
                let _ = h.await;
            }
            let _ = reporter.await;
            shared.measuring.store(false, Ordering::Relaxed);
            let stats = take(&shared.window);
            let extra = format!("{config}\"step\":0,");
            if let Ok(mut o) = out.lock() {
                o.write(&stats.line(&label, "step", &extra))?;
            }
        }
    }
    shared.stop.store(true, Ordering::Relaxed);
    if let Some(p) = probe {
        let _ = p.await;
    }
    let total = match shared.total.lock() {
        Ok(mut t) => std::mem::replace(&mut *t, Stats::new()),
        Err(_) => Stats::new(),
    };
    let acked = shared.acked.lock().map(|a| a.json()).unwrap_or_default();
    let unknown = shared.unknown.lock().map(|a| a.json()).unwrap_or_default();
    let extra = format!(
        "{config}\"started_epoch\":{started_epoch:.3},\"ended_epoch\":{:.3},\"next_index\":{},\"acked\":{acked},\"unknown\":{unknown},",
        now_epoch(),
        shared.next_index.load(Ordering::Relaxed).min(end_index),
    );
    if let Ok(mut o) = out.lock() {
        o.write(&total.line(&label, "summary", &extra))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batches_split_at_the_body_limit_and_keep_every_row() {
        let generator = SpanGen {
            seed: 3,
            corpus: Corpus::new(3, 1 << 20),
            t0_us: 0,
            density: 2000.0,
        };
        for kind in [TargetKind::LsIngest, TargetKind::LsInsert] {
            let whole = build_batch(
                &generator,
                kind,
                "spans",
                10,
                200,
                WidthArg::Wide,
                usize::MAX,
            );
            assert_eq!(whole.len(), 1);
            let split = build_batch(
                &generator,
                kind,
                "spans",
                10,
                200,
                WidthArg::Wide,
                64 * 1024,
            );
            assert!(split.len() > 1);
            assert_eq!(split.iter().map(|c| c.sums.rows).sum::<u64>(), 200);
            let d: i128 = split.iter().map(|c| c.sums.duration_ns).sum();
            assert_eq!(d, whole[0].sums.duration_ns);
            if kind == TargetKind::LsInsert {
                for c in &split {
                    let v: serde_json::Value = serde_json::from_slice(&c.body).unwrap_or_default();
                    assert!(
                        v.get("sql")
                            .and_then(|s| s.as_str())
                            .is_some_and(|s| s.starts_with("INSERT INTO spans"))
                    );
                }
            } else {
                for c in &split {
                    for line in c.body.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
                        assert!(serde_json::from_slice::<serde_json::Value>(line).is_ok());
                    }
                }
            }
        }
    }
}
