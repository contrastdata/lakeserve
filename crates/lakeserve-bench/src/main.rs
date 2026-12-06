//! Open-loop load generator for interactive SQL engines.
//!
//! Requests are sent on a fixed schedule at the target rate, whether or not earlier ones have
//! completed, and each latency is measured from the time the request was due, not the time it
//! was sent. A server that falls behind therefore shows its queueing delay instead of slowing the
//! generator down (no coordinated omission).

mod engines;
mod ingest;

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand, ValueEnum};
use hdrhistogram::Histogram;
use tokio::sync::mpsc;

use crate::engines::Engine;

#[derive(Parser)]
#[command(name = "lakeserve-bench", about = "Benchmark tools for Lakeserve")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Ramp an open-loop load through a list of target rates.
    Ramp(RampArgs),
    /// Send seeded agent-trace rows to an ingest endpoint and measure it.
    Ingest(ingest::IngestArgs),
}

#[derive(Clone, Copy, ValueEnum)]
enum EngineKind {
    /// Spark Connect (Lakeserve, Spark, Sail).
    SparkConnect,
    /// ClickHouse's HTTP interface.
    ClickhouseHttp,
}

#[derive(clap::Args)]
struct RampArgs {
    #[arg(long, value_enum)]
    engine: EngineKind,
    /// Comma-separated endpoints: `http://host:15002` for Spark Connect,
    /// `http://host:8123/` for ClickHouse. Requests spread over the endpoints.
    #[arg(long)]
    endpoint: String,
    /// A file with one query per line; each full cycle rotates its starting query.
    #[arg(long)]
    queries: PathBuf,
    /// Target rates, in queries per second.
    #[arg(long, value_delimiter = ',')]
    qps: Vec<f64>,
    /// How long each rate is held.
    #[arg(long, default_value_t = 30.0)]
    step_seconds: f64,
    /// Unmeasured load before the first step, at the first rate.
    #[arg(long, default_value_t = 10.0)]
    warmup_seconds: f64,
    /// Timeout for each request, including reading its whole result, in seconds.
    #[arg(long, default_value = "30", value_parser = parse_request_timeout)]
    request_timeout_seconds: Duration,
    /// Open a new HTTP connection for every request. A connection that idles between requests
    /// is in delayed-ACK mode, which can hold a small response for tens of milliseconds; a
    /// fresh connection acknowledges at once, at the cost of a handshake.
    #[arg(long)]
    fresh_http_connections: bool,

    /// Client connections (one Spark Connect session each).
    #[arg(long, default_value_t = 64)]
    connections: usize,
    /// Requests due while this many are in flight are counted as dropped, not sent.
    #[arg(long, default_value_t = 20000)]
    max_in_flight: usize,
    /// Stop the ramp after a step whose P90 exceeds this many milliseconds.
    #[arg(long, default_value_t = 5000.0)]
    stop_p90_ms: f64,
    /// Append one CSV row per step to this file.
    #[arg(long)]
    out: Option<PathBuf>,
    /// A label for the run, written to each CSV row.
    #[arg(long, default_value = "")]
    label: String,
}

struct StepResult {
    qps: f64,
    sent: u64,
    completed: u64,
    errors: u64,
    dropped: u64,
    seconds: f64,
    latencies: Histogram<u64>,
    first_error: Option<String>,
}

impl StepResult {
    fn ms(&self, quantile: f64) -> f64 {
        self.latencies.value_at_quantile(quantile) as f64 / 1000.0
    }

    /// Records the outcomes of the step's requests as they complete.
    async fn collect_latencies(&mut self, mut outcomes: mpsc::UnboundedReceiver<Outcome>) {
        while let Some(outcome) = outcomes.recv().await {
            match outcome {
                Ok(latency) => {
                    self.completed += 1;
                    let _ = self.latencies.record(latency.as_micros().max(1) as u64);
                }
                Err(e) => {
                    self.errors += 1;
                    self.first_error.get_or_insert(e);
                }
            }
        }
    }

    fn csv_header() -> &'static str {
        "label,target_qps,sent,completed,errors,dropped,achieved_qps,p50_ms,p90_ms,p99_ms,max_ms"
    }

    fn csv(&self, label: &str) -> String {
        format!(
            "{label},{},{},{},{},{},{:.1},{:.2},{:.2},{:.2},{:.2}",
            self.qps,
            self.sent,
            self.completed,
            self.errors,
            self.dropped,
            self.completed as f64 / self.seconds,
            self.ms(0.5),
            self.ms(0.9),
            self.ms(0.99),
            self.latencies.max() as f64 / 1000.0,
        )
    }
}

/// The outcome of one request: its latency from when it was due, or its error.
type Outcome = Result<Duration, String>;

fn query_index(index: usize, query_count: usize) -> usize {
    (index + index / query_count) % query_count
}

/// Sends requests at `qps` for `seconds` and collects their latencies.
async fn run_step(
    engine: &Arc<Engine>,
    queries: &Arc<Vec<String>>,
    qps: f64,
    seconds: f64,
    max_in_flight: usize,
) -> Result<StepResult, hdrhistogram::CreationError> {
    let (tx, rx) = mpsc::unbounded_channel::<Outcome>();
    let start = Instant::now();
    let total = (qps * seconds).round() as u64;
    let (sent, dropped) = send_at_rate(engine, queries, qps, total, max_in_flight, start, tx).await;
    let mut step = StepResult {
        qps,
        sent,
        completed: 0,
        errors: 0,
        dropped,
        seconds: 0.0,
        // Microseconds, up to one hour, three significant digits.
        latencies: Histogram::<u64>::new_with_bounds(1, 3_600_000_000, 3)?,
        first_error: None,
    };
    step.collect_latencies(rx).await;
    step.seconds = start.elapsed().as_secs_f64();
    Ok(step)
}

/// Sends `total` requests, request `i` due at `i / qps` after `start`, each sending its outcome
/// on `outcomes`; one due while `max_in_flight` requests are in flight is dropped. Returns how
/// many were sent and dropped.
async fn send_at_rate(
    engine: &Arc<Engine>,
    queries: &Arc<Vec<String>>,
    qps: f64,
    total: u64,
    max_in_flight: usize,
    start: Instant,
    outcomes: mpsc::UnboundedSender<Outcome>,
) -> (u64, u64) {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let mut ticker = tokio::time::interval(Duration::from_millis(1));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    let (mut sent, mut dropped) = (0u64, 0u64);
    while sent + dropped < total {
        ticker.tick().await;
        // Request `i` is due at `i / qps`: the first is due at once.
        let due = ((start.elapsed().as_secs_f64() * qps).floor() as u64 + 1).min(total);
        while sent + dropped < due {
            let index = sent + dropped;
            let intended = start + Duration::from_secs_f64(index as f64 / qps);
            if in_flight.load(Ordering::Relaxed) >= max_in_flight {
                dropped += 1;
                continue;
            }
            in_flight.fetch_add(1, Ordering::Relaxed);
            let (engine, queries, tx, in_flight) = (
                Arc::clone(engine),
                Arc::clone(queries),
                outcomes.clone(),
                Arc::clone(&in_flight),
            );
            tokio::spawn(async move {
                let sql = &queries[query_index(index as usize, queries.len())];
                let outcome = engine.execute(index as usize, sql).await;
                in_flight.fetch_sub(1, Ordering::Relaxed);
                let _ = tx.send(outcome.map(|()| intended.elapsed()));
            });
            sent += 1;
        }
    }
    (sent, dropped)
}

/// The queries of `path`, one per line.
fn read_queries(path: &Path) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let queries: Vec<String> = std::fs::read_to_string(path)?
        .lines()
        .map(|line| line.trim().trim_end_matches(';').to_string())
        .filter(|line| !line.is_empty())
        .collect();
    if queries.is_empty() {
        return Err("no queries".into());
    }
    Ok(queries)
}

/// The CSV file at `path` to append steps to, with a header if it is new.
fn open_csv(path: &Path) -> std::io::Result<File> {
    let exists = path.exists();
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    if !exists {
        writeln!(file, "{}", StepResult::csv_header())?;
    }
    Ok(file)
}

async fn ramp(args: RampArgs) -> Result<(), Box<dyn std::error::Error>> {
    let queries = Arc::new(read_queries(&args.queries)?);
    let engine = Arc::new(match args.engine {
        EngineKind::SparkConnect => {
            Engine::spark_connect(
                &args.endpoint,
                args.connections,
                args.request_timeout_seconds,
            )
            .await?
        }
        EngineKind::ClickhouseHttp => Engine::clickhouse_http(
            &args.endpoint,
            args.connections,
            args.fresh_http_connections,
            args.request_timeout_seconds,
        )?,
    });
    let first = args.qps.first().copied().unwrap_or(1.0);
    if args.warmup_seconds > 0.0 {
        let warmup = run_step(
            &engine,
            &queries,
            first,
            args.warmup_seconds,
            args.max_in_flight,
        )
        .await?;
        eprintln!("warmup: {}", warmup.csv("warmup"));
    }
    let mut out = args.out.as_deref().map(open_csv).transpose()?;
    println!("{}", StepResult::csv_header());
    for &qps in &args.qps {
        let step = run_step(
            &engine,
            &queries,
            qps,
            args.step_seconds,
            args.max_in_flight,
        )
        .await?;
        let line = step.csv(&args.label);
        println!("{line}");
        if let Some(error) = &step.first_error {
            eprintln!("first error at {qps} QPS: {error}");
        }
        if let Some(file) = out.as_mut() {
            writeln!(file, "{line}")?;
        }
        if step.ms(0.9) > args.stop_p90_ms || step.completed == 0 {
            eprintln!("stopping: P90 {:.1} ms at {qps} QPS", step.ms(0.9));
            break;
        }
    }
    Ok(())
}

fn parse_request_timeout(value: &str) -> Result<Duration, String> {
    let seconds = value.parse::<f64>().map_err(|e| e.to_string())?;
    let duration = Duration::try_from_secs_f64(seconds).map_err(|e| e.to_string())?;
    if duration.is_zero() {
        return Err("request timeout must be positive".to_string());
    }
    Ok(duration)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match Cli::parse().command {
        Command::Ramp(args) => ramp(args).await,
        Command::Ingest(args) => ingest::run(args).await,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn rotating_queries_cover_every_variant_on_every_replica() {
        for replicas in [1, 2, 4] {
            for query_count in [1, 80] {
                let mut seen = vec![HashSet::new(); replicas];
                for cycle in 0..replicas {
                    let mut cycle_queries = HashSet::new();
                    for offset in 0..query_count {
                        let index = cycle * query_count + offset;
                        let query = query_index(index, query_count);
                        assert!(query < query_count);
                        cycle_queries.insert(query);
                        seen[index % replicas].insert(query);
                    }
                    assert_eq!(cycle_queries.len(), query_count);
                }
                assert!(seen.iter().all(|queries| queries.len() == query_count));
            }
        }
    }

    #[test]
    fn request_timeout_is_positive_and_defaults_to_thirty_seconds()
    -> Result<(), Box<dyn std::error::Error>> {
        let cli = Cli::try_parse_from([
            "lakeserve-bench",
            "ramp",
            "--engine",
            "clickhouse-http",
            "--endpoint",
            "http://localhost:8123",
            "--queries",
            "queries.sql",
        ])?;
        let Command::Ramp(args) = cli.command else {
            return Err("expected the ramp command".into());
        };
        assert_eq!(args.request_timeout_seconds, Duration::from_secs(30));
        assert_eq!(parse_request_timeout("0.05")?, Duration::from_millis(50));
        for value in ["0", "-1", "NaN", "inf", "1e100", "invalid"] {
            assert!(parse_request_timeout(value).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn timeouts_and_drops_remain_in_results() -> Result<(), Box<dyn std::error::Error>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let engine = Arc::new(Engine::clickhouse_http(
            &format!("http://{}", listener.local_addr()?),
            1,
            false,
            Duration::from_millis(50),
        )?);
        let queries = Arc::new(vec!["SELECT 1".to_string()]);
        let step = tokio::time::timeout(
            Duration::from_secs(2),
            run_step(&engine, &queries, 100.0, 0.02, 2),
        )
        .await??;
        assert_eq!(
            (step.sent, step.completed, step.errors, step.dropped),
            (2, 0, 2, 0)
        );
        assert_eq!(
            step.first_error.as_deref(),
            Some("request timed out after 0.050 seconds")
        );
        assert!(step.csv("timeouts").starts_with("timeouts,100,2,0,2,0,"));

        let step = run_step(&engine, &queries, 100.0, 0.02, 0).await?;
        assert_eq!(
            (step.sent, step.completed, step.errors, step.dropped),
            (0, 0, 0, 2)
        );
        assert!(step.csv("drops").starts_with("drops,100,0,0,0,2,"));
        Ok(())
    }
}
