//! A benchmark of an exchange's writer: rows in memory routed by a [`ShuffleWriter`] to readers
//! over the mesh on this host, which take the messages without decoding them.
//!
//! ```text
//! cargo test --profile fast-release -p lakeserve-distributed --lib shuffle::bench -- \
//!     --ignored --nocapture --test-threads=1
//! ```
//!
//! The cases show where the work after routing runs: `hot_wide_8`, one input of wide string
//! rows of sixteen (the others have none) into 8 partitions, as a stage reads after a selective
//! filter on clustered data; `balanced_wide_1` and `balanced_wide_8`, sixteen inputs that share
//! the rows into 1 and into 8 partitions; and `hot_narrow_64`, one input of narrow rows into 64
//! partitions, whose parts are small. `SHUFFLE_BENCH_THREADS` (default 4) sets the threads of the
//! writer's runtime and `SHUFFLE_BENCH_MESH_THREADS` (default 2) those of the mesh's, whose
//! `SHUFFLE_BENCH_CONNECTIONS` (default 8) connections the partitions' streams spread over,
//! `SHUFFLE_BENCH_ROWS` (default 2,000,000) the rows of each case, `SHUFFLE_BENCH_REPEAT`
//! (default 9) how many times each case runs, `SHUFFLE_BENCH_COMPRESSION` (`none`, the default,
//! `lz4` or `zstd`) how batches are compressed, and `SHUFFLE_BENCH_CASES` (default all) which
//! cases run, by name, separated by commas. Each case prints one line: the median time of its
//! runs, its rows and input bytes per second at that time, and the median CPU time of the
//! process per run.
#![expect(clippy::unwrap_used, clippy::print_stdout)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use lakeserve_mesh::{
    Connection, ControlFrame, Frame, FrameKind, MeshCompression, Mux, Secret, StreamReceiver,
    StreamSender,
};
use tokio::net::TcpListener;
use tokio::runtime::{Handle, Runtime};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use super::{ExchangeKey, ExchangeRegistry, ShuffleWriter, Stop};
use crate::ipc::BatchEncoder;

/// The batches of one input of a case, given again on each run.
#[derive(Debug)]
struct Batches {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl PartitionStream for Batches {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batches = self.batches.clone().into_iter().map(Ok);
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::iter(batches),
        ))
    }
}

/// The shape of a case's rows.
#[derive(Debug, Clone, Copy)]
enum Rows {
    /// A key and three strings of 20 to 60 bytes, like wide string group keys.
    Wide,
    /// A key and two integers.
    Narrow,
}

fn schema(rows: Rows) -> SchemaRef {
    let key = Field::new("key", DataType::Int64, false);
    Arc::new(Schema::new(match rows {
        Rows::Wide => vec![
            key,
            Field::new("url", DataType::Utf8, false),
            Field::new("referer", DataType::Utf8, false),
            Field::new("title", DataType::Utf8, false),
        ],
        Rows::Narrow => vec![
            key,
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ],
    }))
}

/// Rows `first..first + count` of a case.
fn batch(rows: Rows, first: usize, count: usize) -> RecordBatch {
    let ids = first as i64..(first + count) as i64;
    // Keys spread over the partitions without repeating.
    let keys = Int64Array::from_iter_values(ids.clone().map(|id| id.wrapping_mul(0x9e37_79b9)));
    let columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = match rows {
        Rows::Wide => vec![
            Arc::new(keys),
            Arc::new(StringArray::from_iter_values(ids.clone().map(|id| {
                format!("https://example.com/path/{:0>20}/page", id % 977)
            }))),
            Arc::new(StringArray::from_iter_values(ids.clone().map(|id| {
                format!("https://search.example.org/?q={id:0>24}&src=ref{}", id % 13)
            }))),
            Arc::new(StringArray::from_iter_values(
                ids.map(|id| format!("title {id:0>14}")),
            )),
        ],
        Rows::Narrow => vec![
            Arc::new(keys),
            Arc::new(Int64Array::from_iter_values(ids.clone())),
            Arc::new(Int64Array::from_iter_values(ids.map(|id| id % 1000))),
        ],
    };
    RecordBatch::try_new(schema(rows), columns).unwrap()
}

/// A case: its rows, shared by `hot` inputs of `inputs` or by all of them, and its partitions.
struct Case {
    name: &'static str,
    rows: Rows,
    inputs: usize,
    /// Whether the first input has every row.
    hot: bool,
    partitions: usize,
}

const CASES: [Case; 4] = [
    Case {
        name: "hot_wide_8",
        rows: Rows::Wide,
        inputs: 16,
        hot: true,
        partitions: 8,
    },
    Case {
        name: "balanced_wide_1",
        rows: Rows::Wide,
        inputs: 16,
        hot: false,
        partitions: 1,
    },
    Case {
        name: "balanced_wide_8",
        rows: Rows::Wide,
        inputs: 16,
        hot: false,
        partitions: 8,
    },
    Case {
        name: "hot_narrow_64",
        rows: Rows::Narrow,
        inputs: 16,
        hot: true,
        partitions: 64,
    },
];

impl Case {
    /// The inputs' batches, of `rows` rows in all.
    fn inputs(&self, rows: usize, batch_size: usize) -> Vec<Vec<RecordBatch>> {
        let mut inputs = vec![vec![]; self.inputs];
        let mut first = 0;
        let mut input = 0;
        while first < rows {
            let count = batch_size.min(rows - first);
            inputs[input].push(batch(self.rows, first, count));
            first += count;
            if !self.hot {
                input = (input + 1) % self.inputs;
            }
        }
        inputs
    }
}

/// A connection between a reader and a writer that the mesh runtime drives: the reader's end,
/// and the writer's, with what the writer is sent on it.
struct Link {
    reader: Mux,
    _writer: Mux,
    control: mpsc::Receiver<ControlFrame>,
}

impl Link {
    async fn new(mesh: &Handle) -> Self {
        let mesh = mesh.clone();
        let runtime = mesh.clone();
        runtime
            .spawn(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let accepting = mesh.clone();
                let accepted = tokio::spawn(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    Connection::accept(stream, &Secret::new(b"bench"), &accepting)
                        .await
                        .unwrap()
                });
                let connection = Connection::connect(address, &Secret::new(b"bench"), &mesh)
                    .await
                    .unwrap();
                let (reader, _) = Mux::new(connection);
                let (writer, control) = Mux::new(accepted.await.unwrap());
                Link {
                    reader,
                    _writer: writer,
                    control,
                }
            })
            .await
            .unwrap()
    }

    /// A stream on the connection.
    async fn stream(&mut self) -> (StreamReceiver, StreamSender) {
        let receiver = self.reader.open();
        let read = Frame::new(FrameKind::ShuffleRead, receiver.id(), bytes::Bytes::new());
        self.reader.send(read).await.unwrap();
        let sender = self.control.recv().await.unwrap().stream.unwrap();
        (receiver, sender)
    }
}

/// The CPU time of this process so far, from `/proc`, if it can be read.
fn cpu_time() -> Option<Duration> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    // utime and stime, in clock ticks of 10 ms.
    let ticks: u64 = fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?;
    Some(Duration::from_millis(ticks * 10))
}

/// One run of a case: its time and the CPU time the process took.
fn run(
    case: &Case,
    plan: &Arc<StreamingTableExec>,
    encoder: &BatchEncoder,
    runtime: &Runtime,
    mesh: &Runtime,
    links: &mut [Link],
    run: usize,
) -> (Duration, Option<Duration>) {
    let ctx = Arc::new(TaskContext::default());
    runtime.block_on(async {
        let (mut readers, mut reads) = (vec![], vec![]);
        for partition in 0..case.partitions {
            let link = partition % links.len();
            let (mut receiver, sender) = links[link].stream().await;
            let (attach, reader) = oneshot::channel();
            let _ = attach.send(sender);
            readers.push(reader);
            reads.push(mesh.spawn(async move {
                let mut bytes = 0;
                while let Some(message) = receiver.next().await {
                    bytes += message.unwrap().len();
                }
                bytes
            }));
        }
        let writer = ShuffleWriter {
            key: ExchangeKey {
                query: format!("{} {run}", case.name),
                attempt: 0,
                exchange: 1,
            },
            plan: Arc::clone(plan) as _,
            hash_exprs: vec![Arc::new(Column::new("key", 0))],
            filters: vec![],
            scan_filters: vec![],
            encoder: encoder.clone(),
            readers,
            exchanges: Arc::new(ExchangeRegistry::default()),
        };
        let (_failed, task) = watch::channel::<Option<Arc<DataFusionError>>>(None);
        let stop = Stop {
            task,
            query: CancellationToken::new(),
        };
        let cpu = cpu_time();
        let started = Instant::now();
        tokio::spawn(writer.run(ctx, stop)).await.unwrap().unwrap();
        for read in reads {
            read.await.unwrap();
        }
        let elapsed = started.elapsed();
        let cpu = cpu.zip(cpu_time()).map(|(before, after)| after - before);
        (elapsed, cpu)
    })
}

fn env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.replace([',', '_'], "").parse().ok())
        .unwrap_or(default)
}

fn median(mut values: Vec<Duration>) -> Duration {
    values.sort();
    values[values.len() / 2]
}

#[test]
#[ignore = "a benchmark"]
fn bench() {
    let threads = env("SHUFFLE_BENCH_THREADS", 4);
    let mesh_threads = env("SHUFFLE_BENCH_MESH_THREADS", 2);
    let rows = env("SHUFFLE_BENCH_ROWS", 2_000_000);
    let repeat = env("SHUFFLE_BENCH_REPEAT", 9).max(1);
    let compression = match std::env::var("SHUFFLE_BENCH_COMPRESSION").as_deref() {
        Ok("lz4") => MeshCompression::Lz4,
        Ok("zstd") => MeshCompression::Zstd,
        _ => MeshCompression::None,
    };
    let cases = std::env::var("SHUFFLE_BENCH_CASES").ok();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .unwrap();
    let mesh = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(mesh_threads)
        .thread_name("mesh")
        .enable_all()
        .build()
        .unwrap();
    let encoder = BatchEncoder::new(compression);
    // The streams spread over connections, as a worker's over those it keeps to each peer.
    let connections = env("SHUFFLE_BENCH_CONNECTIONS", 8).max(1);
    let mut links: Vec<Link> = runtime.block_on(async {
        let mut links = vec![];
        for _ in 0..connections {
            links.push(Link::new(mesh.handle()).await);
        }
        links
    });
    let batch_size = TaskContext::default().session_config().batch_size();
    println!(
        "threads={threads} mesh_threads={mesh_threads} rows={rows} repeat={repeat} \
         compression={compression:?}"
    );
    for case in &CASES {
        if cases
            .as_deref()
            .is_some_and(|cases| !cases.split(',').any(|name| name == case.name))
        {
            continue;
        }
        let inputs = case.inputs(rows, batch_size);
        let bytes: usize = inputs
            .iter()
            .flatten()
            .map(RecordBatch::get_array_memory_size)
            .sum();
        let partitions = inputs
            .into_iter()
            .map(|batches| {
                Arc::new(Batches {
                    schema: schema(case.rows),
                    batches,
                }) as Arc<dyn PartitionStream>
            })
            .collect();
        let plan = Arc::new(
            StreamingTableExec::try_new(schema(case.rows), partitions, None, vec![], false, None)
                .unwrap(),
        );
        // A run to warm the allocator and the connections' code paths.
        run(case, &plan, &encoder, &runtime, &mesh, &mut links, 0);
        let (mut times, mut cpus) = (vec![], vec![]);
        for index in 1..=repeat {
            let (time, cpu) = run(case, &plan, &encoder, &runtime, &mesh, &mut links, index);
            times.push(time);
            cpus.extend(cpu);
        }
        let time = median(times.clone());
        let seconds = time.as_secs_f64();
        println!(
            "{:<16} median {:>8.1} ms  {:>7.2} M rows/s  {:>8.1} MB/s  cpu {:>7} ms  runs {:?}",
            case.name,
            seconds * 1e3,
            rows as f64 / seconds / 1e6,
            bytes as f64 / seconds / 1e6,
            if cpus.is_empty() {
                "-".to_string()
            } else {
                median(cpus).as_millis().to_string()
            },
            times
                .iter()
                .map(|time| (time.as_secs_f64() * 1e4).round() / 10.0)
                .collect::<Vec<_>>(),
        );
    }
}
