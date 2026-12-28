#![expect(clippy::unwrap_used)]

use datafusion::arrow::compute::SortOptions;
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::fingerprint::{Fingerprint, fingerprint_plan, no_rule};
use datafusion::prelude::SessionContext;
use futures::stream;
use lakeserve_common_datafusion::error::UnavailableError;
use lakeserve_iceberg::physical_plan::action_schema::{
    CommitMeta, encode_commit_meta, iceberg_action_schema,
};
use lakeserve_mesh::proto::ErrorMessage;
use lakeserve_mesh::{Connection, Coordinator, MeshCompression, Mux, Secret, StreamSender};
use tokio::net::TcpListener;
use tokio::runtime::Handle;

use super::*;
use crate::ipc::BatchEncoder;
use crate::options::OptionChanges;

async fn task_stream() -> (TaskStream, StreamSender) {
    let (task, sender, _) = connected_task_stream().await;
    (task, sender)
}

/// The stream of a task and what its worker sends on, with the worker's connection.
async fn connected_task_stream() -> (TaskStream, StreamSender, Mux) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        Connection::accept(stream, &Secret::new(b"test"), &Handle::current())
            .await
            .unwrap()
    });
    let connection = Connection::connect(address, &Secret::new(b"test"), &Handle::current())
        .await
        .unwrap();
    let (reader, _) = Mux::new(connection);
    let (worker, mut control) = Mux::new(accepted.await.unwrap());
    let receiver = reader.open();
    reader
        .send(Frame::new(
            FrameKind::StartTask,
            receiver.id(),
            Bytes::new(),
        ))
        .await
        .unwrap();
    let sender = control.recv().await.unwrap().stream.unwrap();
    let (coordinator, _) =
        Coordinator::bind("127.0.0.1:0", Secret::new(b"test"), Handle::current())
            .await
            .unwrap();
    let query = Arc::new(Query {
        id: "write".into(),
        cluster: Cluster::new(coordinator),
        policy: Default::default(),
        options: OptionChanges::default(),
        shared_sent: Default::default(),
    });
    let session = SessionContext::new();
    let metrics = ExecutionPlanMetricsSet::new();
    let schema = iceberg_action_schema().unwrap();
    let manager = SpillManager::new(
        session.runtime_env(),
        SpillMetrics::new(&metrics, 0),
        Arc::clone(&schema),
    );
    (
        TaskStream {
            timer: None,
            query,
            tasks: Arc::from([]),
            index: 0,
            peers: Arc::from([]),
            worker: "test".into(),
            running: None,
            attempt: 1,
            instances: vec![],
            receiver: Some(receiver),
            context: session.task_ctx(),
            upload: None,
            decoder: BatchDecoder::new(schema),
            emitted: false,
            finished: false,
            write_output: Some(WriteOutput::new(manager, session.runtime_env())),
            published: None,
            metrics: BaselineMetrics::new(&metrics, 0),
        },
        sender,
        worker,
    )
}

#[tokio::test]
async fn writer_input_preserves_the_scans_projection_and_batch_boundaries() {
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::prelude::SessionConfig;

    let values = Arc::new(Int64Array::from_iter_values(0..12)) as ArrayRef;
    let batch =
        RecordBatch::try_from_iter([("drop", Arc::clone(&values)), ("keep", values)]).unwrap();
    let scan: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(
        &[vec![batch.slice(1, 7), batch.slice(8, 4)]],
        batch.schema(),
        Some(vec![1]),
    )
    .unwrap();
    for compression in [
        MeshCompression::None,
        MeshCompression::Lz4,
        MeshCompression::Zstd,
    ] {
        let decoder = BatchDecoder::new(scan.schema());
        let session = SessionContext::new_with_config(SessionConfig::new().with_batch_size(3));
        let source = crate::write_input::Source {
            scan: Arc::clone(&scan),
            rows: 11,
        };
        let (task, sender) = task_stream().await;
        let offer = task.receiver.as_ref().unwrap().offer_input().unwrap();
        let mut input = sender.request_input().await.unwrap();
        let projected = batch.project(&[1]).unwrap();
        let receive = async {
            for (start, length) in [(1, 3), (4, 3), (7, 1), (8, 3), (11, 1)] {
                let bytes = input.next().await.unwrap().unwrap();
                assert_eq!(
                    decoder.decode(bytes).unwrap(),
                    projected.slice(start, length)
                );
            }
            assert!(input.next().await.is_none());
        };
        tokio::join!(source.send(offer, session.task_ctx(), compression), receive);
    }
}

fn completion() -> RecordBatch {
    encode_commit_meta(CommitMeta {
        writer_id: "test".into(),
        writer_partition: 0,
        writer_partitions: 1,
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
async fn task_actions_require_successful_mesh_end() {
    for failure in [false, true] {
        let (mut task, mut sender) = task_stream().await;
        sender
            .send(
                BatchEncoder::new(MeshCompression::None)
                    .encode(&completion())
                    .unwrap(),
            )
            .await
            .unwrap();
        if failure {
            sender
                .fail(ErrorMessage {
                    message: "task failed".into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(task.next().await.unwrap().is_err());
            assert!(!task.emitted);
        } else {
            sender.finish().await.unwrap();
            assert!(task.next().await.unwrap().is_ok());
            assert!(task.emitted);
        }
        assert!(task.next().await.is_none());
    }
}

#[tokio::test]
async fn stopped_or_empty_tasks_cannot_publish_actions() {
    for stopped in [false, true] {
        let (mut task, mut sender) = task_stream().await;
        if stopped {
            sender
                .send(
                    BatchEncoder::new(MeshCompression::None)
                        .encode(&completion())
                        .unwrap(),
                )
                .await
                .unwrap();
            drop(sender);
        } else {
            sender.finish().await.unwrap();
        }
        assert!(task.next().await.unwrap().is_err());
        assert!(!task.emitted);
        assert!(task.next().await.is_none());
    }
}

#[tokio::test]
async fn retry_discards_unpublished_action_files() {
    let (mut task, _sender) = task_stream().await;
    let secret = Secret::new(b"retry");
    let (coordinator, address) =
        Coordinator::bind("127.0.0.1:0", secret.clone(), Handle::current())
            .await
            .unwrap();
    let mut replacement = crate::test::worker("replacement", 1);
    replacement.build_fingerprint = crate::fingerprint::build_fingerprint();
    let mut stale = crate::test::worker("stale", 1);
    stale.build_fingerprint = replacement.build_fingerprint.wrapping_add(1);
    let _stale = lakeserve_mesh::register(address, &secret, stale, &Handle::current())
        .await
        .unwrap();
    let _registration = lakeserve_mesh::register(address, &secret, replacement, &Handle::current())
        .await
        .unwrap();
    task.query = Arc::new(Query {
        id: "retry".into(),
        cluster: Cluster::new(coordinator),
        policy: Default::default(),
        options: OptionChanges::default(),
        shared_sent: Default::default(),
    });
    task.tasks = Arc::from([StageTask::new(
        Role::WorkerStage,
        Placement::Fixed {
            worker: "test".into(),
            fallbacks: vec!["stale".into(), "replacement".into()],
        },
        vec![],
    )]);
    task.attempt = 0;
    task.write_output
        .as_mut()
        .unwrap()
        .push(&completion())
        .unwrap();
    task.retry(MeshError::Closed).unwrap();
    assert_eq!(task.worker, "replacement");
    assert_eq!(task.attempt, 1);
    assert!(!task.emitted);
    let mut output = task.write_output.take().unwrap();
    output.push(&completion()).unwrap();
    let batches: Vec<_> = output.finish().unwrap().collect().await;
    assert_eq!(batches.len(), 1);
    assert!(batches[0].is_ok());
}

#[tokio::test]
async fn spool_failure_after_publication_is_not_retried() {
    let (mut task, _sender) = task_stream().await;
    task.attempt = 0;
    task.published = Some(Box::pin(RecordBatchStreamAdapter::new(
        completion().schema(),
        stream::iter([
            Ok(completion()),
            Err(exec_datafusion_err!("spool read failed")),
        ]),
    )));
    assert!(task.next().await.unwrap().is_ok());
    assert!(task.emitted);
    assert!(
        task.next()
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("spool read failed")
    );
    assert_eq!(task.attempt, 0);
    assert!(task.retry(MeshError::Closed).is_err());
    assert!(task.next().await.is_none());
}

/// How a task that has sent rows is cut short before it has sent them all.
#[derive(Debug, Clone, Copy)]
enum Cut {
    Failed,
    /// The task was dropped as it ran: cancelled, or its worker shut down.
    Dropped,
    /// The connection to the task's worker was lost.
    Lost,
}

#[tokio::test]
async fn a_task_cut_short_ends_its_stream_with_an_error_and_never_as_all_its_rows() {
    for cut in [Cut::Failed, Cut::Dropped, Cut::Lost] {
        let (mut task, mut sender, worker) = connected_task_stream().await;
        let rows = crate::test::batch(vec![1, 2, 3]);
        task.decoder = BatchDecoder::new(rows.schema());
        task.write_output = None;
        let sent = BatchEncoder::new(MeshCompression::None).encode(&rows);
        sender.send(sent.unwrap()).await.unwrap();
        assert_eq!(task.next().await.unwrap().unwrap().num_rows(), 3);
        match cut {
            Cut::Failed => {
                let error = ErrorMessage {
                    message: "task failed".into(),
                    ..Default::default()
                };
                sender.fail(error).await.unwrap();
            }
            Cut::Dropped => drop(sender),
            Cut::Lost => worker.close(),
        }
        let error = task.next().await.unwrap().unwrap_err();
        // What was lost with a worker lets the client run the query again.
        let lost = matches!(cut, Cut::Dropped | Cut::Lost);
        assert_eq!(UnavailableError::caused(&error), lost, "{cut:?}: {error}");
        assert!(task.next().await.is_none());
    }
}

#[tokio::test]
async fn a_gather_has_the_fingerprint_of_its_stage_and_of_how_it_combines_the_tasks() {
    let (coordinator, _) =
        Coordinator::bind("127.0.0.1:0", Secret::new(b"test"), Handle::current())
            .await
            .unwrap();
    let query = Arc::new(Query {
        id: "q".into(),
        cluster: Cluster::new(coordinator),
        policy: Default::default(),
        shared_sent: Default::default(),
        options: OptionChanges::default(),
    });
    // The gather of a stage whose rows have the fingerprint of the bytes `rows`, which are one
    // of several valid results if `any_valid`, and the states of an aggregation if `partial`.
    let of = |mode: GatherMode, stage: Option<(u8, bool, bool)>| {
        let placement = Placement::Balanced {
            ranking: vec![],
            load_aware: false,
        };
        let plan = Arc::new(EmptyExec::new(crate::test::batch(vec![]).schema()));
        let tasks = vec![StageTask::new(Role::WorkerWhole, placement, vec![])];
        let stage = stage.map(|(rows, any_valid, partial)| PlanFingerprint {
            fingerprint: Ok(Fingerprint::from_bytes([rows; 16])),
            any_valid,
            partial,
            inputs: vec![],
        });
        let gather = GatherExec::try_new(Arc::clone(&query), plan, mode, tasks)
            .unwrap()
            .with_fingerprint(stage);
        fingerprint_plan(&gather, &Fingerprint::from_bytes([0; 16]), &no_rule)
    };
    let union = |fetch| GatherMode::Union { fetch };
    let merge = |descending, fetch| GatherMode::Merge {
        ordering: LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new("k", 0)),
            SortOptions::new(descending, false),
        )])
        .unwrap(),
        fetch,
    };
    let rows = Some((1, false, false));
    let gathered = of(union(None), rows);
    assert!(gathered.fingerprint.is_ok(), "{gathered:?}");
    assert!(!gathered.any_valid && !gathered.partial);
    assert_eq!(gathered, of(union(None), rows));
    // Other rows, the same merged in an order or another, and the first of them.
    let others = [
        of(union(None), Some((2, false, false))),
        of(merge(false, None), rows),
        of(merge(true, None), rows),
        of(union(Some(5)), rows),
        of(union(Some(6)), rows),
        of(merge(false, Some(5)), rows),
    ];
    for (index, other) in others.iter().enumerate() {
        assert!(other.fingerprint.is_ok(), "{other:?}");
        assert_ne!(other.fingerprint, gathered.fingerprint);
        for another in &others[..index] {
            assert_ne!(other.fingerprint, another.fingerprint);
        }
    }
    // The first rows of several workers, and whatever the stage returns of several valid
    // results, are one of several valid results.
    assert!(!of(merge(false, None), rows).any_valid);
    assert!(of(union(Some(5)), rows).any_valid);
    assert!(of(merge(false, Some(5)), rows).any_valid);
    assert!(of(union(None), Some((1, true, false))).any_valid);
    // The states of an aggregation stay so, for the node that finishes it.
    let states = of(union(None), Some((1, false, true)));
    assert!(states.fingerprint.is_ok() && states.partial && !states.any_valid);
    // One of several valid sets of states has no fingerprint, as that node could not tell.
    for (mode, stage) in [
        (union(Some(5)), Some((1, false, true))),
        (union(None), Some((1, true, true))),
    ] {
        let reason = of(mode, stage).fingerprint.unwrap_err();
        assert!(
            reason.reason().contains("several valid results"),
            "{reason}"
        );
    }
    // A session that reuses nothing plans no fingerprint of the stage.
    let reason = of(union(None), None).fingerprint.unwrap_err();
    assert!(reason.reason().contains("have no fingerprint"), "{reason}");
}
