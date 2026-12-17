use std::sync::Arc;
use std::time::Duration;

use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use super::*;
use crate::procedure::expire_snapshots::tests::files::{TABLE, Table, with_snapshots};
use crate::spec::StatisticsFile;

#[tokio::test(start_paused = true)]
async fn expired_procedure_upload_cannot_publish_and_is_cleaned() -> Result<()> {
    check_procedure_upload(PublishDeadline::start(), false).await?;
    check_procedure_upload(PublishDeadline::from_unix_millis(0), true).await
}

async fn check_procedure_upload(deadline: PublishDeadline, expired: bool) -> Result<()> {
    let table = Table::new();
    let base = with_snapshots(&[1]);
    table
        .put(
            &format!("{TABLE}/metadata/v1.metadata.json"),
            base.to_json().map_err(external_error)?,
        )
        .await;
    let store: Arc<dyn ObjectStore> = table.store.clone();
    let statistics = Path::from("t/metadata/attempt.stats");
    let mut uploads = UncommittedFiles::default();
    uploads
        .create(&store, statistics.clone(), vec![1].into())
        .await?;
    let result = commit_prepared_operation(
        &table.ctx,
        &table.url,
        &[],
        None,
        false,
        base.table_uuid,
        (deadline, uploads),
        |_| async {
            let mut attempt = UncommittedFiles::default();
            attempt
                .create(&store, Path::from("t/metadata/staged.avro"), vec![3].into())
                .await?;
            Ok(PreparedSnapshotOperation {
                changed: true,
                requirements: vec![],
                updates: vec![TableUpdate::SetStatistics {
                    statistics: StatisticsFile {
                        snapshot_id: 1,
                        statistics_path: format!("{TABLE}/metadata/attempt.stats"),
                        file_size_in_bytes: 1,
                        file_footer_size_in_bytes: 1,
                        key_metadata: None,
                        blob_metadata: vec![],
                    },
                }],
                staged: attempt,
                manifests: vec![("metadata/attempt.avro".into(), vec![2])],
                output: (),
            })
        },
    )
    .await;
    let head = crate::table::find_latest_metadata_file(&store, &table.url).await?;
    if expired {
        assert!(result.is_err(), "must refuse to publish");
        assert_eq!(head, "t/metadata/v1.metadata.json");
    } else {
        result?;
        assert_eq!(head, "t/metadata/v2.metadata.json");
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    for path in [
        statistics,
        Path::from("t/metadata/attempt.avro"),
        Path::from("t/metadata/staged.avro"),
    ] {
        let file = store.head(&path).await;
        if expired {
            assert!(matches!(file, Err(object_store::Error::NotFound { .. })));
        } else {
            file?;
        }
    }
    Ok(())
}
