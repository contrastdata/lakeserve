use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use lakeserve_common_datafusion::catalog::{
    CatalogProviderId, CatalogTableIdentity, IcebergRestTableSessionRef, LakehouseAuthority,
    LakehouseFormat, LakehouseOperation, MetadataPointerAuthority, ScanAuthority, TableLifecycle,
};

use super::*;

fn target(version: &str) -> LakehouseExecutionContext {
    let mut table = LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("rest".into()),
        vec!["db".into(), "events".into()],
        CatalogTableIdentity {
            table_id: Some("events".into()),
            table_uri: Some("s3://example/events".into()),
        },
        LakehouseOperation::Write,
        LakehouseFormat::Iceberg,
        LakehouseAuthority::CatalogAuthoritative {
            lifecycle: TableLifecycle::Managed,
            pointer: MetadataPointerAuthority::IcebergRest,
            commit: CommitAuthority::IcebergRestCommit,
        },
        ScanAuthority::ClientLakeSource,
    );
    table.iceberg_schema_version = Some((uuid::Uuid::nil(), 1));
    table.capability_fingerprint.0.push_str(version);
    table.rest_session = Some(IcebergRestTableSessionRef {
        fingerprint: version.into(),
        storage_credential_count: 0,
        scan_planning_mode: None,
        remote_signing_enabled: false,
        vended_credentials: Default::default(),
    });
    table
}

fn job(version: &str, deadline: i64) -> CommitMeta {
    CommitMeta {
        row_count: 3,
        writer_id: version.into(),
        publish_deadline: Some(PublishDeadline::from_unix_millis(deadline)),
        table_properties: vec![
            ("write.target-file-size-bytes".into(), "8192".into()),
            ("metadata-location".into(), version.into()),
            ("current-snapshot-id".into(), version.into()),
            ("write.parquet.compression-codec".into(), "zstd".into()),
        ],
        lakehouse_table: Some(target(version)),
        requirements: vec![TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: 1,
        }],
        ..Default::default()
    }
}

#[test]
fn only_separate_jobs_can_refresh_the_catalog_pointer() -> Result<()> {
    let first = job("v1", 100);
    let mut second = job("v2", 200);
    second.table_properties.reverse();
    assert!(
        IcebergCommitExec::merge_writer_commit_meta(&mut Some(first.clone()), second.clone())
            .is_err()
    );
    let mut out = WriterOutput::default();
    out.append_job(first.clone())?;
    out.append_job(second.clone())?;
    let Some(meta) = out.meta else {
        return internal_err!("no writer metadata");
    };
    assert_eq!(meta.row_count, 6);
    assert_eq!(meta.publish_deadline, first.publish_deadline);
    assert_eq!(meta.requirements, first.requirements);
    assert_eq!(meta.table_properties, second.table_properties);
    assert_eq!(meta.lakehouse_table, second.lakehouse_table);
    Ok(())
}

#[test]
fn a_refresh_cannot_change_the_binding_or_writer_requirements() -> Result<()> {
    let old = target("v1");
    let mut new = target("v2");
    assert!(same_target(&old, &new));
    new.iceberg_schema_version = Some((uuid::Uuid::nil(), 2));
    assert!(!same_target(&old, &new));
    let mut new = target("v2");
    new.catalog_table.push("different".into());
    assert!(!same_target(&old, &new));
    let mut new = target("v2");
    if let Some(session) = &mut new.rest_session {
        session.storage_credential_count = 1;
    }
    assert!(!same_target(&old, &new));
    assert!(!same_target(&new, &new));
    for mut changed in [job("v2", 200), job("v3", 300)] {
        if changed.writer_id == "v2" {
            changed.table_properties[0].1 = "4096".into();
        } else {
            changed.requirements.clear();
        }
        let mut out = WriterOutput::default();
        out.append_job(job("v1", 100))?;
        assert!(out.append_job(changed).is_err());
    }
    Ok(())
}

#[test]
fn rewrites_share_one_submission_with_no_other_input() -> Result<()> {
    let staged = StagedAppend {
        table_url: Url::parse("s3://example/events/").map_err(external_error)?,
        uuid: uuid::Uuid::nil(),
        table: target("v1"),
        layout: (7, 9),
        data_bytes: 0,
        unfilled_file_target: None,
        writers: WriterOutput {
            meta: Some(job("v1", 100)),
            ..Default::default()
        },
        statement: CommitStatement::new(101),
    };
    let plan = staged.into_commit(vec![])?;
    let child = Arc::new(EmptyExec::new(iceberg_action_schema()?));
    let options = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
    let rewritten = Arc::clone(&plan).replace_children(vec![child], options)?;
    assert!(
        Arc::clone(&plan)
            .replace_children(vec![Arc::clone(&plan)], options)
            .is_err()
    );
    let Some(commit) = rewritten.downcast_ref::<IcebergCommitExec>() else {
        return internal_err!("lost the commit");
    };
    let Some(files) = commit.take_prepared()? else {
        return internal_err!("lost the staged files");
    };
    assert_eq!(files.statement.snapshot_id(), 101);
    let Some(meta) = files.writers.meta else {
        return internal_err!("lost the requirements");
    };
    assert!(
        meta.requirements
            .contains(&TableRequirement::DefaultSpecIdMatch { default_spec_id: 7 })
    );
    assert!(
        meta.requirements
            .contains(&TableRequirement::DefaultSortOrderIdMatch {
                default_sort_order_id: 9
            })
    );
    let Some(original) = plan.downcast_ref::<IcebergCommitExec>() else {
        return internal_err!("lost the original");
    };
    assert!(original.take_prepared().is_err());
    Ok(())
}

#[test]
fn a_rewritten_writer_keeps_its_checkpoints_and_rejects_incomplete_output() -> Result<()> {
    let child = Arc::new(EmptyExec::new(iceberg_action_schema()?));
    let mut plan = IcebergCommitExec::new(
        child.clone(),
        Url::parse("s3://example/events/").map_err(external_error)?,
        Some(target("v1")),
        SnapshotUpdateKind::FastAppend,
    )
    .with_output(CommandOutput::Appended)
    .with_expected_table_uuid(Some(uuid::Uuid::nil()));
    let state = Arc::new(BufferedCommit::Writer {
        rows: 3,
        layout: (7, 9),
        producers: Mutex::new(Some(vec![ProducerBatch {
            producer: uuid::Uuid::nil(),
            sequence: 5,
            digest: "a".repeat(64),
            rows: 2,
        }])),
    });
    plan.buffered = Some(Arc::clone(&state));
    let options = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
    let rewritten = Arc::new(plan).replace_children(vec![child], options)?;
    let Some(commit) = rewritten.downcast_ref::<IcebergCommitExec>() else {
        return internal_err!("lost the commit");
    };
    assert!(commit.has_buffered_state());
    assert!(commit.take_prepared()?.is_none());
    let mut output = WriterOutput {
        meta: Some(job("v1", 100)),
        ..Default::default()
    };
    assert!(state.finish_writer(&mut output).is_err());
    let mut file = super::super::catalog_outcome_tests::data_file();
    file.record_count = 3;
    output.data.push(file);
    let Some(rewritten) = &commit.buffered else {
        return internal_err!("lost the checkpoints");
    };
    rewritten.finish_writer(&mut output)?;
    assert_eq!(output.producers.len(), 1);
    assert_eq!(output.producers[0].sequence, 5);
    assert!(state.finish_writer(&mut output).is_err());
    Ok(())
}
