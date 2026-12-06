//! `GET /v1/maintenance`: what the scheduler knows of each table and what it last did.

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::{Response, StatusCode};
use lakeserve_maintenance::{
    Debt, Outcome, Phase, PlanKey, RunRecord, RunResult, TableStatus, TierDebt,
};
use lakeserve_memory::Area;
use serde_json::{Value, json};

use super::MaintenanceService;
use crate::http::json_response;

pub(crate) fn get(service: Option<&MaintenanceService>) -> Response<Full<Bytes>> {
    match service {
        Some(service) => json_response(StatusCode::OK, status_json(service)),
        None => json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({
                "session": null,
                "error": "maintenance is off: set maintenance.enabled, or run `lakeserve start`",
            }),
        ),
    }
}

/// The scheduler at this moment.
pub(crate) fn status_json(service: &MaintenanceService) -> Value {
    let status = service.status();
    let tables: Vec<Value> = status
        .tables
        .iter()
        .map(|table| table_json(service, table))
        .collect();
    let counters: serde_json::Map<String, Value> = service
        .counters()
        .into_iter()
        .map(|(name, _, value)| (name.to_string(), json!(value)))
        .collect();
    json!({
        "catalogs": service.catalogs(),
        "running": status.running,
        "counters": counters,
        "memory": crate::ingest::http::memory_json([Area::Maintenance]),
        "tables": tables,
    })
}

fn tier_json(tier: &TierDebt) -> Value {
    json!({ "files": tier.files, "bytes": tier.bytes })
}

fn debt_json(debt: &Debt) -> Value {
    json!({
        "target_file_size_bytes": debt.target_file_size_bytes,
        "partitions": debt.partitions,
        "l0": tier_json(&debt.l0),
        "l1": tier_json(&debt.l1),
        "l2": tier_json(&debt.l2),
        "worst_partition_small_files": debt.worst_partition_small_files,
        "worst_partition_small_bytes": debt.worst_partition_small_bytes,
        "delete_files": debt.delete_files,
        "hollow_data_files": debt.hollow_data_files,
        "snapshots": debt.snapshots,
        "expirable_snapshots": debt.expirable_snapshots,
        "manifests": debt.manifests,
        "excess_manifests": debt.excess_manifests,
    })
}

fn outcome_json(outcome: &Outcome) -> Value {
    match *outcome {
        Outcome::RewriteDataFiles {
            rewritten_data_files,
            added_data_files,
            rewritten_bytes,
            failed_data_files,
            removed_delete_files,
        } => json!({
            "rewritten_data_files": rewritten_data_files,
            "added_data_files": added_data_files,
            "rewritten_bytes": rewritten_bytes,
            "failed_data_files": failed_data_files,
            "removed_delete_files": removed_delete_files,
        }),
        Outcome::ExpireSnapshots {
            deleted_data_files,
            deleted_delete_files,
            deleted_manifests,
            deleted_manifest_lists,
            deleted_statistics_files,
        } => json!({
            "deleted_data_files": deleted_data_files,
            "deleted_delete_files": deleted_delete_files,
            "deleted_manifests": deleted_manifests,
            "deleted_manifest_lists": deleted_manifest_lists,
            "deleted_statistics_files": deleted_statistics_files,
        }),
        Outcome::RewriteManifests {
            rewritten_manifests,
            added_manifests,
        } => json!({
            "rewritten_manifests": rewritten_manifests,
            "added_manifests": added_manifests,
        }),
    }
}

fn run_json(service: &MaintenanceService, table: &TableStatus, run: &RunRecord) -> Value {
    let (result, outcome, error) = match &run.result {
        RunResult::Done(outcome) => ("done", Some(outcome), None),
        RunResult::NoProgress(outcome) => ("no_progress", Some(outcome), None),
        RunResult::Conflict(error) => ("conflict", None, Some(error)),
        RunResult::Failed(error) => ("failed", None, Some(error)),
    };
    json!({
        "reason": run.reason.as_str(),
        "procedure": run.action.procedure(),
        "statement": service.backend.statement(&table.table, &run.action),
        "input_files": run.input_files,
        "input_bytes": run.input_bytes,
        "started_at_ms": run.started_at_ms,
        "duration_ms": u64::try_from(run.duration.as_millis()).unwrap_or(u64::MAX),
        "result": result,
        "side": run.side,
        "outcome": outcome.map(outcome_json),
        "error": error,
    })
}

fn blocked_json(key: &PlanKey) -> String {
    match key {
        PlanKey::Rewrite { partition, pass } => format!(
            "rewrite_data_files ({pass:?}) of partition {:?} of spec {}",
            partition.values, partition.spec_id
        ),
        PlanKey::ExpireSnapshots => "expire_snapshots".to_string(),
        PlanKey::RewriteManifests => "rewrite_manifests".to_string(),
    }
}

fn table_json(service: &MaintenanceService, table: &TableStatus) -> Value {
    let counters = &table.counters;
    json!({
        "table": table.table.to_string(),
        "pressure": table.pressure.as_str(),
        "phase": match table.phase {
            Phase::Idle => "idle",
            Phase::Queued => "queued",
            Phase::Running => "running",
            Phase::Backoff => "backoff",
        },
        "checked_at_ms": table.checked_at_ms,
        "debt": table.debt.as_ref().map(debt_json),
        "consecutive_failures": table.consecutive_failures,
        "last_error": table.last_error,
        "blocked": table.blocked.iter().map(blocked_json).collect::<Vec<_>>(),
        "recent_runs": table
            .recent_runs
            .iter()
            .map(|run| run_json(service, table, run))
            .collect::<Vec<_>>(),
        "counters": {
            "state_reads": counters.state_reads,
            "actions": counters.actions,
            "side_actions": counters.side_actions,
            "conflicts": counters.conflicts,
            "failures": counters.failures,
            "stalls": counters.stalls,
            "rewritten_data_files": counters.rewritten_data_files,
            "added_data_files": counters.added_data_files,
            "rewritten_bytes": counters.rewritten_bytes,
            "notified_commits": counters.notified_commits,
            "notified_files": counters.notified_files,
            "notified_bytes": counters.notified_bytes,
            "write_amplification": counters.write_amplification(),
        },
    })
}
