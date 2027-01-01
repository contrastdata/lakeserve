//! Which snapshots a read of a table's changes reads: those after one snapshot or time, up to
//! another.

use std::collections::HashMap;

use datafusion::common::{Result, plan_datafusion_err, plan_err};

use super::Table;
use crate::datasource::scan::IcebergScan;
use crate::datasource::scan::changes::Changes;
use crate::options::r#gen::IcebergReadOptions;
use crate::spec::{Operation, Snapshot, TableMetadata};

/// `end` and the snapshots before it that the table still has, newest first.
fn history<'a>(
    metadata: &'a TableMetadata,
    end: &'a Snapshot,
) -> impl Iterator<Item = &'a Snapshot> {
    let by_id: HashMap<i64, &Snapshot> = (metadata.snapshots.iter())
        .map(|snapshot| (snapshot.snapshot_id(), snapshot))
        .collect();
    // A snapshot has one parent, so a walk longer than the table has snapshots is a cycle.
    let most = by_id.len();
    std::iter::successors(Some(end), move |snapshot| {
        by_id.get(&snapshot.parent_snapshot_id()?).copied()
    })
    .take(most)
}

/// The snapshots after the one with id `start` up to `end`, newest first. The start itself may
/// have expired.
fn snapshots_after<'a>(
    metadata: &'a TableMetadata,
    start: i64,
    end: &'a Snapshot,
) -> Result<Vec<&'a Snapshot>> {
    let mut snapshots = vec![];
    for snapshot in history(metadata, end) {
        snapshots.push(snapshot);
        if snapshot.parent_snapshot_id() == Some(start) {
            return Ok(snapshots);
        }
    }
    plan_err!(
        "Starting snapshot (exclusive) {start} is not a parent ancestor of end snapshot {}",
        end.snapshot_id()
    )
}

/// What the appends after the snapshot with id `start` up to `end` added.
pub(super) fn appends_after(
    metadata: &TableMetadata,
    start: i64,
    end: &Snapshot,
) -> Result<Changes> {
    let snapshots = (snapshots_after(metadata, start, end)?.into_iter())
        .filter(|snapshot| snapshot.summary().operation == Operation::Append)
        .cloned()
        .collect();
    Ok(Changes {
        snapshots,
        deletions: false,
    })
}

impl Table {
    /// The scan of the metadata table `changes`: the rows that the snapshots between those that
    /// `options` name inserted and deleted, without those that only rewrote files.
    pub(crate) fn changes(
        &self,
        options: &IcebergReadOptions,
        string_views: bool,
    ) -> Result<IcebergScan> {
        let schema = (self.metadata.current_schema().cloned())
            .ok_or_else(|| plan_datafusion_err!("No current schema found in table metadata"))?;
        let mut snapshots = self.changing_snapshots(options)?;
        snapshots.retain(|snapshot| snapshot.summary().operation != Operation::Replace);
        let (url, specs) = (
            self.table_url.to_string(),
            self.metadata.partition_specs.clone(),
        );
        let spec_id = self.metadata.default_spec_id;
        let mut scan = match snapshots.first() {
            Some(last) => IcebergScan::new(url, schema, (*last).clone(), specs, spec_id)?,
            None => IcebergScan::new_empty(url, schema, specs, spec_id)?,
        };
        scan.set_table_metadata(&self.metadata, self.text_indexes)?;
        scan.with_string_views(string_views).of_changes(Changes {
            snapshots: snapshots.into_iter().rev().cloned().collect(),
            deletions: true,
        })
    }

    /// The snapshots of the current one's history that `options` ask for, newest first.
    fn changing_snapshots(&self, options: &IcebergReadOptions) -> Result<Vec<&Snapshot>> {
        let metadata = self.metadata();
        let end = match options.end_snapshot_id {
            Some(id) => Some(
                (metadata.snapshots.iter())
                    .find(|snapshot| snapshot.snapshot_id() == id)
                    .ok_or_else(|| plan_datafusion_err!("Cannot find the end snapshot: {id}"))?,
            ),
            None => metadata.current_snapshot(),
        };
        let Some(end) = end else {
            return Ok(vec![]);
        };
        let mut snapshots = match options.start_snapshot_id {
            Some(start) => snapshots_after(metadata, start, end)?,
            None => history(metadata, end).collect(),
        };
        if let Some(start) = options.start_timestamp {
            // The snapshots between the start and the oldest may have expired.
            if let Some(oldest) = snapshots.last()
                && oldest.timestamp_ms() > start
                && oldest.parent_snapshot_id().is_some()
            {
                return plan_err!("Cannot find snapshot older than {start}");
            }
            snapshots.retain(|snapshot| snapshot.timestamp_ms() > start);
        }
        if let Some(end) = options.end_timestamp {
            snapshots.retain(|snapshot| snapshot.timestamp_ms() <= end);
        }
        Ok(snapshots)
    }
}
