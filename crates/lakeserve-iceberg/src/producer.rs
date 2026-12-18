//! One durable high-water mark per producer, independent of snapshot retention.
//! Only the commit loop can advance it, in the same swap that adds the files.
//! A queued request's earlier lookup is useful for replay, never permission to write.

use std::collections::HashMap;

use datafusion::common::{Result, plan_err};
use datafusion::prelude::SessionContext;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::cache::IcebergMetadataCache;
use crate::catalog_tables::load_iceberg_table;
use crate::lake_source::metadata_location_from_properties;
use crate::utils::external_error;

// Reserved by the Iceberg DDL paths. Never evict a producer to make room:
// a delayed sequence zero must not be accepted as a new stream.
const PREFIX: &str = "__lakeserve.producer.v1.";
const MAX_PRODUCERS: usize = 1024;

/// Producer state belongs to the versioned metadata. Keep it out of
/// catalog display properties and plans which get cloned for every insert.
pub fn is_checkpoint_property(key: &str) -> bool {
    key.starts_with(PREFIX)
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Checkpoint {
    pub sequence: u64,
    pub digest: String,
    pub rows: u64,
    pub snapshot_id: i64,
}

/// Metadata that travels with a single statement even when jobs share a snapshot.
#[derive(Debug)]
pub struct ProducerBatch {
    pub producer: Uuid,
    pub sequence: u64,
    pub digest: String,
    pub rows: u64,
}

fn read(value: &str) -> Result<Checkpoint> {
    let checkpoint: Checkpoint = serde_json::from_str(value).map_err(external_error)?;
    if checkpoint.rows == 0
        || checkpoint.snapshot_id <= 0
        || checkpoint.digest.len() != 64
        || !checkpoint.digest.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return plan_err!("Invalid Iceberg producer checkpoint");
    }
    Ok(checkpoint)
}

/// The schema lookup normally just read this exact metadata file. Only use
/// the Iceberg metadata, never properties supplied by the client or catalog.
pub async fn checkpoint(
    ctx: &SessionContext,
    table: &[String],
    uuid: Uuid,
    properties: &[(String, String)],
    producer: Uuid,
) -> Result<Option<Checkpoint>> {
    let lookup = |metadata: &crate::spec::TableMetadata| {
        if metadata.table_uuid != Some(uuid) {
            return plan_err!("Iceberg table changed while loading producer checkpoint");
        }
        match metadata.properties.get(&format!("{PREFIX}{producer}")) {
            Some(value) => read(value).map(Some),
            None if full(&metadata.properties, 1) => {
                plan_err!("Iceberg producer limit reached ({MAX_PRODUCERS})")
            }
            None => Ok(None),
        }
    };
    if let Some(location) = metadata_location_from_properties(properties)
        && let Some(metadata) =
            IcebergMetadataCache::of(ctx.state_ref().read().config())?.table_metadata(&location)
    {
        return lookup(&metadata);
    }
    let manager = ctx.extension::<CatalogManager>()?;
    let name = manager
        .resolve_fully_qualified_object_name(table)
        .map_err(external_error)?;
    manager.refresh_table(&name).await.map_err(external_error)?;
    let Some(table) = load_iceberg_table(ctx, &name).await? else {
        return plan_err!("Iceberg table disappeared while loading producer checkpoint");
    };
    lookup(table.metadata())
}

fn full(properties: &HashMap<String, String>, new: usize) -> bool {
    properties.len() + new > MAX_PRODUCERS
        && properties
            .keys()
            .filter(|key| key.starts_with(PREFIX))
            .count()
            + new
            > MAX_PRODUCERS
}

/// A race invalidates the entire prepared append. Files can mix producers,
/// so acknowledging the winner's snapshot for the group would lose rows.
/// The caller abandons the files and tells every sender to retry.
pub(crate) fn updates(
    properties: &HashMap<String, String>,
    batches: &[ProducerBatch],
    snapshot_id: i64,
) -> Result<Option<HashMap<String, String>>> {
    let mut updates = HashMap::with_capacity(batches.len());
    let mut new = 0;
    for batch in batches {
        let key = format!("{PREFIX}{}", batch.producer);
        let next = match properties.get(&key) {
            Some(value) => read(value)?.sequence.checked_add(1),
            None => {
                new += 1;
                Some(0)
            }
        };
        if next != Some(batch.sequence) {
            return Ok(None);
        }
        let checkpoint = Checkpoint {
            sequence: batch.sequence,
            digest: batch.digest.clone(),
            rows: batch.rows,
            snapshot_id,
        };
        let value = serde_json::to_string(&checkpoint).map_err(external_error)?;
        if updates.insert(key, value).is_some() {
            return Ok(None);
        }
    }
    if new != 0 && full(properties, new) {
        return plan_err!("Iceberg producer limit reached ({MAX_PRODUCERS})");
    }
    Ok(Some(updates))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn batch(producer: u128, sequence: u64) -> ProducerBatch {
        ProducerBatch {
            producer: Uuid::from_u128(producer),
            sequence,
            digest: "a".repeat(64),
            rows: 2,
        }
    }

    #[test]
    fn a_rebase_cannot_admit_a_partial_group_or_reuse_a_sequence() {
        let empty = HashMap::new();
        let group = [batch(1, 0), batch(2, 0)];
        let committed = updates(&empty, &group, 10).unwrap().unwrap();
        assert_eq!(committed.len(), 2);
        for v in committed.values() {
            let mark = read(v).unwrap();
            assert_eq!((mark.rows, mark.sequence, mark.snapshot_id), (2, 0, 10));
        }
        assert!(updates(&committed, &group, 11).unwrap().is_none());
        assert!(
            updates(&committed, &[batch(1, 1), batch(2, 0)], 11)
                .unwrap()
                .is_none()
        );
        assert!(
            updates(&committed, &[batch(1, 1), batch(1, 1)], 11)
                .unwrap()
                .is_none()
        );
        assert!(updates(&committed, &[batch(1, 2)], 11).unwrap().is_none());
        assert!(
            updates(&committed, &[batch(1, 1), batch(2, 1)], 11)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn corrupt_or_exhausted_producers_never_reset() {
        let mut props = HashMap::new();
        let key = format!("{PREFIX}{}", Uuid::from_u128(1));
        props.insert(key.clone(), "invalid".into());
        assert!(updates(&props, &[batch(1, 0)], 2).is_err());
        let mark = Checkpoint {
            sequence: u64::MAX,
            digest: "b".repeat(64),
            rows: 1,
            snapshot_id: 1,
        };
        props.insert(key, serde_json::to_string(&mark).unwrap());
        assert!(updates(&props, &[batch(1, 0)], 2).unwrap().is_none());
    }

    #[test]
    fn reaching_capacity_preserves_existing_streams() {
        let group = (0..MAX_PRODUCERS)
            .map(|n| batch(n as u128, 0))
            .collect::<Vec<_>>();
        let committed = updates(&HashMap::new(), &group, 1).unwrap().unwrap();
        assert!(updates(&committed, &[batch(1, 1)], 2).unwrap().is_some());
        assert!(updates(&committed, &[batch(u128::MAX, 0)], 2).is_err());
    }
}
