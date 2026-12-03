//! The field IDs seen in recent selective Bloom probes on an opted-in Iceberg table.
//! Only the coordinator learns. It pins the ranking in each write plan for all writers.
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use datafusion::physical_expr::utils::Guarantee;
use datafusion_pruning::PruningPredicate;
use moka::sync::Cache;
use uuid::Uuid;

use crate::spec::{Schema, TableMetadata};

const PROPERTY: &str = "write.parquet.bloom-filter-workload-aware";
const LOOKUPS: usize = 64;
const MIN_LOOKUPS: usize = 8;
type Recent = Arc<Mutex<VecDeque<Vec<i32>>>>;
static TABLES: LazyLock<Cache<Uuid, Recent>> = LazyLock::new(|| {
    Cache::builder()
        .max_capacity(1024)
        .time_to_idle(Duration::from_secs(3600))
        .build()
});

pub(crate) fn table(metadata: &TableMetadata) -> Option<Uuid> {
    metadata.table_uuid.filter(|_| {
        metadata
            .properties
            .get(PROPERTY)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("true"))
    })
}

pub(crate) fn observe(table: Uuid, schema: &Schema, predicate: &PruningPredicate) {
    let mut ids = predicate
        .literal_guarantees()
        .iter()
        .filter(|g| g.guarantee == Guarantee::In)
        .filter_map(|g| schema.field_id_by_name(&g.column.name))
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        return;
    }
    let recent = TABLES.get_with(table, Recent::default);
    let mut scans = recent.lock().unwrap_or_else(|e| e.into_inner());
    if scans.len() == LOOKUPS {
        scans.pop_front();
    }
    scans.push_back(ids);
}

/// The field IDs of the recent lookups of `table`.
#[cfg(test)]
pub(crate) fn lookups(table: Uuid) -> Vec<Vec<i32>> {
    TABLES.get(&table).map_or_else(Vec::new, |scans| {
        let scans = scans.lock().unwrap_or_else(|e| e.into_inner());
        scans.iter().cloned().collect()
    })
}

pub(crate) fn ranked(metadata: &TableMetadata) -> Vec<i32> {
    let Some(scans) = table(metadata).and_then(|id| TABLES.get(&id)) else {
        return vec![];
    };
    let scans = scans.lock().unwrap_or_else(|e| e.into_inner());
    if scans.len() < MIN_LOOKUPS {
        return vec![];
    }
    let mut counts = HashMap::<i32, usize>::new();
    for field in scans.iter().flatten() {
        *counts.entry(*field).or_default() += 1;
    }
    let mut counts: Vec<_> = counts.into_iter().filter(|&(_, n)| n >= 2).collect();
    counts.sort_unstable_by_key(|&(id, n)| (std::cmp::Reverse(n), id));
    counts.into_iter().map(|(id, _)| id).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranking_requires_history_and_recurring_fields() -> serde_json::Result<()> {
        let id = Uuid::new_v4();
        let mut metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2, "table-uuid": id, "location": "memory:///table",
            "last-updated-ms": 0, "last-column-id": 3, "current-schema-id": 0, "schemas": []
        }))?;
        metadata.properties.insert(PROPERTY.into(), "true".into());
        let mut history = VecDeque::new();
        history.extend((0..MIN_LOOKUPS - 1).map(|_| vec![2, 3]));
        TABLES.insert(id, Arc::new(Mutex::new(history.clone())));
        assert!(ranked(&metadata).is_empty());

        history.push_back(vec![1, 3]);
        TABLES.insert(id, Arc::new(Mutex::new(history)));
        assert_eq!(ranked(&metadata), [3, 2]);
        metadata.properties.clear();
        assert!(ranked(&metadata).is_empty());
        Ok(())
    }
}
