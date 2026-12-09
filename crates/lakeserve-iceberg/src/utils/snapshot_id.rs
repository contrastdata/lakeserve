// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashSet;
use std::sync::{Mutex, PoisonError};

use datafusion::prelude::SessionConfig;
use uuid::Uuid;

use crate::spec::TableMetadata;

/// The IDs of the snapshots that statements of the sessions holding this extension planned, by
/// which a server subsystem that commits through those sessions, such as table maintenance,
/// recognises its own commits among a table's snapshots.
#[derive(Debug, Default)]
pub struct GeneratedSnapshotIds {
    ids: Mutex<HashSet<i64>>,
}

impl GeneratedSnapshotIds {
    /// Whether a statement of these sessions planned the snapshot `snapshot_id`.
    pub fn contains(&self, snapshot_id: i64) -> bool {
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&snapshot_id)
    }

    /// Forgets the IDs that `keep` rejects, such as those of snapshots already seen.
    pub fn retain(&self, keep: impl FnMut(&i64) -> bool) {
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(keep);
    }

    fn insert(&self, snapshot_id: i64) {
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(snapshot_id);
    }
}

/// A new snapshot ID for a statement of a session with `config`, recorded in its
/// [`GeneratedSnapshotIds`] if it has them.
pub fn generate_session_snapshot_id(config: &SessionConfig) -> i64 {
    let snapshot_id = generate_snapshot_id();
    if let Some(ids) = config.get_extension::<GeneratedSnapshotIds>() {
        ids.insert(snapshot_id);
    }
    snapshot_id
}

/// Generate a unique snapshot ID from a UUID.
pub fn generate_snapshot_id() -> i64 {
    let (lhs, rhs) = Uuid::new_v4().as_u64_pair();
    let snapshot_id = (lhs ^ rhs) as i64;
    if snapshot_id < 0 {
        -snapshot_id
    } else {
        snapshot_id
    }
}

/// Generate a unique snapshot ID that doesn't conflict with existing snapshots.
pub fn generate_unique_snapshot_id(table_metadata: &TableMetadata) -> i64 {
    let mut snapshot_id = generate_snapshot_id();

    while table_metadata
        .snapshots
        .iter()
        .any(|s| s.snapshot_id() == snapshot_id)
    {
        snapshot_id = generate_snapshot_id();
    }

    snapshot_id
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn test_generate_snapshot_id_is_positive() {
        for _ in 0..1000 {
            let id = generate_snapshot_id();
            assert!(id > 0, "Snapshot ID should be positive: {}", id);
        }
    }

    #[test]
    fn test_generate_snapshot_id_uniqueness() {
        let mut ids = HashSet::new();
        let count = 10000;

        for _ in 0..count {
            let id = generate_snapshot_id();
            assert!(ids.insert(id), "Generated duplicate snapshot ID: {}", id);
        }

        assert_eq!(ids.len(), count, "Should generate {} unique IDs", count);
    }

    #[test]
    fn test_generate_snapshot_id_distribution() {
        let mut ids = Vec::new();
        for _ in 0..100 {
            ids.push(generate_snapshot_id());
        }

        for i in 1..ids.len() {
            assert_ne!(ids[i], ids[i - 1], "Consecutive IDs should be different");
        }
    }
}
