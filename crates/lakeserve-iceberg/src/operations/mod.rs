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

pub mod action;
pub mod bootstrap;
pub mod commit_branch;
pub mod commit_retry;
pub(crate) mod dangling_deletes;
mod dv_merge;
pub mod helpers;
pub(crate) mod manifest_merge;
pub(crate) mod manifest_rewrite;
mod manifests;
pub mod metadata_commit;
pub mod purge;
pub mod snapshot;
pub mod staged;
pub mod statement;
pub mod statistics_file;
pub(crate) mod summary;
pub mod write;

pub use action::*;
pub use bootstrap::*;
pub use commit_branch::CommitBranch;
pub use snapshot::*;
pub use statement::CommitStatement;

use crate::spec::{FormatVersion, Snapshot};

/// The state of a table that a commit adds a snapshot to.
pub struct Transaction {
    table_uri: String,
    parent: Option<Snapshot>,
    last_sequence_number: i64,
}

impl Transaction {
    /// Adds a snapshot after `parent`, or the first one.
    pub fn new(table_uri: String, parent: Option<Snapshot>, last_sequence_number: i64) -> Self {
        Self {
            table_uri,
            parent,
            last_sequence_number,
        }
    }

    pub fn table_uri(&self) -> &str {
        &self.table_uri
    }

    pub fn parent(&self) -> Option<&Snapshot> {
        self.parent.as_ref()
    }

    pub fn next_sequence_number(&self, format_version: FormatVersion) -> Result<i64, String> {
        if format_version == FormatVersion::V1 {
            return Ok(0);
        }
        self.last_sequence_number.checked_add(1).ok_or_else(|| {
            "cannot allocate Iceberg snapshot sequence number: table sequence is exhausted"
                .to_string()
        })
    }
}
