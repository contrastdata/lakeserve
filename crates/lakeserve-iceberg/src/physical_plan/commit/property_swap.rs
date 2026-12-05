//! A table property that a commit moves together with its snapshot.

use std::fmt;

use datafusion_common::{DataFusionError, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::spec::{TableMetadata, TableUpdate};

/// A compare-and-set of one table property, made in the same metadata commit as a write's
/// snapshot: the commit goes through only onto a table whose property `key` is `expected`
/// (`None`: not set), and sets it to `value`. Every attempt of the commit compares again on the
/// metadata it builds on, so a commit that is retried onto a newer table state fails once another
/// writer has moved the property.
///
/// What makes the comparison and the commit one step is the catalog's own check that the table
/// did not change under the attempt: the create-only write of the next metadata file, the swap of
/// the metadata location, or the requirement on the main branch of an Iceberg REST commit. The
/// last does not see a commit that changes properties only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PropertySwap {
    pub key: String,
    pub expected: Option<String>,
    pub value: String,
    /// The table the swap is meant for, when the writer knows it: a table of the same name
    /// with another UUID, as after `DROP TABLE` and `CREATE TABLE`, refuses the commit.
    pub table_uuid: Option<Uuid>,
}

impl PropertySwap {
    /// Compares with `metadata` and sets the property in it. Returns the update that does the
    /// same in a catalog commit.
    pub(crate) fn apply(&self, metadata: &mut TableMetadata) -> Result<TableUpdate> {
        let found = metadata.properties.get(&self.key);
        let replaced = self.table_uuid.is_some() && metadata.table_uuid != self.table_uuid;
        if replaced || found != self.expected.as_ref() {
            return Err(DataFusionError::External(Box::new(PropertySwapConflict {
                key: self.key.clone(),
                expected: self.expected.clone(),
                found: found.cloned(),
                replaced,
            })));
        }
        metadata
            .properties
            .insert(self.key.clone(), self.value.clone());
        Ok(TableUpdate::SetProperties {
            updates: [(self.key.clone(), self.value.clone())].into(),
        })
    }
}

/// The error of a commit whose [`PropertySwap`] found another value. Nothing was committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PropertySwapConflict {
    pub key: String,
    pub expected: Option<String>,
    pub found: Option<String>,
    /// Whether the table is not the one the swap was meant for.
    pub replaced: bool,
}

impl PropertySwapConflict {
    /// The conflict that `error` reports, however the engine wrapped it.
    pub fn of(error: &DataFusionError) -> Option<&Self> {
        match error {
            DataFusionError::External(error) => error.downcast_ref(),
            DataFusionError::Context(_, error) | DataFusionError::Diagnostic(_, error) => {
                Self::of(error)
            }
            DataFusionError::Shared(error) => Self::of(error),
            _ => None,
        }
    }
}

impl fmt::Display for PropertySwapConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = |value: &Option<String>| match value {
            Some(value) => format!("{value:?}"),
            None => "not set".to_string(),
        };
        if self.replaced {
            return f.write_str("the table was replaced by another of its name");
        }
        write!(
            f,
            "the table property {} is {}, and the commit expects it to be {}",
            self.key,
            value(&self.found),
            value(&self.expected)
        )
    }
}

impl std::error::Error for PropertySwapConflict {}
