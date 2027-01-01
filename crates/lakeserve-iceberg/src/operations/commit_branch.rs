use std::borrow::Cow;
use std::collections::HashMap;

use datafusion::common::{DataFusionError, Result, plan_err};
use serde::{Deserialize, Serialize};

use crate::spec::snapshots::{MAIN_BRANCH, SnapshotReference};
use crate::spec::{TableMetadata, TableRequirement};

/// The branch a write commits its snapshot to: `main`, unless the write names another.
///
/// A write is planned, validated and prepared on the table as its branch has it ([`Self::view`]),
/// where the branch's head is the current snapshot. Only the references that the commit checks and
/// sets name the branch itself.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CommitBranch(String);

impl Default for CommitBranch {
    fn default() -> Self {
        Self(MAIN_BRANCH.to_string())
    }
}

impl From<String> for CommitBranch {
    fn from(name: String) -> Self {
        Self(name)
    }
}

impl CommitBranch {
    /// The branch `name`, which the table must have, or `main` if the write names none.
    pub(crate) fn of_write(name: Option<&str>, table: Option<&TableMetadata>) -> Result<Self> {
        let branch = name.map_or_else(Self::default, |name| Self(name.to_string()));
        match table {
            Some(metadata) => {
                branch.reference(metadata)?;
            }
            None if !branch.is_main() => return Err(branch.missing()),
            None => {}
        }
        Ok(branch)
    }

    pub fn name(&self) -> &str {
        &self.0
    }

    pub fn is_main(&self) -> bool {
        self.0 == MAIN_BRANCH
    }

    fn missing(&self) -> DataFusionError {
        DataFusionError::Plan(format!("Cannot use branch (does not exist): {}", self.0))
    }

    /// The table's reference of the branch. `main` has none until the first commit, or where an
    /// older writer left it out.
    pub(crate) fn reference<'a>(
        &self,
        metadata: &'a TableMetadata,
    ) -> Result<Option<&'a SnapshotReference>> {
        match metadata.refs.get(&self.0) {
            Some(reference) if !reference.is_branch() => plan_err!(
                "{} is a tag, not a branch. Tags cannot be targets for producing snapshots",
                self.0
            ),
            None if !self.is_main() => Err(self.missing()),
            reference => Ok(reference),
        }
    }

    /// The table with the branch's head as its current snapshot.
    pub(crate) fn view<'a>(&self, metadata: &'a TableMetadata) -> Result<Cow<'a, TableMetadata>> {
        let reference = self.reference(metadata)?;
        let Some(reference) = reference.filter(|_| !self.is_main()) else {
            return Ok(Cow::Borrowed(metadata));
        };
        Ok(Cow::Owned(TableMetadata {
            current_snapshot_id: Some(reference.snapshot_id),
            refs: HashMap::from([(MAIN_BRANCH.to_string(), reference.clone())]),
            ..metadata.clone()
        }))
    }

    /// That the branch's head is still `snapshot_id`, or that it has none.
    pub(crate) fn requirement(&self, snapshot_id: Option<i64>) -> TableRequirement {
        TableRequirement::RefSnapshotIdMatch {
            r#ref: self.0.clone(),
            snapshot_id,
        }
    }
}
