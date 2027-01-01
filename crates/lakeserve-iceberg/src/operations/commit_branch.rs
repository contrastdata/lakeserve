use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

use datafusion::common::{DataFusionError, Result, not_impl_err, plan_err};
use serde::{Deserialize, Serialize};

use crate::operations::summary::WAP_ID;
use crate::options::r#gen::IcebergWriteOptions;
use crate::properties::write_audit_publish;
use crate::spec::snapshots::{MAIN_BRANCH, SnapshotReference};
use crate::spec::{TableMetadata, TableRequirement};

/// The branch a write commits its snapshot to, `main` unless the write names another, and what the
/// write says about that snapshot.
///
/// A write is planned, validated and prepared on the table as its branch has it ([`Self::view`]),
/// where the branch's head is the current snapshot. Only the references that the commit checks and
/// sets name the branch itself.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CommitBranch {
    name: String,
    /// The table had no such branch when the write was planned, so its commit creates it from
    /// `main`.
    #[serde(default)]
    create: bool,
    /// The write-audit-publish id that the snapshot is staged under: the table gets the snapshot
    /// and no reference to it, for `publish_changes` to make it current.
    #[serde(default)]
    staged_as: Option<String>,
    /// The properties that the write adds to the snapshot's summary.
    #[serde(default)]
    summary: BTreeMap<String, String>,
}

impl Default for CommitBranch {
    fn default() -> Self {
        Self::from(MAIN_BRANCH.to_string())
    }
}

impl From<String> for CommitBranch {
    fn from(name: String) -> Self {
        Self {
            name,
            create: false,
            staged_as: None,
            summary: BTreeMap::new(),
        }
    }
}

impl CommitBranch {
    /// The branch that a write with `options` to `table` commits to. The write's own branch goes
    /// before the session's for write-audit-publish, which only counts in a table that enables it.
    pub(crate) fn of_write(options: &IcebergWriteOptions, table: &TableMetadata) -> Result<Self> {
        let audited = write_audit_publish(&table.properties);
        let wap_branch = options.wap_branch.as_deref().filter(|_| audited);
        let wap_id = options.wap_id.as_deref().filter(|_| audited);
        let mut branch = match (options.write_branch.as_deref(), wap_branch, wap_id) {
            (Some(name), _, _) => Self::from(name.to_string()),
            (None, Some(branch), Some(id)) => {
                return plan_err!(
                    "Cannot set both WAP ID and branch, but got ID [{id}] and branch [{branch}]"
                );
            }
            (None, Some(name), None) => Self {
                create: !table.refs.contains_key(name),
                ..Self::from(name.to_string())
            },
            (None, None, _) => Self::default(),
        };
        branch.staged_as = wap_id.map(str::to_string);
        branch.summary.clone_from(&options.snapshot_property);
        branch.reference(table)?;
        Ok(branch)
    }

    /// The branch that a write with `options` commits the first snapshot of a new table to, which
    /// gets `properties`.
    pub(crate) fn of_new_table(
        options: &IcebergWriteOptions,
        properties: &[(String, String)],
    ) -> Result<Self> {
        if let Some(name) = options
            .write_branch
            .as_deref()
            .filter(|n| *n != MAIN_BRANCH)
        {
            return Err(Self::from(name.to_string()).missing());
        }
        if (options.wap_branch.is_some() || options.wap_id.is_some())
            && write_audit_publish(&properties.iter().cloned().collect())
        {
            return not_impl_err!(
                "Creating a table that sets `write.wap.enabled=true` with its rows while `spark.wap.id` or `spark.wap.branch` is set; create the table first"
            );
        }
        Ok(Self {
            summary: options.snapshot_property.clone(),
            ..Self::default()
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether it is `main`, the commit makes its snapshot current and the write says nothing more.
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    pub(crate) fn staged_as(&self) -> Option<&str> {
        self.staged_as.as_deref()
    }

    pub(crate) fn with_summary_property(mut self, key: &str, value: String) -> Self {
        self.summary.insert(key.to_string(), value);
        self
    }

    /// The properties that the write adds to the snapshot's summary.
    pub(crate) fn summary(&self) -> impl Iterator<Item = (&str, &str)> {
        let staged_as = self.staged_as().map(|id| (WAP_ID, id));
        let named = self.summary.iter().map(|(key, value)| (&**key, &**value));
        staged_as.into_iter().chain(named)
    }

    fn is_main(&self) -> bool {
        self.name == MAIN_BRANCH
    }

    fn missing(&self) -> DataFusionError {
        DataFusionError::Plan(format!("Cannot use branch (does not exist): {}", self.name))
    }

    /// The table's reference of the branch. `main` has none until the first commit, or where an
    /// older writer left it out.
    pub(crate) fn reference<'a>(
        &self,
        metadata: &'a TableMetadata,
    ) -> Result<Option<&'a SnapshotReference>> {
        match metadata.refs.get(&self.name) {
            Some(reference) if !reference.is_branch() => plan_err!(
                "{} is a tag, not a branch. Tags cannot be targets for producing snapshots",
                self.name
            ),
            None if !self.is_main() && !self.create => Err(self.missing()),
            reference => Ok(reference),
        }
    }

    /// The table with the branch's head as its current snapshot, or `main`'s if the commit creates
    /// the branch.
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

    /// What a commit requires of the references, if it adds to the snapshot `parent` of the branch
    /// as the table has it at `reference`: that the branch is still there. A staged snapshot
    /// changes no reference and requires nothing.
    pub(crate) fn requirements(
        &self,
        reference: Option<&SnapshotReference>,
        parent: Option<i64>,
    ) -> Vec<TableRequirement> {
        let head = reference.map(|reference| reference.snapshot_id);
        self.head_requirement(if self.is_main() { parent } else { head })
    }

    /// What a write requires of the references that was planned on the branch's [`Self::view`],
    /// whose current snapshot is `current`.
    pub(crate) fn planned_requirements(&self, current: Option<i64>) -> Vec<TableRequirement> {
        self.head_requirement(current.filter(|_| !self.create))
    }

    fn head_requirement(&self, snapshot_id: Option<i64>) -> Vec<TableRequirement> {
        if self.staged_as.is_some() {
            return vec![];
        }
        vec![TableRequirement::RefSnapshotIdMatch {
            r#ref: self.name.clone(),
            snapshot_id,
        }]
    }
}
