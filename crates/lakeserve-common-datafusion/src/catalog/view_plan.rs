use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use datafusion_common::DFSchemaRef;
use datafusion_expr::{LogicalPlan, TableSource};
use lakeserve_common::spec;

/// The resolved plan of a temporary view, with the reads that a query of the view repeats: what a
/// source knows of its table, such as an Iceberg table's snapshot, is what it was when the source
/// was made.
#[derive(Clone)]
pub struct ViewPlan {
    plan: Arc<LogicalPlan>,
    reads: Arc<[ViewRead]>,
    /// For each column, the DataFrames of the session that have it, by their plan IDs, and its
    /// position in the output of each.
    plan_columns: Arc<[BTreeMap<i64, usize>]>,
}

impl ViewPlan {
    pub fn new(plan: Arc<LogicalPlan>, reads: Vec<ViewRead>) -> Self {
        Self {
            plan,
            reads: reads.into(),
            plan_columns: Arc::new([]),
        }
    }

    pub fn with_plan_columns(self, plan_columns: Vec<BTreeMap<i64, usize>>) -> Self {
        Self {
            plan_columns: plan_columns.into(),
            ..self
        }
    }

    pub fn plan_columns(&self) -> &[BTreeMap<i64, usize>] {
        &self.plan_columns
    }

    /// The plan as it was when the view was created.
    pub fn plan(&self) -> &Arc<LogicalPlan> {
        &self.plan
    }

    pub fn schema(&self) -> &DFSchemaRef {
        self.plan.schema()
    }

    pub fn reads(&self) -> &[ViewRead] {
        &self.reads
    }
}

/// A plan that reads nothing that changes, or whose sources follow what they read.
impl From<Arc<LogicalPlan>> for ViewPlan {
    fn from(plan: Arc<LogicalPlan>) -> Self {
        Self::new(plan, vec![])
    }
}

impl PartialEq for ViewPlan {
    fn eq(&self, other: &Self) -> bool {
        self.plan == other.plan
    }
}

impl Eq for ViewPlan {}

impl fmt::Debug for ViewPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ViewPlan")
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

/// A read of a view's query: what was asked for, and the source that it gave in the view's plan.
#[derive(Clone)]
pub struct ViewRead {
    /// The read, naming a table in full so that it means the same in any database.
    pub read: spec::ReadType,
    pub source: Arc<dyn TableSource>,
    /// The names of the metadata columns that the source has after the table's own.
    pub metadata_columns: BTreeSet<String>,
    /// The ID of the only session that has the table, if its catalog is of one session.
    pub only_in_session: Option<String>,
}

impl fmt::Debug for ViewRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Its options may hold secrets.
        f.debug_struct("ViewRead").finish_non_exhaustive()
    }
}
