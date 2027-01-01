use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use datafusion_expr::ScalarUDF;
use lakeserve_common_datafusion::catalog::ViewPlan;
use serde::{Deserialize, Serialize};

use crate::error::{CatalogError, CatalogObject, CatalogResult};

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogFunctionId(u64);

/// The ID of the tracked plan of a view. The IDs that tracking a plan returns, and their clones,
/// keep the plan tracked: once the last of them is dropped, with the command that holds it,
/// whether the command ran (once or again), was only explained, or failed before it ran, the
/// tracker no longer holds the plan, nor what it holds, such as a read's storage credentials.
#[derive(Clone, Serialize, Deserialize)]
pub struct CatalogViewPlanId {
    id: u64,
    #[serde(skip)]
    _lease: Option<Arc<PlanLease>>,
}

impl fmt::Debug for CatalogViewPlanId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CatalogViewPlanId").field(&self.id).finish()
    }
}

impl PartialEq for CatalogViewPlanId {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for CatalogViewPlanId {}

impl Hash for CatalogViewPlanId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl PartialOrd for CatalogViewPlanId {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.id.partial_cmp(&other.id)
    }
}

/// Removes a tracked plan when dropped.
struct PlanLease {
    id: u64,
    state: Weak<Mutex<CatalogObjectTrackerState>>,
}

impl Drop for PlanLease {
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade()
            && let Ok(mut state) = state.lock()
        {
            state.view_plans.remove(&self.id);
        }
    }
}

#[derive(Default)]
struct CatalogObjectTrackerState {
    next_function_id: u64,
    next_view_plan_id: u64,
    functions: HashMap<u64, ScalarUDF>,
    view_plans: HashMap<u64, ViewPlan>,
}

/// Tracks in-memory objects (UDFs and plans of views) that cannot be serialized directly,
/// assigning each a unique ID. The ID can then be stored in [`super::super::command::CatalogCommand`]
/// to allow the command itself to be serialized and deserialized, while the actual objects
/// are retrieved from this tracker at execution time.
#[derive(Default)]
pub struct CatalogObjectTracker {
    state: Arc<Mutex<CatalogObjectTrackerState>>,
}

impl CatalogObjectTracker {
    fn state(&self) -> CatalogResult<MutexGuard<'_, CatalogObjectTrackerState>> {
        self.state
            .lock()
            .map_err(|e| CatalogError::Internal(e.to_string()))
    }

    pub fn track_function(&self, udf: ScalarUDF) -> CatalogResult<CatalogFunctionId> {
        let mut state = self.state()?;
        let id = state.next_function_id;
        state.next_function_id += 1;
        state.functions.insert(id, udf);
        Ok(CatalogFunctionId(id))
    }

    pub fn get_tracked_function(&self, id: CatalogFunctionId) -> CatalogResult<ScalarUDF> {
        let state = self.state()?;
        state
            .functions
            .get(&id.0)
            .cloned()
            .ok_or_else(|| CatalogError::NotFound(CatalogObject::Function, id.0.to_string()))
    }

    pub fn track_view_plan(&self, plan: ViewPlan) -> CatalogResult<CatalogViewPlanId> {
        let mut state = self.state()?;
        let id = state.next_view_plan_id;
        state.next_view_plan_id += 1;
        state.view_plans.insert(id, plan);
        Ok(CatalogViewPlanId {
            id,
            _lease: Some(Arc::new(PlanLease {
                id,
                state: Arc::downgrade(&self.state),
            })),
        })
    }

    pub fn get_tracked_view_plan(&self, id: CatalogViewPlanId) -> CatalogResult<ViewPlan> {
        let state = self.state()?;
        state
            .view_plans
            .get(&id.id)
            .cloned()
            .ok_or_else(|| CatalogError::NotFound(CatalogObject::LogicalPlan, id.id.to_string()))
    }

    /// The number of plans tracked.
    pub fn tracked_view_plans(&self) -> CatalogResult<usize> {
        Ok(self.state()?.view_plans.len())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion_expr::{EmptyRelation, LogicalPlan};

    use super::*;

    fn plan() -> ViewPlan {
        Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(datafusion_common::DFSchema::empty()),
        }))
        .into()
    }

    /// A plan stays tracked while its command does, however often the command runs, and goes
    /// with the command, run or not.
    #[test]
    fn plans_are_tracked_while_their_commands_live() {
        let tracker = CatalogObjectTracker::default();
        let id = tracker.track_view_plan(plan()).unwrap();
        let command = id.clone();
        assert!(tracker.get_tracked_view_plan(id.clone()).is_ok());
        assert!(tracker.get_tracked_view_plan(id.clone()).is_ok());
        drop(id);
        assert_eq!(tracker.tracked_view_plans().unwrap(), 1);
        drop(command);
        assert_eq!(tracker.tracked_view_plans().unwrap(), 0);

        // A command that never runs, as one only explained or one whose planning failed.
        let unused = tracker.track_view_plan(plan()).unwrap();
        drop(unused);
        assert_eq!(tracker.tracked_view_plans().unwrap(), 0);
    }
}
