//! A query placed on the cluster, and its end on the workers.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::common::Result;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::session::policy::{Grant, QueryPolicy};
use lakeserve_common_datafusion::session::topology::Role;
use lakeserve_mesh::proto::{self, EndQuery, TaskRole};
use lakeserve_mesh::{Frame, FrameKind, MeshError, MeshResult, Mux};

use crate::cluster::Cluster;
use crate::gather::{GatherExec, Placement};
use crate::options::OptionChanges;

/// `policy` as a worker receives it. Every field is named, so that a field added to the policy
/// does not compile until it is sent.
pub(crate) fn encode_policy(policy: QueryPolicy) -> proto::QueryPolicy {
    let QueryPolicy {
        memory_retry,
        background,
        analyze,
        // A grant is the memory admitted in the process that holds it: the coordinator keeps its
        // own, and each worker holds the grant for all workers as its own.
        memory_grant: _,
        worker_grant,
    } = policy;
    proto::QueryPolicy {
        memory_retry,
        background,
        analyze,
        memory_grant: worker_grant.map(|Grant { id, bytes }| proto::MemoryGrant { id, bytes }),
    }
}

/// The policy a coordinator sent, with the grant it admitted the query with on this worker; a
/// request without one runs a first interactive attempt.
pub(crate) fn decode_policy(policy: Option<&proto::QueryPolicy>) -> QueryPolicy {
    let Some(proto::QueryPolicy {
        memory_retry,
        background,
        analyze,
        memory_grant,
    }) = policy
    else {
        return QueryPolicy::default();
    };
    QueryPolicy {
        memory_retry: *memory_retry,
        background: *background,
        analyze: *analyze,
        memory_grant: memory_grant.map(|proto::MemoryGrant { id, bytes }| Grant { id, bytes }),
        worker_grant: None,
    }
}

/// `role` as a worker receives it. A task runs in a worker's role ([`StageTask::new`] asserts
/// it); the coordinator's roles are never sent.
///
/// [`StageTask::new`]: crate::gather::StageTask::new
pub(crate) fn encode_role(role: Role) -> TaskRole {
    match role {
        Role::WorkerWhole => TaskRole::Whole,
        Role::WorkerStage => TaskRole::Stage,
        Role::Local | Role::CoordinatorRemainder => TaskRole::Unspecified,
    }
}

/// The role a coordinator sent: a stage, unless it sent the whole query.
pub(crate) fn decode_role(role: i32) -> Role {
    match TaskRole::try_from(role) {
        Ok(TaskRole::Whole) => Role::WorkerWhole,
        Ok(TaskRole::Stage | TaskRole::Unspecified) | Err(_) => Role::WorkerStage,
    }
}

/// What the gathers of one placed query share.
#[derive(Debug)]
pub(crate) struct Query {
    pub(crate) id: Arc<str>,
    pub(crate) cluster: Cluster,
    /// How the query runs, which its workers run its stages with.
    pub(crate) policy: QueryPolicy,
    /// The changes from the default session options, which workers run the query with.
    pub(crate) options: OptionChanges,
    /// The workers and the shared builds a request of the query sent them.
    pub(crate) shared_sent: SharedSent,
}

/// The workers that a query's requests sent the rows of shared builds, by worker and build, with
/// the connection each went over: a worker that registers again has let them go.
#[derive(Debug, Default)]
pub(crate) struct SharedSent {
    sent: Mutex<Sent>,
    /// The sends, counting a build sent again over a new connection.
    sends: AtomicUsize,
}

#[derive(Debug, Default)]
struct Sent {
    builds: HashMap<(String, u64), Option<Mux>>,
    /// Whether the query has ended: no worker may receive a build it would not be told to let go.
    ended: bool,
}

impl SharedSent {
    /// Whether `worker`, reached over `connection`, is yet to receive build `id`: it never did,
    /// or did over a connection it has since lost. It counts as received from now on. Fails once
    /// the query has ended.
    pub(crate) fn first(
        &self,
        worker: &str,
        id: u64,
        connection: Option<&Mux>,
    ) -> MeshResult<bool> {
        let mut sent = self.sent.lock().unwrap_or_else(PoisonError::into_inner);
        if sent.ended {
            return Err(MeshError::Cancelled);
        }
        let entry = sent.builds.entry((worker.to_string(), id));
        let first = match entry {
            Entry::Occupied(mut held) => {
                let same = match (held.get(), connection) {
                    (Some(held), Some(connection)) => held.same_connection(connection),
                    (None, None) => true,
                    _ => false,
                };
                if !same {
                    held.insert(connection.cloned());
                }
                !same
            }
            Entry::Vacant(vacant) => {
                vacant.insert(connection.cloned());
                true
            }
        };
        if first {
            self.sends.fetch_add(1, Ordering::Relaxed);
        }
        Ok(first)
    }

    /// The builds sent to workers so far.
    #[cfg(test)]
    pub(crate) fn sends(&self) -> usize {
        self.sends.load(Ordering::Relaxed)
    }

    /// Ends the query: no build is sent from now on. Returns the workers that received one.
    pub(crate) fn end(&self) -> BTreeSet<String> {
        let mut sent = self.sent.lock().unwrap_or_else(PoisonError::into_inner);
        sent.ended = true;
        (sent.builds.keys())
            .map(|(worker, _)| worker.clone())
            .collect()
    }
}

/// Ends a placed plan's queries on the workers that run stages feeding their exchanges, when
/// dropped with the plan's stream.
///
/// Those stages run in tasks of their own and can outlive the stage that reads them, which may
/// stop early at a limit or an empty build side.
pub(crate) struct QueryEnd {
    cluster: Cluster,
    /// Query ids, each with the workers that run stages of it.
    queries: BTreeMap<Arc<str>, BTreeSet<String>>,
    /// The queries whose requests may send shared builds, whose workers keep them until the
    /// query ends there.
    shared: Vec<Arc<Query>>,
}

impl QueryEnd {
    /// The end of `plan`'s queries, or `None` if no worker runs a stage feeding an exchange.
    pub(crate) fn of(cluster: &Cluster, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Self>> {
        let mut queries = BTreeMap::<Arc<str>, BTreeSet<String>>::new();
        let mut shared: Vec<Arc<Query>> = vec![];
        plan.apply(|node| {
            let Some(gather) = node.downcast_ref::<GatherExec>() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            if gather
                .tasks()
                .iter()
                .any(|task| !task.shared_builds.is_empty())
                && !shared.iter().any(|query| query.id == gather.query().id)
            {
                shared.push(Arc::clone(gather.shared_query()));
            }
            for task in gather.tasks() {
                if let Placement::Fixed { worker, .. } = &task.placement
                    && !task.producers.is_empty()
                {
                    queries
                        .entry(Arc::clone(&gather.query().id))
                        .or_default()
                        .insert(worker.clone());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok((!queries.is_empty() || !shared.is_empty()).then(|| Self {
            cluster: cluster.clone(),
            queries,
            shared,
        }))
    }
}

impl Drop for QueryEnd {
    fn drop(&mut self) {
        let (cluster, mut queries) = (self.cluster.clone(), std::mem::take(&mut self.queries));
        // The workers that received a query's shared builds keep them until it ends there.
        for query in std::mem::take(&mut self.shared) {
            queries
                .entry(Arc::clone(&query.id))
                .or_default()
                .extend(query.shared_sent.end());
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        runtime.spawn(async move {
            for (query, workers) in queries {
                let end = EndQuery {
                    query_id: query.to_string(),
                };
                for worker in workers {
                    let Some(mux) = cluster.worker(&worker) else {
                        continue;
                    };
                    if let Err(e) = mux.send(Frame::control(FrameKind::EndQuery, &end)).await {
                        log::debug!("cannot end query {query} on worker {worker}: {e}");
                    }
                }
            }
        });
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// A build goes to each worker once: a task rerun on another worker sends it there too.
    #[test]
    fn a_build_goes_to_each_worker_once() {
        let sent = SharedSent::default();
        assert!(sent.first("a", 1, None).unwrap());
        assert!(!sent.first("a", 1, None).unwrap());
        assert!(sent.first("a", 2, None).unwrap());
        // The rerun of a task of worker a on worker b.
        assert!(sent.first("b", 1, None).unwrap());
        assert_eq!(sent.sends(), 3);
        assert_eq!(
            sent.end(),
            BTreeSet::from(["a".to_string(), "b".to_string()])
        );
        // A task that starts as the query ends sends its worker no build.
        assert!(sent.first("c", 1, None).is_err());
        assert!(sent.first("a", 1, None).is_err());
        assert_eq!(sent.sends(), 3);
    }

    #[test]
    fn a_worker_receives_the_policy_and_role_the_coordinator_sent() {
        for bits in 0..8 {
            let policy = QueryPolicy {
                memory_retry: bits & 1 != 0,
                background: bits & 2 != 0,
                analyze: bits & 4 != 0,
                memory_grant: None,
                worker_grant: None,
            };
            assert_eq!(decode_policy(Some(&encode_policy(policy))), policy);
        }
        // A worker holds the grant for all workers as its own, not the coordinator's.
        let grant = |bytes| Some(Grant { id: 3, bytes });
        let policy = QueryPolicy {
            memory_grant: grant(1),
            worker_grant: grant(2),
            ..QueryPolicy::default()
        };
        assert_eq!(
            decode_policy(Some(&encode_policy(policy))),
            QueryPolicy {
                memory_grant: grant(2),
                ..QueryPolicy::default()
            }
        );
        // A request from a coordinator that sent no policy runs a first interactive attempt.
        assert_eq!(decode_policy(None), QueryPolicy::default());
        for role in [Role::WorkerWhole, Role::WorkerStage] {
            assert_eq!(decode_role(encode_role(role) as i32), role);
        }
    }
}
