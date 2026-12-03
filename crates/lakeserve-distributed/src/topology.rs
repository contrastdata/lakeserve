//! The topology of a coordinator's cluster, as planning sees it: see
//! [`lakeserve_common_datafusion::session::topology`].

use std::sync::Arc;

use lakeserve_common_datafusion::session::topology::{ProcessResources, Topology};
use lakeserve_mesh::WorkerInfo;

use crate::cluster::Cluster;
use crate::planner::compatible_workers;

/// What a worker reported of itself when it registered.
pub(crate) fn worker_resources(worker: &WorkerInfo) -> ProcessResources {
    ProcessResources {
        cores: (worker.cores as usize).max(1),
        query_memory: worker.memory_limit,
        spill_bytes: worker.spill_bytes,
        disk_cache_bytes: worker.disk_cache_bytes,
        coordinators: worker.coordinators.max(1),
    }
}

/// The processes that run the queries of a coordinator of `here`, with `running_here` of them
/// running in it: its compatible live workers, if it has a mesh.
pub(crate) fn snapshot(
    cluster: Option<&Cluster>,
    here: ProcessResources,
    running_here: usize,
) -> Arc<Topology> {
    let Some(cluster) = cluster else {
        return Arc::new(Topology::local(here, running_here));
    };
    let workers: Vec<_> = compatible_workers(cluster)
        .iter()
        .map(worker_resources)
        .collect();
    Arc::new(Topology {
        here,
        has_mesh: true,
        workers: Arc::from(workers),
        running_here,
        version: cluster.membership_version(),
    })
}

/// The topology of `cluster`'s workers, for rules that hold the cluster rather than a session: the
/// coordinator's own resources do not enter their decisions.
pub(crate) fn of_workers(cluster: &Cluster) -> Arc<Topology> {
    snapshot(Some(cluster), ProcessResources::with_cores(1), 0)
}
