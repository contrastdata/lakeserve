//! The processes a coordinator's queries run in: the coordinator itself, for what it runs of each
//! query, and each worker, as its last report shows its memory.
//!
//! A worker that does not report its memory, or whose report is a few seconds old, is not waited
//! for: a query takes nothing of it, and what queries were to take of it stays to take until it
//! reports again. One that leaves stops showing, and what queries were to take of it is
//! forgotten.

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex, PoisonError};

use lakeserve_execution::memory_pool::{Ended, ServerMemoryPool};
use lakeserve_mesh::proto::WorkerMemory;

use super::{Limits, LocalSites, Need, PlacementKind, Site, SiteMemory, Sites};
use crate::cluster::Cluster;

/// The coordinator's own memory and that of its workers.
pub(crate) struct ClusterSites {
    here: LocalSites,
    cluster: Cluster,
    /// The workers' memory as [`Sites::memory`] last read it, which what queries take of them is
    /// computed from.
    workers: Mutex<Vec<(Site, WorkerMemory)>>,
}

impl ClusterSites {
    /// The memory of `cluster`'s coordinator, whose queries run in `here`, and of its workers.
    pub(crate) fn new(here: Arc<ServerMemoryPool>, cluster: Cluster) -> Self {
        Self {
            here: LocalSites(here),
            cluster,
            workers: Mutex::default(),
        }
    }

    /// The process of the worker `id`, the same whenever it is a member.
    pub(crate) fn site(id: &str) -> Site {
        let mut hasher = DefaultHasher::new();
        id.hash(&mut hasher);
        // Never the coordinator's.
        Site(hasher.finish().max(1))
    }

    /// The workers' memory as they last reported it.
    fn read_workers(&self) -> Vec<(Site, WorkerMemory)> {
        let workers: Vec<_> = self
            .cluster
            .worker_memory()
            .into_iter()
            .map(|(id, memory)| (Self::site(&id), memory))
            .collect();
        *self.workers.lock().unwrap_or_else(PoisonError::into_inner) = workers.clone();
        workers
    }
}

impl Sites for ClusterSites {
    /// Here, and each live worker: as it last reported its memory, or stale if it has no
    /// recent report.
    fn memory(&self) -> Option<Vec<SiteMemory>> {
        let mut memory = self.here.memory().unwrap_or_default();
        let mut reported = self.read_workers();
        for worker in self.cluster.workers().iter() {
            let site = Self::site(&worker.id);
            let shown = match reported.iter().position(|(shown, _)| *shown == site) {
                Some(at) => reported.swap_remove(at).1,
                None => WorkerMemory::default(),
            };
            memory.push(SiteMemory {
                site,
                free: shown.free as usize,
                room: shown.room.max(shown.free) as usize,
                grants: shown.grants,
                stale: shown.budget == 0,
            });
        }
        memory.iter().any(|site| !site.stale).then_some(memory)
    }

    /// Here, what the query needs here. On the workers: what it needs on a worker, on every
    /// worker if it fans out, or on the worker with the most free if it runs on one, as its
    /// placement prefers workers whose memory holds it (see [`Cluster::start_single`]). Only
    /// processes that show their memory in `free` are taken of.
    fn takes(
        &self,
        need: Need,
        placement: PlacementKind,
        free: &HashMap<Site, usize>,
    ) -> Vec<(Site, usize)> {
        let mut takes = vec![];
        if free.contains_key(&Site::HERE) {
            takes.extend(self.here.takes(need, placement, free));
        }
        let workers = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        let shown = workers
            .iter()
            .filter_map(|(site, _)| Some((*site, *free.get(site)?)));
        let take = |(site, _)| (site, need.worker);
        match placement {
            PlacementKind::Local => {}
            PlacementKind::FanOut => takes.extend(shown.map(take)),
            PlacementKind::SingleWorker => {
                takes.extend(shown.max_by_key(|(_, free)| *free).map(take));
            }
        }
        takes
    }

    fn ended(&self) -> Vec<(Site, Ended)> {
        let mut ended = self.here.ended();
        let workers = self.cluster.take_ended_grants().into_iter();
        ended.extend(workers.map(|(worker, grant)| {
            let ended = Ended {
                id: grant.id,
                peak: usize::try_from(grant.peak).unwrap_or(usize::MAX),
                clean: grant.clean,
            };
            (Self::site(&worker), ended)
        }));
        ended
    }

    /// Here, and the live workers it was sent to.
    fn reached(&self, id: u64) -> Option<Vec<Site>> {
        let workers = self.cluster.reached(id);
        let workers = workers.iter().map(|worker| Self::site(worker));
        Some(std::iter::once(Site::HERE).chain(workers).collect())
    }

    /// On a worker, the least of those that report their memory, or else of the budget of those
    /// that said theirs as they registered, and what it is here.
    fn limits(&self) -> Limits {
        let here = self.here.limits();
        let workers = self.cluster.worker_memory();
        let least = |of: fn(&WorkerMemory) -> u64| {
            let least = workers.iter().map(|(_, memory)| of(memory)).min()?;
            usize::try_from(least).ok()
        };
        let registered = || {
            let workers = self.cluster.workers();
            let least = workers.iter().filter_map(|w| w.memory_limit).min()?;
            usize::try_from(least).ok()
        };
        let both = |here: Need, worker: Option<usize>| Need {
            here: here.here,
            worker: worker.unwrap_or(here.worker),
        };
        Limits {
            budget: both(
                here.budget,
                least(|memory| memory.budget).or_else(registered),
            ),
            floor: both(here.floor, least(|memory| memory.query_floor)),
            light: both(here.light, least(|memory| memory.light_bytes)),
        }
    }
}

#[cfg(test)]
mod tests;
