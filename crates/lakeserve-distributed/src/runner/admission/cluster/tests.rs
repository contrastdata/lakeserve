#![expect(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::Duration;

use lakeserve_common_datafusion::session::policy::Grant;
use lakeserve_execution::memory_pool::QueryMemoryPool;
use lakeserve_memory::QueryMemory;
use lakeserve_mesh::proto::{EndedGrant, Heartbeat, WorkerRouting};
use lakeserve_mesh::{Coordinator, Frame, FrameKind, Registration, Secret, WorkerInfo, register};
use tokio::runtime::Handle;

use super::super::{NeedSource, PlanKeys, Query, State};
use super::*;
use crate::priority::QueryPriority;
use crate::test::{server_pool, worker};

const SECRET: &[u8] = b"the memory of a cluster";

/// The sites of a coordinator whose own queries may hold 1000 bytes, its cluster, and where
/// workers register with it.
async fn coordinator() -> (ClusterSites, Cluster, SocketAddr) {
    let secret = Secret::new(SECRET);
    let (coordinator, address) = Coordinator::bind("127.0.0.1:0", secret, Handle::current())
        .await
        .unwrap();
    let cluster = Cluster::new(coordinator);
    let sites = ClusterSites::new(server_pool(1000), cluster.clone());
    (sites, cluster, address)
}

/// Worker `id`, registered with the coordinator at `address` as having 4000 bytes, once the
/// coordinator's cluster has it.
async fn join(cluster: &Cluster, address: SocketAddr, id: &str) -> Registration {
    let info = WorkerInfo {
        memory_limit: Some(4000),
        ..worker(id, 4)
    };
    let secret = Secret::new(SECRET);
    let registration = register(address, &secret, info, &Handle::current())
        .await
        .unwrap();
    eventually(|| cluster.workers().iter().any(|worker| worker.id == id)).await;
    registration
}

/// Waits until `done`, at most a few seconds.
async fn eventually(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

/// What a worker with a budget of 1000 bytes reports with `free` of them free, holding `grants`.
fn memory(free: u64, grants: &[u64]) -> WorkerMemory {
    WorkerMemory {
        free,
        room: free,
        budget: 1000,
        query_floor: 250,
        light_bytes: 4,
        grants: grants.to_vec(),
        ended: vec![],
    }
}

/// Sends `memory` as the report of `worker`, of id `id`, and waits until the cluster shows it.
async fn report(cluster: &Cluster, worker: &Registration, id: &str, memory: WorkerMemory) {
    let heartbeat = Heartbeat {
        routing: Some(WorkerRouting {
            memory: Some(memory.clone()),
            ..WorkerRouting::default()
        }),
    };
    let frame = Frame::control(FrameKind::Heartbeat, &heartbeat);
    worker.mux.send(frame).await.unwrap();
    let shown = (
        id.to_string(),
        WorkerMemory {
            ended: vec![],
            ..memory
        },
    );
    eventually(|| cluster.worker_memory().contains(&shown)).await;
}

fn query(placement: PlacementKind, worker: usize) -> Query {
    Query {
        keys: PlanKeys { exact: 1, shape: 1 },
        need: Need { here: 0, worker },
        placement,
        priority: QueryPriority::Interactive,
    }
}

/// What is free of each process, less what the queries that run in `state` have yet to show.
fn free(sites: &ClusterSites, state: &mut State) -> HashMap<Site, usize> {
    state.free(&sites.memory().unwrap()).0
}

/// Starts `query` in `state` as admission does, with what it takes of each process.
fn start(sites: &ClusterSites, state: &mut State, id: u64, query: &Query) -> Grant {
    let takes = sites.takes(query.need, query.placement, &free(sites, state));
    state.start(id, query, takes, false).worker.unwrap()
}

#[tokio::test]
async fn a_query_takes_its_need_here_and_on_each_worker_it_runs_on() {
    let (sites, cluster, address) = coordinator().await;
    let (a, b) = (
        join(&cluster, address, "a").await,
        join(&cluster, address, "b").await,
    );
    // Before they report, workers show stale memory and their budgets are those they
    // registered.
    let stale = sites.memory().unwrap();
    assert_eq!(stale.iter().filter(|site| site.stale).count(), 2);
    assert_eq!(sites.limits().budget.worker, 4000);
    // Worker a reports a smaller budget, and floor and light bytes of its own.
    let small = WorkerMemory {
        budget: 900,
        query_floor: 300,
        light_bytes: 5,
        ..memory(800, &[])
    };
    report(&cluster, &a, "a", small).await;
    report(&cluster, &b, "b", memory(500, &[])).await;
    let (here, on_a, on_b) = (Site::HERE, ClusterSites::site("a"), ClusterSites::site("b"));
    let mut shown = sites.memory().unwrap();
    shown.sort_by_key(|memory| memory.site);
    let mut free: HashMap<Site, usize> = shown.iter().map(|site| (site.site, site.free)).collect();
    assert_eq!(
        free,
        HashMap::from([(here, 1000), (on_a, 800), (on_b, 500)])
    );

    let need = Need {
        here: 100,
        worker: 200,
    };
    let takes = |placement, free: &HashMap<Site, usize>| {
        let mut takes = sites.takes(need, placement, free);
        takes.sort();
        takes
    };
    let mut fanned = vec![(here, 100), (on_a, 200), (on_b, 200)];
    fanned.sort();
    assert_eq!(takes(PlacementKind::Local, &free), [(here, 100)]);
    assert_eq!(takes(PlacementKind::FanOut, &free), fanned);
    // On one worker: the one with the most free.
    let mut single = vec![(here, 100), (on_a, 200)];
    single.sort();
    assert_eq!(takes(PlacementKind::SingleWorker, &free), single);
    // A worker that shows no memory is not taken of.
    free.remove(&on_b);
    assert_eq!(takes(PlacementKind::FanOut, &free), single);

    // A worker's budget, floor and light bytes are the least of those the workers report.
    let limits = sites.limits();
    let pair = |here, worker| Need { here, worker };
    assert_eq!(limits.budget, pair(1000, 900));
    assert_eq!(limits.floor, pair(250, 250));
    assert_eq!(limits.light, pair(3, 4));

    // Each worker that reports its memory and was sent the grant is reached by it.
    cluster.grant_sent("a", 9);
    cluster.grant_sent("b", 9);
    let mut reached = sites.reached(9).unwrap();
    reached.sort();
    assert_eq!(
        reached,
        fanned.iter().map(|(site, _)| *site).collect::<Vec<_>>()
    );
    // Asked once.
    assert_eq!(sites.reached(9).unwrap(), [here]);
    // A worker that registered a budget reports its memory once it holds a grant: it is waited
    // for before it reported.
    let c = join(&cluster, address, "c").await;
    cluster.grant_sent("c", 9);
    assert_eq!(sites.reached(9).unwrap(), [here, ClusterSites::site("c")]);
    drop((a, b, c));
}

#[tokio::test]
async fn a_grant_counts_on_a_worker_until_its_report_shows_it_or_the_worker_leaves() {
    let (sites, cluster, address) = coordinator().await;
    let (a, b) = (
        join(&cluster, address, "a").await,
        join(&cluster, address, "b").await,
    );
    report(&cluster, &a, "a", memory(1000, &[])).await;
    report(&cluster, &b, "b", memory(1000, &[])).await;
    let (on_a, on_b) = (ClusterSites::site("a"), ClusterSites::site("b"));
    let mut state = State::default();
    let fanned = query(PlacementKind::FanOut, 300);
    let grant = start(&sites, &mut state, 1, &fanned);
    // The grant for every worker is in bytes as their allocators count them.
    assert_eq!(grant, Grant { id: 1, bytes: 300 });
    let left = free(&sites, &mut state);
    assert_eq!((left[&on_a], left[&on_b]), (700, 700));
    // Once a shows the grant, what a reports free counts what the query has yet to take.
    report(&cluster, &a, "a", memory(750, &[1])).await;
    let left = free(&sites, &mut state);
    assert_eq!((left[&on_a], left[&on_b]), (750, 700));

    // A worker that left shows no memory, and what the query was to take of it is forgotten: it
    // is not taken of again once the worker comes back without the query.
    drop(b);
    eventually(|| cluster.workers().iter().all(|worker| worker.id != "b")).await;
    assert!(!free(&sites, &mut state).contains_key(&on_b));
    let b = join(&cluster, address, "b").await;
    report(&cluster, &b, "b", memory(1000, &[])).await;
    assert_eq!(free(&sites, &mut state)[&on_b], 1000);

    // A query on one worker takes of the one with the most free; once another shows its grant,
    // it was placed there, and the first is not taken of.
    let single = query(PlacementKind::SingleWorker, 200);
    start(&sites, &mut state, 2, &single);
    let left = free(&sites, &mut state);
    assert_eq!((left[&on_a], left[&on_b]), (750, 800));
    report(&cluster, &a, "a", memory(550, &[1, 2])).await;
    let left = free(&sites, &mut state);
    assert_eq!((left[&on_a], left[&on_b]), (550, 1000));
    drop((a, b));
}

#[tokio::test]
async fn what_a_query_held_is_kept_once_here_and_the_workers_it_reached_reported() {
    let (sites, cluster, address) = coordinator().await;
    let (a, b) = (
        join(&cluster, address, "a").await,
        join(&cluster, address, "b").await,
    );
    report(&cluster, &a, "a", memory(1000, &[])).await;
    report(&cluster, &b, "b", memory(1000, &[])).await;
    let mut state = State::default();
    let fanned = query(PlacementKind::FanOut, 300);
    let grant = start(&sites, &mut state, 3, &fanned);
    // Its plan placed a stage on a only.
    cluster.grant_sent("a", grant.id);
    let here = QueryMemoryPool::granted(Arc::clone(&sites.here.0), QueryMemory::new(), grant);
    drop(here);
    state.query_ended(&sites, 3, true);
    state.take_ended(&sites);
    assert!(state.finishing.contains_key(&3));
    let ended = EndedGrant {
        id: 3,
        peak: 400,
        clean: true,
    };
    let held = WorkerMemory {
        ended: vec![ended],
        ..memory(1000, &[])
    };
    report(&cluster, &a, "a", held).await;
    // It waits for no report from b, which it never reached.
    eventually(|| {
        state.take_ended(&sites);
        !state.finishing.contains_key(&3)
    })
    .await;
    assert_eq!(
        state.needs.need(fanned.keys),
        Some((
            Need {
                here: 0,
                worker: 400
            },
            NeedSource::Exact
        ))
    );
    drop((a, b));
}
