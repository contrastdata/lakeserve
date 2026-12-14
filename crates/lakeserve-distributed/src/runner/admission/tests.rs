#![expect(clippy::unwrap_used, clippy::panic)]

use std::collections::HashSet;
use std::sync::atomic::AtomicUsize;

use futures::FutureExt;

use super::*;
use crate::runner::background::BackgroundGate;

/// One process whose free memory the test sets, which shows the grants the test registers.
#[derive(Default)]
struct Memory {
    free: AtomicUsize,
    /// What the process leaves beyond what it uses, if more than what is free.
    room: AtomicUsize,
    shown: Mutex<HashSet<u64>>,
    ended: Mutex<Vec<Ended>>,
}

/// A heavy query's floor: a query that needs at most an eighth of it is small.
const FLOOR: usize = 800;

impl Memory {
    fn with_free(free: usize) -> Arc<Self> {
        let memory = Self::default();
        memory.free.store(free, Ordering::Relaxed);
        Arc::new(memory)
    }

    fn set_free(&self, free: usize) {
        self.free.store(free, Ordering::Relaxed);
    }

    fn set_room(&self, room: usize) {
        self.room.store(room, Ordering::Relaxed);
    }

    /// Shows `grant` as its query's memory pool would, once created.
    fn show(&self, grant: Grant) {
        self.shown.lock().unwrap().insert(grant.id);
    }

    /// Ends `grant` as its query's memory pool would, holding `peak` at most.
    fn end(&self, grant: Grant, peak: usize, clean: bool) {
        self.shown.lock().unwrap().remove(&grant.id);
        self.ended.lock().unwrap().push(Ended {
            id: grant.id,
            peak,
            clean,
        });
    }
}

impl Sites for Memory {
    fn memory(&self) -> Option<Vec<SiteMemory>> {
        Some(vec![SiteMemory {
            site: Site::HERE,
            free: self.free.load(Ordering::Relaxed),
            room: (self.room.load(Ordering::Relaxed)).max(self.free.load(Ordering::Relaxed)),
            grants: self.shown.lock().unwrap().iter().copied().collect(),
            stale: false,
        }])
    }

    fn takes(&self, need: Need, _: PlacementKind, _: &HashMap<Site, usize>) -> Vec<(Site, usize)> {
        vec![(Site::HERE, need.here)]
    }

    fn ended(&self) -> Vec<(Site, Ended)> {
        let ended = std::mem::take(&mut *self.ended.lock().unwrap());
        ended.into_iter().map(|ended| (Site::HERE, ended)).collect()
    }

    fn reached(&self, _: u64) -> Option<Vec<Site>> {
        None
    }

    fn limits(&self) -> Limits {
        Limits {
            budget: Need::both(1000),
            floor: Need::both(FLOOR),
            light: Need::both(10),
        }
    }
}

fn keys(key: u64) -> PlanKeys {
    PlanKeys {
        exact: key,
        shape: key,
    }
}

fn query(need: usize, priority: QueryPriority) -> Query {
    Query {
        keys: keys(need as u64),
        need: Need {
            here: need,
            worker: 0,
        },
        placement: PlacementKind::Local,
        priority,
    }
}

fn background(need: usize) -> Query {
    query(need, QueryPriority::Background)
}

fn interactive(need: usize) -> Query {
    query(need, QueryPriority::Interactive)
}

type Waiter<'a> = std::pin::Pin<Box<dyn Future<Output = Admitted> + Send + 'a>>;

fn wait(admission: &Arc<MemoryAdmission>, memory: &Arc<Memory>, query: Query) -> Waiter<'static> {
    let (admission, sites) = (Arc::clone(admission), Arc::clone(memory) as Arc<dyn Sites>);
    Box::pin(async move { admission.admitted(sites, query).await })
}

/// The grant of `waiter` if it starts, polling it once; it must not be polled once it started.
fn poll(waiter: &mut Waiter<'_>) -> Option<Admitted> {
    waiter.as_mut().now_or_never()
}

/// Whether `waiter` waits still, polling it once; panics if it started.
fn waits(waiter: &mut Waiter<'_>) -> bool {
    poll(waiter).is_none()
}

async fn start(admission: &Arc<MemoryAdmission>, memory: &Arc<Memory>, query: Query) -> Admitted {
    let mut waiter = wait(admission, memory, query);
    tokio::time::timeout(Duration::ZERO, &mut waiter)
        .await
        .unwrap_or_else(|_| panic!("{query:?} waits"))
}

#[tokio::test(start_paused = true)]
async fn a_query_waits_for_what_a_running_one_was_granted_until_it_ends() {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    let first = start(&admission, &memory, background(600)).await;
    // Its pool not created yet, its grant counts in full against what the process shows free.
    let mut second = wait(&admission, &memory, background(600));
    assert!(waits(&mut second));
    // Once its pool shows it, the process's free memory counts what it has yet to take.
    memory.show(first.grant());
    memory.set_free(400);
    tokio::time::advance(MEMORY_POLL).await;
    assert!(waits(&mut second));
    // Until it waited a minute, nothing starts for having waited.
    tokio::time::advance(MAX_WAIT - MEMORY_POLL * 2).await;
    assert!(waits(&mut second));
    memory.end(first.grant(), 600, true);
    memory.set_free(1000);
    drop(first);
    let second = second.await;
    assert_eq!(second.grant().bytes, 600);
    assert_eq!(admission.running(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_first_to_wait_starts_when_no_granted_query_runs_and_others_wait_behind_it() {
    let admission = Arc::new(MemoryAdmission::default());
    // A need beyond the budget runs alone.
    let memory = Memory::with_free(100);
    let first = start(&admission, &memory, background(5000)).await;
    let mut second = wait(&admission, &memory, background(5000));
    assert!(waits(&mut second));
    let mut third = wait(&admission, &memory, background(5000));
    assert!(waits(&mut third));
    drop(first);
    let second = poll(&mut second).unwrap();
    assert!(waits(&mut third));
    assert_eq!((admission.running(), admission.waiting()), (1, 1));
    drop(second);
    assert!(poll(&mut third).is_some());
}

#[tokio::test(start_paused = true)]
async fn interactive_queries_start_ahead_of_background_ones_that_waited_less_than_the_aging() {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    let running = start(&admission, &memory, background(1000)).await;
    memory.show(running.grant());
    memory.set_free(0);
    let mut heavy = wait(&admission, &memory, background(500));
    assert!(waits(&mut heavy));
    let mut dashboard = wait(&admission, &memory, interactive(500));
    assert!(waits(&mut dashboard));
    // Room for one: the interactive query, which came later.
    memory.set_free(500);
    tokio::time::advance(MEMORY_POLL).await;
    assert!(waits(&mut heavy));
    let dashboard = dashboard.await;
    memory.show(dashboard.grant());
    memory.set_free(0);
    drop(dashboard);

    // A background query that waited past the aging waits ahead of interactive ones.
    tokio::time::advance(AGING).await;
    let mut later = wait(&admission, &memory, interactive(500));
    memory.set_free(500);
    tokio::time::advance(MEMORY_POLL).await;
    assert!(waits(&mut later));
    let _heavy = heavy.await;
    drop(running);
}

#[tokio::test(start_paused = true)]
async fn a_query_of_less_need_counts_as_having_waited_longer() {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    let running = start(&admission, &memory, background(800)).await;
    memory.show(running.grant());
    memory.set_free(300);
    let mut heavy = wait(&admission, &memory, background(FLOOR));
    assert!(waits(&mut heavy));
    // A query of an eighth of the floor counts as having waited three agings longer: once the
    // heavy query waited two, it still starts ahead of it, beside what runs.
    tokio::time::advance(AGING * 2).await;
    let small = start(&admission, &memory, background(FLOOR / 8)).await;
    memory.show(small.grant());
    // One of a quarter counts as having waited two agings longer, as long as the heavy query,
    // which came first: it waits behind it, though it would fit.
    let mut medium = wait(&admission, &memory, background(FLOOR / 4));
    tokio::time::advance(MEMORY_POLL).await;
    assert!(waits(&mut medium));
    // Once the heavy query waited three agings, one of an eighth that comes waits behind it too.
    tokio::time::advance(AGING).await;
    let mut late = wait(&admission, &memory, background(FLOOR / 8));
    tokio::time::advance(MEMORY_POLL).await;
    assert!(waits(&mut late));
    drop((running, small));
    memory.set_free(1000);
    let heavy = heavy.await;
    drop((heavy, medium, late));
}

#[test]
fn a_query_counts_as_having_waited_an_aging_longer_for_each_halving_of_its_need() {
    let floor = Need::both(FLOOR);
    let head_start = |here: usize| head_start(Need { here, worker: 0 }, floor);
    assert_eq!(head_start(FLOOR), Duration::ZERO);
    assert_eq!(head_start(FLOOR * 4), Duration::ZERO);
    assert_eq!(head_start(FLOOR / 2), AGING);
    assert_eq!(head_start(FLOOR / 8), AGING * 3);
    // No step: a need a little above an eighth counts about as long.
    let above = head_start(FLOOR / 8 + 1);
    assert!(above < AGING * 3 && above > AGING * 3 - Duration::from_millis(200));
    // At most a minute, and a need of nothing too.
    assert_eq!(head_start(1), MAX_WAIT);
    assert_eq!(head_start(0), MAX_WAIT);
    // The process where the need is the largest share of the floor counts.
    let need = Need {
        here: FLOOR / 8,
        worker: FLOOR / 2,
    };
    assert_eq!(super::head_start(need, floor), AGING);
}

#[test]
fn a_query_counts_as_having_waited_at_most_a_minute_longer_than_it_did() {
    let limits = Limits {
        budget: Need::both(1000),
        floor: Need::both(FLOOR),
        light: Need::both(10),
    };
    let since = Instant::now();
    let later = since + MAX_WAIT + Duration::from_millis(1);
    let mut state = State::default();
    // A heavy background query that waited a minute, and an interactive one of little more than
    // a light query's need that comes then: the heavy one stays ahead.
    let waiters = [
        (1, FLOOR, QueryPriority::Background, since),
        (2, 11, QueryPriority::Interactive, later),
    ];
    for (id, need, priority, since) in waiters {
        let mut waiter = super::Waiter {
            priority,
            since,
            keys: keys(id),
            need: Need::default(),
            placement: PlacementKind::Local,
            limits,
            head_start: Duration::ZERO,
            light: false,
        };
        waiter.set_need(Need {
            here: need,
            worker: 0,
        });
        state.waiting.insert(id, waiter);
    }
    assert_eq!(state.order(later), vec![1, 2]);
}

#[tokio::test(start_paused = true)]
async fn the_first_to_wait_starts_once_overdue_one_at_a_time() {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    // A query that holds its grant and never ends, as one whose client stopped reading.
    let stuck = start(&admission, &memory, interactive(1000)).await;
    memory.show(stuck.grant());
    memory.set_free(0);
    let mut first = wait(&admission, &memory, interactive(600));
    assert!(waits(&mut first));
    tokio::time::advance(Duration::from_secs(1)).await;
    let mut second = wait(&admission, &memory, interactive(600));
    assert!(waits(&mut second));
    tokio::time::advance(MAX_WAIT - Duration::from_secs(1) - MEMORY_POLL).await;
    assert!(waits(&mut first));
    tokio::time::advance(MEMORY_POLL).await;
    let first = first.await;
    // The next, overdue too, waits for the gap after the last overdue start.
    tokio::time::advance(OVERDUE_GAP - MEMORY_POLL).await;
    assert!(waits(&mut second));
    tokio::time::advance(MEMORY_POLL).await;
    assert!(poll(&mut second).is_some());
    drop((first, stuck));
}

#[tokio::test(start_paused = true)]
async fn queries_that_wait_take_what_their_plan_needs_once_a_run_of_it_is_kept() {
    let (admission, memory) = (Arc::default(), Memory::with_free(1000));
    let mut plan = background(600);
    plan.keys = keys(42);
    let first = start(&admission, &memory, plan).await;
    memory.show(first.grant());
    memory.set_free(400);
    // Two more of the plan come before its first run ends, with the need it came with.
    let mut second = wait(&admission, &memory, plan);
    let mut third = wait(&admission, &memory, plan);
    assert!(waits(&mut second));
    assert!(waits(&mut third));
    // The first run held 150: both take that, and fit beside each other.
    memory.end(first.grant(), 150, true);
    first.finished(true);
    let second = poll(&mut second).unwrap();
    let third = poll(&mut third).unwrap();
    assert_eq!((second.grant().bytes, third.grant().bytes), (150, 150));
    drop((second, third));
}

/// A state where the query `id` waits with `need` and nothing runs.
fn waiting_alone(id: u64, need: usize) -> State {
    let mut state = State::default();
    state.waiting.insert(
        id,
        super::Waiter {
            priority: QueryPriority::Interactive,
            since: Instant::now(),
            keys: keys(id),
            need: Need::both(need),
            placement: PlacementKind::Local,
            limits: Limits {
                budget: Need::both(0),
                floor: Need::both(0),
                light: Need::both(0),
            },
            head_start: Duration::ZERO,
            light: false,
        },
    );
    state
}

#[tokio::test(start_paused = true)]
async fn a_query_that_fits_starts_as_fitting_not_as_the_first_to_wait() {
    let memory = Memory::with_free(1000);
    let mut state = waiting_alone(1, 500);
    let (start, _) = state.may_start(memory.as_ref(), 1, Instant::now()).unwrap();
    assert_eq!(start, Start::Fits);
    let mut state = waiting_alone(1, 5000);
    let (start, _) = state.may_start(memory.as_ref(), 1, Instant::now()).unwrap();
    assert_eq!(start, Start::Progress);
}

#[test]
fn a_grant_on_a_stale_process_stays_to_take_and_one_on_a_process_that_left_is_forgotten() {
    let (here, worker) = (Site::HERE, Site(7));
    let shows = |site, free, stale| SiteMemory {
        site,
        free,
        room: free,
        grants: vec![],
        stale,
    };
    let mut state = State::default();
    let query = Query {
        keys: keys(1),
        need: Need::both(300),
        placement: PlacementKind::FanOut,
        priority: QueryPriority::Interactive,
    };
    state.start(1, &query, vec![(here, 0), (worker, 300)], false);
    let fresh = [shows(here, 1000, false), shows(worker, 1000, false)];
    assert_eq!(state.free(&fresh).0[&worker], 700);
    // Its reports stopped: it is not waited for, and the grant is not taken as shown.
    let stale = [shows(here, 1000, false), shows(worker, 0, true)];
    assert!(!state.free(&stale).0.contains_key(&worker));
    assert_eq!(state.free(&fresh).0[&worker], 700);
    // It left: the grant is forgotten, also once it comes back.
    assert!(!state.free(&fresh[..1]).0.contains_key(&worker));
    assert_eq!(state.free(&fresh).0[&worker], 1000);
}

#[tokio::test(start_paused = true)]
async fn queries_that_wait_reserve_their_needs_for_those_behind_them() {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    let running = start(&admission, &memory, background(1000)).await;
    memory.show(running.grant());
    memory.set_free(300);
    let mut first = wait(&admission, &memory, background(400));
    assert!(waits(&mut first));
    // The second needs less, but comes once the first waited longer than its head start.
    tokio::time::advance(AGING).await;
    let mut second = wait(&admission, &memory, background(300));
    // It would fit, but not beside the need of the one ahead.
    assert!(waits(&mut second));
    memory.set_free(600);
    tokio::time::advance(MEMORY_POLL).await;
    let first = first.await;
    // What the first was granted counts until its pool shows it.
    tokio::time::advance(MEMORY_POLL).await;
    assert!(waits(&mut second));
    memory.show(first.grant());
    memory.set_free(300);
    tokio::time::advance(MEMORY_POLL).await;
    assert!(poll(&mut second).is_some());
    drop(running);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_waiter_gives_up_its_place_and_wakes_those_behind_it() {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    let running = start(&admission, &memory, background(500)).await;
    memory.show(running.grant());
    memory.set_free(500);
    let mut first = wait(&admission, &memory, background(800));
    assert!(waits(&mut first));
    // The second needs half as much, and comes once the first waited longer than an aging.
    tokio::time::advance(AGING + MEMORY_POLL).await;
    let mut second = wait(&admission, &memory, background(400));
    assert!(waits(&mut second));
    assert_eq!(admission.waiting(), 2);
    drop(first);
    assert_eq!(admission.waiting(), 1);
    assert!(poll(&mut second).is_some());
    drop(running);
}

#[tokio::test(start_paused = true)]
async fn queries_waiting_for_memory_hold_no_slot_so_a_rerun_runs_alone_at_once() {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    let gate = BackgroundGate::new(4, 1);
    let running = start(&admission, &memory, background(1000)).await;
    memory.show(running.grant());
    memory.set_free(0);
    // Background queries take a slot once admitted.
    let slot = gate.shared().await.unwrap();
    let waiters: Vec<_> = (0..3)
        .map(|_| {
            let admitted = wait(&admission, &memory, background(500));
            async {
                let admitted = admitted.await;
                (admitted, gate.shared().await.unwrap())
            }
            .boxed()
        })
        .collect();
    let mut waiters = futures::future::join_all(waiters);
    assert!((&mut waiters).now_or_never().is_none());
    // The query that ran out of memory frees its slot and runs again alone, waiting for none of
    // the queries that wait for memory, without waiting for memory itself.
    drop((slot, running));
    let exclusive = gate.exclusive(Duration::ZERO).await;
    assert!(exclusive.is_some());
    let rerun = admission.rerun(Arc::clone(&memory) as Arc<dyn Sites>, background(2000));
    assert_eq!(rerun.grant().bytes, 2000);
    assert_eq!(admission.running(), 1);
    // Its grant holds the others back until it ends.
    memory.show(rerun.grant());
    tokio::time::advance(MEMORY_POLL).await;
    assert!((&mut waiters).now_or_never().is_none());
    drop((rerun, exclusive));
    memory.set_free(1000);
    tokio::time::advance(MEMORY_POLL).await;
    // Two fit, the first of which takes the slot.
    assert!((&mut waiters).now_or_never().is_none());
    assert_eq!((admission.running(), admission.waiting()), (2, 1));
}

#[tokio::test(start_paused = true)]
async fn what_a_query_held_is_kept_for_its_plan_even_if_it_was_short_of_memory() {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    let sites = Arc::clone(&memory) as Arc<dyn Sites>;
    let plan: Arc<dyn ExecutionPlan> = Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
        Arc::new(datafusion::arrow::datatypes::Schema::empty()),
    ));
    let need = |key| {
        admission.need(
            sites.as_ref(),
            &plan,
            keys(key),
            PlacementKind::Local,
            0,
            || None,
        )
    };
    // A plan never seen that streams needs little.
    assert_eq!(
        need(7),
        (
            Need {
                here: 10,
                worker: 0
            },
            NeedSource::Small
        )
    );
    let mut query = background(10);
    query.keys = keys(7);
    let first = admission.admitted(Arc::clone(&sites), query).await;
    memory.end(first.grant(), 300, true);
    first.finished(true);
    assert_eq!(
        need(7),
        (
            Need {
                here: 300,
                worker: 0
            },
            NeedSource::Exact
        )
    );
    // What a query held is kept once its pool ends, after its grant if later.
    let second = admission.admitted(Arc::clone(&sites), query).await;
    let grant = second.grant();
    second.finished(true);
    memory.end(grant, 400, false);
    assert_eq!(need(7).0.here, 400);
    // A rerun keeps what it held too.
    let rerun = admission.rerun(Arc::clone(&sites), query);
    memory.end(rerun.grant(), 900, true);
    rerun.finished(true);
    assert_eq!(need(7).0.here, 900);
    // A query whose pool was never created keeps nothing, and is forgotten.
    let never = admission.admitted(Arc::clone(&sites), query).await;
    never.finished(true);
    tokio::time::advance(REPORT_WAIT).await;
    assert_eq!(need(7).0.here, 900);
    assert!(admission.state().finishing.is_empty());
    // Nor does one dropped before its output ended, whatever it held.
    let dropped = admission.admitted(Arc::clone(&sites), query).await;
    memory.end(dropped.grant(), 5000, true);
    drop(dropped);
    assert_eq!(need(7).0.here, 900);
    assert!(admission.state().finishing.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_rerun_after_running_out_of_memory_is_granted_what_its_plan_needs_with_the_failed_run_kept()
 {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    let sites = Arc::clone(&memory) as Arc<dyn Sites>;
    let mut query = background(100);
    query.keys = keys(8);
    let first = admission.admitted(Arc::clone(&sites), query).await;
    memory.end(first.grant(), 300, true);
    first.finished(true);
    // The run that fails is kept as the rerun starts, with what it held.
    let failed = admission.admitted(Arc::clone(&sites), query).await;
    memory.end(failed.grant(), 350, false);
    failed.finished(true);
    let rerun = admission.rerun(Arc::clone(&sites), query);
    assert_eq!(rerun.grant().bytes, 350);
    drop(rerun);
    // Before any process reported the failed run, the rerun is granted what the plan needed.
    let failed = admission.admitted(Arc::clone(&sites), query).await;
    failed.finished(true);
    let rerun = admission.rerun(Arc::clone(&sites), query);
    assert_eq!(rerun.grant().bytes, 350);
}

#[tokio::test(start_paused = true)]
async fn a_run_again_after_a_lost_worker_is_kept_once_it_reports_here_again() {
    let admission = Arc::new(MemoryAdmission::default());
    let memory = Memory::with_free(1000);
    let sites = Arc::clone(&memory) as Arc<dyn Sites>;
    let mut query = background(100);
    query.keys = keys(9);
    let admitted = admission.admitted(Arc::clone(&sites), query).await;
    let grant = admitted.grant();
    // The first run held 600 here before it lost a worker.
    memory.end(grant, 600, true);
    admission.again(sites.as_ref(), grant.id);
    admitted.finished(true);
    let need = |admission: &MemoryAdmission| admission.state().needs.need(keys(9));
    assert_eq!(need(&admission), None);
    // The run again reports what it held here: that is what is kept.
    memory.end(grant, 200, true);
    admission.state().take_ended(sites.as_ref());
    assert_eq!(need(&admission).unwrap().0.here, 200);
}

#[tokio::test(start_paused = true)]
async fn a_query_that_needs_what_a_light_one_holds_starts_whatever_the_memory() {
    let (admission, memory) = (Arc::default(), Memory::with_free(1000));
    let running = start(&admission, &memory, background(900)).await;
    memory.show(running.grant());
    // Nothing is free, nor is there room for a small query.
    memory.set_free(0);
    let mut small = wait(&admission, &memory, interactive(FLOOR / 8));
    assert!(waits(&mut small));
    let light = poll(&mut wait(&admission, &memory, interactive(10)));
    assert!(light.is_some());
    drop((light, running));
}

#[tokio::test(start_paused = true)]
async fn a_query_that_waits_again_keeps_its_place_and_its_wait() {
    let (admission, memory) = (Arc::default(), Memory::with_free(1000));
    let first = start(&admission, &memory, background(600)).await;
    let mut second = wait(&admission, &memory, background(600));
    assert!(waits(&mut second));
    // The first gives up its grant to wait for something else, then waits for memory again:
    // ahead of the second, which came later.
    let arrival = first.arrival();
    drop(first);
    let sites = Arc::clone(&memory) as Arc<dyn Sites>;
    let again = admission.admitted_again(sites, background(600), arrival);
    let again = again.now_or_never();
    assert!(again.is_some());
    assert!(waits(&mut second));
    assert_eq!(again.unwrap().arrival().since, arrival.since);
}

#[tokio::test(start_paused = true)]
async fn a_small_query_starts_in_what_granted_queries_have_yet_to_take() {
    let (admission, memory) = (Arc::default(), Memory::with_free(1000));
    let running = start(&admission, &memory, background(900)).await;
    memory.show(running.grant());
    // The running query holds 100 of its 900: 100 is free, and 900 not yet used.
    memory.set_free(100);
    memory.set_room(900);
    let mut big = wait(&admission, &memory, background(500));
    assert!(waits(&mut big));
    let small = poll(&mut wait(&admission, &memory, interactive(FLOOR / 8)));
    assert!(small.is_some());
    // Once the memory the process uses leaves no room, small queries wait too.
    memory.set_room(50);
    let mut later = wait(&admission, &memory, interactive(FLOOR / 8));
    assert!(waits(&mut later));
    drop((running, small));
    memory.set_free(1000);
    tokio::time::advance(MEMORY_POLL).await;
    assert!(poll(&mut big).is_some());
}

#[tokio::test(start_paused = true)]
async fn the_first_to_wait_starts_while_only_small_queries_run() {
    let (admission, memory) = (Arc::default(), Memory::with_free(0));
    let small = start(&admission, &memory, interactive(FLOOR / 8)).await;
    let mut big = wait(&admission, &memory, background(5000));
    assert!(poll(&mut big).is_some());
    drop(small);
}

#[tokio::test(start_paused = true)]
async fn the_first_background_query_to_wait_waits_for_no_interactive_one() {
    let (admission, memory) = (Arc::default(), Memory::with_free(0));
    // An interactive query that is not small runs.
    let dashboard = start(&admission, &memory, interactive(FLOOR)).await;
    // A background query does not wait for it, as an interactive one would.
    let mut big = wait(&admission, &memory, background(5000));
    assert!(poll(&mut big).is_some());
    let mut other = wait(&admission, &memory, interactive(5000));
    assert!(poll(&mut other).is_none());
    drop(dashboard);
}
