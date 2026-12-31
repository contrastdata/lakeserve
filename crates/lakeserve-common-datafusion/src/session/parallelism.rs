//! The partitions a session's queries are planned in.
//!
//! DataFusion plans a query's operators in `datafusion.execution.target_partitions` partitions,
//! which a server sets to its cores. A query that the server's job runner runs in other
//! processes, such as a coordinator's workers, is planned in the partitions the runner chooses
//! for them instead, unless the server's configuration or the session set the option: then it is
//! planned in exactly that many. Work that spreads across those processes, such as a write's
//! writers, spreads over all of their cores.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::execution::SessionState;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::prelude::SessionConfig;

use crate::extension::SessionExtension;
use crate::options::{AutoDistinctRewrite, PlanResources};
use crate::session::job::JobService;
use crate::session::topology::{Deployment, PlacementClass, Topology};

/// The option that sets the partitions DataFusion plans a query in.
pub const TARGET_PARTITIONS: &str = "datafusion.execution.target_partitions";

/// Whether the partitions a session's queries are planned in were set, by the server's
/// configuration or by the session, rather than left to the server: a session extension.
#[derive(Debug, Default)]
pub struct Parallelism {
    /// Whether the server's configuration sets them, which `RESET` returns to.
    configured: bool,
    /// Whether the session set them since it started or last reset them.
    set: AtomicBool,
}

impl Parallelism {
    /// The parallelism of a session of a server whose configuration sets the partitions or not.
    pub fn new(configured: bool) -> Self {
        Self {
            configured,
            set: AtomicBool::new(false),
        }
    }

    /// Records that the session set the option, with `SET`, or reset it, with `RESET`.
    pub fn record_set(&self, set: bool) {
        self.set.store(set, Ordering::Relaxed);
    }

    /// Whether queries are planned in the partitions the session's options hold.
    pub fn is_set(&self) -> bool {
        self.configured || self.set.load(Ordering::Relaxed)
    }
}

impl SessionExtension for Parallelism {
    fn name() -> &'static str {
        "Parallelism"
    }
}

/// The processes that run the queries of the session `config`, if its job runner has told.
pub fn session_topology(config: &SessionConfig) -> Option<Arc<Topology>> {
    Some(config.get_extension::<JobService>()?.runner().topology())
}

/// The topology that sizes the plans of the session `config`: its job runner's, where the session
/// leaves partitions to the server and the runner has workers to run them; `None` plans in the
/// partitions the session's options hold.
pub fn sizing_topology(config: &SessionConfig) -> Option<Arc<Topology>> {
    if config
        .get_extension::<Parallelism>()
        .is_some_and(|parallelism| parallelism.is_set())
    {
        return None;
    }
    session_topology(config).filter(|topology| !topology.workers.is_empty())
}

/// The cores of `cores` that the next query of a process has beside those that run in it: what
/// plans of local reductions are sized by.
pub fn next_local_share(topology: &Topology, cores: usize) -> usize {
    let mut site = topology.site(PlacementClass::Local);
    // The runner counts this query when it starts executing, after planning.
    site.process.cores = cores;
    site.concurrent = topology.running_here.saturating_add(1);
    site.cores_for_query()
}

/// `state` set to plan its operators in as many partitions as a process that runs them has cores,
/// where the session leaves partitions to the server.
pub fn planning_state(mut state: SessionState) -> SessionState {
    let topology = session_topology(state.config());
    if let Some(sizing) = sizing_topology(state.config()) {
        state.config_mut().options_mut().execution.target_partitions =
            sizing.plan_partitions(sizing.default_class());
    }
    if let Some(topology) = &topology {
        let memory = topology.least_memory(topology.default_class());
        let options = state.config_mut().options_mut();
        let partitions = options.execution.target_partitions.max(1);
        options.extensions.insert(PlanResources {
            memory_per_partition: memory.map(|memory| memory / partitions as u64),
            local_cores: (topology.deployment() == Deployment::SingleProcess)
                .then(|| next_local_share(topology, partitions)),
        });
    }
    // Take the memory decision once on the query's planning state. Later queries in this session
    // can use the parallel distinct merge again when memory is free.
    // scope: the distinct merge's guard weighs this process's memory, which runs the query only
    // without a mesh.
    if state
        .config()
        .get_extension::<AutoDistinctRewrite>()
        .is_some_and(|scope| scope.is_automatic())
        && topology
            .as_ref()
            .is_none_or(|topology| topology.deployment() == Deployment::SingleProcess)
        && distinct_merge_may_spill(&state)
    {
        state
            .config_mut()
            .options_mut()
            .optimizer
            .enable_single_distinct_to_group_by = false;
    }
    state
}

/// The parallel distinct plan holds a partial and a repartitioned hash table per
/// partition. Retain scalar states when the available pool is small enough that
/// spilling these tables can overwhelm the parallel merge's latency savings.
#[expect(
    clippy::disallowed_methods,
    reason = "scope: in a single-process deployment the plan runs in this process"
)]
fn distinct_merge_may_spill(state: &SessionState) -> bool {
    const BYTES_PER_PARTITION: usize = 96 * 1024 * 1024;
    let pool = &state.runtime_env().memory_pool;
    // scope: a local plan, whose partitions run in this process's pool.
    matches!(pool.memory_limit(), MemoryLimit::Finite(limit)
        if limit.saturating_sub(pool.reserved()) / state.config().target_partitions().max(1)
            < BYTES_PER_PARTITION)
}

/// The partitions a query's work spreads over across the processes that run it, such as the
/// writers of a write: all the workers' cores where the session leaves partitions to the server,
/// and otherwise the partitions the session plans in, which are this process's cores or the
/// partitions the session set.
pub fn spread_partitions(config: &SessionConfig) -> usize {
    sizing_topology(config)
        .map_or(config.target_partitions(), |topology| {
            topology.spread_partitions(topology.default_class())
        })
        .max(1)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::common::Result;
    use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::session::job::JobRunner;
    use crate::session::topology::{Classification, ProcessResources};

    struct Runner {
        /// Workers of this many cores each, or none.
        workers: Vec<usize>,
        busy: bool,
    }

    #[async_trait::async_trait]
    impl JobRunner for Runner {
        async fn execute(
            &self,
            _: &SessionContext,
            _: Arc<dyn ExecutionPlan>,
        ) -> Result<SendableRecordBatchStream> {
            unimplemented!()
        }

        fn explain(&self, _: &SessionContext, _: Arc<dyn ExecutionPlan>) -> Result<Option<String>> {
            Ok(None)
        }

        async fn stop(&self) {}

        fn topology(&self) -> Arc<Topology> {
            let here = ProcessResources::with_cores(4);
            let workers: Vec<_> = self
                .workers
                .iter()
                .map(|&cores| ProcessResources::with_cores(cores))
                .collect();
            Arc::new(Topology {
                has_mesh: !workers.is_empty(),
                workers: Arc::from(workers),
                ..Topology::local(here, usize::from(self.busy))
            })
        }

        fn classify(
            &self,
            _: &Arc<dyn ExecutionPlan>,
            _: &SessionConfig,
        ) -> Result<Classification> {
            Ok(Classification {
                class: self.topology().default_class(),
            })
        }
    }

    /// `workers` workers of `process` cores each.
    fn workers(process: usize, workers: usize) -> Vec<usize> {
        vec![process; workers]
    }

    fn state(runner: Vec<usize>, parallelism: Parallelism) -> SessionState {
        let config = SessionConfig::new()
            .with_target_partitions(4)
            .with_extension(Arc::new(JobService::new(Box::new(Runner {
                workers: runner,
                busy: false,
            }))))
            .with_extension(Arc::new(parallelism));
        SessionStateBuilder::new().with_config(config).build()
    }

    fn planned(state: SessionState) -> usize {
        planning_state(state).config().target_partitions()
    }

    #[test]
    fn short_memory_keeps_scalar_distinct_states_only_in_automatic_mode() -> Result<()> {
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        let enabled = |state: &SessionState| {
            state
                .config_options()
                .optimizer
                .enable_single_distinct_to_group_by
        };
        for (memory, fits) in [(1 << 30, true), (64 << 20, false)] {
            let scope = Arc::new(AutoDistinctRewrite::new(Deployment::SingleProcess));
            // A query that runs beside this one leaves the decision to the memory.
            let config = SessionConfig::new()
                .with_target_partitions(4)
                .with_extension(Arc::clone(&scope))
                .with_extension(Arc::new(JobService::new(Box::new(Runner {
                    workers: vec![],
                    busy: true,
                }))));
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::new(GreedyMemoryPool::new(memory)))
                .build_arc()?;
            let state = SessionStateBuilder::new()
                .with_config(config)
                .with_runtime_env(runtime)
                .build();
            assert_eq!(enabled(&planning_state(state.clone())), fits);
            assert!(enabled(&state));
            scope.record_set(true);
            assert!(enabled(&planning_state(state)));
        }
        Ok(())
    }

    #[test]
    fn parallel_distinct_needs_room_for_each_partition() -> Result<()> {
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(512 << 20)))
            .build_arc()?;
        let state = |partitions| {
            SessionStateBuilder::new()
                .with_runtime_env(Arc::clone(&runtime))
                .with_config(SessionConfig::new().with_target_partitions(partitions))
                .build()
        };
        assert!(distinct_merge_may_spill(&state(6)));
        assert!(!distinct_merge_may_spill(&state(4)));
        Ok(())
    }

    #[test]
    fn plans_know_the_least_memory_per_partition_where_they_run() {
        struct Limited(Vec<Option<u64>>);

        #[async_trait::async_trait]
        impl JobRunner for Limited {
            async fn execute(
                &self,
                _: &SessionContext,
                _: Arc<dyn ExecutionPlan>,
            ) -> Result<SendableRecordBatchStream> {
                unimplemented!()
            }

            fn explain(
                &self,
                _: &SessionContext,
                _: Arc<dyn ExecutionPlan>,
            ) -> Result<Option<String>> {
                Ok(None)
            }

            async fn stop(&self) {}

            fn topology(&self) -> Arc<Topology> {
                let process = |query_memory| ProcessResources {
                    query_memory,
                    ..ProcessResources::with_cores(4)
                };
                let workers: Vec<_> = self.0.iter().map(|&memory| process(memory)).collect();
                Arc::new(Topology {
                    has_mesh: !workers.is_empty(),
                    workers: Arc::from(workers),
                    ..Topology::local(process(Some(400)), 0)
                })
            }

            fn classify(
                &self,
                _: &Arc<dyn ExecutionPlan>,
                _: &SessionConfig,
            ) -> Result<Classification> {
                Ok(Classification {
                    class: self.topology().default_class(),
                })
            }
        }

        let memory = |workers: Vec<Option<u64>>| {
            let config = SessionConfig::new()
                .with_target_partitions(2)
                .with_extension(Arc::new(JobService::new(Box::new(Limited(workers)))));
            let state = SessionStateBuilder::new().with_config(config).build();
            planning_state(state)
                .config_options()
                .extensions
                .get::<PlanResources>()
                .and_then(|resources| resources.memory_per_partition)
        };
        // Here, in the session's two partitions.
        assert_eq!(memory(vec![]), Some(200));
        // On the workers, in the partitions of their four cores.
        assert_eq!(memory(vec![Some(4000), Some(800)]), Some(200));
        assert_eq!(memory(vec![Some(4000), None]), Some(1000));
        assert_eq!(memory(vec![None]), None);
    }

    #[test]
    fn queries_are_planned_in_the_runners_partitions_unless_set() {
        assert_eq!(planned(state(workers(32, 2), Parallelism::new(false))), 32);
        // A runner that runs queries here plans them in the session's.
        assert_eq!(planned(state(vec![], Parallelism::new(false))), 4);
        // The server's configuration set them.
        assert_eq!(planned(state(workers(32, 2), Parallelism::new(true))), 4);
        // The session set them, even to the number the server would have chosen itself.
        let set = Parallelism::new(false);
        set.record_set(true);
        assert_eq!(planned(state(workers(32, 2), set)), 4);
    }

    #[test]
    fn work_spreads_over_all_the_runners_cores_unless_the_partitions_are_set() {
        let spread = |state: SessionState| spread_partitions(planning_state(state).config());
        assert_eq!(spread(state(workers(32, 3), Parallelism::new(false))), 96);
        assert_eq!(spread(state(vec![], Parallelism::new(false))), 4);
        assert_eq!(spread(state(workers(32, 3), Parallelism::new(true))), 4);
        // Workers of different sizes: plans in the most cores of any, spreads over all of them.
        assert_eq!(spread(state(vec![8, 4], Parallelism::new(false))), 12);
        assert_eq!(planned(state(vec![8, 4], Parallelism::new(false))), 8);
    }

    #[test]
    fn reset_leaves_the_partitions_to_the_server_again_unless_configured() {
        let parallelism = Parallelism::new(false);
        parallelism.record_set(true);
        parallelism.record_set(false);
        assert!(!parallelism.is_set());
        let configured = Parallelism::new(true);
        configured.record_set(false);
        assert!(configured.is_set());
    }
}
