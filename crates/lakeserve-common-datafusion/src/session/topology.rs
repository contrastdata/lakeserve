//! Where a query's operators run, and what the processes that run them have.
//!
//! Planning decides how much memory, how many cores and how many processes a plan can use from
//! this model, never from the process that plans it: a coordinator plans queries that its workers
//! run. A [`Topology`] describes the processes; a [`PlacementClass`] says how many of them run a
//! plan's operators; a [`Site`] says what one piece of a plan has where it runs.

use std::sync::Arc;

use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::runtime_env::RuntimeEnv;

/// What one process that runs query operators has. Workers report it when they register.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessResources {
    /// The cores it runs a query's partitions on, at least one.
    pub cores: usize,
    /// The limit of its query memory pool; `None` if unlimited or unreported.
    pub query_memory: Option<u64>,
    /// How much its queries may spill; `None` if they do not spill or it is unreported.
    pub spill_bytes: Option<u64>,
    /// The size of its disk block cache; `None` without one.
    pub disk_cache_bytes: Option<u64>,
    /// The coordinators that place work on it, at least one.
    pub coordinators: u32,
}

impl ProcessResources {
    /// The resources of a process whose queries run in `runtime` on `cores` cores, without a
    /// disk cache.
    #[expect(
        clippy::disallowed_methods,
        reason = "describes the process whose runtime it is given"
    )]
    pub fn of_runtime(runtime: &RuntimeEnv, cores: usize) -> Self {
        let query_memory = match runtime.memory_pool.memory_limit() {
            MemoryLimit::Finite(limit) => Some(limit as u64),
            MemoryLimit::Infinite | MemoryLimit::Unknown => None,
        };
        let spill_bytes = runtime
            .disk_manager
            .tmp_files_enabled()
            .then(|| runtime.disk_manager.max_temp_directory_size());
        Self {
            cores: cores.max(1),
            query_memory,
            spill_bytes,
            disk_cache_bytes: None,
            coordinators: 1,
        }
    }

    /// A process of `cores` cores that reports nothing else.
    pub fn with_cores(cores: usize) -> Self {
        Self {
            cores: cores.max(1),
            query_memory: None,
            spill_bytes: None,
            disk_cache_bytes: None,
            coordinators: 1,
        }
    }
}

/// Whether a server places queries on workers at all: a property of the deployment, not of a
/// query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Deployment {
    /// Every query runs in the process that plans it.
    SingleProcess,
    /// A coordinator with a mesh, which places queries on the workers that joined it.
    Mesh,
}

/// What a piece of a plan is, by where it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// The whole plan, in the process that planned it.
    Local,
    /// The whole plan, on one worker.
    WorkerWhole,
    /// One stage of a plan whose stages run on several workers.
    WorkerStage,
    /// What a coordinator keeps of a plan it placed on workers: what is above the gathers.
    CoordinatorRemainder,
}

impl Role {
    pub const ALL: [Role; 4] = [
        Role::Local,
        Role::WorkerWhole,
        Role::WorkerStage,
        Role::CoordinatorRemainder,
    ];
}

/// How many processes run a plan's operators below the stream its client reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PlacementClass {
    /// The process that planned it.
    Local,
    /// One worker, the whole plan.
    SingleWorker,
    /// Stages on several workers, with what is above them on the coordinator.
    FanOut { workers: usize },
}

impl PlacementClass {
    /// Whether one process runs all of the plan's operators.
    pub fn single_process(self) -> bool {
        matches!(self, PlacementClass::Local | PlacementClass::SingleWorker)
    }

    /// The processes that run the plan's operators below the client's stream.
    pub fn processes(self) -> usize {
        match self {
            PlacementClass::Local | PlacementClass::SingleWorker => 1,
            PlacementClass::FanOut { workers } => workers.max(1),
        }
    }

    /// The role of the operators below the top gather.
    pub fn role(self) -> Role {
        match self {
            PlacementClass::Local => Role::Local,
            PlacementClass::SingleWorker => Role::WorkerWhole,
            PlacementClass::FanOut { .. } => Role::WorkerStage,
        }
    }
}

/// The processes that run a session's queries, as of one moment.
#[derive(Debug, Clone)]
pub struct Topology {
    /// The process that plans the queries.
    pub here: ProcessResources,
    /// Whether this process places queries on workers when it has some: a coordinator with a
    /// mesh, whatever workers have joined it. A property of the deployment, not of a query.
    pub has_mesh: bool,
    /// The live workers that can run its queries; empty without a mesh, or before any joined.
    pub workers: Arc<[ProcessResources]>,
    /// The users' queries running in this process when the snapshot was taken. The server's own
    /// work, such as table maintenance, gives way to them and is not counted.
    pub running_here: usize,
    /// Changes whenever the workers do.
    pub version: u64,
}

impl Topology {
    /// A process that runs every query itself, with `running_here` of them running.
    pub fn local(here: ProcessResources, running_here: usize) -> Self {
        Self {
            here,
            has_mesh: false,
            workers: Arc::from([]),
            running_here,
            version: 0,
        }
    }

    /// The deployment this topology belongs to.
    pub fn deployment(&self) -> Deployment {
        match self.has_mesh {
            true => Deployment::Mesh,
            false => Deployment::SingleProcess,
        }
    }

    /// A coordinator of `here` with a mesh and the live `workers`.
    pub fn with_workers(here: ProcessResources, workers: Vec<ProcessResources>) -> Self {
        Self {
            here,
            has_mesh: true,
            workers: Arc::from(workers),
            running_here: 0,
            version: 0,
        }
    }

    /// The classification of a plan nothing is known about.
    pub fn default_classification(&self) -> Classification {
        Classification {
            class: self.default_class(),
        }
    }

    /// The class of a plan nothing is known about: where it runs if it can run on workers at all.
    pub fn default_class(&self) -> PlacementClass {
        match self.workers.len() {
            0 => PlacementClass::Local,
            1 => PlacementClass::SingleWorker,
            workers => PlacementClass::FanOut { workers },
        }
    }

    /// The partitions one process plans a query's operators in: a worker's cores, the most of any
    /// (workers are alike, and a query planned in more partitions than a worker has cores loses
    /// less than one planned in fewer); this process's for a local plan.
    pub fn plan_partitions(&self, class: PlacementClass) -> usize {
        match class {
            PlacementClass::Local => self.here.cores,
            PlacementClass::SingleWorker | PlacementClass::FanOut { .. } => self
                .workers
                .iter()
                .map(|worker| worker.cores)
                .max()
                .unwrap_or(self.here.cores),
        }
        .max(1)
    }

    /// The partitions a query's work spreads over across the processes that run it, such as the
    /// writers of a write: all their cores.
    pub fn spread_partitions(&self, class: PlacementClass) -> usize {
        match class {
            PlacementClass::Local => self.here.cores,
            PlacementClass::SingleWorker => self.plan_partitions(class),
            PlacementClass::FanOut { .. } => {
                let total = self
                    .workers
                    .iter()
                    .map(|worker| worker.cores)
                    .sum::<usize>();
                total.max(self.plan_partitions(class))
            }
        }
        .max(1)
    }

    /// The least query memory among the processes that run the operators of a plan of `class`
    /// below its gathers, of those that report one.
    pub fn least_memory(&self, class: PlacementClass) -> Option<u64> {
        match class {
            PlacementClass::Local => self.here.query_memory,
            PlacementClass::SingleWorker | PlacementClass::FanOut { .. } => self
                .workers
                .iter()
                .filter_map(|worker| worker.query_memory)
                .min(),
        }
    }

    /// What the operators of a plan of `class` below its gathers have where they run: the
    /// smallest of the processes that run them.
    pub fn site(&self, class: PlacementClass) -> Site {
        let process = match class {
            PlacementClass::Local => self.here,
            PlacementClass::SingleWorker | PlacementClass::FanOut { .. } => {
                let mut smallest = self
                    .workers
                    .iter()
                    .copied()
                    .min_by_key(|worker| (worker.cores, worker.query_memory))
                    .unwrap_or(self.here);
                smallest.query_memory = self.least_memory(class);
                smallest
            }
        };
        Site {
            role: class.role(),
            process,
            processes: class.processes(),
            concurrent: match class {
                PlacementClass::Local => self.running_here.max(1),
                PlacementClass::SingleWorker | PlacementClass::FanOut { .. } => 1,
            },
        }
    }

    /// What a coordinator keeps of a plan it placed has: this process.
    pub fn coordinator_site(&self) -> Site {
        Site {
            role: Role::CoordinatorRemainder,
            process: self.here,
            processes: 1,
            concurrent: self.running_here.max(1),
        }
    }
}

/// What one piece of a plan has where it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Site {
    pub role: Role,
    /// The smallest of the processes that run the piece.
    pub process: ProcessResources,
    /// How many processes run the piece.
    pub processes: usize,
    /// The queries that share each of those processes, this one included, at least one.
    pub concurrent: usize,
}

impl Site {
    /// The cores one query reads its scans with: its share of a process's cores, at least one.
    pub fn cores_for_query(&self) -> usize {
        (self.process.cores / self.concurrent.max(1)).max(1)
    }
}

/// Where a plan would run, as a job runner judges it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Classification {
    pub class: PlacementClass,
}

impl Classification {
    pub fn local() -> Self {
        Self {
            class: PlacementClass::Local,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker(cores: usize, memory: Option<u64>) -> ProcessResources {
        ProcessResources {
            query_memory: memory,
            ..ProcessResources::with_cores(cores)
        }
    }

    fn cluster(workers: &[ProcessResources]) -> Topology {
        Topology {
            has_mesh: true,
            workers: Arc::from(workers),
            ..Topology::local(worker(16, Some(1 << 30)), 0)
        }
    }

    #[test]
    fn a_plan_is_local_without_workers_and_fans_out_over_several() {
        assert_eq!(
            Topology::local(worker(8, None), 0).default_class(),
            PlacementClass::Local
        );
        assert_eq!(
            cluster(&[worker(4, None)]).default_class(),
            PlacementClass::SingleWorker
        );
        let two = cluster(&[worker(4, None), worker(4, None)]);
        assert_eq!(two.default_class(), PlacementClass::FanOut { workers: 2 });
        assert!(!two.default_class().single_process());
        assert_eq!(two.default_class().processes(), 2);
    }

    #[test]
    fn plans_are_sized_by_the_processes_that_run_them() {
        let workers = cluster(&[worker(32, Some(8 << 30)), worker(16, Some(4 << 30))]);
        let fan_out = workers.default_class();
        // A worker's cores, the most of any; this process's for a local plan.
        assert_eq!(workers.plan_partitions(fan_out), 32);
        assert_eq!(workers.plan_partitions(PlacementClass::Local), 16);
        // Writes spread over every worker's cores.
        assert_eq!(workers.spread_partitions(fan_out), 48);
        assert_eq!(workers.spread_partitions(PlacementClass::SingleWorker), 32);
        // The least reported memory, never this process's for workers.
        assert_eq!(workers.least_memory(fan_out), Some(4 << 30));
        assert_eq!(workers.least_memory(PlacementClass::Local), Some(1 << 30));
        let site = workers.site(fan_out);
        assert_eq!(
            (site.role, site.processes, site.process.cores),
            (Role::WorkerStage, 2, 16)
        );
        assert_eq!(site.process.query_memory, Some(4 << 30));
        assert_eq!(workers.coordinator_site().role, Role::CoordinatorRemainder);
    }

    #[test]
    fn a_local_query_reads_with_its_share_of_the_cores() {
        let busy = Topology::local(worker(8, None), 3);
        assert_eq!(busy.site(PlacementClass::Local).cores_for_query(), 2);
        let crowded = Topology::local(worker(2, None), 5);
        assert_eq!(crowded.site(PlacementClass::Local).cores_for_query(), 1);
    }

    #[test]
    fn workers_without_reported_memory_leave_it_unknown() {
        let workers = cluster(&[worker(4, None), worker(4, Some(1 << 30))]);
        assert_eq!(workers.least_memory(workers.default_class()), Some(1 << 30));
        assert_eq!(
            cluster(&[worker(4, None)]).least_memory(PlacementClass::SingleWorker),
            None
        );
    }
}
