//! Lakeserve's session options, under the `lakeserve` prefix. SQL `SET`, `spark.conf.set` and the
//! server configuration's `session` settings set them by their dotted keys, as they set
//! DataFusion's.

use datafusion::common::{
    Result, config_field, config_namespace, extensions_options, internal_err,
};
use datafusion::config::{ConfigExtension, ConfigOptions};
use lakeserve_common_datafusion::history::PlanMode;

mod made;

pub use made::{MadeOfOptions, same_options};

/// Admission policy for deterministic hash-join build tables.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum JoinBuildReuse {
    #[default]
    Adaptive,
    Eager,
    Off,
}

impl std::fmt::Display for JoinBuildReuse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Adaptive => "auto",
            Self::Eager => "true",
            Self::Off => "false",
        })
    }
}

config_field!(JoinBuildReuse, value => match value.to_ascii_lowercase().as_str() {
    "auto" => Self::Adaptive, "true" => Self::Eager, "false" => Self::Off,
    _ => return datafusion::common::config_err!("Expected auto, true or false for join_builds, got {value}"),
});

/// How a query plans with the rows that earlier queries observed of its scans and joins (see
/// `optimizer.history_statistics` in the server's configuration).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HistoryPlan {
    /// As the server's history decides: with `validate_plans`, a query's runs take turns at
    /// planning with all of the history, without the joins it observed and without it, and then
    /// keep the fastest, timing the others again now and then.
    #[default]
    Auto,
    WithHistory,
    WithoutObservedJoins,
    WithoutHistory,
}

impl HistoryPlan {
    /// The way every run of a query plans, if this pins one.
    pub fn pinned(self) -> Option<PlanMode> {
        match self {
            Self::Auto => None,
            Self::WithHistory => Some(PlanMode::WithHistory),
            Self::WithoutObservedJoins => Some(PlanMode::WithoutObservedJoins),
            Self::WithoutHistory => Some(PlanMode::WithoutHistory),
        }
    }
}

impl std::fmt::Display for HistoryPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Auto => "auto",
            Self::WithHistory => "with_history",
            Self::WithoutObservedJoins => "without_observed_joins",
            Self::WithoutHistory => "without_history",
        })
    }
}

config_field!(HistoryPlan, value => match value.to_ascii_lowercase().as_str() {
    "auto" => Self::Auto,
    "with_history" => Self::WithHistory,
    "without_observed_joins" => Self::WithoutObservedJoins,
    "without_history" => Self::WithoutHistory,
    _ => return datafusion::common::config_err!(
        "Expected auto, with_history, without_observed_joins or without_history for history_plan, got {value}"
    ),
});

extensions_options! {
    /// Lakeserve's options of a session.
    pub struct LakeserveOptions {
        pub distributed: DistributedOptions, default = DistributedOptions::default()
        pub optimizer: OptimizerOptions, default = OptimizerOptions::default()
        pub reuse: ReuseOptions, default = ReuseOptions::default()

        /// The most seconds by which the tables that the queries of the session read may be
        /// behind their catalogs. With none, a query reads a table as the server last saw it,
        /// which each catalog bounds. With zero, every query asks the catalog for the table as
        /// it is. With more, the sessions of the server that allow the same staleness read the
        /// same state of a table, which changes once in that time however often the table
        /// does: their queries read the same files for as long, and so reuse what was kept of
        /// them. A session reads what it wrote itself at once, and statements that write read
        /// their tables as they are.
        pub max_staleness_secs: Option<u64>, default = None

        /// Whether the session's appends of rows that come with the statement, as VALUES or a
        /// client's local relation, into Iceberg tables of a catalog are buffered: committed
        /// together with the other such appends to the table that arrive meanwhile, through any
        /// session of the server. A statement is answered once its rows are committed, either
        /// way. Without it, each commits on its own.
        pub async_insert: bool, default = true
    }
}

impl ConfigExtension for LakeserveOptions {
    const PREFIX: &'static str = "lakeserve";
}

config_namespace! {
    /// Options of how queries are cut into stages, placed on workers and run there.
    pub struct DistributedOptions {
        /// Queries whose scans decode at most this many bytes may run whole on one worker.
        pub single_worker_threshold: u64, default = 128 << 20
        /// Minimum fitted Arrow bytes in a buffered job to stream its writer to a
        /// worker. Setting this explicitly requires shared storage on every worker.
        pub buffered_write_min_size: Option<u64>, default = None
        /// Whether a query or stage small enough for one worker is spread over the owners of its
        /// ranges when that is estimated to cost less, by where its ranges were last read and how
        /// busy the workers are. Without it, it runs whole on the worker owning the most of it.
        /// Also price row-independent extensions across gathers and balance provider units by
        /// their estimated work. Worker compatibility requirements apply in either mode.
        pub spread_by_cost: bool, default = true
        /// Whether workers read the blocks of file ranges that other workers own from those
        /// workers' block caches rather than from object storage, so that each range is fetched
        /// and cached once in the cluster, on its owner. Whether they read the footers of files
        /// they have not read from the coordinator that planned with them, as well.
        pub peer_cache_reads: bool, default = true
        /// The most bytes a stage may decode in scans that every worker of it reads whole.
        pub replicated_scan_max_size: u64, default = 2 << 30
        /// Whether a coordinator with workers chooses each inner hash join's distribution by
        /// cost: building a collected side on every worker of the stage against exchanging both
        /// sides, within the per-worker hash-table budget. Without it, the session's collection
        /// thresholds alone decide.
        pub costed_join_distribution: bool, default = true
        /// The estimated hash-table bytes a collected build may take on each worker. Zero derives
        /// the budget from the smallest memory limit the workers report (1/256 of it, and at
        /// least the session's `hash_join_single_partition_threshold`).
        pub costed_join_max_build_bytes: u64, default = 0
        /// Whether a selective dimension of an inner join also removes the probe's groups before
        /// a DISTINCT or grouping on its keys, when the estimated work saved outweighs building
        /// its keys again and the key table fits each worker's budget.
        pub costed_join_filter_groups: bool, default = true
        /// Whether pricing also exchanges collected builds other than filtered scans
        /// (aggregations, unions, joins), and those of right, right semi, right anti and right
        /// mark joins: every worker of a stage runs whole each collected build it can read
        /// within `replicated_scan_max_size`, whatever computes it.
        pub costed_join_every_replicated_build: bool, default = true
        /// Whether pricing credits an exchanged join with what the grouping above it saves: rows
        /// hashed by the join's key bring those of a group together, so that the partitions send
        /// each group fewer times, or not at all if the group has the key.
        pub costed_join_grouping_locality: bool, default = true
        /// How many times the price of exchanging a join the groups that it spares the grouping
        /// above it must be worth before pricing exchanges it; 0 takes the built-in 0.5.
        pub costed_join_grouping_margin: f64, default = 0.0
        /// How many times more repeating a collected build must be estimated to cost than
        /// exchanging both sides before pricing exchanges it; 0 takes the built-in 2.
        pub costed_join_demotion_margin: f64, default = 0.0
        /// What pricing charges each exchanged input beyond its bytes, as bytes of reads and
        /// builds (a stage boundary, its start on every worker, the pipeline it breaks); 0 takes
        /// the built-in 128 MiB.
        pub costed_join_exchange_bytes: u64, default = 0
        /// The partitions a worker scans its share of a stage's files in, per core.
        pub scan_partitions_per_core: usize, default = 4
        /// Whether a stage whose scans are split between the workers gives a smaller share of
        /// their bytes to a worker whose CPU has stayed much busier than the workers' median, as
        /// the workers report it, counting beyond a busy CPU the tasks that wait for it: three
        /// quarters, half or a quarter of its cores' share, giving
        /// up the same ranges whatever the query. Stages that write, that fit one worker, or that
        /// split into few ranges are placed by cores alone.
        pub fanout_load_aware: bool, default = true
        /// Whether the workers own the partitions of an exchange in proportion to their cores (or
        /// their memory, where that is the smaller share), and with `fanout_load_aware` to their
        /// shares of them, rather than equally: a worker of more cores runs more of the stage
        /// that reads the exchange, and a worker that sheds split stages runs less of it. Every
        /// worker owns at least one partition; stages that write own them equally.
        pub weighted_shuffle_ownership: bool, default = true
        /// Whether the ranges of a stage's split scans that no worker started move between the
        /// workers while the stage runs: each worker starts with the ranges placement gives it,
        /// less a tail of its smallest that the coordinator holds; a worker that runs low takes
        /// more from the tail, and once the tail is empty, unstarted ranges of the worker that
        /// would finish last, when it would finish them sooner. Stages that write, that read in
        /// order or by buckets, under a row limit, or whose scans are too small to gain keep
        /// their placement.
        pub dynamic_scans: bool, default = true
        /// The share of each worker's ranges of a steered scan, by bytes, that the coordinator
        /// holds back as their tail, its smallest ranges; a worker always starts with at least
        /// two ranges per stream.
        pub dynamic_scans_tail: f64, default = 0.25
        /// The fewest bytes of a split scan per worker for its ranges to move: smaller scans end
        /// in less time than moving ranges takes.
        pub dynamic_scans_min_bytes: u64, default = 64 << 20
        /// The fixed cost, in microseconds, of a range read by a worker other than the one that
        /// caches it, which moving it must repay: the object store's first bytes for its footer
        /// and column chunks, a few round trips. When the workers read one another's caches
        /// (`peer_cache_reads`), a moved range reads from its owner's cache, at most 2 ms.
        pub dynamic_scans_cold_us: u64, default = 100_000
        /// How much slower, in percent, a range reads on a worker other than the one that caches
        /// it, which moving it must repay: queries read about one and a half times slower from
        /// the object store than from the cache as a whole, their scans slower still. When the
        /// workers read one another's caches, at most 120.
        pub dynamic_scans_cold_percent: u64, default = 200
        /// What a stream is taken to read per second, in bytes, until it measures what it does.
        pub dynamic_scans_prior_rate: u64, default = 128 << 20
        /// Whether a worker runs a partitioned hash join whose output comes from its probe side
        /// with outputs that help each other: each probes its own partition's table with its own
        /// partition's probe rows, and while it waits for more of them, probes other partitions'
        /// tables with the probe rows those have already waiting, of partitions that handed out
        /// enough batches to be worth it. A partition that a hot key or a few colliding keys make
        /// larger than the others is then probed by every core that waits for rows of its own,
        /// while each partition still builds its own table. Not for joins that read a scan of
        /// their stage, whose output partitioning or order a node above relies on, that are
        /// null-aware or have a limit.
        pub steal_partitioned_joins: bool, default = true
        /// How far over its share of a stage's split bytes a worker may be given the ranges that
        /// it caches before ranges go to the next worker of their ranking, at least 1. Higher
        /// keeps more ranges with the worker that caches them; lower balances the workers more
        /// evenly. At 0, unbucketed S3 scans with peer reads use estimated finish times for
        /// large scans with at least four ranges per worker and for small scans spread
        /// using measured CPU costs.
        /// Other split stages use a bound of 1 with peer reads and 1.25 without them.
        pub fanout_load_bound: f64, default = 0.0
        /// Whether a query that runs whole on one worker gives a worker that sheds split stages
        /// (`fanout_load_aware`) for work outside Lakeserve's counts, as another program's,
        /// fewer of such queries before they go to the next worker of its ranking: as many fewer
        /// as the share of fan-out stages it takes. A worker busy with Lakeserve's own work keeps
        /// its room: its running queries count already.
        pub single_load_aware: bool, default = true
        /// The bytes that the streams of a Parquet scan reading through the block cache keep in
        /// flight between them, in the files, or file ranges, that each plans ahead of the one
        /// it reads: as many as hold its share, at least the block cache's
        /// `prefetch.files_ahead` and at most `datafusion.execution.file_stream_max_lookahead`.
        /// 0, the default, for what the block cache measures of its store: twice the rate at
        /// which it delivers times the latency to a first byte, at least 16 MiB.
        pub scan_bytes_in_flight: u64, default = 0
        /// Whether hash joins send their build keys to the producers of their probe side, which
        /// then keep rows without a match off the network.
        pub enable_runtime_filters: bool, default = true
        /// The most memory one runtime filter takes on a worker: the keys it collects of a
        /// join's build side, or, on a producer of the join's probe side, the parts that every
        /// worker sends it together. A larger build side's filter is not built.
        pub runtime_filter_max_size: usize, default = 512 << 20
        /// How long a producer waits, before it reads, for the runtime filter of a collected join
        /// whose build side reads no exchange and at most `runtime_filter_scan_max_rows` rows:
        /// with it, its scans prune row groups by the build's keys and skip the rows that cannot
        /// match while they decode, as a scan under the join in one process does; without it by
        /// then, they apply it as it arrives, to the rows and files they have yet to read. 0
        /// leaves scans unfiltered.
        pub runtime_filter_scan_wait_ms: u64, default = 500
        /// The most rows, by the statistics of its leaves' files, that the build side of a
        /// collected join reads for producers to wait for its runtime filter
        /// (`runtime_filter_scan_wait_ms`): a larger build takes about as long as the producers'
        /// scans. The build must also keep at most half of the rows it reads, by estimate: the
        /// keys of a whole table rule out no row of a table that refers to it.
        pub runtime_filter_scan_max_rows: usize, default = 1 << 20
        /// How long producers wait, before their scans read, for the runtime filter of a
        /// partitioned join whose build side is small (`runtime_filter_scan_partitioned_max_rows`),
        /// to apply it in their scans as `runtime_filter_scan_wait_ms` does a collected join's; a
        /// filter late by then is applied as it arrives if its summaries likely rule out most of
        /// the probe side (`runtime_filter_scan_summary_wait_ms`), else left to the writer. 0
        /// leaves such scans unfiltered.
        pub runtime_filter_scan_partitioned_wait_ms: u64, default = 100
        /// How long producers wait at least for a runtime filter that the waits above apply to
        /// and whose summaries of its keys likely rule out most of the probe side: its join keeps
        /// them only where a scan it filters has files whose bounds on the key tell them apart,
        /// and its build is estimated at no more than a key for every four pages of the probe
        /// side (some twenty thousand rows each), which more keys likely all hit. The scans then
        /// skip whole files, row groups and pages before they read them, which pays for a longer
        /// wait than a test of the rows they decode. Impala, Doris and Trino's Iceberg connector
        /// wait about a second for their runtime filters. A build that gives up on its filter
        /// (too many keys) ends the wait at once, and such a filter late by then is applied as it
        /// arrives. A build estimated past the rows its workers summarize waits as one without
        /// summaries. The scans of an embedding server wait as long for a build that reads at most
        /// `runtime_filter_scan_max_rows` rows and keeps at most half of them, as they may look
        /// its keys up.
        pub runtime_filter_scan_summary_wait_ms: u64, default = 1000
        /// The most build rows, as estimated, of a partitioned join whose filter producers wait
        /// for (`runtime_filter_scan_partitioned_wait_ms`): a larger build side is built too late
        /// for the wait to pay.
        pub runtime_filter_scan_partitioned_max_rows: usize, default = 1 << 23
        /// Whether a runtime filter that producers apply in their scans goes into the scans its
        /// keys come from when no dynamic filter of its join reached them, as the coordinator
        /// places it there itself: a semi or anti join, or one above an aggregate or another
        /// join, hands its scans none.
        pub runtime_filter_scan_inject: bool, default = true
        /// How long the producers of a stage further under a join's probe side wait, before
        /// their scans read, for the join's runtime filter, when its keys pass to those scans
        /// through the stages between, as through an aggregate grouped by them: `x IN (SELECT k
        /// FROM t GROUP BY k HAVING ...)` aggregates only the groups of the keys of `x`. Such a
        /// filter is forwarded to the stages the probe stage reads when they read at least
        /// `runtime_filter_scan_forwarded_min_ratio` times the build side's estimated rows, so
        /// that its build costs little next to what it saves; not when the build side is an
        /// aggregation by the keys of a table they read, or a join of such aggregations on those
        /// keys, whose keys are all theirs; and not where the build would wait, through other
        /// forwarded filters, for them. The build's own inputs may take a while, hence a wait
        /// longer than `runtime_filter_scan_partitioned_wait_ms`; a build that gives up on its
        /// filter tells them at once. A filter late by then is applied by the probe exchange's
        /// writer alone. 0 forwards none.
        pub runtime_filter_scan_forwarded_wait_ms: u64, default = 10_000
        /// How many times the build side's estimated rows the producers of a stage further under
        /// a join's probe side must read, by the statistics of their scans' files, for the join's
        /// runtime filter to be forwarded to their scans (`runtime_filter_scan_forwarded_wait_ms`).
        pub runtime_filter_scan_forwarded_min_ratio: usize, default = 64
        /// The parts in which a scan below a top-N reads each of its file ranges, which carry the
        /// bounds of the ordered columns over their pages, so that the scan takes first those that
        /// may hold the first rows and rules out the others by the top-N's filter as it opens
        /// them; below 2, it reads its ranges whole.
        pub top_n_scan_parts: usize, default = 8
        /// How long a query that runs again after running out of memory may go without any of
        /// its operators returning a batch before it fails with an error that clients retry,
        /// giving back its memory and its exclusive run; 0 waits forever.
        pub rerun_stall_timeout_secs: u64, default = 600
        /// Whether a query evaluates the small build sides of its collected hash joins first, and
        /// drops the files and row groups of the scans each join's filter reaches whose key bounds
        /// or buckets hold none of the build's keys before its other scans are placed.
        pub join_pruning: bool, default = false
        /// When join_pruning is off, use the keys of builds already kept by build_once or
        /// adaptive_join_distribution to skip substantial probe work before worker placement.
        pub prune_evaluated_builds: bool, default = true
        /// On a coordinator with workers, whether a partitioned hash join whose probe side is
        /// exchanged for at least `adaptive_join_min_probe_bytes` evaluates its build side first,
        /// as join pruning does, and collects it in place of exchanging both sides when its rows
        /// turn out within the session's collected-join thresholds and sending them to each worker
        /// moves less than half the probe side would: the distribution of the join is decided on
        /// the rows the build has, not on their estimate. A build past those caps is let go as
        /// soon as it passes them, and the join runs as planned.
        pub adaptive_join_distribution: bool, default = true
        /// The least estimated bytes of a partitioned join's probe side for which
        /// `adaptive_join_distribution` evaluates its build first.
        pub adaptive_join_min_probe_bytes: u64, default = 1 << 30
        /// The most rows of a build side that a query evaluates first; past it, the build is
        /// abandoned and the join runs as planned. On a cluster with
        /// `join_pruning_share_up_to_collected`, a build keeps its rows up to the larger of this
        /// and the collected-join threshold
        /// `datafusion.optimizer.hash_join_single_partition_threshold_rows`.
        pub join_pruning_max_build_rows: usize, default = 1_000_000
        /// The most Arrow bytes of a build side that a query evaluates first, which every task of
        /// the join then carries. On a cluster with `join_pruning_share_up_to_collected`, a build
        /// keeps its rows up to the larger of this and
        /// `datafusion.optimizer.hash_join_single_partition_threshold`.
        pub join_pruning_max_build_bytes: usize, default = 8 << 20
        /// The most rows of a build side whose keys a query summarizes past the caps above: the
        /// build's rows are let go, its keys' summary prunes, and its join builds as planned.
        /// Past this, the build is abandoned.
        pub join_pruning_max_summary_rows: usize, default = 64 << 20
        /// On a cluster, the most Arrow bytes of rows held in memory that a stage's plan carries
        /// to every worker that reads them whole: a `VALUES` list or a local relation on the build
        /// side of a join, or the rows of a build that join pruning evaluated first. Larger
        /// in-memory rows stay on the coordinator with the operators above them; a larger
        /// evaluated build prunes by its keys, or is sent to each worker once
        /// (`join_pruning_share_builds`).
        pub replicated_rows_inline_max_size: usize, default = 256 << 10
        /// On a cluster, whether an evaluated build above `replicated_rows_inline_max_size` (and
        /// within the caps) goes to each worker of its query once, beside its tasks, which read it
        /// by reference; else its workers build it as planned.
        pub join_pruning_share_builds: bool, default = true
        /// On a cluster with `join_pruning_share_builds`, whether a collected join whose build is
        /// worth computing once is evaluated first, whether or not `join_pruning` is on: its build
        /// runs once and its rows go to each worker, rather than every worker's task of the join
        /// running it whole (a build that aggregates the rows of a large table into few, for
        /// one). Worth it means the work saved, `build_once_min_bytes`, over the workers beyond
        /// the first. A build selected for this alone is let go as soon as it passes the caps on
        /// the rows a build keeps or `join_pruning_max_shared_bytes`, and its join builds as
        /// planned.
        pub build_once: bool, default = true
        /// On a cluster, whether a part of a plan that it computes more than once, as a common
        /// table expression that a query reads in several places, is evaluated once before the
        /// rest of its query, and its rows read in place of every copy: where its scans read at
        /// least `build_once_min_bytes` and its rows stay within `repeated_parts_max_bytes`.
        /// One process computes such parts once as it runs them.
        pub repeated_parts: bool, default = true
        /// The most bytes of rows of a part that `repeated_parts` evaluates first: a part whose
        /// rows pass it as they come is let go, and its copies run as planned.
        pub repeated_parts_max_bytes: u64, default = 256 << 20
        /// On a cluster with `join_pruning_share_builds`, whether builds keep their rows up to the
        /// session's collected-join thresholds rather than `join_pruning_max_build_rows` and
        /// `join_pruning_max_build_bytes` alone.
        pub join_pruning_share_up_to_collected: bool, default = true
        /// The least work a build selected only to be built once must save: the bytes its scans
        /// decode, counting each row as at least 16 bytes, times the workers beyond the first that
        /// would run it. Its rows are let go as soon as sending them to
        /// each worker would move more bytes than that.
        pub build_once_min_bytes: u64, default = 256 << 20
        /// The most bytes of shared builds a query sends its workers, all told: each build's rows
        /// times the workers that may run it. A build that would pass it is kept to the summary of
        /// its keys if they prune, else let go, as soon as it passes it.
        pub join_pruning_max_shared_bytes: u64, default = 64 << 20
        /// The most builds that join, aggregate, sort or window that join pruning evaluates at
        /// once; each is a query of its own, and side by side they divide the workers' memory,
        /// where a join builds its side after the joins below it have. 0 evaluates every build of
        /// a wave at once.
        pub join_pruning_computing_builds_at_once: usize, default = 0
        /// Whether a build whose evaluation ran short of memory beside others is evaluated again
        /// alone, once they are done, rather than left to its join.
        pub join_pruning_retry_builds_alone: bool, default = true
        /// Whether a build past `join_pruning_max_build_rows` or `join_pruning_max_build_bytes`
        /// is read on into its keys' summary, which prunes, rather than abandoned.
        pub join_pruning_summarize_past_caps: bool, default = true
        /// Whether a build that is read only for what its keys prune stops as soon as the keys
        /// read so far rule out no unit of the scans its join reaches (tested at 65,536 rows,
        /// when it passes the caps, and every 1,048,576 rows): more keys cannot rule out more.
        pub join_pruning_early_exit: bool, default = true
        /// Whether joins are selected only for scans whose units' key bounds tell some units from
        /// others, or that have buckets on a key: units that each span the whole range of the
        /// key rule out none.
        pub join_pruning_skip_unprunable: bool, default = true
        /// Whether a query that join pruning cut is placed by the work its joins see, the scans
        /// before pruning and the build rows it carries, rather than by what survives; and the
        /// surviving ranges of a scan are divided at row groups to fill the workers' cores.
        pub join_pruning_placement: bool, default = true
        /// Whether a scan that join pruning cut is weighed by the bytes it read before when stages
        /// decide whether every worker of one reads it whole (`replicated_scan_max_size`), so that
        /// pruning does not turn a scan the workers split into one that a single worker reads.
        pub join_pruning_replicate_by_bytes_before: bool, default = true
        /// Whether a build selected only to be built once is let go as soon as sending its rows
        /// to each worker would move more bytes than building it once saves.
        pub build_once_weigh_sending: bool, default = true
        /// Whether join pruning also tests the units its file bounds keep by the bounds of their
        /// row groups, from the footers that planning cached; it reads nothing for them.
        pub join_pruning_row_groups: bool, default = true
        /// Whether join pruning, on a cluster, evaluates the build of a join that reads another
        /// selected join's dynamic filter after that join's build, with the summaries of its keys
        /// standing in for the filter, rather than leaving the join as planned. In one process with
        /// `lakeserve.optimizer.predicate_transfer` on, that passes such filters instead.
        pub join_pruning_chains: bool, default = true
        /// On a coordinator with workers, whether the summaries of join keys
        /// (`datafusion.optimizer.hash_join_key_summary_pushdown`) and the bounds their scans
        /// prune by are kept only in the queries that join pruning acted on: elsewhere the joins
        /// whose summaries would prune a scan run in a stage apart from it, and their runtime
        /// filters carry summaries of their own to its scans.
        pub key_summary_follows_pruning: bool, default = true
        /// Whether join pruning also takes partitioned inner and right-semi hash joins, which
        /// then collect their evaluated build in place of partitioning it.
        pub join_pruning_partitioned: bool, default = false
        /// Whether join pruning also takes the joins of plans that write rows (such as INSERT
        /// ... SELECT), which only read what they write.
        pub join_pruning_writes: bool, default = false
        /// Whether a grouped aggregation under a limit without an ordering that fans out to
        /// several workers aggregates only the groups of the keys that a query run first returns
        /// (`lakeserve.optimizer.group_limit_max_groups` of them at most), each over all of its
        /// rows on every worker. The query reads at most `group_limit_key_rows` rows of each
        /// partition of the aggregation's input; unless it finds four times as many groups as the
        /// limit keeps, and 1,024 at least, every group is aggregated, as aggregating few groups
        /// costs about what filtering the rows of some would. Without it, such an aggregation
        /// builds every group on a cluster.
        pub group_limit_key_query: bool, default = true
        /// The rows of each partition of an aggregation's input that the query of the keys of
        /// its groups reads at most (see `group_limit_key_query`): eight for each key it looks
        /// for, over all the partitions of every worker, 256 at least and this many at most.
        pub group_limit_key_rows: usize, default = 8192
        /// The milliseconds the query of the keys of a group limit may run (see
        /// `group_limit_key_query`), after which it stops and the aggregation builds every
        /// group: a selective filter under the grouping can make it read much of its input for
        /// few keys, which the query would then read again.
        pub group_limit_key_query_ms: u64, default = 250
        /// The seconds that a coordinator remembers that the query of the keys of a group limit
        /// found too few keys, or no answer in its time, so that a later query that groups the
        /// same rows the same way (the same scans of the same tables, filters and joins, and
        /// grouped expressions, whatever its limit or the files of its tables) takes its limit
        /// out without the query of keys. 0 remembers nothing.
        pub group_limit_key_memory_secs: u64, default = 900
    }
}

config_namespace! {
    /// Options of Lakeserve's plan rewrites.
    pub struct OptimizerOptions {
        /// Whether aggregations are partly computed below joins that multiply their input.
        pub enable_eager_aggregation: bool, default = true
        /// Whether, where the rows above an input do not count its duplicates (the input of
        /// `SELECT DISTINCT` or of a `GROUP BY` with only `MIN`, `MAX` or `DISTINCT` aggregates,
        /// and the side of an `INTERSECT`, `EXCEPT`, `IN` or `EXISTS` that filters the other),
        /// an inner join there that returns the columns of one side only returns each row of
        /// that side once, as a semi join, and the filtering side of a semi or anti join loses
        /// its duplicate keys in each partition before it is shuffled or broadcast.
        pub duplicate_insensitive_joins: bool, default = true
        /// Whether a Parquet scan of one column whose duplicate rows nothing above counts (the
        /// input of `SELECT DISTINCT`, of `COUNT(DISTINCT ...)` or of a `GROUP BY` with only
        /// `MIN`, `MAX` or `DISTINCT` aggregates) reads the distinct values of a row group from
        /// the column's dictionary, where that holds them all, instead of every row.
        pub distinct_scans: bool, default = true
        /// Whether repeated string labels can travel through joins and grouping as integer IDs.
        pub dictionary_encoding: bool, default = true
        /// The most rows of a top-N, or of a page of one past an offset, for which the Parquet
        /// scans under it, through filters, projections, hash joins and exchanges, read only the
        /// columns that the plan reads, and the other columns of the rows it returns after it,
        /// where their sizes show it saves most of their bytes; 0 reads every column in the
        /// scans.
        pub late_materialization_max_rows: usize, default = 1000
        /// The fewest compressed bytes of the columns a scan under a top-N passes on without
        /// reading for which it leaves them for the rows the top-N keeps: below, reading them
        /// in the scan costs less than the round trip that reads them late. 0 leaves them out
        /// of any scan, however few of its bytes the top-N would save.
        pub late_materialization_min_bytes: u64, default = 16 * 1024 * 1024
        /// The most groups of a grouped aggregation under a limit without an ordering for which
        /// it aggregates only the first groups any of its partitions sees, each over all of its
        /// rows; 0 aggregates every group.
        pub group_limit_max_groups: usize, default = 1000
        /// Whether a filter that keeps the first K rows of each window partition by
        /// `ROW_NUMBER`, `RANK` or `DENSE_RANK` (`rn <= K`, `rn < K`, `rn = 1`, alone or ANDed with
        /// other conditions, K at most 1000) has the rows that cannot be among them dropped
        /// before the sort of the window and the exchange that feeds it. Each task holds the
        /// ordering values of the K best rows of the keys it sees, in at most 16 MiB of the
        /// query's memory, and lets every row through when its memory is refused or when it
        /// drops little of its input. With `datafusion.optimizer.enable_window_topn` on, the
        /// bounds that rule rewrites take its top-K operator instead.
        pub window_group_limit: bool, default = true
        /// Whether joins and aggregations on the bucket columns of bucket-partitioned tables
        /// read each bucket in a partition of its own, instead of hashing their inputs into
        /// partitions: two tables bucketed by the same function into counts with a common divisor
        /// of at least a quarter of the target partitions meet in that many partitions, with no
        /// shuffle between their scans and the join.
        pub bucket_aware_joins: bool, default = true
        /// Whether the inputs of a tree of inner and semi hash joins pass Bloom filters of their
        /// keys to the inputs they join with before the joins run, along a spanning tree rooted
        /// at the largest input, so that a join order chosen from a wrong estimate costs less.
        /// It applies on servers without workers only.
        pub predicate_transfer: bool, default = false
        /// The most bytes of rows that one input of a predicate transfer holds for its join while
        /// it builds its filter; past it, it passes no filter on.
        pub predicate_transfer_max_held_bytes: usize, default = 1 << 30
        /// The largest Bloom filter one input of a predicate transfer passes on; past it, its
        /// filter holds the bounds of its keys only.
        pub predicate_transfer_max_bloom_bytes: usize, default = 64 << 20
        /// The largest share of the bytes of the input it joins with that an input of a predicate
        /// transfer may have and still run ahead of its join to pass a filter on: a larger input
        /// is read when its join asks for it, so that its whole scan does not go before the
        /// other's for a filter that can remove little of it.
        pub predicate_transfer_max_eager_share: f64, default = 0.3
        /// Whether estimates of joins on several columns of one table, and of aggregations
        /// grouped by them, take the distinct combinations of the columns that the table's
        /// statistics count (`compute_table_stats(column_groups => ...)`, or the groups that
        /// planning wanted) instead of taking the columns as independent. Scans read the option
        /// when they are planned. Planning notes the groups it wanted either way.
        pub column_group_statistics: bool, default = true
        /// The most rows of a table for which planning runs the filter of a scan of it on its
        /// rows, through the scan's cache, and estimates the filter, and the joins of the rows it
        /// keeps, from those rows: a filter on one column then estimates where the kept rows lie
        /// in the others, as the dates of one year do among the table's keys. Tables with deletes
        /// are not run. 0 runs none. Running a quarter million rows takes a few milliseconds.
        pub filter_sample_max_rows: usize, default = 1 << 18
        /// How the session's queries plan with the rows that earlier queries observed: `auto`, as
        /// the server's history decides, which with `validate_plans` plans a query's runs in turn
        /// with all of it, without the joins it observed and without it; or always
        /// `with_history`, `without_observed_joins` or `without_history`, which plans every run
        /// the same way and times none. EXPLAIN shows the plan the next run takes. Pinned, a test
        /// or a benchmark sees each plan that a query may run with.
        pub history_plan: HistoryPlan, default = HistoryPlan::Auto
        /// Whether planning logs, once per scan it plans, each group of columns of the scanned
        /// table that it estimates a join or an aggregation on without a count of exactly them:
        /// `wanted column group: table=<location> columns=<a,b> use=<join|aggregate>`.
        pub log_wanted_column_groups: bool, default = false
        /// The fewest data files of a scan's snapshot for which a read-only query of several
        /// tables reads the scan's files as its plan lists them, as it reads the only scan of a
        /// query, rather than from a list chosen at planning: the scan starts reading sooner, but
        /// planning does not see its files, so joins do not prune them before the query runs and
        /// what the query computes is not kept for later queries by them. 0 chooses the files of
        /// every scan of such a query at planning.
        pub listed_join_scan_min_files: u64, default = 0
        /// Whether a common table expression that a query reads more than once, and whose
        /// body ends in an aggregation, a deduplication or windows over one, is computed once
        /// for all its references when they read different rows of it: the body reads the rows
        /// that any reference reads, filtered on the columns it groups by, and each reference
        /// filters those rows. One whose references read the same rows, or filter on a value
        /// that the body computes, is planned in each place.
        pub materialize_ctes: bool, default = true
        /// Whether aggregates without groups over the same tables and joins, as the inputs of a
        /// cross join or the scalar subqueries of a `SELECT`, are computed in one pass over the
        /// rows that any of them reads, each filtered to its own.
        pub fuse_scalar_aggregates: bool, default = true
        pub keep_plans: KeepPlansOptions, default = KeepPlansOptions::default()
    }
}

config_namespace! {
    /// Options of the optimized logical plans that a server keeps of its queries.
    pub struct KeepPlansOptions {
        /// Whether a query of tables and of files by their paths takes the optimized logical plan
        /// that the server kept when it last ran, in any session with the same user, settings
        /// and current database, instead of resolving and optimizing its text again. Each run
        /// asks the catalogs for the tables and reads the schemas of the files again, and plans
        /// anew if a table changed, or a schema.
        pub enabled: bool, default = true

        /// Whether such a query also takes a copy of the physical plan that the server kept
        /// with the optimized one, on a server without workers. Each run lists the files and
        /// asks the history and the load, and makes the plan anew if any of them changed.
        pub physical: bool, default = true

        /// Whether a query whose plan is kept is planned all the same, and fails
        /// if that gives another plan: for tests of the kept plans, as it saves no time.
        pub verify: bool, default = false
    }
}

config_namespace! {
    /// Options for the reuse, by later queries, of what parts of plans compute. They change no
    /// row that a query returns.
    pub struct ReuseOptions {
        /// Whether the queries of the session keep what parts of their plans compute, such as
        /// the tables that hash joins build, in the server's cache of artifacts, and take what
        /// earlier queries of any session kept there for the same plan over the same data.
        pub enabled: bool, default = true

        /// Whether a query that takes an artifact computes it again and fails if the two
        /// differ: for tests of reuse, as it saves no time, and counts as no use of what was
        /// kept. Rows are compared whatever their order and their batches, by a digest of
        /// their values: a column that cannot be hashed fails the query. Two things are not
        /// compared. Of a result that is one of several valid ones, as the first rows of rows
        /// that sort alike or a sum of floating-point numbers, only the number of rows is.
        /// And the states of an aggregation that a worker would keep of a stage, for another
        /// node to finish, are neither kept nor taken: the stage runs.
        pub verify: bool, default = false

        /// Whether hash joins reuse build tables. Auto admits recurring builds adaptively.
        /// True offers each eligible build immediately. False disables join-table reuse.
        pub join_builds: JoinBuildReuse, default = JoinBuildReuse::Adaptive

        /// Whether build-first join pruning can reuse a deterministic build's keys across
        /// queries when join-build reuse is on. Each probe tests its own files.
        pub pruning_keys: bool, default = true

        /// Whether scans of Iceberg tables keep and take the files they planned: a query whose
        /// scan asks for the same files of the same snapshot, with the same filters, limit and
        /// columns, takes them instead of planning them again.
        pub scan_files: bool, default = true

        /// The most bytes of the tables that a hash join keeps for later queries, those of all
        /// its partitions together; a join that builds more keeps none. A join holds the
        /// tables of the partitions that have ended until all are built, or are more than this.
        pub join_builds_max_size: u64, default = 256 << 20

        /// Whether the queries of a session that reuses artifacts keep and take the rows they
        /// return: a query whose plan reads the same data as an earlier query's then runs
        /// nothing.
        pub rows: bool, default = true

        /// The most bytes of rows that a query keeps for later queries; a query that returns
        /// more keeps none. Rows that are those of a part of the plan as well are kept once,
        /// as the part's, within the larger of this and `subplans_max_size`.
        pub rows_max_size: u64, default = 8 << 20

        /// Whether the queries of a session that reuses artifacts keep and take the rows of
        /// parts of their plans, such as an aggregation that a join reads: a query that
        /// differs from an earlier one elsewhere then runs only what differs.
        pub subplans: bool, default = false

        /// The most bytes of rows that a query keeps of one part of its plan; a part that
        /// returns more keeps none.
        pub subplans_max_size: u64, default = 16 << 20

        /// Whether a query computes once the parts of its plan that it has more than one copy
        /// of, such as a common table expression that it refers to twice, and returns those
        /// rows for every copy. Unlike `subplans`, nothing is kept beyond the query.
        pub shared_subplans: bool, default = true

        /// The most bytes of rows that a query holds of one shared part of its plan; the
        /// copies that start after the part returned more compute their own, and the rows are
        /// held from then on only until the copies that read them have.
        pub shared_subplans_max_size: u64, default = 64 << 20

        /// The rows of the windows from which the queries of a session that keeps the rows of
        /// parts of plans cut a page of rows (`LIMIT n OFFSET m`, in an order or not): the
        /// page at offset `m` is cut from the rows that start at the multiple of this below
        /// `m`, which are kept as a part, and the queries of the other pages of the window
        /// take them. A page that is more than a window, or lies in two, is computed by
        /// itself. 0 computes each page by itself.
        pub pagination_window: usize, default = 100
    }
}

impl LakeserveOptions {
    /// The Lakeserve options of `config`; every session has them.
    pub fn of(config: &ConfigOptions) -> Result<&Self> {
        match config.extensions.get::<Self>() {
            Some(options) => Ok(options),
            None => internal_err!("the session has no Lakeserve options"),
        }
    }
}

/// DataFusion's options and Lakeserve's at their defaults: what every session starts from.
pub fn default_session_options() -> ConfigOptions {
    let mut options = ConfigOptions::default();
    options.optimizer.hash_join_single_partition_threshold = COLLECT_THRESHOLD_BYTES;
    options.extensions.insert(LakeserveOptions::default());
    options
}

/// The estimated build bytes below which a hash join collects its build, off a cluster (a
/// coordinator with workers sets its own). DataFusion 56 raised its default from 1 MiB to 4 MiB
/// (apache/datafusion#24558); in between, a build estimated small but large, such as TPC-DS q14b's
/// INTERSECT of 8.6 M rows, is built on one thread instead of in every partition.
pub const COLLECT_THRESHOLD_BYTES: usize = 1 << 20;

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use lakeserve_common_datafusion::options::{MAX_STALENESS_OPTION, max_staleness};

    use super::*;

    #[test]
    fn joins_collect_builds_below_one_mib() {
        let options = default_session_options();
        assert_eq!(
            options.optimizer.hash_join_single_partition_threshold,
            1 << 20
        );
    }

    #[test]
    fn options_are_set_by_their_dotted_keys() {
        let mut options = default_session_options();
        options
            .set("lakeserve.distributed.single_worker_threshold", "1024")
            .unwrap();
        options
            .set("lakeserve.optimizer.enable_eager_aggregation", "false")
            .unwrap();
        options
            .set("lakeserve.optimizer.column_group_statistics", "false")
            .unwrap();
        options
            .set("lakeserve.optimizer.log_wanted_column_groups", "true")
            .unwrap();
        let lakeserve = LakeserveOptions::of(&options).unwrap();
        assert_eq!(lakeserve.distributed.single_worker_threshold, 1024);
        assert!(!lakeserve.optimizer.enable_eager_aggregation);
        assert!(!lakeserve.optimizer.column_group_statistics);
        assert!(lakeserve.optimizer.log_wanted_column_groups);
        assert!(options.set("lakeserve.distributed.unknown", "1").is_err());
    }

    #[test]
    fn a_session_reuses_artifacts_by_default_and_can_opt_out() {
        let mut options = default_session_options();
        let reuse = &LakeserveOptions::of(&options).unwrap().reuse;
        assert!(reuse.enabled && !reuse.verify);
        assert_eq!(reuse.pagination_window, 100);
        assert_eq!(reuse.join_builds, JoinBuildReuse::Adaptive);
        assert!(reuse.rows && !reuse.subplans);
        assert_eq!(
            (
                reuse.join_builds_max_size,
                reuse.rows_max_size,
                reuse.subplans_max_size
            ),
            (256 << 20, 8 << 20, 16 << 20)
        );
        for (setting, policy) in [
            ("false", JoinBuildReuse::Off),
            ("TRUE", JoinBuildReuse::Eager),
            ("auto", JoinBuildReuse::Adaptive),
        ] {
            options.set("lakeserve.reuse.join_builds", setting).unwrap();
            assert_eq!(
                LakeserveOptions::of(&options).unwrap().reuse.join_builds,
                policy
            );
        }
        assert!(
            options
                .set("lakeserve.reuse.join_builds", "sometimes")
                .is_err()
        );
        assert_eq!(
            LakeserveOptions::of(&options).unwrap().reuse.join_builds,
            JoinBuildReuse::Adaptive
        );
        options.set("lakeserve.reuse.enabled", "false").unwrap();
        options
            .set("lakeserve.reuse.rows_max_size", "1024")
            .unwrap();
        let reuse = &LakeserveOptions::of(&options).unwrap().reuse;
        assert!(!reuse.enabled);
        assert_eq!(reuse.rows_max_size, 1024);
        assert!(options.set("lakeserve.reuse.unknown", "1").is_err());
    }

    #[test]
    fn the_staleness_of_a_session_is_none_until_it_is_set() {
        let mut options = default_session_options();
        assert_eq!(
            LakeserveOptions::of(&options).unwrap().max_staleness_secs,
            None
        );
        assert_eq!(max_staleness(&options).unwrap(), None);
        options.set(MAX_STALENESS_OPTION, "300").unwrap();
        assert_eq!(
            LakeserveOptions::of(&options).unwrap().max_staleness_secs,
            Some(300)
        );
        assert_eq!(
            max_staleness(&options).unwrap(),
            Some(Duration::from_secs(300))
        );
        options.set(MAX_STALENESS_OPTION, "0").unwrap();
        assert_eq!(max_staleness(&options).unwrap(), Some(Duration::ZERO));
        assert!(options.set(MAX_STALENESS_OPTION, "soon").is_err());
        // A session without the options of Lakeserve allows none.
        assert_eq!(max_staleness(&ConfigOptions::default()).unwrap(), None);
    }
}
