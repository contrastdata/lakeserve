//! History-based statistics: the rows that the scans and joins of queries output, kept to plan
//! later queries that compute the same, in the manner of Firebolt's history-based statistics.
//!
//! A scan of an Iceberg table with its filters, or an inner equi-join of such scans in any order,
//! has a key (see [`key`]); once a query has run, the rows its operators output are kept by
//! their keys with the snapshots read (see [`observe`]); and the join reorder and the statistics
//! registry look the keys of what they plan up (see [`store`]). Planning that sees a join's
//! actual rows once does not misjudge them again while the tables stay about as large.
//!
//! The history lives in memory and within a size; the server counts it with its decoded
//! metadata.

mod consulted;
mod key;
mod observe;
mod store;
mod validate;

pub use consulted::{Consulted, consulting};
pub use key::{ColumnRef, Conditions, JoinKey, ScanDescription, describe_scan, join_key, render};
pub use observe::{
    Description, KeyContext, Leaf, Observation, ReadRows, SemiFraction, describe,
    describe_finished, describe_in, observe, observe_in, semi_fraction,
};
pub use store::{CardinalityHistory, Feedback, HistoryCounters, HistoryOptions};
pub use validate::{
    HistoryScope, PlanMode, TimedRun, Validation, Verdicts, history_hidden, observed_joins_hidden,
    timed, without_history, without_observed_joins,
};
pub(crate) use validate::{MARGIN, RECHECK_EVERY};
