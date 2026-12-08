//! How a query runs, wherever its operators run.
//!
//! The runner installs a [`QueryPolicy`] in the session of each attempt of a query, and a
//! coordinator sends it with every task of the query, so that an operator reads the same policy in
//! the process that planned it and on any worker that runs a piece of it. A policy that only one
//! process held would let a rerun after running out of memory run differently on the
//! coordinator than on its workers.

use std::sync::Arc;

use datafusion::prelude::SessionConfig;

/// How a query runs, wherever its operators run: a session extension, set for each attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueryPolicy {
    /// The query runs again, alone, after running out of memory: its operators spill what they
    /// would otherwise fail for.
    pub memory_retry: bool,
    /// The query runs at the lower priority of long queries, behind short ones.
    pub background: bool,
    /// The query runs for `EXPLAIN ANALYZE`: its stages report what they measured.
    pub analyze: bool,
    /// The memory the query was admitted with in the process that runs this part of it, which
    /// that process charges it until it held it; `None` if it was admitted on no memory.
    pub memory_grant: Option<Grant>,
    /// The memory the query was admitted with on each worker that runs a part of it, which each
    /// worker charges it as its own grant; `None` if no worker was granted memory for it.
    pub worker_grant: Option<Grant>,
}

/// The memory a query was admitted with in one process: what it is expected to hold there at its
/// peak, in bytes as the allocator counts them. The process's budget counts what it holds beyond
/// that count as used, so a grant does not count it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Grant {
    /// The grant's identity, unique among the grants of the process that admitted the query.
    pub id: u64,
    pub bytes: u64,
}

impl QueryPolicy {
    /// The policy of the query the session runs: its first attempt, at interactive priority and
    /// not analyzed, if no runner set one.
    pub fn of(config: &SessionConfig) -> Self {
        config
            .get_extension::<QueryPolicy>()
            .map_or_else(Self::default, |policy| *policy)
    }

    /// `config` running queries with this policy.
    pub fn install(self, config: &mut SessionConfig) {
        config.set_extension(Arc::new(self));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_session_without_a_policy_runs_a_first_interactive_attempt() {
        assert_eq!(
            QueryPolicy::of(&SessionConfig::new()),
            QueryPolicy::default()
        );
    }

    #[test]
    fn an_installed_policy_is_read_back() {
        let mut config = SessionConfig::new();
        let policy = QueryPolicy {
            memory_retry: true,
            background: true,
            analyze: false,
            memory_grant: Some(Grant {
                id: 7,
                bytes: 1 << 20,
            }),
            worker_grant: Some(Grant {
                id: 7,
                bytes: 4 << 20,
            }),
        };
        policy.install(&mut config);
        assert_eq!(QueryPolicy::of(&config), policy);
    }
}
