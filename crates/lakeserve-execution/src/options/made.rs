//! What a server makes of the options of its sessions, made once for all queries whose sessions
//! have the same options.

use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};

use datafusion::config::{ConfigOptions, ExtensionOptions};
use lakeserve_common_datafusion::options::{PlanResources, without_load};
use lakeserve_memory::detached;

use super::LakeserveOptions;

/// The most sets of options that a [`MadeOfOptions`] keeps something for.
const KEPT: usize = 8;

/// What was made of the sets of options asked for last. Nearly all queries of a server have the
/// options it starts sessions with, and to write some 300 of them as text takes longer than to
/// run a small query's scan.
#[derive(Debug)]
pub struct MadeOfOptions<T> {
    /// The latest first.
    kept: Mutex<VecDeque<(ConfigOptions, T)>>,
}

impl<T> Default for MadeOfOptions<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> MadeOfOptions<T> {
    pub const fn new() -> Self {
        Self {
            kept: Mutex::new(VecDeque::new()),
        }
    }
}

impl<T: Clone> MadeOfOptions<T> {
    /// What `make` makes of `options`, [`without_load`], or made of the same options before. It
    /// must depend on nothing else.
    pub fn get(&self, options: &ConfigOptions, make: impl FnOnce(&ConfigOptions) -> T) -> T {
        {
            let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(i) = kept
                .iter()
                .position(|(kept, _)| same_options(kept, options))
            {
                if i > 0 {
                    kept.make_contiguous()[..=i].rotate_right(1);
                }
                return kept[0].1.clone();
            }
        }
        // It outlives the query that it is first made for.
        detached(|| {
            let options = without_load(options);
            let made = make(&options);
            let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
            kept.truncate(KEPT - 1);
            kept.push_front((options.into_owned(), made.clone()));
            made
        })
    }
}

/// Whether every option, extensions' included, has the same value in `a` and `b`, but for the
/// cores that a query has beside those that run (see [`without_load`]). Compares the values
/// themselves, which takes about a microsecond.
pub fn same_options(a: &ConfigOptions, b: &ConfigOptions) -> bool {
    a.catalog == b.catalog
        && a.execution == b.execution
        && a.optimizer == b.optimizer
        && a.sql_parser == b.sql_parser
        && a.explain == b.explain
        && a.format == b.format
        && a.spark == b.spark
        && a.extensions.iter().count() == b.extensions.iter().count()
        && a.extensions
            .iter()
            .zip(b.extensions.iter())
            .all(|((a_prefix, a), (b_prefix, b))| {
                a_prefix == b_prefix && same_extension(a.as_ref(), b.as_ref())
            })
}

fn same_extension(a: &dyn ExtensionOptions, b: &dyn ExtensionOptions) -> bool {
    let (a_any, b_any) = (a.as_any(), b.as_any());
    if let (Some(a), Some(b)) = (a_any.downcast_ref(), b_any.downcast_ref()) {
        return same_lakeserve_options(a, b);
    }
    if let (Some(a), Some(b)) = (
        a_any.downcast_ref::<PlanResources>(),
        b_any.downcast_ref::<PlanResources>(),
    ) {
        return a.memory_per_partition == b.memory_per_partition;
    }
    // One of an embedding application, whose type has no comparison.
    let (a, b) = (a.entries(), b.entries());
    a.len() == b.len()
        && a.iter()
            .zip(&b)
            .all(|(a, b)| a.key == b.key && a.value == b.value)
}

fn same_lakeserve_options(a: &LakeserveOptions, b: &LakeserveOptions) -> bool {
    // Names every field, so that one added later is compared as well.
    let LakeserveOptions {
        distributed,
        optimizer,
        reuse,
        max_staleness_secs,
        async_insert,
    } = a;
    *distributed == b.distributed
        && *optimizer == b.optimizer
        && *reuse == b.reuse
        && *max_staleness_secs == b.max_staleness_secs
        && *async_insert == b.async_insert
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::cell::Cell;

    use datafusion::common::extensions_options;
    use datafusion::config::ConfigExtension;
    use lakeserve_common_datafusion::options::option_entries;

    use super::*;
    use crate::options::default_session_options;

    /// Values that some option or other takes.
    const VALUES: [&str; 33] = [
        "true",
        "false",
        "1",
        "2",
        "77",
        "0.5",
        "0.25",
        "4194304",
        "Asia/Tokyo",
        "zstd",
        "zstd(3)",
        "lz4_frame",
        "snappy",
        "none",
        "page",
        "plain",
        "2.0",
        "ns",
        "ms",
        "mysql",
        "tree",
        "json",
        "summary",
        "dev",
        "rows",
        "timing",
        "iso8601",
        "last_win",
        "with_history",
        "midpoint",
        "start_offset",
        "off",
        "other",
    ];

    extensions_options! {
        struct TestOptions {
            pub threshold: u64, default = 0
        }
    }

    impl ConfigExtension for TestOptions {
        const PREFIX: &'static str = "test";
    }

    /// A namespace or option that DataFusion adds later fails here until it is compared.
    #[test]
    fn options_that_differ_in_any_value_are_not_the_same() {
        let mut options = default_session_options();
        options.extensions.insert(PlanResources::default());
        options.extensions.insert(TestOptions::default());
        assert!(same_options(&options, &options.clone()));
        let entries = option_entries(&options).collect::<Vec<_>>();
        assert!(entries.len() > 200, "{}", entries.len());
        for entry in entries {
            let changed = VALUES.iter().find_map(|value| {
                let mut changed = options.clone();
                changed.set(&entry.key, value).ok()?;
                let differs = option_entries(&changed)
                    .any(|changed| changed.key == entry.key && changed.value != entry.value);
                differs.then_some(changed)
            });
            assert!(changed.is_some(), "no other value for {}", entry.key);
            let changed = changed.unwrap();
            let same = entry.key == "lakeserve_plan_resources.local_cores";
            assert_eq!(same_options(&options, &changed), same, "{}", entry.key);
            assert_eq!(same_options(&changed, &options), same, "{}", entry.key);
        }
        // An extension that only one of them has.
        assert!(!same_options(&default_session_options(), &options));
    }

    #[test]
    fn a_value_is_made_once_for_the_same_options() {
        let made = MadeOfOptions::new();
        let count = Cell::new(0);
        let batch_size = |size: usize| {
            let mut options = default_session_options();
            options
                .set("datafusion.execution.batch_size", &size.to_string())
                .unwrap();
            made.get(&options, |options| {
                count.set(count.get() + 1);
                options.execution.batch_size.get()
            })
        };
        for size in 1..=KEPT {
            assert_eq!(batch_size(size), size);
            assert_eq!(batch_size(size), size);
        }
        assert_eq!(count.get(), KEPT);
        // The one asked for longest ago makes room, not the one made first.
        assert_eq!(batch_size(1), 1);
        assert_eq!(batch_size(KEPT + 1), KEPT + 1);
        assert_eq!(batch_size(1), 1);
        assert_eq!(count.get(), KEPT + 1);
        assert_eq!(batch_size(2), 2);
        assert_eq!(count.get(), KEPT + 2);
    }
}
