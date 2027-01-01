//! How many arguments Spark's functions take.

use std::collections::HashMap;
use std::ops::RangeInclusive;
use std::sync::LazyLock;

use lakeserve_common::error_condition::quoted_name;

use crate::error::{PlanError, PlanResult};

/// The functions of Spark 4.2 that do not take any number of arguments. A line has the name, the
/// numbers it takes, as in `1-2,6`, `1-` or `even`, and how Spark's error calls them, separated by
/// tabs.
const COUNTS: &str = include_str!("../../data/function_arguments.tsv");

static BY_NAME: LazyLock<HashMap<&'static str, ArgumentCounts>> = LazyLock::new(|| {
    COUNTS
        .lines()
        .filter_map(|line| {
            let (name, rest) = line.split_once('\t')?;
            let (counts, expected) = rest.split_once('\t')?;
            Some((name, ArgumentCounts::parse(counts, expected)))
        })
        .collect()
});

struct ArgumentCounts {
    ranges: Vec<RangeInclusive<usize>>,
    even: bool,
    expected: &'static str,
}

impl ArgumentCounts {
    fn parse(counts: &str, expected: &'static str) -> Self {
        let range = |range: &str| {
            let (first, last) = range.split_once('-').unwrap_or((range, range));
            Some(first.parse().ok()?..=last.parse().unwrap_or(usize::MAX))
        };
        Self {
            ranges: counts.split(',').filter_map(range).collect(),
            even: counts == "even",
            expected,
        }
    }

    fn allow(&self, count: usize) -> bool {
        self.even && count.is_multiple_of(2) || self.ranges.iter().any(|x| x.contains(&count))
    }
}

/// Checks that the built-in function of the lowercase `name` takes `count` arguments.
pub(crate) fn check_argument_count(name: &str, count: usize) -> PlanResult<()> {
    match BY_NAME.get(name) {
        Some(counts) if !counts.allow(count) => Err(PlanError::condition(
            "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
            &[
                ("functionName", &quoted_name(&[name])),
                ("expectedNum", counts.expected),
                ("actualNum", &count.to_string()),
                ("docroot", "https://spark.apache.org/docs/latest"),
            ],
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_line_has_counts() {
        assert_eq!(BY_NAME.len(), COUNTS.lines().count());
        for (name, counts) in BY_NAME.iter() {
            assert!(counts.even || !counts.ranges.is_empty(), "{name}");
            assert!(!counts.expected.is_empty(), "{name}");
        }
    }

    #[test]
    fn functions_take_the_arguments_that_spark_lists() {
        for (name, allowed, refused) in [
            ("upper", vec![1], vec![0, 2]),
            ("substring", vec![2, 3], vec![1, 4]),
            ("make_timestamp_ltz", vec![2, 3, 6, 7], vec![1, 4, 5, 8]),
            ("coalesce", vec![1, 100], vec![0]),
            ("map", vec![0, 2, 100], vec![1, 3]),
            ("concat", vec![0, 1, 100], vec![]),
            ("not_a_function_of_spark", vec![0, 1], vec![]),
        ] {
            for count in allowed {
                assert!(check_argument_count(name, count).is_ok(), "{name} {count}");
            }
            for count in refused {
                assert!(check_argument_count(name, count).is_err(), "{name} {count}");
            }
        }
        let error = check_argument_count("substring", 1).err();
        assert_eq!(
            error.map(|error| error.to_string()).as_deref(),
            Some(
                "analysis error: [WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `substring` requires \
                 [2, 3] parameters but the actual number is 1. Please, refer to \
                 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix."
            )
        );
    }
}
