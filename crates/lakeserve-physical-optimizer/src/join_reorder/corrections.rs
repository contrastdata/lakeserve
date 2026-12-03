//! Corrections of a query graph's edges from the joins of it that earlier queries observed, so
//! that the rows of every set of relations, observed or not, are estimated on one scale.
//!
//! Observed rows correct only the sets that ran. Planning with them as they are makes the sets
//! no query ran, estimated as before and often far lower, look cheaper than the ones that did:
//! enumeration then flees from what it knows to what it does not (Markl et al., "Consistently
//! estimating the selectivity of conjuncts of predicates", VLDB 2005). So each edge gets a factor,
//! and a set's estimate is its estimate without the history times the factors of the edges within
//! it: whatever the history observed of a join corrects every set that joins on the same edges.
//!
//! The factors are the least-committal ones that reproduce every observation: in logarithms, the
//! solution of least norm of one equation per exactly observed set (the sum of the corrections of
//! its edges is the logarithm of its observed rows over its estimate) and one inequality per
//! lower bound, found by Kaczmarz's projections from zero. Without observations every factor is 1,
//! and with the whole graph observed alone, its error is spread evenly over its edges.

use crate::join_reorder::join_set::JoinSet;

/// How many times the projections go over the observations at most: they converge in a few
/// sweeps for the few dozen edges and observations of a graph.
const MAX_SWEEPS: usize = 100;
/// The largest residual, in logarithms, at which the projections stop.
const TOLERANCE: f64 = 1e-9;

/// The rows observed of a set of relations of a graph, against its estimate without them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Observed {
    pub set: JoinSet,
    pub rows: f64,
    /// The set's estimate without the history.
    pub estimate: f64,
    /// Whether `rows` are the set's rows, or a lower bound of them.
    pub exact: bool,
}

/// The factor of each edge of a graph.
#[derive(Debug, Clone)]
pub(crate) struct Corrections {
    /// The relations of each edge.
    edges: Vec<JoinSet>,
    /// The logarithm of each edge's factor.
    logs: Vec<f64>,
}

impl Corrections {
    /// The corrections of the edges `edges`, by the relations each joins, that reproduce
    /// `observed`.
    pub(crate) fn solve(edges: Vec<JoinSet>, observed: &[Observed]) -> Self {
        let rows = observed
            .iter()
            .filter_map(|observed| {
                let within = edges
                    .iter()
                    .enumerate()
                    .filter(|(_, edge)| edge.is_subset(&observed.set))
                    .map(|(index, _)| index)
                    .collect::<Vec<_>>();
                // A set without an edge within it joins nothing the factors could correct.
                (!within.is_empty()).then(|| {
                    let target = observed.rows.max(1.0).ln() - observed.estimate.max(1.0).ln();
                    (within, target, observed.exact)
                })
            })
            .collect::<Vec<_>>();
        let mut logs = vec![0.0; edges.len()];
        for _ in 0..MAX_SWEEPS {
            let mut largest = 0.0f64;
            for (within, target, exact) in &rows {
                let residual = target - within.iter().map(|&index| logs[index]).sum::<f64>();
                // A lower bound holds once the set's estimate reaches it.
                if !exact && residual <= 0.0 {
                    continue;
                }
                largest = largest.max(residual.abs());
                let step = residual / within.len() as f64;
                for &index in within {
                    logs[index] += step;
                }
            }
            if largest < TOLERANCE {
                break;
            }
        }
        Self { edges, logs }
    }

    /// The factor of the estimate without the history of `set`: the product of the factors of
    /// the edges within it.
    pub(crate) fn factor(&self, set: JoinSet) -> f64 {
        self.edges
            .iter()
            .zip(&self.logs)
            .filter(|(edge, _)| edge.is_subset(&set))
            .map(|(_, log)| log)
            .sum::<f64>()
            .exp()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn set(relations: &[usize]) -> JoinSet {
        JoinSet::from_iter(relations.iter().copied()).unwrap()
    }

    /// A chain 0 - 1 - 2 - 3.
    fn chain() -> Vec<JoinSet> {
        vec![set(&[0, 1]), set(&[1, 2]), set(&[2, 3])]
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-6 * a.abs().max(b.abs()).max(1.0)
    }

    #[test]
    fn without_observations_nothing_changes() {
        let corrections = Corrections::solve(chain(), &[]);
        assert_eq!(corrections.factor(set(&[0, 1, 2, 3])), 1.0);
    }

    #[test]
    fn every_exact_observation_is_reproduced() {
        let observed = [
            Observed {
                set: set(&[0, 1]),
                rows: 400.0,
                estimate: 100.0,
                exact: true,
            },
            Observed {
                set: set(&[0, 1, 2]),
                rows: 80.0,
                estimate: 160.0,
                exact: true,
            },
        ];
        let corrections = Corrections::solve(chain(), &observed);
        for observed in observed {
            assert!(close(
                observed.estimate * corrections.factor(observed.set),
                observed.rows
            ));
        }
        // An unobserved set over an observed edge takes its correction: {1, 2} by 80/160 over
        // 400/100.
        assert!(close(corrections.factor(set(&[1, 2])), 0.5 / 4.0));
        assert!(close(corrections.factor(set(&[2, 3])), 1.0));
    }

    #[test]
    fn a_lower_bound_only_raises() {
        let observed = [Observed {
            set: set(&[0, 1]),
            rows: 50.0,
            estimate: 100.0,
            exact: false,
        }];
        assert_eq!(
            Corrections::solve(chain(), &observed).factor(set(&[0, 1])),
            1.0
        );
        let observed = [Observed {
            rows: 300.0,
            ..observed[0]
        }];
        assert!(close(
            Corrections::solve(chain(), &observed).factor(set(&[0, 1])),
            3.0
        ));
    }

    #[test]
    fn the_error_of_the_whole_is_spread_over_its_edges() {
        let observed = [Observed {
            set: set(&[0, 1, 2, 3]),
            rows: 8000.0,
            estimate: 1.0,
            exact: true,
        }];
        let corrections = Corrections::solve(chain(), &observed);
        // Each of the three edges takes the cube root of the error.
        assert!(close(corrections.factor(set(&[0, 1])), 20.0));
        assert!(close(corrections.factor(set(&[0, 1, 2])), 400.0));
    }
}
