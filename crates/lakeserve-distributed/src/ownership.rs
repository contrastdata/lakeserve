//! Which worker owns each partition of an exchange: reads it from every producer and runs the
//! operators of the stage above on it.
//!
//! An exchange streams its rows, so the owners are fixed when the stage is placed: a partition
//! ends only once every producer ends, and a producer stops feeding all partitions while one's
//! queue is full, so a partition cannot wait for an owner to finish another first. Placement
//! therefore weighs what each worker can do over the whole stage, as leaf placement does: a
//! worker owns partitions in proportion to its cores, and to its share of them when the workers'
//! load sheds it ([`crate::shedding`]). Every worker owns at least one partition, so that each
//! builds its part of a partitioned join's runtime filter. Owners are interleaved over the
//! partitions, so that equal weights own partition `p` by worker `p % workers`, as without
//! weights, and a hot hash range does not fall to one worker as a block would.

use std::sync::Arc;

/// Shares are taken in steps of this much, as shedding gives them: a placement should not change
/// with every report, which would also change the keys of what later queries reuse of the
/// exchange.
const SHARE_STEP: f64 = 0.25;

/// The owner of each partition of an exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ownership {
    owner_of: Arc<[u32]>,
    owners: usize,
    /// Whether partition `p` is owned by `p % owners`.
    round_robin: bool,
}

impl Ownership {
    /// Partition `p` of `partitions` owned by worker `p % owners`.
    pub(crate) fn round_robin(partitions: usize, owners: usize) -> Self {
        let owners = owners.max(1);
        Self {
            owner_of: (0..partitions).map(|p| (p % owners) as u32).collect(),
            owners,
            round_robin: true,
        }
    }

    /// The partitions shared out by `weights`, one per owner: each owner owns at least one if
    /// there are as many partitions as owners, and the rest in proportion to its weight, by the
    /// largest remainders. Equal weights, or too few partitions, own them round robin.
    pub(crate) fn weighted(partitions: usize, weights: &[f64]) -> Self {
        let owners = weights.len().max(1);
        let valid = weights.iter().all(|w| w.is_finite() && *w > 0.0);
        let equal = weights.windows(2).all(|w| w[0] == w[1]);
        if !valid || equal || partitions < owners {
            return Self::round_robin(partitions, owners);
        }
        let quotas = quotas(partitions, weights);
        if quotas.windows(2).all(|q| q[0] == q[1]) {
            return Self::round_robin(partitions, owners);
        }
        Self {
            owner_of: interleave(&quotas).into(),
            owners,
            round_robin: false,
        }
    }

    /// The ownership a request carries: `owner_of` if given, otherwise round robin.
    #[cfg(test)]
    pub(crate) fn of_message(
        owner_of: &[u32],
        partitions: usize,
        owners: usize,
    ) -> datafusion::common::Result<Self> {
        if owner_of.is_empty() {
            return Ok(Self::round_robin(partitions, owners));
        }
        if owner_of.len() != partitions || owner_of.iter().any(|&o| o as usize >= owners) {
            return datafusion::common::internal_err!(
                "an exchange of {partitions} partitions and {owners} owners has owners {owner_of:?}"
            );
        }
        let round_robin = owner_of
            .iter()
            .enumerate()
            .all(|(p, &o)| p % owners == o as usize);
        Ok(Self {
            owner_of: owner_of.into(),
            owners,
            round_robin,
        })
    }

    /// The owners as a request carries them: none for round robin.
    pub(crate) fn message(&self) -> Vec<u32> {
        match self.round_robin {
            true => vec![],
            false => self.owner_of.to_vec(),
        }
    }

    pub(crate) fn partitions(&self) -> usize {
        self.owner_of.len()
    }

    /// The partitions `owner` owns, in order.
    pub(crate) fn owned(&self, owner: usize) -> Vec<u32> {
        self.owner_of
            .iter()
            .enumerate()
            .filter(|&(_, &o)| o as usize == owner)
            .map(|(p, _)| p as u32)
            .collect()
    }

    /// Whether every one of `owners` workers owns a partition.
    pub(crate) fn every_owner(&self, owners: usize) -> bool {
        let mut owns = vec![false; owners];
        for &o in self.owner_of.iter() {
            if let Some(owns) = owns.get_mut(o as usize) {
                *owns = true;
            }
        }
        owns.iter().all(|o| *o)
    }

    /// The fraction of the partitions `owner` owns, against an equal share: 1 for an equal one.
    pub(crate) fn relative_share(&self, owner: usize) -> f64 {
        if self.round_robin || self.owner_of.is_empty() {
            return 1.0;
        }
        let owned = self
            .owner_of
            .iter()
            .filter(|&&o| o as usize == owner)
            .count();
        owned as f64 * self.owners as f64 / self.owner_of.len() as f64
    }
}

/// The weight of a worker of `capacity`, its fraction of what the workers can hold and compute,
/// whose load gives it `share` of it, taken in steps.
pub(crate) fn weight(capacity: f64, share: Option<f64>) -> f64 {
    let share = share
        .filter(|share| share.is_finite())
        .map_or(1.0, |share| {
            let stepped = (share / SHARE_STEP).round() * SHARE_STEP;
            match stepped >= 1.0 {
                true => 1.0,
                false => stepped.max(SHARE_STEP),
            }
        });
    capacity.max(f64::MIN_POSITIVE) * share
}

/// Each worker's fraction of the cores of `workers`, or of their memory if smaller, when every
/// worker tells its memory: a stage's state grows with the partitions a worker owns.
pub(crate) fn capacities(workers: &[lakeserve_mesh::WorkerInfo]) -> Vec<f64> {
    let cores: Vec<f64> = workers.iter().map(|w| f64::from(w.cores.max(1))).collect();
    let total: f64 = cores.iter().sum();
    let memory: Option<Vec<f64>> = workers
        .iter()
        .map(|w| w.memory_limit.map(|m| m as f64))
        .collect();
    let memory_total: f64 = memory.iter().flatten().sum();
    cores
        .iter()
        .enumerate()
        .map(|(index, cores)| {
            let of_cores = cores / total;
            match &memory {
                Some(memory) if memory_total > 0.0 => of_cores.min(memory[index] / memory_total),
                _ => of_cores,
            }
        })
        .collect()
}

/// Each owner's count of `partitions`, in proportion to `weights` and at least one: the largest
/// remainders round up, and an owner raised to one is paid for by those most over their exact
/// count; the lowest owner first among equals.
fn quotas(partitions: usize, weights: &[f64]) -> Vec<usize> {
    let total: f64 = weights.iter().sum();
    let exact: Vec<f64> = weights
        .iter()
        .map(|w| partitions as f64 * w / total)
        .collect();
    let mut quotas: Vec<usize> = exact.iter().map(|e| (e.floor() as usize).max(1)).collect();
    let mut placed: usize = quotas.iter().sum();
    while placed > partitions {
        let Some(over) = (0..quotas.len())
            .filter(|&o| quotas[o] > 1)
            .max_by(|&a, &b| {
                let (oa, ob) = (quotas[a] as f64 - exact[a], quotas[b] as f64 - exact[b]);
                oa.total_cmp(&ob).then(b.cmp(&a))
            })
        else {
            break;
        };
        quotas[over] -= 1;
        placed -= 1;
    }
    while placed < partitions {
        let Some(under) = (0..quotas.len()).max_by(|&a, &b| {
            let (ua, ub) = (exact[a] - quotas[a] as f64, exact[b] - quotas[b] as f64);
            ua.total_cmp(&ub).then(b.cmp(&a))
        }) else {
            break;
        };
        quotas[under] += 1;
        placed += 1;
    }
    quotas
}

/// The owner of each partition, spread as smooth weighted round robin spreads `quotas`: each
/// owner as evenly over the partitions as its count allows.
fn interleave(quotas: &[usize]) -> Vec<u32> {
    let total: i64 = quotas.iter().map(|&q| q as i64).sum();
    let mut current = vec![0i64; quotas.len()];
    let mut owner_of = Vec::with_capacity(total as usize);
    for _ in 0..total {
        let mut best = 0;
        for (owner, &quota) in quotas.iter().enumerate() {
            current[owner] += quota as i64;
            if current[owner] > current[best] {
                best = owner;
            }
        }
        current[best] -= total;
        owner_of.push(best as u32);
    }
    owner_of
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn counts(ownership: &Ownership, owners: usize) -> Vec<usize> {
        (0..owners).map(|o| ownership.owned(o).len()).collect()
    }

    #[test]
    fn equal_weights_own_round_robin() {
        for (partitions, owners) in [(16, 4), (17, 4), (3, 4), (64, 3)] {
            let weighted = Ownership::weighted(partitions, &vec![8.0; owners]);
            assert_eq!(weighted, Ownership::round_robin(partitions, owners));
            assert!(weighted.message().is_empty());
            assert_eq!(weighted.relative_share(0), 1.0);
        }
    }

    #[test]
    fn workers_own_partitions_by_their_weights_interleaved() {
        // A worker of 32 cores and three of 8: 56 partitions.
        let ownership = Ownership::weighted(56, &[32.0, 8.0, 8.0, 8.0]);
        assert_eq!(counts(&ownership, 4), [32, 8, 8, 8]);
        // The large worker's partitions are spread over the range, not one block.
        let first_half = ownership.owned(0).iter().filter(|&&p| p < 28).count();
        assert!((15..=17).contains(&first_half), "{first_half}");
        assert!((ownership.relative_share(0) - 32.0 * 4.0 / 56.0).abs() < 1e-9);
        assert!(ownership.every_owner(4));
    }

    #[test]
    fn every_worker_owns_a_partition_however_light() {
        let ownership = Ownership::weighted(10, &[100.0, 1.0, 1.0]);
        let owned = counts(&ownership, 3);
        assert_eq!(owned.iter().sum::<usize>(), 10);
        assert!(owned.iter().all(|&n| n >= 1), "{owned:?}");
        assert_eq!(owned[0], 8);
    }

    #[test]
    fn a_request_carries_the_owners_only_when_they_are_not_round_robin() {
        let weighted = Ownership::weighted(12, &[2.0, 1.0, 1.0]);
        let carried = Ownership::of_message(&weighted.message(), 12, 3).unwrap();
        assert_eq!(carried, weighted);
        assert_eq!(
            Ownership::of_message(&[], 12, 3).unwrap(),
            Ownership::round_robin(12, 3)
        );
        assert!(Ownership::of_message(&[0, 5], 2, 3).is_err());
        assert!(Ownership::of_message(&[0, 1], 3, 3).is_err());
    }

    #[test]
    fn shares_count_in_steps() {
        assert_eq!(weight(16.0, None), 16.0);
        assert_eq!(weight(16.0, Some(0.9)), 16.0);
        assert_eq!(weight(16.0, Some(0.8)), 12.0);
        assert_eq!(weight(16.0, Some(0.6)), 8.0);
        assert_eq!(weight(16.0, Some(0.0)), 4.0);
        assert!(weight(0.0, None) > 0.0);
    }

    #[test]
    fn a_worker_weighs_by_its_cores_unless_its_memory_holds_less() {
        let worker = |cores, memory| lakeserve_mesh::WorkerInfo {
            memory_limit: memory,
            ..crate::test::worker("w", cores)
        };
        // Twice the cores and the same memory: the larger holds half, the smaller computes a
        // third.
        let same_memory = capacities(&[worker(32, Some(64)), worker(16, Some(64))]);
        assert!((same_memory[0] - 0.5).abs() < 1e-9, "{same_memory:?}");
        assert!((same_memory[1] - 1.0 / 3.0).abs() < 1e-9, "{same_memory:?}");
        // Twice the cores and twice the memory: the cores'.
        let both = capacities(&[worker(32, Some(128)), worker(16, Some(64))]);
        assert!((both[0] - 2.0 / 3.0).abs() < 1e-9, "{both:?}");
        // Without every worker's memory, the cores'.
        let unknown = capacities(&[worker(32, None), worker(16, Some(64))]);
        assert!((unknown[0] - 2.0 / 3.0).abs() < 1e-9, "{unknown:?}");
    }
}
