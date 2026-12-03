//! How the slots are shared between the queries that want them: each query's weight, which falls
//! as its work runs, and a weighted max-min division of the slots by what each query can use.

/// How a query's weight falls with the time its work has run.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Decay {
    /// The time, in nanoseconds per slot, after which a query's weight is half its first: a query
    /// that ran this long on every core counts half as much as a new one.
    pub half_ns_per_slot: f64,
    /// How steeply the weight falls past that: the weight is `(1 + x)^-exponent` of the runtime
    /// `x` in units of the half-time.
    pub exponent: f64,
    /// The least weight, which bounds how far a long query yields to new ones.
    pub floor: f64,
}

impl Decay {
    /// The weight of a query whose work ran for `ran_ns` on a node of `slots` slots: 1 for a new
    /// query, falling smoothly as it runs, never below the floor.
    pub fn weight(&self, ran_ns: u64, slots: usize) -> f64 {
        let x = ran_ns as f64 / (self.half_ns_per_slot * slots.max(1) as f64);
        (1.0 + x).powf(-self.exponent).max(self.floor)
    }
}

/// A query that wants slots: as many as `demand`, by `weight`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Claim {
    pub demand: usize,
    pub weight: f64,
}

/// The slots of each claim, in order, out of `slots`: weighted max-min, so that a claim that wants
/// fewer than its weighted share gets what it wants and the others divide the rest by weight, and
/// at least one for every claim that wants any, so that each makes progress whatever the others.
///
/// The fractional shares become whole slots by largest remainder, ties to the earlier claim. With
/// at least one each, the slots given may exceed `slots` by the claims that got one through it.
#[cfg(test)]
pub fn divide(claims: &[Claim], slots: usize, out: &mut Vec<usize>) {
    divide_with(claims, slots, 1, out);
}

/// `divide`, with at least `least` slots for every claim that wants any.
fn divide_with(claims: &[Claim], slots: usize, least: usize, out: &mut Vec<usize>) {
    out.clear();
    out.resize(claims.len(), 0);
    let wanting: Vec<usize> = (0..claims.len())
        .filter(|&i| claims[i].demand > 0)
        .collect();
    if wanting.is_empty() {
        return;
    }
    // Water-filling: claims in order of demand per weight take their demand while it is below the
    // level the remaining slots and weights allow; the rest share at that level.
    let mut order = wanting.clone();
    order.sort_by(|&a, &b| {
        let ra = claims[a].demand as f64 / claims[a].weight.max(f64::MIN_POSITIVE);
        let rb = claims[b].demand as f64 / claims[b].weight.max(f64::MIN_POSITIVE);
        ra.total_cmp(&rb).then(a.cmp(&b))
    });
    let mut ideal = vec![0f64; claims.len()];
    let mut remaining = slots as f64;
    let mut weights: f64 = order.iter().map(|&i| claims[i].weight.max(0.0)).sum();
    for (k, &i) in order.iter().enumerate() {
        let claim = claims[i];
        let level = if weights > 0.0 {
            remaining / weights
        } else {
            0.0
        };
        let share = level * claim.weight.max(0.0);
        if (claim.demand as f64) <= share {
            ideal[i] = claim.demand as f64;
            remaining -= claim.demand as f64;
            weights -= claim.weight.max(0.0);
        } else {
            // This and every later claim want more than their share: they divide what is left.
            for &j in &order[k..] {
                ideal[j] = level * claims[j].weight.max(0.0);
            }
            break;
        }
    }
    // Whole slots: the integer parts, then the left-over slots by largest remainder.
    let mut given = 0usize;
    for &i in &wanting {
        out[i] = ideal[i].floor() as usize;
        given += out[i];
    }
    let mut left = slots.saturating_sub(given);
    let mut by_remainder = wanting.clone();
    by_remainder.sort_by(|&a, &b| {
        let fa = ideal[a] - ideal[a].floor();
        let fb = ideal[b] - ideal[b].floor();
        fb.total_cmp(&fa).then(a.cmp(&b))
    });
    for &i in &by_remainder {
        if left == 0 {
            break;
        }
        if out[i] < claims[i].demand {
            out[i] += 1;
            left -= 1;
        }
    }
    for &i in &wanting {
        out[i] = out[i].max(least).min(claims[i].demand);
    }
}

/// The allowance of each claim, in order (`None` for no limit), and which claims count as older.
///
/// A claim is older once the greatest weight among the claims that want slots, those of the queries
/// that have done the least, is at least `older_ratio` times its own, and stays older until that is
/// less than three quarters of `older_ratio`. Every claim that wants slots keeps at least
/// `fair_floor` of an equal share of them (and at least one), or what it wants if less: whatever
/// the others did, no query runs on less than that. The younger claims take what they want of the
/// slots the older ones' floors leave; the older ones divide what the younger leave, by weight,
/// each above its floor. A query that has done little therefore runs beside queries that have done
/// much without waiting behind their work, as least-attained-service scheduling serves the least
/// served, while those keep a share of the node. Queries of about the same weight are not limited
/// at all, as no order between them would serve one at the others' cost.
pub fn beside_the_least_done(
    claims: &[Claim],
    slots: usize,
    fair_floor: f64,
    older_ratio: f64,
    older: &mut [bool],
    out: &mut Vec<Option<usize>>,
) {
    out.clear();
    out.resize(claims.len(), None);
    let wanting = |i: usize| claims[i].demand > 0;
    let greatest = (0..claims.len())
        .filter(|&i| wanting(i))
        .map(|i| claims[i].weight)
        .fold(0.0f64, f64::max);
    if greatest <= 0.0 {
        return;
    }
    for (claim, older) in claims.iter().zip(older.iter_mut()) {
        if claim.demand > 0 {
            let limit = if *older {
                older_ratio * 0.75
            } else {
                older_ratio
            };
            *older = claim.weight * limit <= greatest;
        }
    }
    let count = (0..claims.len()).filter(|&i| wanting(i)).count();
    let fair = (fair_floor.clamp(0.0, 1.0) * slots as f64 / count as f64).floor() as usize;
    let floor = |i: usize| claims[i].demand.min(fair.max(1));
    let younger: Vec<usize> = (0..claims.len())
        .filter(|&i| wanting(i) && !older[i])
        .collect();
    let elder: Vec<usize> = (0..claims.len())
        .filter(|&i| wanting(i) && older[i])
        .collect();
    if elder.is_empty() {
        return;
    }
    let kept: usize = elder.iter().map(|&i| floor(i)).sum();
    let for_younger = slots.saturating_sub(kept);
    let younger_demand: usize = younger.iter().map(|&i| claims[i].demand).sum();
    if younger_demand > for_younger {
        let shares = above_floors(claims, &younger, &floor, for_younger);
        for (&i, share) in younger.iter().zip(shares) {
            out[i] = Some(share);
        }
    }
    let left = slots
        .saturating_sub(younger_demand.min(for_younger))
        .max(kept);
    let shares = above_floors(claims, &elder, &floor, left);
    for (&i, share) in elder.iter().zip(shares) {
        out[i] = Some(share);
    }
    // A query that wanted nothing at this division may want slots by the next: one to start.
    for (i, claim) in claims.iter().enumerate() {
        if claim.demand == 0 && older[i] {
            out[i] = Some(1);
        }
    }
}

/// The slots of the claims `members`, out of `slots`: each its floor, and the rest divided by
/// weight over what each wants beyond it.
fn above_floors(
    claims: &[Claim],
    members: &[usize],
    floor: &impl Fn(usize) -> usize,
    slots: usize,
) -> Vec<usize> {
    let floors: Vec<usize> = members.iter().map(|&i| floor(i)).collect();
    let beyond: Vec<Claim> = members
        .iter()
        .zip(&floors)
        .map(|(&i, &floor)| Claim {
            demand: claims[i].demand - floor,
            weight: claims[i].weight,
        })
        .collect();
    let mut shares = Vec::new();
    divide_with(
        &beyond,
        slots.saturating_sub(floors.iter().sum()),
        0,
        &mut shares,
    );
    floors
        .iter()
        .zip(shares)
        .map(|(&floor, share)| (floor + share).max(1))
        .collect()
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn decay() -> Decay {
        Decay {
            half_ns_per_slot: 5e8,
            exponent: 1.0,
            floor: 1.0 / 16.0,
        }
    }

    fn shares(claims: &[(usize, f64)], slots: usize) -> Vec<usize> {
        let claims: Vec<Claim> = claims
            .iter()
            .map(|&(demand, weight)| Claim { demand, weight })
            .collect();
        let mut out = Vec::new();
        divide(&claims, slots, &mut out);
        out
    }

    #[test]
    fn the_weight_falls_smoothly_from_one_to_the_floor() {
        let decay = decay();
        assert_eq!(decay.weight(0, 16), 1.0);
        // Half once the query ran the half-time on every slot.
        assert!((decay.weight(500_000_000 * 16, 16) - 0.5).abs() < 1e-9);
        assert_eq!(decay.weight(u64::MAX, 16), decay.floor);
        let mut previous = 1.0;
        for ms in (0..20_000).step_by(100) {
            let weight = decay.weight(ms * 1_000_000 * 16, 16);
            assert!(weight <= previous);
            previous = weight;
        }
    }

    #[test]
    fn a_claim_below_its_share_gets_its_demand_and_the_rest_divide_by_weight() {
        // A light query that wants 2 beside heavy ones: it gets 2, they share 14 by weight.
        assert_eq!(shares(&[(2, 1.0), (16, 0.1), (16, 0.1)], 16), vec![2, 7, 7]);
        // Two queries that want everything: by weight.
        assert_eq!(shares(&[(16, 0.75), (16, 0.25)], 16), vec![12, 4]);
        // Uncontended demand is met.
        assert_eq!(shares(&[(3, 0.1), (5, 1.0)], 16), vec![3, 5]);
        // A claim that wants nothing gets nothing; one with a tiny weight still gets one, beyond
        // the slots.
        assert_eq!(
            shares(&[(0, 1.0), (16, 1.0), (16, 1e-9)], 16),
            vec![0, 16, 1]
        );
    }

    fn levels(claims: &[(usize, f64)], slots: usize) -> Vec<Option<usize>> {
        let mut older = vec![false; claims.len()];
        levels_from(claims, slots, &mut older)
    }

    fn levels_from(
        claims: &[(usize, f64)],
        slots: usize,
        older: &mut [bool],
    ) -> Vec<Option<usize>> {
        let claims: Vec<Claim> = claims
            .iter()
            .map(|&(demand, weight)| Claim { demand, weight })
            .collect();
        let mut out = Vec::new();
        beside_the_least_done(&claims, slots, 0.5, 2.0, older, &mut out);
        out
    }

    #[test]
    fn queries_of_about_the_same_weight_are_not_limited() {
        assert_eq!(
            levels(&[(16, 1.0), (16, 0.6), (16, 0.9)], 16),
            vec![None, None, None]
        );
    }

    #[test]
    fn a_query_counts_as_older_only_past_the_ratio() {
        let claims = [
            Claim {
                demand: 16,
                weight: 1.0,
            },
            Claim {
                demand: 16,
                weight: 0.2,
            },
            Claim {
                demand: 16,
                weight: 0.1,
            },
        ];
        let (mut older, mut out) = (vec![false; 3], Vec::new());
        beside_the_least_done(&claims, 16, 0.5, 8.0, &mut older, &mut out);
        // A fifth of the greatest weight is within a ratio of 8; a tenth is not.
        assert_eq!(older, vec![false, false, true]);
        assert_eq!(out[2], Some(2));
    }

    #[test]
    fn a_young_query_takes_what_it_uses_and_old_ones_share_the_rest() {
        // A new query that wants 10 beside two old ones: they keep their floors of half an equal
        // share, 2 each, and share the rest it leaves by weight.
        assert_eq!(
            levels(&[(10, 1.0), (16, 0.1), (16, 0.05)], 16),
            vec![None, Some(3), Some(3)]
        );
        // One that wants all of them leaves the old ones their floors.
        assert_eq!(
            levels(&[(16, 1.0), (16, 0.1), (16, 0.05)], 16),
            vec![Some(12), Some(2), Some(2)]
        );
        // A middle-aged query gets more than an old one, by weight, within what they want.
        assert_eq!(
            levels(&[(4, 1.0), (8, 0.4), (16, 0.05)], 16),
            vec![None, Some(8), Some(4)]
        );
    }

    #[test]
    fn a_query_leaves_the_older_ones_only_once_well_within_half_the_youngest_weight() {
        let mut older = vec![false, false];
        // At 0.6 of the youngest, a query that was not older is not.
        assert_eq!(
            levels_from(&[(16, 1.0), (16, 0.6)], 16, &mut older),
            vec![None, None]
        );
        assert_eq!(older, vec![false, false]);
        // At 0.45 it is, and stays so at 0.6, until 0.7.
        levels_from(&[(16, 1.0), (16, 0.45)], 16, &mut older);
        assert_eq!(older, vec![false, true]);
        levels_from(&[(16, 1.0), (16, 0.6)], 16, &mut older);
        assert_eq!(older, vec![false, true]);
        levels_from(&[(16, 1.0), (16, 0.7)], 16, &mut older);
        assert_eq!(older, vec![false, false]);
    }

    proptest! {
        #[test]
        fn divisions_respect_demand_capacity_and_floors(
            claims in proptest::collection::vec((0usize..40, 0.01f64..1.0), 0..12),
            slots in 1usize..64,
        ) {
            let out = shares(&claims, slots);
            let wanting = claims.iter().filter(|c| c.0 > 0).count();
            let total: usize = out.iter().sum();
            let demand: usize = claims.iter().map(|c| c.0).sum();
            for (i, &(d, _)) in claims.iter().enumerate() {
                // Never beyond demand, at least one for any demand.
                prop_assert!(out[i] <= d);
                prop_assert_eq!(out[i] == 0, d == 0);
            }
            // Within the slots, but for the floors of one.
            prop_assert!(total <= slots + wanting);
            // Work-conserving: all slots go out while claims want them.
            prop_assert!(total >= slots.min(demand));
        }

        #[test]
        fn the_least_done_division_keeps_its_promises(
            claims in proptest::collection::vec((0usize..40, 0.01f64..1.0), 1..10),
            slots in 1usize..64,
        ) {
            let mut older = vec![false; claims.len()];
            let out = levels_from(&claims, slots, &mut older);
            // The slots given are within the node's, but for floors of one.
            let wanting_count = claims.iter().filter(|c| c.0 > 0).count();
            let given: usize = claims
                .iter()
                .zip(&out)
                .map(|(c, a)| a.map_or(0, |a| a.min(c.0)))
                .sum();
            if out.iter().zip(&claims).all(|(a, c)| a.is_some() || c.0 == 0) {
                prop_assert!(given <= slots + wanting_count);
            }
            let greatest = claims.iter().filter(|c| c.0 > 0).map(|c| c.1).fold(0.0f64, f64::max);
            for (i, &(demand, weight)) in claims.iter().enumerate() {
                // Within two thirds of the least done, never limited.
                if demand > 0 && weight * 1.5 > greatest {
                    prop_assert!(!older[i]);
                }
                if demand > 0 && let Some(allowance) = out[i] {
                    prop_assert!(allowance >= 1);
                }
            }
            // Every claim that wants slots keeps half an equal share, or what it wants.
            let wanting = claims.iter().filter(|c| c.0 > 0).count().max(1);
            let fair = ((0.5 * slots as f64 / wanting as f64).floor() as usize).max(1);
            for (i, &(demand, _)) in claims.iter().enumerate() {
                if demand > 0 && let Some(allowance) = out[i] {
                    prop_assert!(allowance >= demand.min(fair));
                }
            }
            // With no older claim, nothing is limited.
            if !older.iter().any(|&o| o) {
                prop_assert!(out.iter().all(Option::is_none));
            }
        }

        #[test]
        fn a_heavier_claim_never_gets_fewer(
            demand in 1usize..40,
            light in 0.01f64..1.0,
            heavy in 0.01f64..1.0,
            slots in 1usize..64,
        ) {
            let (lo, hi) = if light <= heavy { (light, heavy) } else { (heavy, light) };
            let out = shares(&[(demand, lo), (demand, hi)], slots);
            prop_assert!(out[1] + 1 >= out[0]);
        }
    }
}
