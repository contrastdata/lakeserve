use std::fmt;

/// A data file's size class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Tier {
    L0,
    L1,
    L2,
}

impl fmt::Display for Tier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::L0 => "L0",
            Self::L1 => "L1",
            Self::L2 => "L2",
        })
    }
}

/// The sizes that separate a table's tiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierBounds {
    /// The table's target file size.
    pub target: u64,
    /// The smallest L1 file.
    pub l1_min: u64,
    /// The smallest full (L2) file.
    pub full_min: u64,
}

impl TierBounds {
    pub fn new(target: u64, l1_fanout: u32, full_file_percent: u8) -> Self {
        let full_min = (u128::from(target) * u128::from(full_file_percent) / 100) as u64;
        let full_min = full_min.max(1);
        let l1_min = (target / u64::from(l1_fanout.max(1))).clamp(1, full_min);
        Self {
            target,
            l1_min,
            full_min,
        }
    }

    pub fn tier(&self, size_bytes: u64) -> Tier {
        if size_bytes >= self.full_min {
            Tier::L2
        } else if size_bytes >= self.l1_min {
            Tier::L1
        } else {
            Tier::L0
        }
    }
}

/// The most one pass reads.
#[derive(Debug, Clone, Copy)]
pub(super) struct Budget {
    pub files: usize,
    pub bytes: u64,
}

/// The smallest `len` files of a tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Prefix {
    pub len: usize,
    pub bytes: u64,
    /// The size of the smallest file left out, which is larger than every file taken.
    pub cut: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Prefixes {
    /// The longest prefix of at least two files that add up to `ratio` times its largest.
    pub similar: Option<Prefix>,
    /// The longest prefix of any shape.
    pub largest: Option<Prefix>,
}

/// The prefixes of `sizes` (ascending) a pass may take within `budget`.
///
/// A pass names its inputs by a size range, so a prefix ends only where the next file is
/// strictly larger. For the same reason the first such prefix is taken even over budget:
/// files of one size cannot be told apart.
pub(super) fn prefixes(sizes: &[u64], ratio: u64, budget: Budget) -> Prefixes {
    let mut out = Prefixes::default();
    let mut bytes = 0u64;
    for (index, size) in sizes.iter().enumerate() {
        bytes = bytes.saturating_add(*size);
        let len = index + 1;
        let cut = sizes.get(len).copied();
        if cut == Some(*size) {
            continue;
        }
        let over = len > budget.files || bytes > budget.bytes;
        if over && out.largest.is_some() {
            break;
        }
        let prefix = Prefix { len, bytes, cut };
        if len >= 2 && bytes >= size.saturating_mul(ratio) {
            out.similar = Some(prefix);
        }
        out.largest = Some(prefix);
        if over {
            break;
        }
    }
    out
}

/// The file size to ask a rewrite of `input_bytes` for, so that it leaves no small remainder:
/// the input split evenly into as many files as it holds whole targets. Every file is then
/// between one and two targets. Less than one target is written as one file.
pub(super) fn balanced_target(input_bytes: u64, target: u64) -> u64 {
    let files = input_bytes / target.max(1);
    if files == 0 {
        target
    } else {
        input_bytes.div_ceil(files)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WIDE: Budget = Budget {
        files: usize::MAX,
        bytes: u64::MAX,
    };

    #[test]
    fn tiers_follow_the_target() {
        let bounds = TierBounds::new(1600, 16, 75);
        assert_eq!((bounds.l1_min, bounds.full_min), (100, 1200));
        assert_eq!(bounds.tier(0), Tier::L0);
        assert_eq!(bounds.tier(99), Tier::L0);
        assert_eq!(bounds.tier(100), Tier::L1);
        assert_eq!(bounds.tier(1199), Tier::L1);
        assert_eq!(bounds.tier(1200), Tier::L2);
        assert_eq!(bounds.tier(u64::MAX), Tier::L2);

        let tiny = TierBounds::new(3, 16, 75);
        assert_eq!((tiny.l1_min, tiny.full_min), (1, 2));
        let huge = TierBounds::new(u64::MAX, 16, 75);
        assert!(huge.full_min > huge.l1_min);
    }

    #[test]
    fn similar_prefix_stops_before_a_much_larger_file() {
        let found = prefixes(&[10, 10, 10, 10, 10, 400], 4, WIDE);
        assert_eq!(
            found.similar,
            Some(Prefix {
                len: 5,
                bytes: 50,
                cut: Some(400)
            })
        );
        assert_eq!(found.largest.map(|prefix| prefix.len), Some(6));
    }

    #[test]
    fn similar_prefix_takes_a_larger_file_once_the_rest_outweigh_it() {
        let mut sizes = vec![10; 31];
        sizes.push(100);
        let found = prefixes(&sizes, 4, WIDE);
        assert_eq!(
            found.similar.map(|prefix| (prefix.len, prefix.bytes)),
            Some((32, 410))
        );
        assert_eq!(found.similar.and_then(|prefix| prefix.cut), None);
    }

    #[test]
    fn no_similar_prefix_among_spread_sizes() {
        let found = prefixes(&[10, 30, 90, 270], 4, WIDE);
        assert_eq!(found.similar, None);
        assert_eq!(found.largest.map(|prefix| prefix.len), Some(4));
        assert_eq!(prefixes(&[], 4, WIDE), Prefixes::default());
        assert_eq!(prefixes(&[7], 4, WIDE).similar, None);
    }

    #[test]
    fn prefixes_end_only_between_different_sizes() {
        let found = prefixes(&[5, 5, 5, 5, 5, 5, 5, 5], 4, WIDE);
        assert_eq!(found.similar.map(|prefix| prefix.len), Some(8));
        let budget = Budget {
            files: 3,
            bytes: u64::MAX,
        };
        let tied = prefixes(&[5, 5, 5, 5, 5, 9, 9], 4, budget);
        assert_eq!(
            tied.similar.map(|prefix| (prefix.len, prefix.cut)),
            Some((5, Some(9)))
        );
        assert_eq!(tied.largest.map(|prefix| prefix.len), Some(5));
    }

    #[test]
    fn budget_cuts_the_prefix() {
        let sizes: Vec<u64> = (1..=100).collect();
        let by_files = prefixes(
            &sizes,
            2,
            Budget {
                files: 10,
                bytes: u64::MAX,
            },
        );
        assert_eq!(
            by_files.largest.map(|prefix| (prefix.len, prefix.cut)),
            Some((10, Some(11)))
        );
        let by_bytes = prefixes(
            &sizes,
            2,
            Budget {
                files: usize::MAX,
                bytes: 55,
            },
        );
        assert_eq!(
            by_bytes.largest.map(|prefix| (prefix.len, prefix.bytes)),
            Some((10, 55))
        );
        assert_eq!(by_bytes.similar.map(|prefix| prefix.len), Some(10));
    }

    #[test]
    fn balanced_targets_leave_no_remainder() {
        assert_eq!(balanced_target(0, 100), 100);
        assert_eq!(balanced_target(99, 100), 100);
        assert_eq!(balanced_target(100, 100), 100);
        assert_eq!(balanced_target(199, 100), 199);
        assert_eq!(balanced_target(250, 100), 125);
        assert_eq!(balanced_target(1001, 100), 101);
        for input in 100..2000u64 {
            let target = balanced_target(input, 100);
            assert!((100..200).contains(&target), "{input} -> {target}");
            assert!(input.div_ceil(target) == input / 100, "{input} -> {target}");
        }
    }
}
