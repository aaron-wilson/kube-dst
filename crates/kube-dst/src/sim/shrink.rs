//! Shrinking a failure to the few fault decisions that cause it.

use std::collections::BTreeSet;

use super::run::{self, Outcome};
use super::{Failure, SimBuilder};

/// Runs allowed while shrinking one failure; each is a full simulated run.
const BUDGET: usize = 200;

/// The smallest set of fired faults found that, alone, still breaks the same
/// invariant from the same seed, with each fault's label. `None` if the
/// failure does not reproduce under shrinking at all.
pub(super) fn shrink(world: &SimBuilder, failure: &Failure, fired: &[u64]) -> Option<Vec<String>> {
    let mut runs = 0;
    let mut fails = |keep: &[u64]| -> bool {
        if runs >= BUDGET {
            return false;
        }
        runs += 1;
        let keep: BTreeSet<u64> = keep.iter().copied().collect();
        matches!(run::run(world, failure.seed, Some(keep)).0, Err(f) if f.invariant == failure.invariant)
    };
    let minimal = if fails(&[]) {
        Vec::new()
    } else {
        ddmin(fired.to_vec(), &mut fails)
    };
    let keep: BTreeSet<u64> = minimal.iter().copied().collect();
    let (outcome, decisions): Outcome = run::run(world, failure.seed, Some(keep));
    match outcome {
        Err(f) if f.invariant == failure.invariant => Some(
            decisions
                .iter()
                .map(|d| format!("#{} {}", d.index, d.label))
                .collect(),
        ),
        _ => None,
    }
}

/// Zeller's delta debugging: the smallest subset of `items` for which `fails`
/// still holds, found by trying chunks and their complements at ever finer
/// granularity. `fails(items)` is assumed to hold.
fn ddmin(mut items: Vec<u64>, fails: &mut impl FnMut(&[u64]) -> bool) -> Vec<u64> {
    let mut parts = 2;
    while items.len() >= 2 {
        let size = items.len().div_ceil(parts);
        let chunks: Vec<Vec<u64>> = items.chunks(size).map(<[u64]>::to_vec).collect();
        if let Some(chunk) = chunks.iter().find(|chunk| fails(chunk)) {
            items = chunk.clone();
            parts = 2;
            continue;
        }
        let complement = |skip: usize| -> Vec<u64> {
            chunks
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != skip)
                .flat_map(|(_, chunk)| chunk.iter().copied())
                .collect()
        };
        if let Some(rest) = (0..chunks.len()).map(complement).find(|rest| fails(rest)) {
            items = rest;
            parts = parts.saturating_sub(1).max(2);
            continue;
        }
        if parts >= items.len() {
            break;
        }
        parts = (parts * 2).min(items.len());
    }
    items
}

#[cfg(test)]
mod tests {
    use super::ddmin;

    #[test]
    fn finds_the_minimal_cause_among_many() {
        let items: Vec<u64> = (0..40).collect();
        let needs = |set: &[u64]| set.contains(&7) && set.contains(&31);
        let mut calls = 0;
        let found = ddmin(items, &mut |set: &[u64]| {
            calls += 1;
            needs(set)
        });
        assert_eq!(found, [7, 31]);
        assert!(calls < 60, "{calls} calls");
        assert_eq!(ddmin(vec![3], &mut |_: &[u64]| true), [3]);
    }
}
