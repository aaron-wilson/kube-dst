//! Numbering fault decisions, letting only chosen ones fire when shrinking,
//! and remembering which fired.

use std::collections::BTreeSet;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;

use super::FaultLayer;

/// One fault that fired: its place among all fault decisions of the run, and
/// what it did to what.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Decision {
    pub index: u64,
    pub label: String,
}

impl FaultLayer {
    /// The same layer, letting only the decisions numbered in `keep` fire.
    pub(crate) fn keeping(mut self, keep: Option<BTreeSet<u64>>) -> Self {
        self.keep = keep;
        self
    }

    /// Every fault that fired so far, in order.
    pub(crate) fn fired(&self) -> Vec<Decision> {
        self.fired
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Numbers one decision point and says whether its fault really fires:
    /// it must have been drawn and, when shrinking, be one of those kept.
    pub(super) fn gate(&self, drawn: bool, label: impl FnOnce() -> String) -> bool {
        let index = self.decisions.fetch_add(1, Ordering::Relaxed);
        if !drawn
            || self
                .keep
                .as_ref()
                .is_some_and(|keep| !keep.contains(&index))
        {
            return false;
        }
        let decision = Decision {
            index,
            label: label(),
        };
        self.fired
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(decision);
        true
    }
}
