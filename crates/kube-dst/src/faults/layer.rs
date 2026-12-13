//! The per-run fault decisions, drawn from their own seeded stream.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use rand_chacha::ChaCha8Rng;
use rand_core::{RngCore, SeedableRng};

use super::Faults;

/// An error injected in place of a write that would otherwise have been tried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Injected {
    Conflict,
    Throttled,
    ServerError,
}

/// One fault that fired: its place among all fault decisions of the run, and
/// what it did to what.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Decision {
    pub index: u64,
    pub label: String,
}

/// The fault decisions of one run, drawn from their own seeded stream so that
/// turning faults on does not change any other random choice.
#[derive(Debug)]
pub(crate) struct FaultLayer {
    faults: Faults,
    rng: Mutex<ChaCha8Rng>,
    /// Set for the second phase of a run: from then on nothing is injected.
    calm: AtomicBool,
    /// Numbers every decision point, firing or not, in the order reached.
    decisions: AtomicU64,
    /// When shrinking: the only decisions allowed to fire. Randomness is drawn
    /// exactly as without it, so every other decision is made the same way.
    keep: Option<BTreeSet<u64>>,
    fired: Mutex<Vec<Decision>>,
}

/// Separates the fault stream from the cluster's, which uses the bare seed.
const FAULT_STREAM: u64 = 0xFA_17_5E_ED;

impl FaultLayer {
    pub(crate) fn new(faults: Faults, seed: u64) -> Self {
        Self {
            faults,
            rng: Mutex::new(ChaCha8Rng::seed_from_u64(seed ^ FAULT_STREAM)),
            calm: AtomicBool::new(false),
            decisions: AtomicU64::new(0),
            keep: None,
            fired: Mutex::new(Vec::new()),
        }
    }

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
    fn gate(&self, drawn: bool, label: impl FnOnce() -> String) -> bool {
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

    /// Stops every fault except latency, for the rest of the run.
    pub(crate) fn calm_down(&self) {
        self.calm.store(true, Ordering::Release);
    }

    pub(crate) fn is_calm(&self) -> bool {
        self.calm.load(Ordering::Acquire)
    }

    fn chance(&self, rate: f64) -> bool {
        if rate <= 0.0 || self.is_calm() {
            return false;
        }
        let draw = self
            .rng
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .next_u32();
        f64::from(draw) / 4_294_967_296.0 < rate
    }

    /// The latency for one request.
    pub(crate) fn latency(&self) -> Duration {
        let (min, max) = (self.faults.min_latency, self.faults.max_latency);
        let span = u64::try_from((max - min).as_micros()).unwrap_or(u64::MAX);
        if span == 0 {
            return min;
        }
        let draw = self
            .rng
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .next_u64();
        min + Duration::from_micros(draw % (span + 1))
    }

    /// For a read that tolerates staleness down to `oldest_allowed`: the older
    /// version to serve it from, or `None` to serve the latest state.
    pub(crate) fn stale_version(
        &self,
        oldest_allowed: u64,
        current: u64,
        what: &str,
    ) -> Option<u64> {
        let version = self.draw_stale(oldest_allowed, current);
        let label = || format!("stale read at rv {} for {what}", version.unwrap_or(current));
        self.gate(version.is_some(), label)
            .then_some(version)
            .flatten()
    }

    fn draw_stale(&self, oldest_allowed: u64, current: u64) -> Option<u64> {
        if !self.chance(self.faults.stale_reads) {
            return None;
        }
        let oldest = oldest_allowed.max(current.saturating_sub(self.faults.stale_window));
        let span = current.saturating_sub(oldest);
        let draw = self
            .rng
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .next_u64();
        let version = oldest + draw % (span + 1);
        (version < current).then_some(version)
    }

    /// Before delivering a batch of watch events: how long to hold it back.
    pub(crate) fn watch_delay(&self, what: &str) -> Option<Duration> {
        let delay = self.draw_watch_delay();
        let label = || {
            format!(
                "{what} delayed {} ms",
                delay.unwrap_or_default().as_millis()
            )
        };
        self.gate(delay.is_some(), label).then_some(delay).flatten()
    }

    fn draw_watch_delay(&self) -> Option<Duration> {
        if !self.chance(self.faults.watch_delays) {
            return None;
        }
        let max = u64::try_from(self.faults.max_watch_delay.as_millis()).unwrap_or(u64::MAX);
        let draw = self
            .rng
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .next_u64();
        Some(Duration::from_millis(1 + draw % max.max(1)))
    }

    /// Before delivering a batch of watch events: whether the stream ends instead.
    pub(crate) fn watch_dropped(&self, what: &str) -> bool {
        let drawn = self.chance(self.faults.watch_drops);
        self.gate(drawn, || format!("{what} dropped"))
    }

    /// After a request: whether the controller that made it dies now.
    pub(crate) fn crashed(&self, what: &str) -> bool {
        let drawn = self.chance(self.faults.crash_restarts);
        self.gate(drawn, || format!("crash after {what}"))
    }

    /// Whether a request is rejected instead of being tried, and how. Only
    /// writes are rejected, but the randomness is drawn for every request.
    pub(crate) fn injected(&self, is_write: bool, what: &str) -> Option<Injected> {
        let f = &self.faults;
        let drawn = [
            (f.conflicts, Injected::Conflict),
            (f.throttling, Injected::Throttled),
            (f.server_errors, Injected::ServerError),
        ]
        .into_iter()
        .find(|(rate, _)| self.chance(*rate))
        .map(|(_, injected)| injected)
        .filter(|_| is_write);
        let label = || format!("{:?} for {what}", drawn.unwrap_or(Injected::ServerError));
        self.gate(drawn.is_some(), label).then_some(drawn).flatten()
    }
}
