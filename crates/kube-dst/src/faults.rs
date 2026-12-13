//! What can go wrong between a controller and the API server, and how often.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use rand_chacha::ChaCha8Rng;
use rand_core::{RngCore, SeedableRng};

/// Fault rates for one simulated world. Every rate is a probability per
/// request between 0 and 1; out-of-range values are clamped. The default
/// injects nothing but a little latency.
#[derive(Debug, Clone, PartialEq)]
pub struct Faults {
    pub(crate) min_latency: Duration,
    pub(crate) max_latency: Duration,
    pub(crate) conflicts: f64,
    pub(crate) throttling: f64,
    pub(crate) server_errors: f64,
    pub(crate) stale_reads: f64,
    pub(crate) stale_window: u64,
    pub(crate) watch_delays: f64,
    pub(crate) max_watch_delay: Duration,
    pub(crate) watch_drops: f64,
    pub(crate) compaction: Option<Duration>,
    pub(crate) crash_restarts: f64,
    pub(crate) restart_after: Duration,
}

impl Default for Faults {
    fn default() -> Self {
        Self {
            min_latency: Duration::from_millis(1),
            max_latency: Duration::from_millis(10),
            conflicts: 0.0,
            throttling: 0.0,
            server_errors: 0.0,
            stale_reads: 0.0,
            stale_window: 30,
            watch_delays: 0.0,
            max_watch_delay: Duration::from_secs(2),
            watch_drops: 0.0,
            compaction: None,
            crash_restarts: 0.0,
            restart_after: Duration::from_secs(1),
        }
    }
}

fn clamp(rate: f64) -> f64 {
    if rate.is_nan() {
        0.0
    } else {
        rate.clamp(0.0, 1.0)
    }
}

impl Faults {
    /// No latency and no injected errors.
    pub fn none() -> Self {
        Self {
            min_latency: Duration::ZERO,
            max_latency: Duration::ZERO,
            ..Self::default()
        }
    }

    /// Each request waits a uniformly drawn virtual time in `min..=max`.
    pub fn latency(mut self, min: Duration, max: Duration) -> Self {
        self.min_latency = min.min(max);
        self.max_latency = max.max(min);
        self
    }

    /// Writes rejected with `409 Conflict` as if another client got there first.
    pub fn conflicts(mut self, rate: f64) -> Self {
        self.conflicts = clamp(rate);
        self
    }

    /// Writes rejected with `429 TooManyRequests`, as under API priority and
    /// fairness throttling.
    pub fn throttling(mut self, rate: f64) -> Self {
        self.throttling = clamp(rate);
        self
    }

    /// Writes rejected with `500 InternalError`.
    pub fn server_errors(mut self, rate: f64) -> Self {
        self.server_errors = clamp(rate);
        self
    }
}

impl Faults {
    /// Reads that allow a cached answer (`resourceVersion=0`, or "not older
    /// than" a version) are served from an older state that really existed,
    /// at most `stale_window` resourceVersions back. Reads without a
    /// resourceVersion are consistent reads and are never stale.
    pub fn stale_reads(mut self, rate: f64) -> Self {
        self.stale_reads = clamp(rate);
        self
    }

    /// How many resourceVersions back a stale read may go. Defaults to 30.
    pub fn stale_window(mut self, versions: u64) -> Self {
        self.stale_window = versions;
        self
    }

    /// Batches of watch events held back by up to `max` of virtual time, order
    /// preserved.
    pub fn watch_delays(mut self, rate: f64, max: Duration) -> Self {
        self.watch_delays = clamp(rate);
        self.max_watch_delay = max;
        self
    }

    /// Watch streams closed before their timeout, per batch of events.
    pub fn watch_drops(mut self, rate: f64) -> Self {
        self.watch_drops = clamp(rate);
        self
    }

    /// Compacts the store's history every `every` of virtual time, keeping one
    /// period. Watches resuming from older versions get `410 Gone`.
    pub fn compaction(mut self, every: Duration) -> Self {
        self.compaction = Some(every);
        self
    }

    /// After each request a controller makes, the chance that its process
    /// dies before it sees the response. It restarts from its factory, with
    /// empty caches, after `restart_after` (one second by default).
    pub fn crash_restarts(mut self, rate: f64) -> Self {
        self.crash_restarts = clamp(rate);
        self
    }

    /// How long a crashed controller stays down.
    pub fn restart_after(mut self, delay: Duration) -> Self {
        self.restart_after = delay;
        self
    }

    pub(crate) fn compaction_period(&self) -> Option<Duration> {
        self.compaction.filter(|every| !every.is_zero())
    }
}

/// An error injected in place of a write that would otherwise have been tried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Injected {
    Conflict,
    Throttled,
    ServerError,
}

/// The fault decisions of one run, drawn from their own seeded stream so that
/// turning faults on does not change any other random choice.
#[derive(Debug)]
pub(crate) struct FaultLayer {
    faults: Faults,
    rng: Mutex<ChaCha8Rng>,
}

/// Separates the fault stream from the cluster's, which uses the bare seed.
const FAULT_STREAM: u64 = 0xFA_17_5E_ED;

impl FaultLayer {
    pub(crate) fn new(faults: Faults, seed: u64) -> Self {
        Self {
            faults,
            rng: Mutex::new(ChaCha8Rng::seed_from_u64(seed ^ FAULT_STREAM)),
        }
    }

    fn chance(&self, rate: f64) -> bool {
        if rate <= 0.0 {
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
    pub(crate) fn stale_version(&self, oldest_allowed: u64, current: u64) -> Option<u64> {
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
    pub(crate) fn watch_delay(&self) -> Option<Duration> {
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
    pub(crate) fn watch_dropped(&self) -> bool {
        self.chance(self.faults.watch_drops)
    }

    /// After a request: whether the controller that made it dies now.
    pub(crate) fn crashed(&self) -> bool {
        self.chance(self.faults.crash_restarts)
    }

    /// Whether a write is rejected instead of being tried, and how.
    pub(crate) fn injected(&self) -> Option<Injected> {
        let f = &self.faults;
        [
            (f.conflicts, Injected::Conflict),
            (f.throttling, Injected::Throttled),
            (f.server_errors, Injected::ServerError),
        ]
        .into_iter()
        .find(|(rate, _)| self.chance(*rate))
        .map(|(_, injected)| injected)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{FaultLayer, Faults, Injected};

    #[test]
    fn rates_are_clamped_and_none_injects_nothing() {
        let faults = Faults::none()
            .conflicts(7.0)
            .throttling(-1.0)
            .server_errors(f64::NAN);
        assert_eq!(
            (faults.conflicts, faults.throttling, faults.server_errors),
            (1.0, 0.0, 0.0)
        );
        let quiet = FaultLayer::new(Faults::none(), 1);
        assert!((0..1000).all(|_| quiet.injected().is_none()));
        assert_eq!(quiet.latency(), Duration::ZERO);
    }

    #[test]
    fn decisions_follow_the_seed_and_the_rates() {
        let faults = Faults::default().conflicts(0.2).server_errors(0.1);
        let draws = |seed| {
            let layer = FaultLayer::new(faults.clone(), seed);
            (0..2000).map(|_| layer.injected()).collect::<Vec<_>>()
        };
        assert_eq!(draws(3), draws(3));
        assert_ne!(draws(3), draws(4));
        let seen = draws(3);
        let conflicts = seen
            .iter()
            .filter(|d| **d == Some(Injected::Conflict))
            .count();
        let errors = seen
            .iter()
            .filter(|d| **d == Some(Injected::ServerError))
            .count();
        assert!((300..500).contains(&conflicts), "{conflicts}");
        assert!((100..260).contains(&errors), "{errors}");
        assert!(!seen.contains(&Some(Injected::Throttled)));
    }

    #[test]
    fn latency_stays_in_range() {
        let layer = FaultLayer::new(
            Faults::default().latency(Duration::from_millis(5), Duration::from_millis(9)),
            2,
        );
        for _ in 0..500 {
            let wait = layer.latency();
            assert!(wait >= Duration::from_millis(5) && wait <= Duration::from_millis(9));
        }
    }
}
