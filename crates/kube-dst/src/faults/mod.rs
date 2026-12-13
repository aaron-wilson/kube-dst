//! What can go wrong between a controller and the API server, and how often.

mod layer;
#[cfg(test)]
mod tests;

pub(crate) use layer::{Decision, FaultLayer, Injected};

use std::time::Duration;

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

pub(crate) fn clamp(rate: f64) -> f64 {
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
