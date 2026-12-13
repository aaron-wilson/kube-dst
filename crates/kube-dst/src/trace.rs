//! The run's trace: one JSON line per request, store change and actor event,
//! stamped with virtual time.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::{Value, json};
use tokio::time::Instant;

use crate::cluster::StoreObserver;
use crate::store::Store;

/// A shared, append-only list of JSON lines. Cheap to clone.
#[derive(Debug, Clone)]
pub struct Trace {
    start: Instant,
    lines: Arc<Mutex<Vec<String>>>,
    /// Virtual milliseconds of the latest line: the last time anything happened.
    last: Arc<AtomicU64>,
}

impl Trace {
    /// An empty trace whose clock starts now (virtual time inside a simulation).
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            lines: Arc::new(Mutex::new(Vec::new())),
            last: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Records one line; `fields` must be a JSON object.
    pub fn record(&self, mut fields: Value) {
        let t_ms = u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX);
        if let Some(map) = fields.as_object_mut() {
            map.insert("t_ms".to_owned(), t_ms.into());
        }
        self.last.store(t_ms, Ordering::Release);
        self.lock().push(fields.to_string());
    }

    /// Every line so far.
    pub fn lines(&self) -> Vec<String> {
        self.lock().clone()
    }

    /// Milliseconds of virtual time since the trace started.
    pub fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Virtual milliseconds since anything was last recorded.
    pub fn idle_ms(&self) -> u64 {
        self.elapsed_ms()
            .saturating_sub(self.last.load(Ordering::Acquire))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        self.lines.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Default for Trace {
    fn default() -> Self {
        Self::new()
    }
}

impl StoreObserver for Trace {
    fn changed(&self, store: &Store, previous_version: u64) {
        for event in store.changes_since(previous_version) {
            self.record(json!({
                "rv": event.resource_version,
                "change": event.kind.wire_name(),
                "object": event.key.to_string(),
            }));
        }
    }
}
