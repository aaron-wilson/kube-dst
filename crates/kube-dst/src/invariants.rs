//! Invariants checked against ground truth after every store change.

use std::sync::{Arc, Mutex, PoisonError};

use serde_json::json;
use tokio::sync::Notify;

use crate::cluster::StoreObserver;
use crate::external::Externals;
use crate::store::Store;
use crate::trace::Trace;
use crate::world::World;

/// A named predicate over ground truth.
pub(crate) type Check = Arc<dyn Fn(&World<'_>) -> bool + Send + Sync>;

/// The first invariant that failed, and when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Broken {
    pub name: String,
    /// The store's resourceVersion right after the change that broke it.
    pub step: u64,
    pub t_ms: u64,
}

/// Runs every `always` invariant after each change and remembers the first
/// failure. Checks run while the store is locked, so they see exactly the
/// state the change produced and nothing later.
pub(crate) struct Checker {
    always: Vec<(String, Check)>,
    externals: Externals,
    trace: Trace,
    broken: Mutex<Option<Broken>>,
    alarm: Notify,
}

impl Checker {
    pub(crate) fn new(always: Vec<(String, Check)>, externals: Externals, trace: Trace) -> Self {
        Self {
            always,
            externals,
            trace,
            broken: Mutex::new(None),
            alarm: Notify::new(),
        }
    }

    pub(crate) fn broken(&self) -> Option<Broken> {
        self.lock().clone()
    }

    /// Resolves once an invariant has failed.
    pub(crate) async fn tripped(&self) {
        loop {
            let alarm = self.alarm.notified();
            if self.broken().is_some() {
                return;
            }
            alarm.await;
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Broken>> {
        self.broken.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl StoreObserver for Checker {
    fn changed(&self, store: &Store, _previous_version: u64) {
        if self.broken().is_some() {
            return;
        }
        let world = World::with_externals(store, &self.externals);
        let Some((name, _)) = self.always.iter().find(|(_, check)| !check(&world)) else {
            return;
        };
        self.record(name, store);
    }
}

impl Checker {
    /// Judges `eventually` invariants once the world has settled; the first
    /// that fails is recorded like a broken `always` invariant.
    pub(crate) fn settle(&self, eventually: &[(String, Check)], store: &Store) {
        if self.broken().is_some() {
            return;
        }
        let world = World::with_externals(store, &self.externals);
        if let Some((name, _)) = eventually.iter().find(|(_, check)| !check(&world)) {
            self.record(name, store);
        }
    }

    fn record(&self, name: &str, store: &Store) {
        let broken = Broken {
            name: name.to_owned(),
            step: store.resource_version(),
            t_ms: self.trace.elapsed_ms(),
        };
        self.trace
            .record(json!({ "violated": broken.name, "step": broken.step }));
        *self.lock() = Some(broken);
        self.alarm.notify_waiters();
    }
}
