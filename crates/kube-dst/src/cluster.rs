//! The shared, seeded state of one simulated cluster.

use std::sync::{Arc, Mutex, PoisonError};

use rand_chacha::ChaCha8Rng;
use rand_core::SeedableRng;
use tokio::sync::watch;

use crate::store::Store;

/// A handle to one simulated cluster: the ground-truth store and the seeded RNG
/// every server-side random choice draws from. Cheap to clone; clones share state.
#[derive(Debug, Clone)]
pub struct Cluster {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    state: Mutex<State>,
    /// Publishes the store's resourceVersion after every change, waking watches.
    changes: watch::Sender<u64>,
}

#[derive(Debug)]
struct State {
    store: Store,
    rng: ChaCha8Rng,
}

impl Cluster {
    /// An empty cluster whose random choices are determined by `seed`.
    pub fn new(seed: u64) -> Self {
        Self {
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    store: Store::new(),
                    rng: ChaCha8Rng::seed_from_u64(seed),
                }),
                changes: watch::Sender::new(0),
            }),
        }
    }

    /// Runs `f` with exclusive access to the store and the RNG, then wakes
    /// watchers if the store changed.
    pub fn with<R>(&self, f: impl FnOnce(&mut Store, &mut ChaCha8Rng) -> R) -> R {
        // A panic while holding the lock can only come from a bug in a closure;
        // the store itself is never left half-written, so recover the guard.
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let State { store, rng } = &mut *state;
        let result = f(store, rng);
        let version = store.resource_version();
        drop(state);
        self.shared.changes.send_if_modified(|seen| {
            let changed = *seen != version;
            *seen = version;
            changed
        });
        result
    }

    /// Runs `f` with read access to the store.
    pub fn read<R>(&self, f: impl FnOnce(&Store) -> R) -> R {
        self.with(|store, _| f(store))
    }

    /// A receiver that is marked changed whenever the store's version advances.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.shared.changes.subscribe()
    }
}
