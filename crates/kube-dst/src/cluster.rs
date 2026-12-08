//! The shared, seeded state of one simulated cluster.

use std::sync::{Arc, Mutex, PoisonError};

use rand_chacha::ChaCha8Rng;
use rand_core::SeedableRng;

use crate::store::Store;

/// A handle to one simulated cluster: the ground-truth store and the seeded RNG
/// every server-side random choice draws from. Cheap to clone; clones share state.
#[derive(Debug, Clone)]
pub struct Cluster {
    inner: Arc<Mutex<State>>,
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
            inner: Arc::new(Mutex::new(State {
                store: Store::new(),
                rng: ChaCha8Rng::seed_from_u64(seed),
            })),
        }
    }

    /// Runs `f` with exclusive access to the store and the RNG.
    pub fn with<R>(&self, f: impl FnOnce(&mut Store, &mut ChaCha8Rng) -> R) -> R {
        // A panic while holding the lock can only come from a bug in a closure;
        // the store itself is never left half-written, so recover the guard.
        let mut state = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let State { store, rng } = &mut *state;
        f(store, rng)
    }

    /// Runs `f` with read access to the store.
    pub fn read<R>(&self, f: impl FnOnce(&Store) -> R) -> R {
        self.with(|store, _| f(store))
    }
}
