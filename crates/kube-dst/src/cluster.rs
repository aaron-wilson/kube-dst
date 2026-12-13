//! The shared, seeded state of one simulated cluster.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rand_chacha::ChaCha8Rng;
use rand_core::SeedableRng;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::store::Store;

/// Something that wants to see every committed change to the store, in order,
/// while the store is still locked: the trace and the invariant checker.
pub trait StoreObserver: Send + Sync {
    /// Called after each call that changed the store, with the version it had
    /// before. Must not call back into the cluster.
    fn changed(&self, store: &Store, previous_version: u64);
}

/// A handle to one simulated cluster: the ground-truth store and the seeded RNG
/// every server-side random choice draws from. Cheap to clone; clones share state.
#[derive(Clone)]
pub struct Cluster {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster").finish_non_exhaustive()
    }
}

struct Shared {
    state: Mutex<State>,
    /// Wakes watches after every change. Not a tokio `watch` channel: that
    /// spreads waiters over shards picked by a thread-local random number, so
    /// wake-up order would differ between runs of one seed.
    changes: Notify,
    observers: Mutex<Vec<Arc<dyn StoreObserver>>>,
    /// When the cluster was created; timestamps count virtual time from here.
    born: Instant,
}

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
                changes: Notify::new(),
                observers: Mutex::new(Vec::new()),
                born: Instant::now(),
            }),
        }
    }

    /// Registers `observer` for every later change.
    pub fn observe(&self, observer: Arc<dyn StoreObserver>) {
        lock(&self.shared.observers).push(observer);
    }

    /// Runs `f` with exclusive access to the store and the RNG. If the store
    /// changed, observers see the change before anyone else can, and watches
    /// are woken.
    pub fn with<R>(&self, f: impl FnOnce(&mut Store, &mut ChaCha8Rng) -> R) -> R {
        let mut state = lock(&self.shared.state);
        let State { store, rng } = &mut *state;
        store.set_clock(self.shared.born.elapsed().as_secs());
        let before = store.resource_version();
        let result = f(store, rng);
        let changed = store.resource_version() != before;
        if changed {
            let observers = lock(&self.shared.observers).clone();
            for observer in observers {
                observer.changed(store, before);
            }
        }
        drop(state);
        if changed {
            self.shared.changes.notify_waiters();
        }
        result
    }

    /// Runs `f` with read access to the store.
    pub fn read<R>(&self, f: impl FnOnce(&Store) -> R) -> R {
        self.with(|store, _| f(store))
    }

    /// Fires after every change to the store. Create and enable the
    /// `Notified` future before reading the store, so a change landing in
    /// between still wakes it.
    pub fn changes(&self) -> &Notify {
        &self.shared.changes
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic while holding a lock can only come from a bug in a closure; the
    // store is never left half-written, so recover the guard.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
