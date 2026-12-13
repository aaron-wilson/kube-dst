//! The external scheduling service the operator registers Backups with.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use futures::future::BoxFuture;

/// The scheduling service could not be reached or refused the request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("scheduler error: {0}")]
pub struct SchedulerError(pub String);

/// A service outside the cluster that triggers Backups on their schedule. Both
/// calls are idempotent, so a reconcile may repeat them freely.
pub trait Scheduler: Send + Sync + 'static {
    /// Registers `backup` (as `namespace/name`) to run on `schedule`.
    fn register<'a>(
        &'a self,
        backup: &'a str,
        schedule: &'a str,
    ) -> BoxFuture<'a, Result<(), SchedulerError>>;

    /// Removes the registration for `backup`, if any.
    fn unregister<'a>(&'a self, backup: &'a str) -> BoxFuture<'a, Result<(), SchedulerError>>;
}

/// An in-memory scheduler whose registrations a test can inspect.
#[derive(Debug, Default)]
pub struct FakeScheduler {
    registrations: Mutex<BTreeMap<String, String>>,
}

impl FakeScheduler {
    /// Every current registration: `namespace/name` to schedule.
    pub fn registrations(&self) -> BTreeMap<String, String> {
        self.lock().clone()
    }

    /// Forgets every registration.
    pub fn clear(&self) {
        self.lock().clear();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, String>> {
        // The map is only ever inserted into or removed from, so a poisoned
        // lock still guards a consistent map.
        self.registrations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// The round trip to the real service, which a fake must not skip: a call that
/// completes without ever yielding hides every crash that could land during it.
async fn remote_call() {
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
}

impl Scheduler for FakeScheduler {
    fn register<'a>(
        &'a self,
        backup: &'a str,
        schedule: &'a str,
    ) -> BoxFuture<'a, Result<(), SchedulerError>> {
        Box::pin(async move {
            remote_call().await;
            self.lock().insert(backup.to_owned(), schedule.to_owned());
            Ok(())
        })
    }

    fn unregister<'a>(&'a self, backup: &'a str) -> BoxFuture<'a, Result<(), SchedulerError>> {
        Box::pin(async move {
            remote_call().await;
            self.lock().remove(backup);
            Ok(())
        })
    }
}
