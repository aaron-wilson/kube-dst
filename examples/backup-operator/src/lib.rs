//! An example operator that runs each `Backup` as a Job and registers it with an
//! external scheduling service. It is the subject kube-dst is demonstrated on.
//!
//! It was written with two deliberate bugs of the kind ordinary tests never
//! reach: a duplicate Job under a stale read, and a registration leaked by a
//! crash during deletion. Both are fixed; `PlantedBugs` puts them back so the
//! simulator can be shown catching them.

mod controller;
mod crd;
mod jobs;
mod planted;
mod scheduler;

pub use controller::{Error, FINALIZER, run, run_with};
pub use crd::{Backup, BackupPhase, BackupSpec, BackupStatus};
pub use jobs::{BACKUP_LABEL, owned_by};
pub use planted::PlantedBugs;
pub use scheduler::{FakeScheduler, Scheduler, SchedulerError};
