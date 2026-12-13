//! An example operator that runs each `Backup` as a Job and registers it with an
//! external scheduling service. It is the subject kube-dst is demonstrated on.
//!
//! It contains two deliberate bugs of the kind that ordinary tests never reach,
//! each marked where it lives: a duplicate Job under a stale read or a restart,
//! and a registration leaked by a crash during deletion.

mod controller;
mod crd;
mod jobs;
mod scheduler;

pub use controller::{Error, FINALIZER, run};
pub use crd::{Backup, BackupPhase, BackupSpec, BackupStatus};
pub use jobs::{BACKUP_LABEL, owned_by};
pub use scheduler::{FakeScheduler, Scheduler, SchedulerError};
