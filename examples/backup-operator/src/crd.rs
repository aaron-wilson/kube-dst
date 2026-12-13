//! The `Backup` custom resource.

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// What the user asks for: a backup that runs on a schedule.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
#[kube(
    group = "backup.example.com",
    version = "v1",
    kind = "Backup",
    namespaced,
    status = "BackupStatus"
)]
pub struct BackupSpec {
    /// Cron expression handed to the external scheduler.
    pub schedule: String,
}

/// What the operator has observed.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, JsonSchema)]
pub struct BackupStatus {
    /// Where the current run stands; absent until the operator has seen the Backup.
    pub phase: Option<BackupPhase>,
}

/// Progress of a Backup's run.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub enum BackupPhase {
    /// The Job exists and has not finished.
    Running,
    /// The Job succeeded.
    Done,
}
