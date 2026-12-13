//! Services outside the cluster that a controller talks to, made visible to
//! invariants.

use std::sync::Arc;

use serde_json::Value;

/// The fake of an external service a controller depends on, such as a SaaS
/// scheduler or a cloud API. The controller under test calls the fake through
/// its own client code; the simulator only needs to see the fake's state, so
/// invariants can judge it next to the cluster's.
pub trait ExternalService: Send + Sync + 'static {
    /// The service's state as JSON, for invariants.
    fn state(&self) -> Value;
    /// Forgets everything. Called at the start of every run, so one fake can
    /// serve many seeds.
    fn reset(&self);
}

/// The registered external services, by name.
pub(crate) type Externals = Arc<Vec<(String, Arc<dyn ExternalService>)>>;
