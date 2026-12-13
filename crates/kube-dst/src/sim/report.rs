use std::fmt;
use std::time::Duration;

use crate::cluster::Cluster;
use crate::world::World;

/// A run in which every invariant held.
#[derive(Debug, Clone)]
pub struct Report {
    /// The seed the run used.
    pub seed: u64,
    /// Every request, store change and actor event, as JSON lines.
    pub trace: Vec<String>,
    pub(crate) cluster: Cluster,
}

impl Report {
    /// Looks at the cluster as the run left it.
    pub fn inspect<R>(&self, f: impl FnOnce(&World<'_>) -> R) -> R {
        self.cluster.read(|store| f(&World::new(store)))
    }
}

/// A run in which an invariant failed, with what is needed to replay it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// The seed that reproduces the failure.
    pub seed: u64,
    /// The invariant's name, as given to the builder.
    pub invariant: String,
    /// The store's resourceVersion right after the change that broke it.
    pub step: u64,
    /// Virtual time of the violation since the run started.
    pub at: Duration,
    /// Everything that happened up to the end of the run, as JSON lines.
    pub trace: Vec<String>,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "FAIL seed={:#x}: \"{}\" violated at step {} (virtual t={:.1}s)",
            self.seed,
            self.invariant,
            self.step,
            self.at.as_secs_f64()
        )
    }
}
