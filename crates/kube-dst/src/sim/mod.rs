//! The entry point: describe a world, then run it from a seed.

mod builder;
mod report;
mod run;
mod shrink;
mod supervisor;
mod sweep;

pub use report::{Failure, Replay, Report};
pub(crate) use supervisor::CrashSwitch;

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;

use crate::actors::Actor;
use crate::api::Registry;
use crate::external::ExternalService;
use crate::faults::Faults;
use crate::invariants::Check;

pub(crate) type Factory = Arc<dyn Fn(kube::Client) -> BoxFuture<'static, ()> + Send + Sync>;

/// Deterministic simulation of controllers against a simulated API server.
#[derive(Debug, Clone, Copy)]
pub struct Sim;

impl Sim {
    /// Starts describing a simulated world.
    pub fn builder() -> SimBuilder {
        SimBuilder {
            registry: Registry::new(),
            controllers: Vec::new(),
            actors: Vec::new(),
            always: Vec::new(),
            eventually: Vec::new(),
            externals: Vec::new(),
            quiet_for: Duration::from_secs(5),
            settle_within: Duration::from_secs(120),
            faults: Faults::default(),
            shrink: true,
            seeds: 0..1,
            duration: Duration::from_secs(60),
            namespace: "default".to_owned(),
        }
    }
}

/// A simulated world: the served kinds, the controllers under test, the
/// actors around them, and the invariants that must hold.
#[derive(Clone)]
pub struct SimBuilder {
    pub(crate) registry: Registry,
    pub(crate) controllers: Vec<(String, Factory)>,
    pub(crate) actors: Vec<Arc<dyn Actor>>,
    pub(crate) always: Vec<(String, Check)>,
    pub(crate) eventually: Vec<(String, Check)>,
    pub(crate) externals: Vec<(String, Arc<dyn ExternalService>)>,
    pub(crate) quiet_for: Duration,
    pub(crate) settle_within: Duration,
    pub(crate) faults: Faults,
    pub(crate) shrink: bool,
    pub(crate) seeds: Range<u64>,
    pub(crate) duration: Duration,
    pub(crate) namespace: String,
}

impl std::fmt::Debug for SimBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimBuilder")
            .field("controllers", &self.controllers.len())
            .field("actors", &self.actors.len())
            .field("always", &self.always.len())
            .field("eventually", &self.eventually.len())
            .field("externals", &self.externals.len())
            .field("seeds", &self.seeds)
            .field("duration", &self.duration)
            .finish_non_exhaustive()
    }
}

impl SimBuilder {
    /// Runs the world for each seed and panics with the failure report (seed,
    /// invariant, replay command, saved trace) if an invariant breaks.
    #[expect(clippy::panic, reason = "a test harness reports failure by panicking")]
    pub fn run(&self) -> Report {
        match self.try_run() {
            Ok(report) => report,
            Err(failure) => panic!("{failure}"),
        }
    }

    /// Runs the world for each seed; returns the first failure, or the last
    /// seed's report.
    pub fn try_run(&self) -> Result<Report, Failure> {
        sweep::sweep(self)
    }
}
