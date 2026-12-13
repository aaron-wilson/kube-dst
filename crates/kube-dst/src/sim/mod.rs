//! The entry point: describe a world, then run it from a seed.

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
use kube::core::{CustomResourceExt, Resource};

use crate::actors::Actor;
use crate::api::{Registry, ScopeKind};
use crate::external::ExternalService;
use crate::faults::Faults;
use crate::invariants::Check;
use crate::world::World;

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
    /// Serves custom resource `K`, with a status subresource if its CRD has one.
    pub fn crd<K>(mut self) -> Self
    where
        K: Resource<DynamicType = ()> + CustomResourceExt,
        K::Scope: ScopeKind,
    {
        self.registry.register_crd::<K>();
        self
    }

    /// Serves built-in kind `K`, without a status subresource.
    pub fn resource<K>(mut self) -> Self
    where
        K: Resource<DynamicType = ()>,
        K::Scope: ScopeKind,
    {
        self.registry.register::<K>();
        self
    }

    /// Serves built-in kind `K` with its status subresource, like `Job`.
    pub fn resource_with_status<K>(mut self) -> Self
    where
        K: Resource<DynamicType = ()>,
        K::Scope: ScopeKind,
    {
        self.registry.register_with_status::<K>();
        self
    }

    /// Runs a controller: `factory` gets a client of the simulated API server
    /// and returns the controller's main future, exactly as it would run in
    /// production. It is called again for every run.
    pub fn controller<F, Fut>(mut self, name: &str, factory: F) -> Self
    where
        F: Fn(kube::Client) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let factory: Factory = Arc::new(move |client| Box::pin(factory(client)));
        self.controllers.push((name.to_owned(), factory));
        self
    }

    /// Adds an actor.
    pub fn actor(mut self, actor: impl Actor) -> Self {
        self.actors.push(Arc::new(actor));
        self
    }

    /// An invariant that must hold after every change to ground truth.
    pub fn always(
        mut self,
        name: &str,
        check: impl Fn(&World<'_>) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.always.push((name.to_owned(), Arc::new(check)));
        self
    }

    /// What goes wrong between controllers and the API server. Defaults to a
    /// little latency and nothing else. Actors are never affected.
    pub fn faults(mut self, faults: Faults) -> Self {
        self.faults = faults;
        self
    }

    /// An invariant that must hold once the world has settled: after the faulty
    /// phase, with faults off, when nothing has happened for a while.
    pub fn eventually(
        mut self,
        name: &str,
        check: impl Fn(&World<'_>) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.eventually.push((name.to_owned(), Arc::new(check)));
        self
    }

    /// Makes an external service's state visible to invariants as
    /// `World::external(name)`. It is reset at the start of every run.
    pub fn external(mut self, name: &str, service: Arc<dyn ExternalService>) -> Self {
        self.externals.push((name.to_owned(), service));
        self
    }

    /// How long nothing may happen before the world counts as settled, and the
    /// most virtual time the calm phase may take. Defaults: 5 s and 120 s.
    pub fn settle(mut self, quiet_for: Duration, within: Duration) -> Self {
        self.quiet_for = quiet_for;
        self.settle_within = within;
        self
    }

    /// Whether a failure is shrunk to the fewest faults that still cause it,
    /// at the cost of up to a few hundred extra runs. Defaults to on.
    pub fn shrink(mut self, shrink: bool) -> Self {
        self.shrink = shrink;
        self
    }

    /// The seed that decides every random choice. Defaults to 0.
    pub fn seed(mut self, seed: u64) -> Self {
        self.seeds = seed..seed.saturating_add(1);
        self
    }

    /// Runs every seed in `seeds`, stopping at the first failure. Setting
    /// `KUBE_DST_SEED` overrides this and runs that one seed, which is how a
    /// failure is replayed.
    pub fn seeds(mut self, seeds: Range<u64>) -> Self {
        self.seeds = seeds;
        self
    }

    /// How long the faulty phase of a run lasts, in virtual time. Defaults to
    /// 60 seconds. The calm phase follows it.
    pub fn run_for(mut self, duration: Duration) -> Self {
        self.duration = duration;
        self
    }

    /// The default namespace of controller clients. Defaults to `default`.
    pub fn namespace(mut self, namespace: &str) -> Self {
        self.namespace = namespace.to_owned();
        self
    }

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
