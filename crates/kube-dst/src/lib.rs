//! Deterministic simulation testing for Kubernetes controllers built on kube-rs.
//!
//! A controller under test talks to an in-memory, simulated API server through an
//! ordinary `kube::Client`. The simulator injects faults from a seed, drives
//! scripted actors, and checks invariants against the ground-truth state, so any
//! failure replays exactly from its seed.

#![warn(missing_docs)]

pub mod actors;
pub mod api;
pub mod cluster;
mod config;
mod external;
mod faults;
mod invariants;
pub mod selector;
mod sim;
pub mod store;
mod trace;
mod world;

pub use actors::{Actor, ActorContext};
pub use api::{ApiServer, Registry};
pub use cluster::Cluster;
pub use external::ExternalService;
pub use faults::Faults;
pub use sim::{Failure, Replay, Report, Sim, SimBuilder};
pub use trace::Trace;
pub use world::{World, gvk_of};

/// The real API server the conformance spec should run against, from
/// `KUBE_DST_CONFORMANCE`: `1` for `kubectl proxy`'s default address, or a
/// plain `http://` URL. `Ok(None)` when unset, so those checks skip.
pub fn conformance_target() -> Result<Option<String>, String> {
    config::Config::load().map(|config| config.conformance)
}
