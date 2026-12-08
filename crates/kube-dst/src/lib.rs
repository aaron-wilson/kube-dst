//! Deterministic simulation testing for Kubernetes controllers built on kube-rs.
//!
//! A controller under test talks to an in-memory, simulated API server through an
//! ordinary `kube::Client`. The simulator injects faults from a seed, drives
//! scripted actors, and checks invariants against the ground-truth state, so any
//! failure replays exactly from its seed.

#![warn(missing_docs)]

pub mod api;
pub mod cluster;
pub mod store;

pub use api::{ApiServer, Registry};
pub use cluster::Cluster;
