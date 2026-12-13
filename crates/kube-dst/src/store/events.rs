//! The ordered log of every committed change, which watches replay from.

use serde_json::Value;

use super::{Gvk, ObjectKey};

/// What a committed change did to an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    /// The object was created.
    Added,
    /// The object was replaced with different content.
    Modified,
    /// The object was removed.
    Deleted,
}

impl EventKind {
    /// The watch wire name: `ADDED`, `MODIFIED`, or `DELETED`.
    pub fn wire_name(self) -> &'static str {
        match self {
            Self::Added => "ADDED",
            Self::Modified => "MODIFIED",
            Self::Deleted => "DELETED",
        }
    }
}

/// One committed change, with the object as it stood right after it.
#[derive(Debug, Clone, PartialEq)]
pub struct StoreEvent {
    /// The resourceVersion this change produced.
    pub resource_version: u64,
    /// What happened.
    pub kind: EventKind,
    /// Which object it happened to.
    pub key: ObjectKey,
    /// The object after the change; for deletions, its final state.
    pub object: Value,
    /// The object before the change; `None` for creations.
    pub previous: Option<Value>,
}

/// Append-only, ordered by strictly increasing resourceVersion.
#[derive(Debug, Default)]
pub(crate) struct EventLog {
    events: Vec<StoreEvent>,
    /// Every event at or below this version has been dropped.
    compacted_through: u64,
}

impl EventLog {
    pub(crate) fn compacted_through(&self) -> u64 {
        self.compacted_through
    }

    /// Drops every event at or below `resource_version`.
    pub(crate) fn compact(&mut self, resource_version: u64) {
        if resource_version <= self.compacted_through {
            return;
        }
        let keep = self
            .events
            .partition_point(|e| e.resource_version <= resource_version);
        self.events.drain(..keep);
        self.compacted_through = resource_version;
    }

    pub(crate) fn push(&mut self, event: StoreEvent) {
        self.events.push(event);
    }

    /// Every change after `resource_version`, of any kind.
    pub(crate) fn all_since(&self, resource_version: u64) -> &[StoreEvent] {
        let start = self
            .events
            .partition_point(|e| e.resource_version <= resource_version);
        &self.events[start..]
    }

    /// Changes after `resource_version` to objects of `gvk`, optionally in one namespace.
    pub(crate) fn since<'a>(
        &'a self,
        resource_version: u64,
        gvk: &'a Gvk,
        namespace: Option<&'a str>,
    ) -> impl Iterator<Item = &'a StoreEvent> + 'a {
        let start = self
            .events
            .partition_point(|e| e.resource_version <= resource_version);
        self.events[start..].iter().filter(move |e| {
            &e.key.gvk == gvk && (namespace.is_none() || e.key.namespace.as_deref() == namespace)
        })
    }
}
