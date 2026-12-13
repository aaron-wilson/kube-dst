//! In-memory ground truth: every object the simulated cluster holds, with the
//! API server's identity and optimistic-concurrency rules.
//!
//! Objects are kept as JSON so any registered kind, built-in or custom, is stored
//! the same way. Keys are ordered, so iteration and listing are deterministic.

mod clock;
mod error;
mod events;
mod history;
mod key;
mod lifecycle;
mod meta;
mod names;
mod patch;
#[cfg(test)]
mod tests;
mod update;
mod validate;

pub use error::StoreError;
pub use events::{EventKind, StoreEvent};
pub use key::{Gvk, ObjectKey};
pub use lifecycle::{DeleteOptions, Propagation};
pub use patch::{Patch, PatchTarget};

use std::collections::{BTreeMap, BTreeSet};

use events::EventLog;
use rand_core::RngCore;
use serde_json::Value;
use update::{Part, copy_status};
use validate::{check_namespace, stamp_type};

/// The result of a list: matching objects plus the resourceVersion they reflect.
#[derive(Debug, Clone, PartialEq)]
pub struct ObjectList {
    /// Matching objects, ordered by namespace then name.
    pub items: Vec<Value>,
    /// The store's resourceVersion at the time of the list.
    pub resource_version: u64,
}

/// The ground-truth object store.
#[derive(Debug, Default)]
pub struct Store {
    objects: BTreeMap<ObjectKey, Value>,
    resource_version: u64,
    events: EventLog,
    /// Kinds whose `status` is written only through the status subresource.
    status_kinds: BTreeSet<Gvk>,
    /// Virtual seconds since the simulation epoch, for timestamps.
    now: u64,
}

impl Store {
    /// An empty store at resourceVersion 0.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the clock used for `creationTimestamp` and `deletionTimestamp`,
    /// in virtual seconds since the simulation epoch.
    pub fn set_clock(&mut self, seconds: u64) {
        self.now = seconds;
    }

    /// The resourceVersion of the most recent mutation.
    pub fn resource_version(&self) -> u64 {
        self.resource_version
    }

    /// Declares that `gvk` has a status subresource: from now on its `status`
    /// changes only through [`Store::replace_status`], and every other write
    /// leaves it alone, as on a real API server.
    pub fn serve_status(&mut self, gvk: &Gvk) {
        self.status_kinds.insert(gvk.clone());
    }

    /// Whether `gvk` was declared to have a status subresource.
    pub fn serves_status(&self, gvk: &Gvk) -> bool {
        self.status_kinds.contains(gvk)
    }

    /// Creates an object, assigning its name (from `generateName` if needed),
    /// `uid`, and `resourceVersion`. `namespace` is `None` for cluster-scoped kinds.
    pub fn create(
        &mut self,
        gvk: &Gvk,
        namespace: Option<&str>,
        mut obj: Value,
        rng: &mut impl RngCore,
    ) -> Result<Value, StoreError> {
        stamp_type(&mut obj, gvk)?;
        if meta::get(&obj, "resourceVersion").is_some() {
            return Err(StoreError::Invalid(
                "resourceVersion must not be set on create".into(),
            ));
        }
        check_namespace(&obj, namespace)?;
        if self.serves_status(gvk) {
            copy_status(&Value::Null, &mut obj);
        }
        let key = names::choose_key(&self.objects, gvk, namespace, &obj, rng)?;
        meta::set(&mut obj, "name", &key.name)?;
        meta::set_or_remove(&mut obj, "namespace", namespace)?;
        meta::set(&mut obj, "uid", &names::uid(rng))?;
        meta::set(&mut obj, "creationTimestamp", &clock::rfc3339(self.now))?;
        meta::set_or_remove(&mut obj, "deletionTimestamp", None)?;
        meta::metadata_mut(&mut obj)?.insert("generation".into(), Value::from(1));
        Ok(self.commit(EventKind::Added, key, obj))
    }

    /// Returns the stored object.
    pub fn get(&self, key: &ObjectKey) -> Result<&Value, StoreError> {
        self.objects
            .get(key)
            .ok_or_else(|| StoreError::NotFound(Box::new(key.clone())))
    }

    /// Lists objects of one kind; `namespace: None` lists across all namespaces.
    pub fn list(&self, gvk: &Gvk, namespace: Option<&str>) -> ObjectList {
        let items = self
            .objects
            .iter()
            .filter(|(k, _)| {
                &k.gvk == gvk && (namespace.is_none() || k.namespace.as_deref() == namespace)
            })
            .map(|(_, v)| v.clone())
            .collect();
        ObjectList {
            items,
            resource_version: self.resource_version,
        }
    }

    /// Replaces an existing object. A `resourceVersion` in the body is a
    /// precondition; without one the replace is unconditional. Replacing an
    /// object with an identical one changes nothing, including its version.
    /// For a kind with a status subresource the body's `status` is ignored.
    pub fn replace(&mut self, key: &ObjectKey, obj: Value) -> Result<Value, StoreError> {
        self.update(key, obj, Part::Main)
    }

    /// Replaces only the `status` of an existing object, taking it from `obj`
    /// and ignoring every other field apart from the preconditions.
    pub fn replace_status(&mut self, key: &ObjectKey, obj: Value) -> Result<Value, StoreError> {
        self.update(key, obj, Part::Status)
    }

    /// Changes after `resource_version` to objects of `gvk`, oldest first.
    pub fn events_since<'a>(
        &'a self,
        resource_version: u64,
        gvk: &'a Gvk,
        namespace: Option<&'a str>,
    ) -> impl Iterator<Item = &'a StoreEvent> + 'a {
        self.events.since(resource_version, gvk, namespace)
    }

    /// Every change after `resource_version`, of any kind, oldest first.
    pub fn changes_since(&self, resource_version: u64) -> &[StoreEvent] {
        self.events.all_since(resource_version)
    }

    fn commit(&mut self, kind: EventKind, key: ObjectKey, obj: Value) -> Value {
        let previous = self.objects.get(&key).cloned();
        let obj = self.record(kind, key.clone(), obj, previous);
        self.objects.insert(key, obj.clone());
        obj
    }

    /// Assigns the next resourceVersion to `obj` and logs the change.
    fn record(
        &mut self,
        kind: EventKind,
        key: ObjectKey,
        mut obj: Value,
        previous: Option<Value>,
    ) -> Value {
        self.resource_version += 1;
        if let Ok(md) = meta::metadata_mut(&mut obj) {
            md.insert(
                "resourceVersion".into(),
                Value::String(self.resource_version.to_string()),
            );
        }
        self.events.push(StoreEvent {
            resource_version: self.resource_version,
            kind,
            key,
            object: obj.clone(),
            previous,
        });
        obj
    }
}
