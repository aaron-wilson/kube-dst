//! In-memory ground truth: every object the simulated cluster holds, with the
//! API server's identity and optimistic-concurrency rules.
//!
//! Objects are kept as JSON so any registered kind, built-in or custom, is stored
//! the same way. Keys are ordered, so iteration and listing are deterministic.

mod error;
mod events;
mod key;
mod meta;
mod names;
#[cfg(test)]
mod tests;
mod validate;

pub use error::StoreError;
pub use events::{EventKind, StoreEvent};
pub use key::{Gvk, ObjectKey};

use std::collections::BTreeMap;

use events::EventLog;
use rand_core::RngCore;
use serde_json::Value;
use validate::{check_namespace, stamp_type};

/// Retries for a unique `generateName` before reporting `AlreadyExists`; recent
/// API servers also retry collisions rather than failing on the first one.
const GENERATE_NAME_ATTEMPTS: usize = 8;

/// Fields the server owns: kept from the stored object on every replace.
const SERVER_OWNED_FIELDS: [&str; 2] = ["uid", "creationTimestamp"];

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
}

impl Store {
    /// An empty store at resourceVersion 0.
    pub fn new() -> Self {
        Self::default()
    }

    /// The resourceVersion of the most recent mutation.
    pub fn resource_version(&self) -> u64 {
        self.resource_version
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
        let key = self.choose_key(gvk, namespace, &obj, rng)?;
        meta::set(&mut obj, "name", &key.name)?;
        meta::set_or_remove(&mut obj, "namespace", namespace)?;
        meta::set(&mut obj, "uid", &names::uid(rng))?;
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
    pub fn replace(&mut self, key: &ObjectKey, mut obj: Value) -> Result<Value, StoreError> {
        stamp_type(&mut obj, &key.gvk)?;
        let existing = self.get(key)?.clone();
        if meta::get(&obj, "name").is_some_and(|n| n != key.name) {
            return Err(StoreError::BadRequest(format!(
                "the name of the object does not match the name on the URL ({})",
                key.name
            )));
        }
        check_namespace(&obj, key.namespace.as_deref())?;
        let current_rv = stored_version(&existing);
        if meta::resource_version(&obj)?.is_some_and(|rv| rv != current_rv) {
            return Err(conflict(
                key,
                "the object has been modified; please apply your changes to the latest version and try again",
            ));
        }
        if let (Some(sent), Some(stored)) = (meta::get(&obj, "uid"), meta::get(&existing, "uid"))
            && sent != stored
        {
            return Err(conflict(key, "Precondition failed: UID mismatch"));
        }
        for field in SERVER_OWNED_FIELDS {
            meta::set_or_remove(&mut obj, field, meta::get(&existing, field))?;
        }
        meta::set(&mut obj, "name", &key.name)?;
        meta::set_or_remove(&mut obj, "namespace", key.namespace.as_deref())?;
        meta::set(&mut obj, "resourceVersion", &current_rv.to_string())?;
        if obj == existing {
            return Ok(existing);
        }
        Ok(self.commit(EventKind::Modified, key.clone(), obj))
    }

    /// Deletes an object, returning its final state stamped with the
    /// resourceVersion of the deletion.
    pub fn delete(&mut self, key: &ObjectKey) -> Result<Value, StoreError> {
        let obj = self
            .objects
            .remove(key)
            .ok_or_else(|| StoreError::NotFound(Box::new(key.clone())))?;
        Ok(self.record(EventKind::Deleted, key.clone(), obj))
    }

    fn choose_key(
        &self,
        gvk: &Gvk,
        namespace: Option<&str>,
        obj: &Value,
        rng: &mut impl RngCore,
    ) -> Result<ObjectKey, StoreError> {
        if let Some(name) = meta::get(obj, "name") {
            let key = ObjectKey::new(gvk, namespace, name);
            if self.objects.contains_key(&key) {
                return Err(StoreError::AlreadyExists(Box::new(key)));
            }
            return Ok(key);
        }
        let prefix = meta::get(obj, "generateName")
            .ok_or_else(|| StoreError::Invalid("name or generateName is required".into()))?;
        let mut last = None;
        for _ in 0..GENERATE_NAME_ATTEMPTS {
            let name = format!("{prefix}{}", names::generate_suffix(rng));
            let key = ObjectKey::new(gvk, namespace, &name);
            if !self.objects.contains_key(&key) {
                return Ok(key);
            }
            last = Some(key);
        }
        Err(StoreError::AlreadyExists(Box::new(
            last.unwrap_or_else(|| ObjectKey::new(gvk, namespace, prefix)),
        )))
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

    fn commit(&mut self, kind: EventKind, key: ObjectKey, obj: Value) -> Value {
        let obj = self.record(kind, key.clone(), obj);
        self.objects.insert(key, obj.clone());
        obj
    }

    /// Assigns the next resourceVersion to `obj` and logs the change.
    fn record(&mut self, kind: EventKind, key: ObjectKey, mut obj: Value) -> Value {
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
        });
        obj
    }
}

fn stored_version(obj: &Value) -> u64 {
    meta::resource_version(obj).ok().flatten().unwrap_or(0)
}

fn conflict(key: &ObjectKey, reason: &str) -> StoreError {
    StoreError::Conflict {
        key: Box::new(key.clone()),
        reason: reason.to_owned(),
    }
}
