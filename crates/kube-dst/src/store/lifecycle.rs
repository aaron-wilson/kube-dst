//! Deletion: preconditions, finalizers, and garbage collection of dependents.

use serde_json::Value;

use super::clock::rfc3339;
use super::{EventKind, ObjectKey, Store, StoreError, meta};

/// What should happen to the objects a deleted object owns.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Propagation {
    /// Delete the owner now and its dependents right after it.
    #[default]
    Background,
    /// Delete the dependents first, then the owner.
    Foreground,
    /// Keep the dependents, removing their reference to the owner.
    Orphan,
}

/// The parts of a `DeleteOptions` body the store honors.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteOptions {
    /// Delete only if the object still has this uid.
    pub uid: Option<String>,
    /// Delete only if the object is still at this resourceVersion.
    pub resource_version: Option<String>,
    /// What happens to dependents.
    pub propagation: Propagation,
}

pub(super) fn finalizers(obj: &Value) -> Vec<&str> {
    obj["metadata"]["finalizers"]
        .as_array()
        .map(|list| list.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

pub(super) fn terminating(obj: &Value) -> bool {
    meta::get(obj, "deletionTimestamp").is_some()
}

fn uid_of(obj: &Value) -> Option<String> {
    meta::get(obj, "uid").map(str::to_owned)
}

fn owner_uids(obj: &Value) -> Vec<&str> {
    obj["metadata"]["ownerReferences"]
        .as_array()
        .map(|refs| refs.iter().filter_map(|r| r["uid"].as_str()).collect())
        .unwrap_or_default()
}

impl Store {
    /// Deletes an object with default options (background propagation).
    pub fn delete(&mut self, key: &ObjectKey) -> Result<Value, StoreError> {
        self.delete_with(key, &DeleteOptions::default())
    }

    /// Deletes an object. One with finalizers is only marked: it gets a
    /// `deletionTimestamp` and stays until its last finalizer is removed.
    /// Returns the object as the deletion left it.
    pub fn delete_with(
        &mut self,
        key: &ObjectKey,
        options: &DeleteOptions,
    ) -> Result<Value, StoreError> {
        let existing = self.get(key)?.clone();
        let failed = |what: &str, want: &str, have: Option<&str>| StoreError::Conflict {
            key: Box::new(key.clone()),
            reason: format!(
                "Precondition failed: {what} in precondition: {want}, {what} in object meta: {}",
                have.unwrap_or("")
            ),
        };
        if let Some(uid) = &options.uid
            && meta::get(&existing, "uid") != Some(uid.as_str())
        {
            return Err(failed("UID", uid, meta::get(&existing, "uid")));
        }
        if let Some(rv) = &options.resource_version
            && meta::get(&existing, "resourceVersion") != Some(rv.as_str())
        {
            return Err(failed(
                "ResourceVersion",
                rv,
                meta::get(&existing, "resourceVersion"),
            ));
        }
        let uid = uid_of(&existing);
        match (options.propagation, &uid) {
            (Propagation::Orphan, Some(uid)) => self.orphan_dependents(uid),
            (Propagation::Foreground, Some(uid)) => self.delete_dependents(uid),
            _ => {}
        }
        if finalizers(&existing).is_empty() {
            return self.remove(key);
        }
        if terminating(&existing) {
            return Ok(existing);
        }
        let mut marked = existing;
        meta::set(&mut marked, "deletionTimestamp", &rfc3339(self.now))?;
        let generation = marked["metadata"]["generation"].as_i64().unwrap_or(1);
        meta::metadata_mut(&mut marked)?.insert("generation".into(), (generation + 1).into());
        Ok(self.commit(EventKind::Modified, key.clone(), marked))
    }

    /// Removes an object for good and collects what it owned.
    pub(super) fn remove(&mut self, key: &ObjectKey) -> Result<Value, StoreError> {
        let obj = self
            .objects
            .remove(key)
            .ok_or_else(|| StoreError::NotFound(Box::new(key.clone())))?;
        let uid = uid_of(&obj);
        let previous = Some(obj.clone());
        let removed = self.record(EventKind::Deleted, key.clone(), obj, previous);
        if let Some(uid) = uid {
            self.delete_dependents(&uid);
        }
        Ok(removed)
    }

    /// Deletes every object owned by `uid` that has no other living owner.
    fn delete_dependents(&mut self, uid: &str) {
        let living: std::collections::BTreeSet<String> =
            self.objects.values().filter_map(uid_of).collect();
        let orphaned: Vec<ObjectKey> = self
            .objects
            .iter()
            .filter(|(_, obj)| {
                let owners = owner_uids(obj);
                owners.contains(&uid)
                    && owners
                        .iter()
                        .all(|owner| *owner == uid || !living.contains(*owner))
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in orphaned {
            // A dependent may already be gone, removed by an earlier cascade.
            let _ = self.delete(&key);
        }
    }

    /// Removes the reference to `uid` from every object that has one.
    fn orphan_dependents(&mut self, uid: &str) {
        let owned: Vec<ObjectKey> = self
            .objects
            .iter()
            .filter(|(_, obj)| owner_uids(obj).contains(&uid))
            .map(|(key, _)| key.clone())
            .collect();
        for key in owned {
            let Some(mut obj) = self.objects.get(&key).cloned() else {
                continue;
            };
            if let Some(refs) = obj["metadata"]["ownerReferences"].as_array_mut() {
                refs.retain(|r| r["uid"].as_str() != Some(uid));
            }
            self.commit(EventKind::Modified, key, obj);
        }
    }
}
