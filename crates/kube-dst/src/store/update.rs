//! Replacing a stored object, whole or status only.

use serde_json::Value;

use super::validate::{check_update, stamp_type};
use super::{EventKind, ObjectKey, Store, StoreError, meta};

/// Fields the server owns: kept from the stored object on every replace.
const SERVER_OWNED_FIELDS: [&str; 2] = ["uid", "creationTimestamp"];

/// Which half of an object an update may change.
#[derive(Clone, Copy)]
pub(super) enum Part {
    Main,
    Status,
}

impl Store {
    pub(super) fn update(
        &mut self,
        key: &ObjectKey,
        mut obj: Value,
        part: Part,
    ) -> Result<Value, StoreError> {
        stamp_type(&mut obj, &key.gvk)?;
        let existing = self.get(key)?.clone();
        check_update(key, &obj, &existing)?;
        let mut next = match part {
            Part::Main => {
                for field in SERVER_OWNED_FIELDS {
                    meta::set_or_remove(&mut obj, field, meta::get(&existing, field))?;
                }
                meta::set(&mut obj, "name", &key.name)?;
                meta::set_or_remove(&mut obj, "namespace", key.namespace.as_deref())?;
                if self.serves_status(&key.gvk) {
                    copy_status(&existing, &mut obj);
                }
                let generation = generation_after(&existing, &obj);
                meta::metadata_mut(&mut obj)?.insert("generation".into(), generation.into());
                obj
            }
            Part::Status => {
                let mut next = existing.clone();
                copy_status(&obj, &mut next);
                next
            }
        };
        meta::set_or_remove(
            &mut next,
            "resourceVersion",
            meta::get(&existing, "resourceVersion"),
        )?;
        if next == existing {
            return Ok(existing);
        }
        Ok(self.commit(EventKind::Modified, key.clone(), next))
    }
}

/// `metadata.generation` after a main-resource update: one more than before if
/// anything outside `metadata` and `status` changed (the spec, in practice),
/// otherwise unchanged. Clients cannot set it.
fn generation_after(existing: &Value, next: &Value) -> i64 {
    let current = existing["metadata"]["generation"].as_i64().unwrap_or(1);
    let desired = |obj: &Value| -> Vec<(String, Value)> {
        obj.as_object()
            .into_iter()
            .flatten()
            .filter(|(k, _)| !matches!(k.as_str(), "metadata" | "status" | "apiVersion" | "kind"))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    };
    if desired(existing) == desired(next) {
        current
    } else {
        current.saturating_add(1)
    }
}

/// Makes `to.status` equal `from.status`, removing it when `from` has none.
pub(super) fn copy_status(from: &Value, to: &mut Value) {
    let Some(root) = to.as_object_mut() else {
        return;
    };
    match from.get("status") {
        Some(status) => root.insert("status".into(), status.clone()),
        None => root.remove("status"),
    };
}
