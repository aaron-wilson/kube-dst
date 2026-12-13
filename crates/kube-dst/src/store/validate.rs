//! Request-body checks shared by create and replace.

use serde_json::Value;

use super::{Gvk, ObjectKey, StoreError, meta};

/// Fills in `apiVersion` and `kind`, rejecting a body that names a different type.
pub(crate) fn stamp_type(obj: &mut Value, gvk: &Gvk) -> Result<(), StoreError> {
    let root = obj
        .as_object_mut()
        .ok_or_else(|| StoreError::BadRequest("object must be a JSON object".into()))?;
    for (field, expected) in [
        ("apiVersion", gvk.api_version()),
        ("kind", gvk.kind.clone()),
    ] {
        match root.get(field).and_then(Value::as_str) {
            Some(sent) if sent != expected => {
                return Err(StoreError::BadRequest(format!(
                    "{field} {sent:?} does not match {expected:?}"
                )));
            }
            _ => {
                root.insert(field.into(), Value::String(expected));
            }
        }
    }
    Ok(())
}

/// Rejects a body whose namespace differs from the request's.
pub(crate) fn check_namespace(obj: &Value, namespace: Option<&str>) -> Result<(), StoreError> {
    match (meta::get(obj, "namespace"), namespace) {
        (Some(sent), Some(ns)) if sent != ns => Err(StoreError::BadRequest(format!(
            "the namespace of the object ({sent}) does not match the namespace on the request ({ns})"
        ))),
        _ => Ok(()),
    }
}

/// Checks an update body against the object it would replace: the name and
/// namespace must match the URL, and a `resourceVersion` or `uid` in the body is
/// a precondition on the stored object.
pub(crate) fn check_update(
    key: &ObjectKey,
    obj: &Value,
    existing: &Value,
) -> Result<(), StoreError> {
    if meta::get(obj, "name").is_some_and(|n| n != key.name) {
        return Err(StoreError::BadRequest(format!(
            "the name of the object does not match the name on the URL ({})",
            key.name
        )));
    }
    check_namespace(obj, key.namespace.as_deref())?;
    let conflict = |reason: &str| StoreError::Conflict {
        key: Box::new(key.clone()),
        reason: reason.to_owned(),
    };
    let stored_rv = meta::resource_version(existing)?;
    if meta::resource_version(obj)?.is_some_and(|rv| Some(rv) != stored_rv) {
        return Err(conflict(
            "the object has been modified; please apply your changes to the latest version and try again",
        ));
    }
    match (meta::get(obj, "uid"), meta::get(existing, "uid")) {
        (Some(sent), Some(stored)) if sent != stored => {
            Err(conflict("Precondition failed: UID mismatch"))
        }
        _ => Ok(()),
    }
}
