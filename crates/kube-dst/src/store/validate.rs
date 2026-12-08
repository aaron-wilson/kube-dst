//! Request-body checks shared by create and replace.

use serde_json::Value;

use super::{Gvk, StoreError, meta};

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
