//! Accessors for the `metadata` block of objects held as JSON.

use serde_json::{Map, Value};

use super::StoreError;

/// Reads `metadata.<field>` as a non-empty string.
pub(crate) fn get<'a>(obj: &'a Value, field: &str) -> Option<&'a str> {
    obj.get("metadata")?
        .get(field)?
        .as_str()
        .filter(|s| !s.is_empty())
}

/// Returns the object's `metadata` map, creating it if absent.
pub(crate) fn metadata_mut(obj: &mut Value) -> Result<&mut Map<String, Value>, StoreError> {
    let root = obj
        .as_object_mut()
        .ok_or_else(|| StoreError::BadRequest("object must be a JSON object".into()))?;
    root.entry("metadata")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| StoreError::BadRequest("metadata must be a JSON object".into()))
}

/// Sets `metadata.<field>` to a string value.
pub(crate) fn set(obj: &mut Value, field: &str, value: &str) -> Result<(), StoreError> {
    metadata_mut(obj)?.insert(field.to_owned(), Value::String(value.to_owned()));
    Ok(())
}

/// Sets `metadata.<field>` when `value` is present, removes it otherwise.
pub(crate) fn set_or_remove(
    obj: &mut Value,
    field: &str,
    value: Option<&str>,
) -> Result<(), StoreError> {
    match value {
        Some(value) => set(obj, field, value),
        None => {
            metadata_mut(obj)?.remove(field);
            Ok(())
        }
    }
}

/// Parses `metadata.resourceVersion`, if present, as the store's integer form.
pub(crate) fn resource_version(obj: &Value) -> Result<Option<u64>, StoreError> {
    get(obj, "resourceVersion")
        .map(|rv| {
            rv.parse::<u64>()
                .map_err(|_| StoreError::BadRequest(format!("malformed resourceVersion {rv:?}")))
        })
        .transpose()
}
