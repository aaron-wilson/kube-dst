//! PATCH requests: picking the patch format and applying it.

use http::StatusCode;
use serde_json::Value;

use super::handlers::{Addressed, Reply};
use super::registry::ResourceType;
use super::response;
use crate::cluster::Cluster;
use crate::store::{Patch, PatchTarget};

/// The patch formats the simulator understands, by `Content-Type`.
fn patch_body(content_type: Option<&str>, body: &[u8]) -> Result<Patch, Box<Reply>> {
    let media = content_type
        .and_then(|value| value.split(';').next())
        .map(str::trim);
    let wrap: fn(Value) -> Patch = match media {
        Some("application/merge-patch+json") => Patch::Merge,
        Some("application/json-patch+json") => Patch::Json,
        Some("application/apply-patch+yaml") => Patch::Apply,
        other => {
            let message = format!(
                "the body of the request was in an unknown format - accepted media types include: application/json-patch+json, application/merge-patch+json, application/apply-patch+yaml (got {})",
                other.unwrap_or("none")
            );
            return Err(Box::new(response::status(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "UnsupportedMediaType",
                &message,
                None,
            )));
        }
    };
    // kube-client sends apply patches as JSON, which is also valid YAML.
    let value: Value = serde_json::from_slice(body).map_err(|err| {
        Box::new(response::bad_request(&format!(
            "malformed patch body: {err}"
        )))
    })?;
    Ok(wrap(value))
}

pub(crate) fn patch(
    cluster: &Cluster,
    rt: &ResourceType,
    at: &Addressed<'_>,
    content_type: Option<&str>,
    body: &[u8],
    target: PatchTarget,
) -> Reply {
    let patch = match patch_body(content_type, body) {
        Ok(patch) => patch,
        Err(reply) => return *reply,
    };
    let key = at.key(rt);
    let created_before = cluster.read(|store| store.get(&key).is_ok());
    match cluster.with(|store, rng| store.patch(&key, &patch, target, rng)) {
        Ok(obj) if !created_before => response::json(StatusCode::CREATED, &obj),
        Ok(obj) => response::json(StatusCode::OK, &obj),
        Err(err) => response::store_error(rt, &err),
    }
}
