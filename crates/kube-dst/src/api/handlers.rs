//! One function per verb: validate the request, apply it to the store, map the result.

use http::StatusCode;
use serde_json::{Value, json};

use super::reads::View;
use super::registry::ResourceType;
use super::response::{self, ResponseBody};
use crate::cluster::Cluster;
use crate::selector::Selection;
use crate::store::{
    DeleteOptions, ObjectKey, ObjectList, Patch, PatchTarget, Propagation, StoreError,
};

type Reply = http::Response<ResponseBody>;

/// Namespace and name a single-object request addresses.
pub(crate) struct Addressed<'a> {
    pub namespace: Option<&'a str>,
    pub name: &'a str,
}

impl Addressed<'_> {
    fn key(&self, rt: &ResourceType) -> ObjectKey {
        ObjectKey::new(&rt.gvk, self.namespace, self.name)
    }
}

pub(crate) fn get(cluster: &Cluster, rt: &ResourceType, at: &Addressed<'_>, view: View) -> Reply {
    let key = at.key(rt);
    let found = cluster.read(|store| match view {
        View::Latest => store.get(&key).cloned(),
        View::At(version) => store.state_at(version).and_then(|state| {
            state
                .get(&key)
                .cloned()
                .ok_or_else(|| StoreError::NotFound(Box::new(key.clone())))
        }),
    });
    match found {
        Ok(obj) => response::json(StatusCode::OK, &obj),
        Err(err) => response::store_error(rt, &err),
    }
}

pub(crate) fn list(
    cluster: &Cluster,
    rt: &ResourceType,
    namespace: Option<&str>,
    selection: &Selection,
    view: View,
) -> Reply {
    let list = cluster.read(|store| match view {
        View::Latest => Ok(store.list(&rt.gvk, namespace)),
        View::At(version) => store.state_at(version).map(|state| ObjectList {
            items: state
                .iter()
                .filter(|(k, _)| {
                    k.gvk == rt.gvk && (namespace.is_none() || k.namespace.as_deref() == namespace)
                })
                .map(|(_, v)| v.clone())
                .collect(),
            resource_version: version,
        }),
    });
    let list = match list {
        Ok(list) => list,
        Err(err) => return response::store_error(rt, &err),
    };
    let items: Vec<&Value> = list.items.iter().filter(|o| selection.matches(o)).collect();
    let body = json!({
        "apiVersion": rt.gvk.api_version(),
        "kind": format!("{}List", rt.gvk.kind),
        "metadata": { "resourceVersion": list.resource_version.to_string() },
        "items": items,
    });
    response::json(StatusCode::OK, &body)
}

pub(crate) fn create(
    cluster: &Cluster,
    rt: &ResourceType,
    namespace: Option<&str>,
    body: &[u8],
) -> Reply {
    let obj = match parse(body) {
        Ok(obj) => obj,
        Err(message) => return response::bad_request(&message),
    };
    match cluster.with(|store, rng| store.create(&rt.gvk, namespace, obj, rng)) {
        Ok(obj) => response::json(StatusCode::CREATED, &obj),
        Err(err) => response::store_error(rt, &err),
    }
}

pub(crate) fn replace(
    cluster: &Cluster,
    rt: &ResourceType,
    at: &Addressed<'_>,
    body: &[u8],
) -> Reply {
    let obj = match parse(body) {
        Ok(obj) => obj,
        Err(message) => return response::bad_request(&message),
    };
    match cluster.with(|store, _| store.replace(&at.key(rt), obj)) {
        Ok(obj) => response::json(StatusCode::OK, &obj),
        Err(err) => response::store_error(rt, &err),
    }
}

pub(crate) fn replace_status(
    cluster: &Cluster,
    rt: &ResourceType,
    at: &Addressed<'_>,
    body: &[u8],
) -> Reply {
    let obj = match parse(body) {
        Ok(obj) => obj,
        Err(message) => return response::bad_request(&message),
    };
    match cluster.with(|store, _| store.replace_status(&at.key(rt), obj)) {
        Ok(obj) => response::json(StatusCode::OK, &obj),
        Err(err) => response::store_error(rt, &err),
    }
}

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

pub(crate) fn delete(
    cluster: &Cluster,
    rt: &ResourceType,
    at: &Addressed<'_>,
    body: &[u8],
) -> Reply {
    let options = match delete_options(body) {
        Ok(options) => options,
        Err(message) => return response::bad_request(&message),
    };
    match cluster.with(|store, _| store.delete_with(&at.key(rt), &options)) {
        Ok(obj) => response::json(StatusCode::OK, &obj),
        Err(err) => response::store_error(rt, &err),
    }
}

/// Reads a `DeleteOptions` body; an empty body means the defaults.
fn delete_options(body: &[u8]) -> Result<DeleteOptions, String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(DeleteOptions::default());
    }
    let doc = parse(body)?;
    if doc["dryRun"]
        .as_array()
        .is_some_and(|runs| !runs.is_empty())
    {
        return Err("dryRun is not supported by the simulator".to_owned());
    }
    let propagation = match doc["propagationPolicy"].as_str() {
        None | Some("Background") => Propagation::Background,
        Some("Foreground") => Propagation::Foreground,
        Some("Orphan") => Propagation::Orphan,
        Some(other) => return Err(format!("unsupported propagationPolicy {other:?}")),
    };
    let pre = &doc["preconditions"];
    Ok(DeleteOptions {
        uid: pre["uid"].as_str().map(str::to_owned),
        resource_version: pre["resourceVersion"].as_str().map(str::to_owned),
        propagation,
    })
}

fn parse(body: &[u8]) -> Result<Value, String> {
    serde_json::from_slice(body).map_err(|err| format!("malformed JSON body: {err}"))
}
