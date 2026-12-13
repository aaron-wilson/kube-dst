//! One function per verb: validate the request, apply it to the store, map the result.

use http::StatusCode;
use serde_json::{Value, json};

use super::registry::ResourceType;
use super::response::{self, ResponseBody};
use crate::cluster::Cluster;
use crate::store::ObjectKey;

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

pub(crate) fn get(cluster: &Cluster, rt: &ResourceType, at: &Addressed<'_>) -> Reply {
    match cluster.read(|store| store.get(&at.key(rt)).cloned()) {
        Ok(obj) => response::json(StatusCode::OK, &obj),
        Err(err) => response::store_error(rt, &err),
    }
}

pub(crate) fn list(cluster: &Cluster, rt: &ResourceType, namespace: Option<&str>) -> Reply {
    let list = cluster.read(|store| store.list(&rt.gvk, namespace));
    let body = json!({
        "apiVersion": rt.gvk.api_version(),
        "kind": format!("{}List", rt.gvk.kind),
        "metadata": { "resourceVersion": list.resource_version.to_string() },
        "items": list.items,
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

pub(crate) fn delete(cluster: &Cluster, rt: &ResourceType, at: &Addressed<'_>) -> Reply {
    match cluster.with(|store, _| store.delete(&at.key(rt))) {
        Ok(obj) => response::json(StatusCode::OK, &obj),
        Err(err) => response::store_error(rt, &err),
    }
}

fn parse(body: &[u8]) -> Result<Value, String> {
    serde_json::from_slice(body).map_err(|err| format!("malformed JSON body: {err}"))
}
