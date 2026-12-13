//! API-server semantics written once against any `kube::Client`, so the same
//! checks can run against the simulator and against a real cluster.
//!
//! Each check expects the namespace it is given to exist and be empty of the
//! objects it creates.

// These are assertions run as tests; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

pub mod widget;

use futures::{StreamExt, TryStreamExt};
use k8s_openapi::api::core::v1::{ConfigMap, Namespace};
use kube::api::{
    DeleteParams, ListParams, ObjectMeta, Patch, PatchParams, PostParams, WatchEvent, WatchParams,
};
use kube::{Api, Client};
use std::collections::BTreeMap;

use widget::{Widget, WidgetSpec, WidgetStatus};

/// HTTP status code and reason of an API error, or a panic if `result` succeeded.
pub fn api_error<T: std::fmt::Debug>(result: kube::Result<T>) -> (u16, String) {
    match result {
        Err(kube::Error::Api(status)) => (status.code, status.reason),
        other => panic!("expected an API error, got {other:?}"),
    }
}

fn config_map(name: &str, value: &str) -> ConfigMap {
    ConfigMap {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            ..ObjectMeta::default()
        },
        data: Some(BTreeMap::from([("key".to_owned(), value.to_owned())])),
        ..ConfigMap::default()
    }
}

/// Create, read, list, replace and delete one object, with the identity and
/// version bookkeeping a real API server performs.
pub async fn crud_round_trip(client: Client, ns: &str) {
    let api: Api<ConfigMap> = Api::namespaced(client, ns);
    let pp = PostParams::default();

    let created = api.create(&pp, &config_map("crud", "v1")).await.unwrap();
    assert_eq!(created.metadata.namespace.as_deref(), Some(ns));
    assert!(created.metadata.uid.is_some());
    let created_rv = created.metadata.resource_version.clone().unwrap();

    let fetched = api.get("crud").await.unwrap();
    assert_eq!(fetched.metadata.uid, created.metadata.uid);

    let listed = api.list(&ListParams::default()).await.unwrap();
    assert!(
        listed
            .items
            .iter()
            .any(|cm| cm.metadata.name.as_deref() == Some("crud"))
    );

    let mut update = fetched.clone();
    update.data = Some(BTreeMap::from([("key".to_owned(), "v2".to_owned())]));
    let replaced = api.replace("crud", &pp, &update).await.unwrap();
    assert_ne!(
        replaced.metadata.resource_version.as_deref(),
        Some(created_rv.as_str())
    );
    assert_eq!(replaced.metadata.uid, created.metadata.uid);

    // `update` still carries the old resourceVersion.
    let (code, reason) = api_error(api.replace("crud", &pp, &update).await);
    assert_eq!((code, reason.as_str()), (409, "Conflict"));

    api.delete("crud", &DeleteParams::default()).await.unwrap();
    let (code, reason) = api_error(api.get("crud").await);
    assert_eq!((code, reason.as_str()), (404, "NotFound"));
}

/// Creating a name twice is `409 AlreadyExists`; `generateName` never collides.
pub async fn create_naming(client: Client, ns: &str) {
    let api: Api<ConfigMap> = Api::namespaced(client, ns);
    let pp = PostParams::default();
    api.create(&pp, &config_map("dup", "a")).await.unwrap();
    let (code, reason) = api_error(api.create(&pp, &config_map("dup", "b")).await);
    assert_eq!((code, reason.as_str()), (409, "AlreadyExists"));

    let mut generated = config_map("", "g");
    generated.metadata.name = None;
    generated.metadata.generate_name = Some("gen-".to_owned());
    let a = api.create(&pp, &generated).await.unwrap();
    let b = api.create(&pp, &generated).await.unwrap();
    let (a, b) = (a.metadata.name.unwrap(), b.metadata.name.unwrap());
    assert!(a.starts_with("gen-") && b.starts_with("gen-"));
    assert_ne!(a, b);
}

/// A custom resource round-trips through its group path.
pub async fn custom_resource_round_trip(client: Client, ns: &str) {
    let api: Api<Widget> = Api::namespaced(client, ns);
    let widget = Widget::new("w1", WidgetSpec { size: 3 });
    let created = api.create(&PostParams::default(), &widget).await.unwrap();
    assert_eq!(created.spec.size, 3);
    assert_eq!(api.get("w1").await.unwrap().spec.size, 3);
    let (code, _) = api_error(api.get("missing").await);
    assert_eq!(code, 404);
}

/// For a kind with a status subresource, the main endpoint writes everything
/// but `status` and the status endpoint writes nothing but `status`.
pub async fn status_subresource_isolates_spec_and_status(client: Client, ns: &str) {
    let api: Api<Widget> = Api::namespaced(client, ns);
    let pp = PostParams::default();
    let mut widget = Widget::new("st", WidgetSpec { size: 1 });
    widget.status = Some(WidgetStatus { ready: true });
    let created = api.create(&pp, &widget).await.unwrap();
    assert_eq!(created.status, None, "create drops status");

    let mut both = created.clone();
    both.spec.size = 2;
    both.status = Some(WidgetStatus { ready: true });
    let via_main = api.replace("st", &pp, &both).await.unwrap();
    assert_eq!((via_main.spec.size, via_main.status.clone()), (2, None));

    let mut both = via_main.clone();
    both.spec.size = 3;
    both.status = Some(WidgetStatus { ready: true });
    let via_status = api.replace_status("st", &pp, &both).await.unwrap();
    assert_eq!(via_status.spec.size, 2);
    assert_eq!(via_status.status, Some(WidgetStatus { ready: true }));
    assert_ne!(
        via_status.metadata.resource_version,
        via_main.metadata.resource_version
    );

    // `both` still carries the version from before the status write.
    let (code, reason) = api_error(api.replace_status("st", &pp, &both).await);
    assert_eq!((code, reason.as_str()), (409, "Conflict"));

    let read = api.get_status("st").await.unwrap();
    assert_eq!((read.spec.size, read.status), (2, via_status.status));
}

/// Merge patches change named fields, delete with `null`, and treat a
/// `resourceVersion` they carry as a precondition.
pub async fn merge_patch(client: Client, ns: &str) {
    let api: Api<ConfigMap> = Api::namespaced(client, ns);
    let mut cm = config_map("mp", "v1");
    cm.data = Some(BTreeMap::from([
        ("keep".to_owned(), "k".to_owned()),
        ("drop".to_owned(), "d".to_owned()),
    ]));
    let created = api.create(&PostParams::default(), &cm).await.unwrap();
    let patch = serde_json::json!({ "data": { "drop": null, "new": "n" } });
    let patched = api
        .patch("mp", &PatchParams::default(), &Patch::Merge(&patch))
        .await
        .unwrap();
    let data = patched.data.unwrap();
    assert_eq!(data.get("keep").map(String::as_str), Some("k"));
    assert_eq!(data.get("new").map(String::as_str), Some("n"));
    assert!(!data.contains_key("drop"));
    assert_ne!(
        patched.metadata.resource_version,
        created.metadata.resource_version
    );

    let stale = serde_json::json!({
        "metadata": { "resourceVersion": created.metadata.resource_version },
        "data": { "x": "y" }
    });
    let (code, reason) = api_error(
        api.patch("mp", &PatchParams::default(), &Patch::Merge(&stale))
            .await,
    );
    assert_eq!((code, reason.as_str()), (409, "Conflict"));
}

/// JSON patches apply all or nothing; a failed `test` leaves the object alone.
pub async fn json_patch(client: Client, ns: &str) {
    let api: Api<ConfigMap> = Api::namespaced(client, ns);
    api.create(&PostParams::default(), &config_map("jp", "v1"))
        .await
        .unwrap();
    let ops: json_patch::Patch = serde_json::from_value(serde_json::json!([
        { "op": "test", "path": "/data/key", "value": "v1" },
        { "op": "replace", "path": "/data/key", "value": "v2" }
    ]))
    .unwrap();
    let patched = api
        .patch("jp", &PatchParams::default(), &Patch::Json::<()>(ops))
        .await
        .unwrap();
    assert_eq!(
        patched.data.unwrap().get("key").map(String::as_str),
        Some("v2")
    );

    let failing: json_patch::Patch = serde_json::from_value(serde_json::json!([
        { "op": "replace", "path": "/data/key", "value": "v3" },
        { "op": "test", "path": "/data/key", "value": "nope" }
    ]))
    .unwrap();
    let refused = api
        .patch("jp", &PatchParams::default(), &Patch::Json::<()>(failing))
        .await;
    assert!(refused.is_err());
    let now = api.get("jp").await.unwrap();
    assert_eq!(now.data.unwrap().get("key").map(String::as_str), Some("v2"));
}

/// Server-side apply creates a missing object and updates an existing one.
pub async fn apply_patch(client: Client, ns: &str) {
    let api: Api<ConfigMap> = Api::namespaced(client, ns);
    let pp = PatchParams::apply("kube-dst-conformance");
    let first = serde_json::json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": { "name": "ap" }, "data": { "a": "1" }
    });
    let created = api.patch("ap", &pp, &Patch::Apply(&first)).await.unwrap();
    assert_eq!(
        created.data.unwrap().get("a").map(String::as_str),
        Some("1")
    );
    let second = serde_json::json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": { "name": "ap" }, "data": { "a": "2" }
    });
    let updated = api.patch("ap", &pp, &Patch::Apply(&second)).await.unwrap();
    assert_eq!(
        updated.data.unwrap().get("a").map(String::as_str),
        Some("2")
    );
}

/// A patch on `/status` changes only status; on the object it never does.
pub async fn status_patch(client: Client, ns: &str) {
    let api: Api<Widget> = Api::namespaced(client, ns);
    api.create(
        &PostParams::default(),
        &Widget::new("sp", WidgetSpec { size: 1 }),
    )
    .await
    .unwrap();
    let both = serde_json::json!({ "spec": { "size": 5 }, "status": { "ready": true } });
    let on_status = api
        .patch_status("sp", &PatchParams::default(), &Patch::Merge(&both))
        .await
        .unwrap();
    assert_eq!(on_status.spec.size, 1);
    assert_eq!(on_status.status, Some(WidgetStatus { ready: true }));
    let off = serde_json::json!({ "spec": { "size": 5 }, "status": { "ready": false } });
    let on_main = api
        .patch("sp", &PatchParams::default(), &Patch::Merge(&off))
        .await
        .unwrap();
    assert_eq!(on_main.spec.size, 5);
    assert_eq!(on_main.status, Some(WidgetStatus { ready: true }));
}

/// A cluster-scoped kind is addressed without a namespace; `Namespace` is the
/// awkward case because its own path shares a prefix with namespaced paths.
pub async fn cluster_scoped_round_trip(client: Client, name: &str) {
    let api: Api<Namespace> = Api::all(client);
    let ns = Namespace {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            ..ObjectMeta::default()
        },
        ..Namespace::default()
    };
    let created = api.create(&PostParams::default(), &ns).await.unwrap();
    assert!(created.metadata.namespace.is_none());
    assert!(api.get(name).await.is_ok());
    let listed = api.list(&ListParams::default()).await.unwrap();
    assert!(
        listed
            .items
            .iter()
            .any(|n| n.metadata.name.as_deref() == Some(name))
    );
}

/// A watch from a list's resourceVersion delivers later changes in order, with
/// each event carrying the version it produced.
pub async fn watch_delivers_changes_in_order(client: Client, ns: &str) {
    let api: Api<ConfigMap> = Api::namespaced(client, ns);
    let pp = PostParams::default();
    api.create(&pp, &config_map("before", "x")).await.unwrap();
    let start = api
        .list(&ListParams::default())
        .await
        .unwrap()
        .metadata
        .resource_version
        .unwrap();

    let mut stream = api
        .watch(&WatchParams::default(), &start)
        .await
        .unwrap()
        .boxed();
    let created = api.create(&pp, &config_map("w", "1")).await.unwrap();
    let mut update = created.clone();
    update.data = Some(BTreeMap::from([("key".to_owned(), "2".to_owned())]));
    api.replace("w", &pp, &update).await.unwrap();
    api.delete("w", &DeleteParams::default()).await.unwrap();

    let mut seen = Vec::new();
    while seen.len() < 3 {
        match stream.try_next().await.unwrap() {
            Some(WatchEvent::Added(cm)) => seen.push(("ADDED", cm)),
            Some(WatchEvent::Modified(cm)) => seen.push(("MODIFIED", cm)),
            Some(WatchEvent::Deleted(cm)) => seen.push(("DELETED", cm)),
            Some(WatchEvent::Bookmark(_)) => {}
            Some(WatchEvent::Error(status)) => panic!("watch error: {status:?}"),
            None => panic!("watch ended early"),
        }
    }
    let kinds: Vec<_> = seen.iter().map(|(k, _)| *k).collect();
    assert_eq!(kinds, ["ADDED", "MODIFIED", "DELETED"]);
    assert!(
        seen.iter()
            .all(|(_, cm)| cm.metadata.name.as_deref() == Some("w"))
    );
    let versions: Vec<u64> = seen
        .iter()
        .map(|(_, cm)| {
            cm.metadata
                .resource_version
                .as_deref()
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect();
    assert!(
        versions.windows(2).all(|w| w[0] < w[1]),
        "versions increase: {versions:?}"
    );
}
