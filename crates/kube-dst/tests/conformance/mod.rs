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

fn labelled(name: &str, labels: &[(&str, &str)]) -> ConfigMap {
    let mut cm = config_map(name, "x");
    let labels = labels
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()));
    cm.metadata.labels = Some(labels.collect());
    cm
}

fn listed(list: &kube::core::ObjectList<ConfigMap>) -> Vec<String> {
    list.items
        .iter()
        .map(|cm| cm.metadata.name.clone().unwrap())
        .collect()
}

/// Lists honor label selectors (every operator) and field selectors on name.
pub async fn label_and_field_selectors_filter_lists(client: Client, ns: &str) {
    let api: Api<ConfigMap> = Api::namespaced(client, ns);
    let pp = PostParams::default();
    for cm in [
        labelled("sel-web", &[("app", "web"), ("tier", "front")]),
        labelled("sel-api", &[("app", "api")]),
        labelled("sel-none", &[]),
    ] {
        api.create(&pp, &cm).await.unwrap();
    }
    let by = |labels: &str| ListParams::default().labels(labels);
    let cases = [
        ("app=web", vec!["sel-web"]),
        ("app!=web", vec!["sel-api", "sel-none"]),
        ("app in (web,api)", vec!["sel-api", "sel-web"]),
        ("app notin (web)", vec!["sel-api", "sel-none"]),
        ("tier", vec!["sel-web"]),
        ("!app", vec!["sel-none"]),
    ];
    for (selector, want) in cases {
        let mut got = listed(&api.list(&by(selector)).await.unwrap());
        got.retain(|n| n.starts_with("sel-"));
        assert_eq!(got, want, "{selector}");
    }
    let named = ListParams::default().fields("metadata.name=sel-api");
    assert_eq!(listed(&api.list(&named).await.unwrap()), ["sel-api"]);
}

/// A watch with a selector sees an object enter as ADDED and leave as DELETED.
pub async fn a_selected_watch_reports_objects_entering_and_leaving(client: Client, ns: &str) {
    let api: Api<ConfigMap> = Api::namespaced(client, ns);
    let pp = PostParams::default();
    let start = api
        .list(&ListParams::default())
        .await
        .unwrap()
        .metadata
        .resource_version
        .unwrap();
    let wp = WatchParams::default().labels("watched=yes");
    let mut stream = api.watch(&wp, &start).await.unwrap().boxed();

    let created = api.create(&pp, &labelled("moves", &[])).await.unwrap();
    let mut inside = created.clone();
    inside.metadata.labels = Some(BTreeMap::from([("watched".to_owned(), "yes".to_owned())]));
    let inside = api.replace("moves", &pp, &inside).await.unwrap();
    let mut changed = inside.clone();
    changed.data = Some(BTreeMap::from([("key".to_owned(), "y".to_owned())]));
    let changed = api.replace("moves", &pp, &changed).await.unwrap();
    let mut outside = changed.clone();
    outside.metadata.labels = None;
    api.replace("moves", &pp, &outside).await.unwrap();

    let mut seen = Vec::new();
    while seen.len() < 3 {
        match stream.try_next().await.unwrap() {
            Some(WatchEvent::Added(_)) => seen.push("ADDED"),
            Some(WatchEvent::Modified(_)) => seen.push("MODIFIED"),
            Some(WatchEvent::Deleted(_)) => seen.push("DELETED"),
            Some(WatchEvent::Bookmark(_)) => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(seen, ["ADDED", "MODIFIED", "DELETED"]);
}

/// `metadata.generation` starts at 1 and counts changes to the desired state,
/// not metadata or status changes.
pub async fn generation_counts_spec_changes_only(client: Client, ns: &str) {
    let api: Api<Widget> = Api::namespaced(client, ns);
    let pp = PostParams::default();
    let created = api
        .create(&pp, &Widget::new("gen", WidgetSpec { size: 1 }))
        .await
        .unwrap();
    assert_eq!(created.metadata.generation, Some(1));
    let mut relabelled = created.clone();
    relabelled.metadata.labels = Some(BTreeMap::from([("a".to_owned(), "b".to_owned())]));
    let relabelled = api.replace("gen", &pp, &relabelled).await.unwrap();
    assert_eq!(relabelled.metadata.generation, Some(1));
    let mut resized = relabelled.clone();
    resized.spec.size = 2;
    let resized = api.replace("gen", &pp, &resized).await.unwrap();
    assert_eq!(resized.metadata.generation, Some(2));
    let mut statused = resized.clone();
    statused.status = Some(WidgetStatus { ready: true });
    let statused = api.replace_status("gen", &pp, &statused).await.unwrap();
    assert_eq!(statused.metadata.generation, Some(2));
}

/// An object with a finalizer survives DELETE, marked, until the finalizer
/// is removed; DELETE preconditions are honored.
pub async fn finalizers_and_delete_preconditions(client: Client, ns: &str) {
    let api: Api<ConfigMap> = Api::namespaced(client, ns);
    let pp = PostParams::default();
    let mut held = config_map("held", "x");
    held.metadata.finalizers = Some(vec!["example.com/hold".to_owned()]);
    let created = api.create(&pp, &held).await.unwrap();

    let stale = DeleteParams {
        preconditions: Some(kube::api::Preconditions {
            resource_version: Some("1".to_owned()),
            uid: None,
        }),
        ..DeleteParams::default()
    };
    if created.metadata.resource_version.as_deref() != Some("1") {
        let (code, _) = api_error(api.delete("held", &stale).await);
        assert_eq!(code, 409);
    }

    api.delete("held", &DeleteParams::default()).await.unwrap();
    let marked = api.get("held").await.unwrap();
    assert!(marked.metadata.deletion_timestamp.is_some());

    let release = serde_json::json!({ "metadata": { "finalizers": null } });
    api.patch("held", &PatchParams::default(), &Patch::Merge(&release))
        .await
        .unwrap();
    let (code, _) = api_error(api.get("held").await);
    assert_eq!(code, 404);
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
