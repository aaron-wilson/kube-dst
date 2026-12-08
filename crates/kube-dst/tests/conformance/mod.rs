//! API-server semantics written once against any `kube::Client`, so the same
//! checks can run against the simulator and against a real cluster.
//!
//! Each check expects the namespace it is given to exist and be empty of the
//! objects it creates.

// These are assertions run as tests; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

pub mod widget;

use k8s_openapi::api::core::v1::{ConfigMap, Namespace};
use kube::api::{DeleteParams, ListParams, ObjectMeta, PostParams};
use kube::{Api, Client};
use std::collections::BTreeMap;

use widget::{Widget, WidgetSpec};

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
