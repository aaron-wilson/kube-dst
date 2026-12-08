//! The conformance checks run against the simulated API server.

mod conformance;

use k8s_openapi::api::core::v1::{ConfigMap, Namespace};
use kube::Client;
use kube_dst::{ApiServer, Cluster, Registry};

use conformance::widget::Widget;

fn client() -> Client {
    let mut registry = Registry::new();
    registry.register::<ConfigMap>();
    registry.register::<Namespace>();
    registry.register::<Widget>();
    ApiServer::new(Cluster::new(0), registry).client("default")
}

#[tokio::test]
async fn crud_round_trip() {
    conformance::crud_round_trip(client(), "default").await;
}

#[tokio::test]
async fn create_naming() {
    conformance::create_naming(client(), "default").await;
}

#[tokio::test]
async fn custom_resource_round_trip() {
    conformance::custom_resource_round_trip(client(), "default").await;
}

#[tokio::test]
async fn cluster_scoped_round_trip() {
    conformance::cluster_scoped_round_trip(client(), "kube-dst-conformance").await;
}

#[tokio::test]
async fn watch_delivers_changes_in_order() {
    conformance::watch_delivers_changes_in_order(client(), "default").await;
}

#[tokio::test]
async fn unregistered_kind_is_not_served() {
    use k8s_openapi::api::core::v1::Secret;
    let api: kube::Api<Secret> = kube::Api::namespaced(client(), "default");
    let (code, reason) = conformance::api_error(api.get("s").await);
    assert_eq!((code, reason.as_str()), (404, "NotFound"));
}

#[tokio::test]
async fn dry_run_is_refused_rather_than_persisted() {
    use kube::api::PostParams;
    let api: kube::Api<ConfigMap> = kube::Api::namespaced(client(), "default");
    let pp = PostParams {
        dry_run: true,
        ..PostParams::default()
    };
    let cm = ConfigMap {
        metadata: kube::api::ObjectMeta {
            name: Some("d".into()),
            ..Default::default()
        },
        ..ConfigMap::default()
    };
    let (code, _) = conformance::api_error(api.create(&pp, &cm).await);
    assert_eq!(code, 400);
    let (code, _) = conformance::api_error(api.get("d").await);
    assert_eq!(code, 404);
}

#[tokio::test]
async fn selectors_are_refused_rather_than_ignored() {
    use kube::api::ListParams;
    let api: kube::Api<ConfigMap> = kube::Api::namespaced(client(), "default");
    let (code, _) = conformance::api_error(api.list(&ListParams::default().labels("app=x")).await);
    assert_eq!(code, 400);
}
