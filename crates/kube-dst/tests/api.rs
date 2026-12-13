//! The conformance checks run against the simulated API server.

// Shared helpers here are assertions; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod conformance;

use k8s_openapi::api::core::v1::{ConfigMap, Namespace};
use kube::Client;
use kube_dst::{ApiServer, Cluster, Registry};

use conformance::widget::Widget;

fn client() -> Client {
    let mut registry = Registry::new();
    registry.register::<ConfigMap>();
    registry.register::<Namespace>();
    registry.register_crd::<Widget>();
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
async fn status_subresource_isolates_spec_and_status() {
    conformance::status_subresource_isolates_spec_and_status(client(), "default").await;
}

#[tokio::test]
async fn status_is_not_served_for_kinds_without_the_subresource() {
    let api: kube::Api<ConfigMap> = kube::Api::namespaced(client(), "default");
    let cm = ConfigMap {
        metadata: kube::api::ObjectMeta {
            name: Some("plain".into()),
            ..Default::default()
        },
        ..ConfigMap::default()
    };
    let pp = kube::api::PostParams::default();
    api.create(&pp, &cm).await.unwrap();
    let (code, reason) = conformance::api_error(api.replace_status("plain", &pp, &cm).await);
    assert_eq!((code, reason.as_str()), (404, "NotFound"));
}

#[tokio::test]
async fn merge_patch() {
    conformance::merge_patch(client(), "default").await;
}

#[tokio::test]
async fn json_patch() {
    conformance::json_patch(client(), "default").await;
}

#[tokio::test]
async fn apply_patch() {
    conformance::apply_patch(client(), "default").await;
}

#[tokio::test]
async fn status_patch() {
    conformance::status_patch(client(), "default").await;
}

#[tokio::test]
async fn strategic_merge_patch_is_refused() {
    use kube::api::{Patch, PatchParams};
    let api: kube::Api<Widget> = kube::Api::namespaced(client(), "default");
    let patch = serde_json::json!({ "spec": { "size": 2 } });
    let refused = api
        .patch("w", &PatchParams::default(), &Patch::Strategic(&patch))
        .await;
    let (code, reason) = conformance::api_error(refused);
    assert_eq!((code, reason.as_str()), (415, "UnsupportedMediaType"));
}

#[tokio::test]
async fn finalizers_and_delete_preconditions() {
    conformance::finalizers_and_delete_preconditions(client(), "default").await;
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
async fn label_and_field_selectors_filter_lists() {
    conformance::label_and_field_selectors_filter_lists(client(), "default").await;
}

#[tokio::test]
async fn a_selected_watch_reports_objects_entering_and_leaving() {
    conformance::a_selected_watch_reports_objects_entering_and_leaving(client(), "default").await;
}

#[tokio::test]
async fn generation_counts_spec_changes_only() {
    conformance::generation_counts_spec_changes_only(client(), "default").await;
}

#[tokio::test]
async fn unsupported_field_selectors_are_refused() {
    use kube::api::ListParams;
    let api: kube::Api<ConfigMap> = kube::Api::namespaced(client(), "default");
    let lp = ListParams::default().fields("spec.nodeName=a");
    let (code, _) = conformance::api_error(api.list(&lp).await);
    assert_eq!(code, 400);
}
