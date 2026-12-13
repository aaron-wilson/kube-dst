//! The conformance spec against a real API server, so the simulator's
//! semantics are checked against the real thing. Opt-in twice over: the tests
//! are ignored by default, and need `KUBE_DST_CONFORMANCE` to point at a plain
//! HTTP API endpoint such as `kubectl proxy`'s. `scripts/conformance-docker.sh`
//! and `scripts/conformance-ec2.sh` provide one and run these.
//!
//! ```sh
//! KUBE_DST_CONFORMANCE=1 cargo test -p kube-dst --test real_cluster -- --ignored
//! ```
//!
//! Each test works in its own fresh namespace and deletes it afterwards. The
//! `Widget` custom resource definition is installed if missing.

// Shared helpers here are assertions; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod conformance;

use std::time::Duration;

use k8s_openapi::api::core::v1::Namespace;
use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use kube::api::{DeleteParams, ObjectMeta, PostParams};
use kube::{Api, Client, CustomResourceExt};

use conformance::widget::Widget;

/// A client of the real cluster, after checking one answers.
async fn real_client() -> Client {
    let url = match kube_dst::conformance_target() {
        Ok(Some(url)) => url,
        Ok(None) => panic!(
            "KUBE_DST_CONFORMANCE is not set: it must name the cluster's plain HTTP \
             endpoint, for example 1 for kubectl proxy on 127.0.0.1:8001"
        ),
        Err(problem) => panic!("{problem}"),
    };
    let config = kube::Config::new(url.parse().unwrap());
    let client = Client::try_from(config).unwrap();
    if let Err(error) = client.apiserver_version().await {
        panic!(
            "no Kubernetes API answers at {url} ({error}). Start one first, for \
             example with scripts/conformance-docker.sh up or scripts/conformance-ec2.sh up"
        );
    }
    install_widget_crd(&client).await;
    client
}

async fn install_widget_crd(client: &Client) {
    let crds: Api<CustomResourceDefinition> = Api::all(client.clone());
    match crds.create(&PostParams::default(), &Widget::crd()).await {
        Ok(_) => {}
        Err(kube::Error::Api(status)) if status.code == 409 => {}
        Err(other) => panic!("could not install the Widget CRD: {other}"),
    }
    // Wait for the API server to start serving the new kind.
    let widgets: Api<Widget> = Api::all(client.clone());
    for _ in 0..50 {
        if widgets.list(&Default::default()).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("the Widget CRD never became served");
}

/// A namespace for one test, unique to this process and test.
async fn fresh_namespace(client: &Client, test: &str) -> String {
    let name = format!("kube-dst-{test}-{}", std::process::id()).replace('_', "-");
    let namespaces: Api<Namespace> = Api::all(client.clone());
    let namespace = Namespace {
        metadata: ObjectMeta {
            name: Some(name.clone()),
            ..ObjectMeta::default()
        },
        ..Namespace::default()
    };
    namespaces
        .create(&PostParams::default(), &namespace)
        .await
        .unwrap();
    name
}

async fn drop_namespace(client: &Client, name: &str) {
    let namespaces: Api<Namespace> = Api::all(client.clone());
    let _ = namespaces.delete(name, &DeleteParams::default()).await;
}

macro_rules! against_the_cluster {
    ($($check:ident),* $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs a real cluster: set KUBE_DST_CONFORMANCE and pass --ignored"]
        async fn $check() {
            let client = real_client().await;
            let ns = fresh_namespace(&client, stringify!($check)).await;
            conformance::$check(client.clone(), &ns).await;
            drop_namespace(&client, &ns).await;
        }
    )*};
}

against_the_cluster!(
    crud_round_trip,
    create_naming,
    custom_resource_round_trip,
    watch_delivers_changes_in_order,
    status_subresource_isolates_spec_and_status,
    merge_patch,
    json_patch,
    apply_patch,
    status_patch,
    label_and_field_selectors_filter_lists,
    a_selected_watch_reports_objects_entering_and_leaving,
    generation_counts_spec_changes_only,
    finalizers_and_delete_preconditions,
);

#[tokio::test]
#[ignore = "needs a real cluster: set KUBE_DST_CONFORMANCE and pass --ignored"]
async fn cluster_scoped_round_trip() {
    let client = real_client().await;
    let name = format!("kube-dst-cluster-scoped-{}", std::process::id());
    conformance::cluster_scoped_round_trip(client.clone(), &name).await;
    drop_namespace(&client, &name).await;
}
