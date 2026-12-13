//! Request and watch semantics that are easy to get subtly wrong.

// Shared helpers here are assertions; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;

use futures::{StreamExt, TryStreamExt};
use k8s_openapi::api::core::v1::ConfigMap;
use kube::api::{ListParams, ObjectMeta, PostParams, WatchEvent, WatchParams};
use kube::{Api, Client, ResourceExt};
use kube_dst::{ApiServer, Cluster, Registry};

fn client() -> Client {
    let mut registry = Registry::new();
    registry.register::<ConfigMap>();
    ApiServer::new(Cluster::new(0), registry).client("default")
}

fn config_map(name: &str) -> ConfigMap {
    ConfigMap {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            ..ObjectMeta::default()
        },
        data: Some(BTreeMap::from([("k".to_owned(), "v".to_owned())])),
        ..ConfigMap::default()
    }
}

fn names(list: &[ConfigMap]) -> Vec<String> {
    list.iter().map(ResourceExt::name_any).collect()
}

#[tokio::test]
async fn collections_are_scoped_to_their_namespace() {
    let client = client();
    let pp = PostParams::default();
    for (ns, name) in [("a", "one"), ("b", "two"), ("a", "three")] {
        let api: Api<ConfigMap> = Api::namespaced(client.clone(), ns);
        api.create(&pp, &config_map(name)).await.unwrap();
    }
    let lp = ListParams::default();
    let in_a: Api<ConfigMap> = Api::namespaced(client.clone(), "a");
    assert_eq!(
        names(&in_a.list(&lp).await.unwrap().items),
        ["one", "three"]
    );
    let all: Api<ConfigMap> = Api::all(client.clone());
    let everywhere = all.list(&lp).await.unwrap().items;
    assert_eq!(names(&everywhere), ["one", "three", "two"]);
    let elsewhere: Api<ConfigMap> = Api::namespaced(client, "c");
    assert!(elsewhere.list(&lp).await.unwrap().items.is_empty());
}

#[tokio::test]
async fn an_encoded_selector_is_refused_for_what_it_says() {
    let api: Api<ConfigMap> = Api::namespaced(client(), "default");
    let selected = api
        .list(&ListParams::default().labels("app=x,tier!=web"))
        .await;
    match selected {
        Err(kube::Error::Api(status)) => {
            assert_eq!(status.code, 400);
            assert!(
                status.message.contains("labelSelector"),
                "{}",
                status.message
            );
        }
        other => panic!("expected a 400, got {other:?}"),
    }
}

#[tokio::test]
async fn a_watch_resumes_exactly_after_its_version() {
    let client = client();
    let api: Api<ConfigMap> = Api::namespaced(client.clone(), "default");
    let other: Api<ConfigMap> = Api::namespaced(client, "elsewhere");
    let pp = PostParams::default();
    api.create(&pp, &config_map("before")).await.unwrap();
    let from = api
        .list(&ListParams::default())
        .await
        .unwrap()
        .metadata
        .resource_version
        .unwrap();
    // Changes that land after the list but before the watch is opened, and
    // one in another namespace that this watch must not see.
    api.create(&pp, &config_map("gap-1")).await.unwrap();
    other.create(&pp, &config_map("not-mine")).await.unwrap();
    api.create(&pp, &config_map("gap-2")).await.unwrap();

    let mut stream = api
        .watch(&WatchParams::default(), &from)
        .await
        .unwrap()
        .boxed();
    let mut seen = Vec::new();
    while seen.len() < 3 {
        if seen.len() == 2 {
            api.create(&pp, &config_map("after")).await.unwrap();
        }
        match stream.try_next().await.unwrap() {
            Some(WatchEvent::Added(cm)) => seen.push(cm.name_any()),
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(seen, ["gap-1", "gap-2", "after"]);
}

#[tokio::test]
async fn a_watch_from_the_latest_version_sees_only_later_changes() {
    let api: Api<ConfigMap> = Api::namespaced(client(), "default");
    let pp = PostParams::default();
    let created = api.create(&pp, &config_map("old")).await.unwrap();
    let rv = created.resource_version().unwrap();
    let mut stream = api
        .watch(&WatchParams::default(), &rv)
        .await
        .unwrap()
        .boxed();
    api.create(&pp, &config_map("new")).await.unwrap();
    match stream.try_next().await.unwrap() {
        Some(WatchEvent::Added(cm)) => assert_eq!(cm.name_any(), "new"),
        other => panic!("unexpected {other:?}"),
    }
}
