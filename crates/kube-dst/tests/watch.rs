//! Watch behavior through kube-runtime's `watcher`, which is what controllers use.

// Shared helpers here are assertions; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt};
use k8s_openapi::api::core::v1::ConfigMap;
use kube::api::{DeleteParams, ObjectMeta, PostParams, WatchEvent, WatchParams};
use kube::runtime::watcher::{self, Event};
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

/// Renders watcher events as short strings for order assertions.
fn describe(event: &Event<ConfigMap>) -> String {
    match event {
        Event::Init => "Init".into(),
        Event::InitApply(cm) => format!("InitApply {}", cm.name_any()),
        Event::InitDone => "InitDone".into(),
        Event::Apply(cm) => format!("Apply {}", cm.name_any()),
        Event::Delete(cm) => format!("Delete {}", cm.name_any()),
    }
}

async fn watcher_sees(config: watcher::Config) -> Vec<String> {
    let api: Api<ConfigMap> = Api::namespaced(client(), "default");
    let pp = PostParams::default();
    api.create(&pp, &config_map("existing")).await.unwrap();

    let mut events = watcher::watcher(api.clone(), config).boxed();
    let mut seen = Vec::new();
    // Drain the initial sync before changing anything.
    while seen.last().map(String::as_str) != Some("InitDone") {
        seen.push(describe(&events.try_next().await.unwrap().unwrap()));
    }
    api.create(&pp, &config_map("new")).await.unwrap();
    api.delete("existing", &DeleteParams::default())
        .await
        .unwrap();
    for _ in 0..2 {
        seen.push(describe(&events.try_next().await.unwrap().unwrap()));
    }
    seen
}

#[tokio::test]
async fn watcher_lists_then_follows_changes() {
    let seen = watcher_sees(watcher::Config::default()).await;
    assert_eq!(
        seen,
        [
            "Init",
            "InitApply existing",
            "InitDone",
            "Apply new",
            "Delete existing"
        ]
    );
}

#[tokio::test]
async fn watcher_streaming_list_ends_initial_events_with_a_bookmark() {
    let seen = watcher_sees(watcher::Config::default().streaming_lists()).await;
    assert_eq!(
        seen,
        [
            "Init",
            "InitApply existing",
            "InitDone",
            "Apply new",
            "Delete existing"
        ]
    );
}

#[tokio::test]
async fn watch_without_version_starts_with_current_state() {
    let api: Api<ConfigMap> = Api::namespaced(client(), "default");
    api.create(&PostParams::default(), &config_map("a"))
        .await
        .unwrap();
    let mut stream = api
        .watch(&WatchParams::default(), "0")
        .await
        .unwrap()
        .boxed();
    match stream.try_next().await.unwrap() {
        Some(WatchEvent::Added(cm)) => assert_eq!(cm.name_any(), "a"),
        other => panic!("expected ADDED a, got {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn watch_ends_at_its_timeout_in_virtual_time() {
    let api: Api<ConfigMap> = Api::namespaced(client(), "default");
    let params = WatchParams::default().timeout(5);
    let mut stream = api.watch(&params, "0").await.unwrap().boxed();
    let started = tokio::time::Instant::now();
    assert!(stream.try_next().await.unwrap().is_none());
    assert_eq!(started.elapsed(), Duration::from_secs(5));
}

#[tokio::test]
async fn watch_rejects_a_malformed_version() {
    let api: Api<ConfigMap> = Api::namespaced(client(), "default");
    match api.watch(&WatchParams::default(), "abc").await {
        Err(kube::Error::Api(status)) => assert_eq!(status.code, 400),
        Err(other) => panic!("expected a 400 Status, got {other:?}"),
        Ok(_) => panic!("expected a 400 Status, got a stream"),
    }
}

/// A watch from a compacted version gets an `ERROR` event with code 410 and the
/// stream ends, as from a real API server; kube's watcher re-lists after it.
#[tokio::test]
async fn a_watch_from_a_compacted_version_is_gone_and_the_watcher_relists() {
    let mut registry = Registry::new();
    registry.register::<ConfigMap>();
    let cluster = Cluster::new(0);
    let api: Api<ConfigMap> = Api::namespaced(
        ApiServer::new(cluster.clone(), registry).client("default"),
        "default",
    );
    let pp = PostParams::default();
    for name in ["a", "b", "c"] {
        api.create(&pp, &config_map(name)).await.unwrap();
    }
    cluster.with(|store, _| store.compact(2));

    let mut stream = api
        .watch(&WatchParams::default(), "1")
        .await
        .unwrap()
        .boxed();
    match stream.try_next().await {
        Ok(Some(WatchEvent::Error(status))) => assert_eq!(status.code, 410),
        other => panic!("expected a 410 ERROR event, got {other:?}"),
    }
    assert!(stream.try_next().await.unwrap().is_none());

    let mut events = watcher::watcher(api.clone(), watcher::Config::default()).boxed();
    let mut seen = Vec::new();
    while seen.last().map(String::as_str) != Some("InitDone") {
        seen.push(describe(&events.try_next().await.unwrap().unwrap()));
    }
    assert_eq!(
        seen,
        [
            "Init",
            "InitApply a",
            "InitApply b",
            "InitApply c",
            "InitDone"
        ]
    );
}

#[tokio::test]
async fn an_exact_list_returns_the_past() {
    let api: Api<ConfigMap> = Api::namespaced(client(), "default");
    let pp = PostParams::default();
    let first = api.create(&pp, &config_map("a")).await.unwrap();
    api.create(&pp, &config_map("b")).await.unwrap();
    let rv = first.metadata.resource_version.unwrap();
    let lp = kube::api::ListParams::default()
        .at(&rv)
        .matching(kube::api::VersionMatch::Exact);
    let past = api.list(&lp).await.unwrap();
    let names: Vec<String> = past.items.iter().map(ResourceExt::name_any).collect();
    assert_eq!(names, ["a"]);
    assert_eq!(past.metadata.resource_version, Some(rv));
}
