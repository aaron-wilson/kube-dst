//! The runner's own rules, with tiny worlds and no controller.

// Shared helpers here are assertions; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use k8s_openapi::api::core::v1::ConfigMap;
use kube::api::ObjectMeta;
use kube_dst::{ExternalService, Sim, actors};
use serde_json::{Value, json};

fn config_map(name: &str) -> ConfigMap {
    ConfigMap {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            namespace: Some("default".to_owned()),
            ..ObjectMeta::default()
        },
        data: Some(BTreeMap::from([("k".to_owned(), "v".to_owned())])),
        ..ConfigMap::default()
    }
}

#[derive(Default)]
struct Counter(AtomicU64);

impl ExternalService for Counter {
    fn state(&self) -> Value {
        json!(self.0.load(Ordering::Relaxed))
    }
    fn reset(&self) {
        self.0.store(0, Ordering::Relaxed);
    }
}

#[test]
fn eventually_invariants_judge_the_settled_world_and_externals() {
    let counter = Arc::new(Counter::default());
    let bumps = Arc::clone(&counter);
    let world = Sim::builder()
        .resource::<ConfigMap>()
        .external("counter", counter.clone())
        .actor(actors::create(config_map("a")))
        .actor(actors::from_fn("bumper", move |_| {
            let bumps = Arc::clone(&bumps);
            Box::pin(async move {
                bumps.0.fetch_add(1, Ordering::Relaxed);
            })
        }))
        .eventually("the config map exists", |w| {
            w.get::<ConfigMap>(Some("default"), "a").is_some()
        })
        .eventually("the counter was bumped once", |w| {
            w.external("counter") == Some(json!(1))
        })
        .run_for(Duration::from_secs(1));
    let report = world.run();
    assert!(report.trace.iter().any(|l| l.contains("\"settled\"")));
    // The next run starts from a reset counter, so it passes again.
    world.run();

    let failing = Sim::builder()
        .resource::<ConfigMap>()
        .eventually("never", |_| false)
        .run_for(Duration::from_secs(1))
        .try_run()
        .unwrap_err();
    assert_eq!(failing.invariant, "never");
}

#[test]
fn a_world_that_never_settles_is_reported() {
    let failure = Sim::builder()
        .resource::<ConfigMap>()
        .actor(actors::from_fn("busy", |ctx| {
            Box::pin(async move {
                for i in 0u64.. {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let _ = ctx.create(&config_map(&format!("cm-{i}")));
                }
            })
        }))
        .run_for(Duration::from_secs(2))
        .settle(Duration::from_secs(5), Duration::from_secs(30))
        .try_run()
        .unwrap_err();
    assert!(
        failure.invariant.starts_with("the world settles"),
        "{failure}"
    );
}
