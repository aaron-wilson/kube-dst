use serde_json::{Value, json};

use super::rng;
use crate::store::{Gvk, ObjectKey, Store, StoreError};

fn widget() -> Gvk {
    Gvk::new("example.com", "v1", "Widget")
}

fn key() -> ObjectKey {
    ObjectKey::new(&widget(), Some("ns"), "w")
}

fn body(size: u64, phase: Option<&str>) -> Value {
    let mut obj = json!({ "metadata": { "name": "w" }, "spec": { "size": size } });
    if let Some(phase) = phase {
        obj["status"] = json!({ "phase": phase });
    }
    obj
}

/// A store serving the status subresource for widgets, holding widget `w`.
fn store_with_widget() -> Store {
    let mut store = Store::new();
    store.serve_status(&widget());
    store
        .create(&widget(), Some("ns"), body(1, Some("Ignored")), &mut rng())
        .unwrap();
    store
}

#[test]
fn create_drops_status_for_kinds_with_the_subresource() {
    let store = store_with_widget();
    assert_eq!(store.get(&key()).unwrap().get("status"), None);
}

#[test]
fn main_replace_changes_spec_and_keeps_status() {
    let mut store = store_with_widget();
    store
        .replace_status(&key(), body(1, Some("Ready")))
        .unwrap();
    let replaced = store.replace(&key(), body(2, Some("Hacked"))).unwrap();
    assert_eq!(replaced["spec"]["size"], 2);
    assert_eq!(replaced["status"]["phase"], "Ready");
}

#[test]
fn status_replace_changes_status_and_keeps_everything_else() {
    let mut store = store_with_widget();
    let mut sent = body(99, Some("Ready"));
    sent["metadata"]["labels"] = json!({ "sneaky": "yes" });
    let replaced = store.replace_status(&key(), sent).unwrap();
    assert_eq!(replaced["status"]["phase"], "Ready");
    assert_eq!(replaced["spec"]["size"], 1);
    assert_eq!(replaced["metadata"].get("labels"), None);
    assert_eq!(replaced["metadata"]["resourceVersion"], "2");

    // A body without status clears it.
    let cleared = store.replace_status(&key(), body(1, None)).unwrap();
    assert_eq!(cleared.get("status"), None);
    assert_eq!(cleared["metadata"]["resourceVersion"], "3");
}

#[test]
fn an_unchanged_status_is_a_no_op() {
    let mut store = store_with_widget();
    store
        .replace_status(&key(), body(1, Some("Ready")))
        .unwrap();
    let again = store
        .replace_status(&key(), body(1, Some("Ready")))
        .unwrap();
    assert_eq!(again["metadata"]["resourceVersion"], "2");
    assert_eq!(store.resource_version(), 2);
}

#[test]
fn status_replace_honors_preconditions() {
    let mut store = store_with_widget();
    let mut stale = body(1, Some("Ready"));
    stale["metadata"]["resourceVersion"] = json!("0");
    assert!(matches!(
        store.replace_status(&key(), stale),
        Err(StoreError::Conflict { .. })
    ));
    let missing = ObjectKey::new(&widget(), Some("ns"), "absent");
    assert!(matches!(
        store.replace_status(&missing, json!({ "metadata": { "name": "absent" } })),
        Err(StoreError::NotFound(_))
    ));
}

#[test]
fn kinds_without_the_subresource_write_status_through_the_main_resource() {
    let mut store = Store::new();
    let created = store
        .create(&widget(), Some("ns"), body(1, Some("Set")), &mut rng())
        .unwrap();
    assert_eq!(created["status"]["phase"], "Set");
    let replaced = store.replace(&key(), body(1, Some("Changed"))).unwrap();
    assert_eq!(replaced["status"]["phase"], "Changed");
}
