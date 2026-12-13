use serde_json::{Value, json};

use crate::store::{DeleteOptions, Gvk, ObjectKey, Propagation, Store, StoreError};
use rand_chacha::ChaCha8Rng;
use rand_core::SeedableRng;

fn cm() -> Gvk {
    Gvk::new("", "v1", "ConfigMap")
}

fn key(name: &str) -> ObjectKey {
    ObjectKey::new(&cm(), Some("ns"), name)
}

/// Creates with randomness that differs per call, so every object gets its own
/// uid, as it would from a cluster's single RNG stream.
fn create(store: &mut Store, body: Value) -> Value {
    let mut rng = ChaCha8Rng::seed_from_u64(store.resource_version());
    store.create(&cm(), Some("ns"), body, &mut rng).unwrap()
}

fn owned_by(name: &str, owners: &[&Value]) -> Value {
    let refs: Vec<Value> = owners
        .iter()
        .map(|o| json!({ "apiVersion": "v1", "kind": "ConfigMap", "name": o["metadata"]["name"], "uid": o["metadata"]["uid"] }))
        .collect();
    json!({ "metadata": { "name": name, "ownerReferences": refs } })
}

fn exists(store: &Store, name: &str) -> bool {
    store.get(&key(name)).is_ok()
}

#[test]
fn finalizers_hold_a_deleted_object_until_the_last_is_removed() {
    let mut store = Store::new();
    store.set_clock(42);
    create(
        &mut store,
        json!({ "metadata": { "name": "f", "finalizers": ["a", "b"] } }),
    );
    let marked = store.delete(&key("f")).unwrap();
    assert_eq!(
        marked["metadata"]["deletionTimestamp"],
        "2026-01-01T00:00:42Z"
    );
    assert_eq!(marked["metadata"]["generation"], 2);
    assert!(exists(&store, "f"));
    assert_eq!(
        store.delete(&key("f")).unwrap(),
        marked,
        "deleting again changes nothing"
    );

    let mut one_left = marked.clone();
    one_left["metadata"]["finalizers"] = json!(["b"]);
    let held = store.replace(&key("f"), one_left).unwrap();
    assert_eq!(
        held["metadata"]["deletionTimestamp"],
        "2026-01-01T00:00:42Z"
    );
    assert!(exists(&store, "f"));

    let mut none_left = held;
    none_left["metadata"]["finalizers"] = json!([]);
    store.replace(&key("f"), none_left).unwrap();
    assert!(!exists(&store, "f"));
}

#[test]
fn a_terminating_object_accepts_no_new_finalizers_and_keeps_its_timestamp() {
    let mut store = Store::new();
    create(
        &mut store,
        json!({ "metadata": { "name": "f", "finalizers": ["a"] } }),
    );
    let marked = store.delete(&key("f")).unwrap();
    let mut more = marked.clone();
    more["metadata"]["finalizers"] = json!(["a", "new"]);
    assert!(matches!(
        store.replace(&key("f"), more),
        Err(StoreError::Invalid(_))
    ));
    let mut undelete = marked;
    undelete["metadata"]["deletionTimestamp"] = Value::Null;
    let kept = store.replace(&key("f"), undelete).unwrap();
    assert!(kept["metadata"]["deletionTimestamp"].is_string());
}

#[test]
fn background_deletion_collects_dependents_with_no_other_owner() {
    let mut store = Store::new();
    let owner = create(&mut store, json!({ "metadata": { "name": "owner" } }));
    let other = create(&mut store, json!({ "metadata": { "name": "other" } }));
    create(&mut store, owned_by("child", &[&owner]));
    create(&mut store, owned_by("shared", &[&owner, &other]));
    let child = store.get(&key("child")).unwrap().clone();
    create(&mut store, owned_by("grandchild", &[&child]));

    store.delete(&key("owner")).unwrap();
    assert!(!exists(&store, "child"));
    assert!(!exists(&store, "grandchild"), "the cascade continues");
    assert!(exists(&store, "shared"), "another owner still lives");
}

#[test]
fn a_dependent_with_finalizers_is_only_marked() {
    let mut store = Store::new();
    let owner = create(&mut store, json!({ "metadata": { "name": "owner" } }));
    let mut child = owned_by("child", &[&owner]);
    child["metadata"]["finalizers"] = json!(["hold"]);
    create(&mut store, child);
    store.delete(&key("owner")).unwrap();
    let child = store.get(&key("child")).unwrap();
    assert!(child["metadata"]["deletionTimestamp"].is_string());
}

#[test]
fn orphan_and_foreground_propagation() {
    let mut store = Store::new();
    let owner = create(&mut store, json!({ "metadata": { "name": "owner" } }));
    create(&mut store, owned_by("kept", &[&owner]));
    let orphan = DeleteOptions {
        propagation: Propagation::Orphan,
        ..DeleteOptions::default()
    };
    store.delete_with(&key("owner"), &orphan).unwrap();
    let kept = store.get(&key("kept")).unwrap();
    assert_eq!(kept["metadata"]["ownerReferences"], json!([]));

    let owner = create(&mut store, json!({ "metadata": { "name": "owner2" } }));
    create(&mut store, owned_by("first", &[&owner]));
    let foreground = DeleteOptions {
        propagation: Propagation::Foreground,
        ..DeleteOptions::default()
    };
    let before = store.resource_version();
    store.delete_with(&key("owner2"), &foreground).unwrap();
    let order: Vec<&str> = store
        .changes_since(before)
        .iter()
        .map(|e| e.key.name.as_str())
        .collect();
    assert_eq!(order, ["first", "owner2"], "dependents go first");
}

#[test]
fn delete_preconditions_are_checked() {
    let mut store = Store::new();
    let obj = create(&mut store, json!({ "metadata": { "name": "p" } }));
    let wrong_uid = DeleteOptions {
        uid: Some("nope".into()),
        ..DeleteOptions::default()
    };
    assert!(matches!(
        store.delete_with(&key("p"), &wrong_uid),
        Err(StoreError::Conflict { .. })
    ));
    let stale = DeleteOptions {
        resource_version: Some("0".into()),
        ..DeleteOptions::default()
    };
    assert!(matches!(
        store.delete_with(&key("p"), &stale),
        Err(StoreError::Conflict { .. })
    ));
    let right = DeleteOptions {
        uid: obj["metadata"]["uid"].as_str().map(str::to_owned),
        resource_version: obj["metadata"]["resourceVersion"]
            .as_str()
            .map(str::to_owned),
        ..DeleteOptions::default()
    };
    store.delete_with(&key("p"), &right).unwrap();
    assert!(!exists(&store, "p"));
}

#[test]
fn creation_is_timestamped_by_the_virtual_clock() {
    let mut store = Store::new();
    store.set_clock(61);
    let obj = create(
        &mut store,
        json!({ "metadata": { "name": "t", "creationTimestamp": "1999-01-01T00:00:00Z" } }),
    );
    assert_eq!(obj["metadata"]["creationTimestamp"], "2026-01-01T00:01:01Z");
}
