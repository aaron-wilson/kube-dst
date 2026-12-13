mod history;
mod lifecycle;
mod status;

use rand_chacha::ChaCha8Rng;
use rand_core::{RngCore, SeedableRng};
use serde_json::{Value, json};

use super::{Gvk, ObjectKey, Store, StoreError};

fn cm() -> Gvk {
    Gvk::new("", "v1", "ConfigMap")
}

fn node() -> Gvk {
    Gvk::new("", "v1", "Node")
}

fn rng() -> ChaCha8Rng {
    ChaCha8Rng::seed_from_u64(7)
}

fn named(name: &str) -> Value {
    json!({ "metadata": { "name": name }, "data": { "k": "v" } })
}

fn rv(obj: &Value) -> &str {
    obj["metadata"]["resourceVersion"].as_str().unwrap()
}

fn key(name: &str) -> ObjectKey {
    ObjectKey::new(&cm(), Some("ns"), name)
}

type Expect = fn(&StoreError) -> bool;

/// Returns the same bytes forever, forcing generateName collisions.
struct Constant;

impl RngCore for Constant {
    fn next_u32(&mut self) -> u32 {
        0
    }
    fn next_u64(&mut self) -> u64 {
        0
    }
    fn fill_bytes(&mut self, dst: &mut [u8]) {
        dst.fill(0);
    }
}

#[test]
fn create_assigns_identity_and_versions() {
    let mut store = Store::new();
    let a = store
        .create(&cm(), Some("ns"), named("a"), &mut rng())
        .unwrap();
    let b = store
        .create(&cm(), Some("ns"), named("b"), &mut rng())
        .unwrap();
    assert_eq!(rv(&a), "1");
    assert_eq!(rv(&b), "2");
    assert_eq!(a["apiVersion"], "v1");
    assert_eq!(a["kind"], "ConfigMap");
    assert_eq!(a["metadata"]["namespace"], "ns");
    assert_eq!(a["metadata"]["uid"].as_str().unwrap().len(), 36);
    assert_eq!(store.resource_version(), 2);
}

#[test]
fn cluster_scoped_create_drops_namespace() {
    let mut store = Store::new();
    let body = json!({ "metadata": { "name": "n1", "namespace": "ignored" } });
    let n = store.create(&node(), None, body, &mut rng()).unwrap();
    assert!(n["metadata"].get("namespace").is_none());
    assert!(store.get(&ObjectKey::new(&node(), None, "n1")).is_ok());
}

#[test]
fn generate_name_is_deterministic_per_seed() {
    let body = || json!({ "metadata": { "generateName": "job-" } });
    let mut first = Store::new();
    let mut second = Store::new();
    let a = first.create(&cm(), Some("ns"), body(), &mut rng()).unwrap();
    let b = second
        .create(&cm(), Some("ns"), body(), &mut rng())
        .unwrap();
    let name = a["metadata"]["name"].as_str().unwrap();
    assert_eq!(name, b["metadata"]["name"].as_str().unwrap());
    assert_eq!(name.len(), "job-".len() + 5);
    assert!(
        name[4..]
            .bytes()
            .all(|c| super::names::SUFFIX_ALPHABET.contains(&c))
    );
}

#[test]
fn generate_name_gives_up_after_repeated_collisions() {
    let mut store = Store::new();
    let body = || json!({ "metadata": { "generateName": "job-" } });
    store
        .create(&cm(), Some("ns"), body(), &mut Constant)
        .unwrap();
    let err = store
        .create(&cm(), Some("ns"), body(), &mut Constant)
        .unwrap_err();
    assert!(matches!(err, StoreError::AlreadyExists(_)));
}

#[test]
fn create_rejections() {
    let cases: [(&str, Value, Option<&str>, Expect); 6] = [
        ("duplicate", named("a"), Some("ns"), |e| {
            matches!(e, StoreError::AlreadyExists(_))
        }),
        ("no name", json!({ "metadata": {} }), Some("ns"), |e| {
            matches!(e, StoreError::Invalid(_))
        }),
        (
            "rv set",
            json!({ "metadata": { "name": "x", "resourceVersion": "3" } }),
            Some("ns"),
            |e| matches!(e, StoreError::Invalid(_)),
        ),
        (
            "ns mismatch",
            json!({ "metadata": { "name": "x", "namespace": "other" } }),
            Some("ns"),
            |e| matches!(e, StoreError::BadRequest(_)),
        ),
        (
            "kind mismatch",
            json!({ "kind": "Secret", "metadata": { "name": "x" } }),
            Some("ns"),
            |e| matches!(e, StoreError::BadRequest(_)),
        ),
        ("not an object", json!([1, 2]), Some("ns"), |e| {
            matches!(e, StoreError::BadRequest(_))
        }),
    ];
    for (label, body, ns, expected) in cases {
        let mut store = Store::new();
        store
            .create(&cm(), Some("ns"), named("a"), &mut rng())
            .unwrap();
        let err = store.create(&cm(), ns, body, &mut rng()).unwrap_err();
        assert!(expected(&err), "{label}: unexpected {err:?}");
        assert_eq!(
            store.resource_version(),
            1,
            "{label}: rejected create must not bump rv"
        );
    }
}

#[test]
fn get_missing_is_not_found() {
    let err = Store::new().get(&key("nope")).unwrap_err();
    assert_eq!(err, StoreError::NotFound(Box::new(key("nope"))));
}

#[test]
fn list_filters_by_kind_and_namespace_in_order() {
    let mut store = Store::new();
    let mut r = rng();
    store.create(&cm(), Some("b"), named("z"), &mut r).unwrap();
    store.create(&cm(), Some("a"), named("y"), &mut r).unwrap();
    store.create(&cm(), Some("a"), named("x"), &mut r).unwrap();
    store.create(&node(), None, named("n"), &mut r).unwrap();

    let names = |items: &[Value]| -> Vec<String> {
        items
            .iter()
            .map(|o| o["metadata"]["name"].as_str().unwrap().to_owned())
            .collect()
    };
    let all = store.list(&cm(), None);
    assert_eq!(names(&all.items), ["x", "y", "z"]);
    assert_eq!(all.resource_version, 4);
    assert_eq!(names(&store.list(&cm(), Some("a")).items), ["x", "y"]);
    assert!(store.list(&cm(), Some("c")).items.is_empty());
}

#[test]
fn replace_honors_resource_version_precondition() {
    let mut store = Store::new();
    let created = store
        .create(&cm(), Some("ns"), named("a"), &mut rng())
        .unwrap();

    let mut update = created.clone();
    update["data"]["k"] = json!("v2");
    let updated = store.replace(&key("a"), update.clone()).unwrap();
    assert_eq!(rv(&updated), "2");
    assert_eq!(updated["metadata"]["uid"], created["metadata"]["uid"]);

    let err = store.replace(&key("a"), update).unwrap_err();
    assert!(
        matches!(err, StoreError::Conflict { .. }),
        "stale rv: {err:?}"
    );
}

#[test]
fn replace_without_version_is_unconditional_and_keeps_server_fields() {
    let mut store = Store::new();
    let created = store
        .create(&cm(), Some("ns"), named("a"), &mut rng())
        .unwrap();
    let replaced = store
        .replace(
            &key("a"),
            json!({ "metadata": { "name": "a" }, "data": { "k": "new" } }),
        )
        .unwrap();
    assert_eq!(rv(&replaced), "2");
    assert_eq!(replaced["metadata"]["uid"], created["metadata"]["uid"]);
    assert_eq!(replaced["metadata"]["namespace"], "ns");
}

#[test]
fn identical_replace_is_a_no_op() {
    let mut store = Store::new();
    let created = store
        .create(&cm(), Some("ns"), named("a"), &mut rng())
        .unwrap();
    let same = store.replace(&key("a"), created.clone()).unwrap();
    assert_eq!(same, created);
    assert_eq!(store.resource_version(), 1);
}

#[test]
fn replace_rejections() {
    let cases: [(&str, ObjectKey, Value, Expect); 5] = [
        ("missing", key("b"), named("b"), |e| {
            matches!(e, StoreError::NotFound(_))
        }),
        ("name mismatch", key("a"), named("other"), |e| {
            matches!(e, StoreError::BadRequest(_))
        }),
        (
            "uid mismatch",
            key("a"),
            json!({ "metadata": { "name": "a", "uid": "x" } }),
            |e| matches!(e, StoreError::Conflict { .. }),
        ),
        (
            "malformed rv",
            key("a"),
            json!({ "metadata": { "name": "a", "resourceVersion": "abc" } }),
            |e| matches!(e, StoreError::BadRequest(_)),
        ),
        (
            "ns mismatch",
            key("a"),
            json!({ "metadata": { "name": "a", "namespace": "other" } }),
            |e| matches!(e, StoreError::BadRequest(_)),
        ),
    ];
    for (label, k, body, expected) in cases {
        let mut store = Store::new();
        store
            .create(&cm(), Some("ns"), named("a"), &mut rng())
            .unwrap();
        let err = store.replace(&k, body).unwrap_err();
        assert!(expected(&err), "{label}: unexpected {err:?}");
        assert_eq!(
            store.resource_version(),
            1,
            "{label}: rejected replace must not bump rv"
        );
    }
}

#[test]
fn delete_removes_and_bumps_version() {
    let mut store = Store::new();
    store
        .create(&cm(), Some("ns"), named("a"), &mut rng())
        .unwrap();
    let deleted = store.delete(&key("a")).unwrap();
    assert_eq!(rv(&deleted), "2");
    assert_eq!(
        store.get(&key("a")).unwrap_err(),
        StoreError::NotFound(Box::new(key("a")))
    );
    assert_eq!(
        store.delete(&key("a")).unwrap_err(),
        StoreError::NotFound(Box::new(key("a")))
    );
    assert_eq!(store.resource_version(), 2);
}

#[test]
fn every_change_is_logged_in_order() {
    use super::EventKind::{Added, Deleted, Modified};
    let mut store = Store::new();
    let mut r = rng();
    let a = store.create(&cm(), Some("ns"), named("a"), &mut r).unwrap();
    store.create(&node(), None, named("n"), &mut r).unwrap();
    store.replace(&key("a"), a.clone()).unwrap(); // no-op: not logged
    let mut changed = a;
    changed["data"]["k"] = json!("v2");
    store.replace(&key("a"), changed).unwrap();
    store.delete(&key("a")).unwrap();

    let log: Vec<_> = store
        .events_since(0, &cm(), None)
        .map(|e| (e.resource_version, e.kind, rv(&e.object).to_owned()))
        .collect();
    assert_eq!(
        log,
        [
            (1, Added, "1".into()),
            (3, Modified, "3".into()),
            (4, Deleted, "4".into())
        ]
    );
    assert_eq!(store.events_since(3, &cm(), None).count(), 1);
    assert_eq!(store.events_since(0, &cm(), Some("other")).count(), 0);
    assert_eq!(store.events_since(0, &node(), None).count(), 1);
}
