use serde_json::json;

use super::rng;
use crate::store::{Gvk, ObjectKey, Store, StoreError};

fn cm() -> Gvk {
    Gvk::new("", "v1", "ConfigMap")
}

fn key(name: &str) -> ObjectKey {
    ObjectKey::new(&cm(), Some("ns"), name)
}

fn value_at(store: &Store, version: u64, name: &str) -> Option<String> {
    let state = store.state_at(version).unwrap();
    state
        .get(&key(name))
        .map(|obj| obj["data"]["v"].as_str().unwrap_or_default().to_owned())
}

#[test]
fn past_states_are_the_ones_that_really_existed() {
    let mut store = Store::new();
    let obj = |v: &str| json!({ "metadata": { "name": "a" }, "data": { "v": v } });
    store
        .create(&cm(), Some("ns"), obj("1"), &mut rng())
        .unwrap(); // rv 1
    store.replace(&key("a"), obj("2")).unwrap(); // rv 2
    store
        .create(
            &cm(),
            Some("ns"),
            json!({ "metadata": { "name": "b" } }),
            &mut rng(),
        )
        .unwrap(); // rv 3
    store.delete(&key("a")).unwrap(); // rv 4

    assert_eq!(value_at(&store, 0, "a"), None);
    assert_eq!(value_at(&store, 1, "a").as_deref(), Some("1"));
    assert_eq!(value_at(&store, 2, "a").as_deref(), Some("2"));
    assert!(value_at(&store, 2, "b").is_none());
    assert!(store.state_at(3).unwrap().contains_key(&key("b")));
    assert_eq!(value_at(&store, 4, "a"), None);
}

#[test]
fn compaction_forgets_history_but_not_the_present() {
    let mut store = Store::new();
    for name in ["a", "b", "c"] {
        let body = json!({ "metadata": { "name": name } });
        store.create(&cm(), Some("ns"), body, &mut rng()).unwrap();
    }
    store.compact(2);
    assert_eq!(store.compacted_through(), 2);
    assert!(matches!(
        store.state_at(1),
        Err(StoreError::Gone {
            requested: 1,
            oldest: 2
        })
    ));
    assert_eq!(store.state_at(2).unwrap().len(), 2);
    assert_eq!(store.state_at(3).unwrap().len(), 3);
    assert_eq!(store.changes_since(0).len(), 1, "only rv 3 is still logged");
    store.compact(1);
    assert_eq!(store.compacted_through(), 2, "compaction never moves back");
}
