use serde_json::{Value, json};

use super::Selection;

fn obj(name: &str, ns: &str, labels: Value) -> Value {
    json!({ "metadata": { "name": name, "namespace": ns, "labels": labels } })
}

fn selects(labels: &str, fields: &str, object: &Value) -> bool {
    Selection::parse(Some(labels), Some(fields))
        .unwrap()
        .matches(object)
}

#[test]
fn label_operators_follow_kubernetes_semantics() {
    let web = obj("a", "ns", json!({ "app": "web", "tier": "front" }));
    let bare = obj("b", "ns", json!({}));
    let table = [
        ("app=web", true, false),
        ("app==web", true, false),
        ("app!=web", false, true),
        ("app in (web, api)", true, false),
        ("app notin (api)", true, true),
        ("app", true, false),
        ("!app", false, true),
        ("app=web,tier=front", true, false),
        ("app in (web,api),!missing", true, false),
        ("tier!=back", true, true),
        ("", true, true),
    ];
    for (selector, on_web, on_bare) in table {
        assert_eq!(selects(selector, "", &web), on_web, "{selector} on web");
        assert_eq!(selects(selector, "", &bare), on_bare, "{selector} on bare");
    }
}

#[test]
fn field_selectors_cover_name_and_namespace_only() {
    let a = obj("a", "ns", json!({}));
    assert!(selects("", "metadata.name=a", &a));
    assert!(selects("", "metadata.name==a,metadata.namespace=ns", &a));
    assert!(!selects("", "metadata.namespace!=ns", &a));
    assert!(Selection::parse(None, Some("spec.nodeName=x")).is_err());
    assert!(Selection::parse(None, Some("metadata.name")).is_err());
}

#[test]
fn malformed_label_selectors_are_errors() {
    for bad in [
        "app in web",
        "app in (web",
        "app)",
        "a,,b",
        "x > 3",
        "app foo (a)",
    ] {
        assert!(Selection::parse(Some(bad), None).is_err(), "{bad}");
    }
}
