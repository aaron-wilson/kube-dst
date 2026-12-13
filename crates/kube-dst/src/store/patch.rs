//! PATCH: JSON merge patch, JSON patch, and an approximation of server-side apply.

use rand_core::RngCore;
use serde_json::Value;

use super::update::Part;
use super::{ObjectKey, Store, StoreError};

/// A patch request body, by content type.
#[derive(Debug, Clone, PartialEq)]
pub enum Patch {
    /// `application/merge-patch+json` (RFC 7396): objects merge, `null` deletes,
    /// anything else replaces.
    Merge(Value),
    /// `application/json-patch+json` (RFC 6902): a list of operations applied
    /// all or nothing.
    Json(Value),
    /// `application/apply-patch+yaml`, approximated as a merge patch that
    /// creates the object when it does not exist. Field ownership is not
    /// tracked, so conflicts between managers are never reported.
    Apply(Value),
}

/// Which endpoint the patch arrived on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatchTarget {
    /// The object itself; `status` is left alone for kinds with the subresource.
    Main,
    /// The status subresource; only `status` changes.
    Status,
}

impl Patch {
    /// Applies the patch to `doc`, all or nothing.
    pub fn apply_to(&self, doc: &mut Value) -> Result<(), StoreError> {
        match self {
            Self::Merge(patch) | Self::Apply(patch) => {
                json_patch::merge(doc, patch);
                Ok(())
            }
            Self::Json(ops) => {
                let ops: json_patch::Patch = serde_json::from_value(ops.clone())
                    .map_err(|e| StoreError::BadRequest(format!("malformed JSON patch: {e}")))?;
                json_patch::patch(doc, &ops)
                    .map_err(|e| StoreError::Invalid(format!("JSON patch failed: {e}")))
            }
        }
    }
}

impl Store {
    /// Patches the object at `key`. The patched document goes through the same
    /// checks as a replace, so a `resourceVersion` the patch sets is a
    /// precondition, and server-owned fields cannot be changed. An apply patch
    /// for a missing object creates it.
    pub fn patch(
        &mut self,
        key: &ObjectKey,
        patch: &Patch,
        target: PatchTarget,
        rng: &mut impl RngCore,
    ) -> Result<Value, StoreError> {
        let existing = match self.get(key) {
            Ok(existing) => existing.clone(),
            Err(StoreError::NotFound(_))
                if matches!(patch, Patch::Apply(_)) && target == PatchTarget::Main =>
            {
                let mut fresh = Value::Object(serde_json::Map::new());
                patch.apply_to(&mut fresh)?;
                super::meta::set(&mut fresh, "name", &key.name)?;
                return self.create(&key.gvk, key.namespace.as_deref(), fresh, rng);
            }
            Err(error) => return Err(error),
        };
        let mut patched = existing;
        patch.apply_to(&mut patched)?;
        let part = match target {
            PatchTarget::Main => Part::Main,
            PatchTarget::Status => Part::Status,
        };
        self.update(key, patched, part)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::Patch;

    fn merged(doc: serde_json::Value, patch: serde_json::Value) -> serde_json::Value {
        let mut doc = doc;
        Patch::Merge(patch).apply_to(&mut doc).unwrap();
        doc
    }

    /// The examples from RFC 7396, appendix A.
    #[test]
    fn merge_patch_matches_the_rfc_examples() {
        let cases = [
            (json!({"a":"b"}), json!({"a":"c"}), json!({"a":"c"})),
            (json!({"a":"b"}), json!({"b":"c"}), json!({"a":"b","b":"c"})),
            (json!({"a":"b"}), json!({"a":null}), json!({})),
            (
                json!({"a":"b","b":"c"}),
                json!({"a":null}),
                json!({"b":"c"}),
            ),
            (json!({"a":["b"]}), json!({"a":"c"}), json!({"a":"c"})),
            (json!({"a":"c"}), json!({"a":["b"]}), json!({"a":["b"]})),
            (
                json!({"a":{"b":"c"}}),
                json!({"a":{"b":"d","c":null}}),
                json!({"a":{"b":"d"}}),
            ),
            (json!({"a":[{"b":"c"}]}), json!({"a":[1]}), json!({"a":[1]})),
            (json!(["a", "b"]), json!(["c", "d"]), json!(["c", "d"])),
            (json!({"a":"b"}), json!(["c"]), json!(["c"])),
            (json!({"a":"foo"}), json!(null), json!(null)),
            (json!({"a":"foo"}), json!("bar"), json!("bar")),
            (json!({"e":null}), json!({"a":1}), json!({"e":null,"a":1})),
            (json!([1, 2]), json!({"a":"b","c":null}), json!({"a":"b"})),
            (
                json!({}),
                json!({"a":{"bb":{"ccc":null}}}),
                json!({"a":{"bb":{}}}),
            ),
        ];
        for (doc, patch, want) in cases {
            assert_eq!(merged(doc.clone(), patch.clone()), want, "{doc} + {patch}");
        }
    }

    /// A selection of RFC 6902 behaviors, including all-or-nothing failure.
    #[test]
    fn json_patch_applies_operations_atomically() {
        let mut doc = json!({"foo": ["bar", "baz"], "n": 1});
        let ops = json!([
            {"op": "add", "path": "/foo/1", "value": "qux"},
            {"op": "remove", "path": "/n"},
            {"op": "test", "path": "/foo/0", "value": "bar"}
        ]);
        Patch::Json(ops).apply_to(&mut doc).unwrap();
        assert_eq!(doc, json!({"foo": ["bar", "qux", "baz"]}));

        let before = doc.clone();
        let failing = json!([
            {"op": "replace", "path": "/foo/0", "value": "changed"},
            {"op": "test", "path": "/foo/1", "value": "nope"}
        ]);
        assert!(Patch::Json(failing).apply_to(&mut doc).is_err());
        assert_eq!(doc, before, "a failed patch changes nothing");

        let malformed = Patch::Json(json!({"op": "add"})).apply_to(&mut doc);
        assert!(matches!(malformed, Err(super::StoreError::BadRequest(_))));
    }
}
