//! The watch wire format: newline-delimited `WatchEvent` JSON lines.

use bytes::Bytes;
use serde_json::{Value, json};

use super::registry::ResourceType;
use crate::selector::Selection;
use crate::store::{EventKind, StoreEvent};

/// Annotation on the bookmark that ends the initial events of a streaming list.
const INITIAL_EVENTS_END: &str = "k8s.io/initial-events-end";

/// What a watch with `selection` reports for a change: objects entering the
/// selection arrive as `ADDED`, objects leaving it as `DELETED`, as on a real
/// server, and changes entirely outside it are not reported.
pub(super) fn as_seen_through<'a>(
    selection: &Selection,
    event: &'a StoreEvent,
) -> Option<(&'static str, &'a Value)> {
    let was = event
        .previous
        .as_ref()
        .is_some_and(|p| selection.matches(p));
    let is = event.kind != EventKind::Deleted && selection.matches(&event.object);
    let kind = match (was, is) {
        (false, true) => EventKind::Added,
        (true, true) => EventKind::Modified,
        (true, false) => EventKind::Deleted,
        (false, false) => return None,
    };
    Some((kind.wire_name(), &event.object))
}

pub(super) fn line(kind: &str, object: &Value) -> Bytes {
    let mut bytes =
        serde_json::to_vec(&json!({ "type": kind, "object": object })).unwrap_or_default();
    bytes.push(b'\n');
    Bytes::from(bytes)
}

/// A watch `ERROR` event carrying a `Status`.
pub(super) fn error_line(code: u16, reason: &str, message: &str) -> Bytes {
    let status = json!({
        "kind": "Status",
        "apiVersion": "v1",
        "metadata": {},
        "status": "Failure",
        "message": message,
        "reason": reason,
        "code": code,
    });
    line("ERROR", &status)
}

pub(super) fn initial_events_end(rt: &ResourceType, resource_version: u64) -> Bytes {
    let bookmark = json!({
        "apiVersion": rt.gvk.api_version(),
        "kind": rt.gvk.kind,
        "metadata": {
            "resourceVersion": resource_version.to_string(),
            "annotations": { INITIAL_EVENTS_END: "true" },
        },
    });
    line("BOOKMARK", &bookmark)
}
