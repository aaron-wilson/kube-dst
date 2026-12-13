//! Watch requests: a newline-delimited stream of `WatchEvent` JSON objects,
//! replayed from the store's event log and then followed live.

use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::time::Duration;

use bytes::Bytes;
use futures::stream;
use http::{HeaderValue, Response, header::CONTENT_TYPE};
use http_body::Frame;
use http_body_util::{BodyExt, StreamBody};
use serde_json::{Value, json};
use tokio::time::Instant;

use super::registry::ResourceType;
use super::response::{self, ResponseBody};
use crate::cluster::Cluster;
use crate::selector::Selection;
use crate::store::{EventKind, Gvk, StoreEvent};

/// Server-side watch duration when the client sends no `timeoutSeconds`. Real
/// servers pick a random value of at least 30 minutes; a fixed one keeps runs
/// deterministic.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(1800);

/// Annotation on the bookmark that ends the initial events of a streaming list.
const INITIAL_EVENTS_END: &str = "k8s.io/initial-events-end";

struct Follow {
    cluster: Cluster,
    gvk: Gvk,
    namespace: Option<String>,
    seen: u64,
    pending: VecDeque<Bytes>,
    selection: Selection,
    deadline: Instant,
}

pub(crate) fn watch(
    cluster: &Cluster,
    rt: &ResourceType,
    namespace: Option<&str>,
    query: &BTreeMap<String, String>,
    selection: Selection,
) -> Response<ResponseBody> {
    let from = match query.get("resourceVersion").map(String::as_str) {
        None | Some("" | "0") => None,
        Some(rv) => match rv.parse::<u64>() {
            Ok(rv) => Some(rv),
            Err(_) => return response::bad_request(&format!("invalid resourceVersion {rv:?}")),
        },
    };
    let timeout = match query.get("timeoutSeconds") {
        None => DEFAULT_TIMEOUT,
        Some(secs) => match secs.parse::<u64>() {
            Ok(secs) => Duration::from_secs(secs),
            Err(_) => return response::bad_request(&format!("invalid timeoutSeconds {secs:?}")),
        },
    };
    let streaming_list = query.get("sendInitialEvents").is_some_and(|v| v == "true");

    let (seen, pending) = cluster.read(|store| match from {
        Some(rv) => (rv, VecDeque::new()),
        // Without a version the watch starts with the current state, sent as
        // synthetic ADDED events, then follows from the current version.
        None => {
            let current = store.resource_version();
            let mut lines: VecDeque<Bytes> = store
                .list(&rt.gvk, namespace)
                .items
                .iter()
                .filter(|obj| selection.matches(obj))
                .map(|obj| line(EventKind::Added.wire_name(), obj))
                .collect();
            if streaming_list {
                lines.push_back(initial_events_end(rt, current));
            }
            (current, lines)
        }
    });

    let follow = Follow {
        cluster: cluster.clone(),
        gvk: rt.gvk.clone(),
        namespace: namespace.map(str::to_owned),
        seen,
        pending,
        selection,
        deadline: Instant::now() + timeout,
    };
    let frames = stream::unfold(follow, next_frame);
    let mut reply = Response::new(StreamBody::new(frames).boxed_unsync());
    reply
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    reply
}

async fn next_frame(mut f: Follow) -> Option<(Result<Frame<Bytes>, Infallible>, Follow)> {
    loop {
        if let Some(bytes) = f.pending.pop_front() {
            return Some((Ok(Frame::data(bytes)), f));
        }
        // Register for the next change before reading, so a change landing
        // after the read still wakes the wait below.
        let cluster = f.cluster.clone();
        let changed = cluster.changes().notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let (lines, version) = f.cluster.read(|store| {
            let lines: Vec<Bytes> = store
                .events_since(f.seen, &f.gvk, f.namespace.as_deref())
                .filter_map(|e| as_seen_through(&f.selection, e))
                .map(|(kind, obj)| line(kind, obj))
                .collect();
            (lines, store.resource_version())
        });
        f.seen = f.seen.max(version);
        if !lines.is_empty() {
            f.pending.extend(lines);
            continue;
        }
        tokio::select! {
            biased;
            () = changed => {}
            () = tokio::time::sleep_until(f.deadline) => return None,
        }
    }
}

/// What a watch with `selection` reports for a change: objects entering the
/// selection arrive as `ADDED`, objects leaving it as `DELETED`, as on a real
/// server, and changes entirely outside it are not reported.
fn as_seen_through<'a>(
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

fn line(kind: &str, object: &Value) -> Bytes {
    let mut bytes =
        serde_json::to_vec(&json!({ "type": kind, "object": object })).unwrap_or_default();
    bytes.push(b'\n');
    Bytes::from(bytes)
}

fn initial_events_end(rt: &ResourceType, resource_version: u64) -> Bytes {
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
