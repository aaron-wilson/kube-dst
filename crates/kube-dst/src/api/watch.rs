//! Watch requests: a newline-delimited stream of `WatchEvent` JSON objects,
//! replayed from the store's event log and then followed live.

use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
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
use crate::faults::FaultLayer;
use crate::selector::Selection;
use crate::store::{EventKind, Gvk, StoreEvent};
use crate::trace::Trace;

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
    faults: Option<Arc<FaultLayer>>,
    trace: Option<(Trace, Arc<str>)>,
    /// Set once the stream has said its last word; it ends when `pending` is empty.
    ended: bool,
}

pub(crate) fn watch(
    cluster: &Cluster,
    rt: &ResourceType,
    namespace: Option<&str>,
    query: &BTreeMap<String, String>,
    selection: Selection,
    faults: Option<Arc<FaultLayer>>,
    trace: Option<(Trace, Arc<str>)>,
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

    let (seen, pending, ended) = cluster.read(|store| match from {
        // A real server answers a watch from a forgotten version with an
        // ERROR event in an otherwise normal stream, not an HTTP error.
        Some(rv) if rv < store.compacted_through() => {
            let gone = error_line(
                410,
                "Expired",
                &format!(
                    "too old resource version: {rv} ({})",
                    store.compacted_through()
                ),
            );
            (rv, VecDeque::from([gone]), true)
        }
        Some(rv) if rv > store.resource_version() => {
            let message = format!(
                "Timeout: Too large resource version: {rv}, current: {}",
                store.resource_version()
            );
            (
                rv,
                VecDeque::from([error_line(504, "Timeout", &message)]),
                true,
            )
        }
        Some(rv) => (rv, VecDeque::new(), false),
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
            (current, lines, false)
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
        faults,
        trace,
        ended,
    };
    let frames = stream::unfold(follow, next_frame);
    let mut reply = Response::new(StreamBody::new(frames).boxed_unsync());
    reply
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    reply
}

impl Follow {
    fn note(&self, fault: &str) {
        if let Some((trace, client)) = &self.trace {
            trace.record(json!({ "client": &**client, "fault": fault }));
        }
    }
}

async fn next_frame(mut f: Follow) -> Option<(Result<Frame<Bytes>, Infallible>, Follow)> {
    loop {
        if let Some(bytes) = f.pending.pop_front() {
            return Some((Ok(Frame::data(bytes)), f));
        }
        if f.ended {
            return None;
        }
        // Register for the next change before reading, so a change landing
        // after the read still wakes the wait below.
        let cluster = f.cluster.clone();
        let changed = cluster.changes().notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let (lines, version, oldest) = f.cluster.read(|store| {
            let lines: Vec<Bytes> = store
                .events_since(f.seen, &f.gvk, f.namespace.as_deref())
                .filter_map(|e| as_seen_through(&f.selection, e))
                .map(|(kind, obj)| line(kind, obj))
                .collect();
            (lines, store.resource_version(), store.compacted_through())
        });
        if f.seen < oldest {
            // History this watch still needed was compacted while it lagged.
            let message = format!("too old resource version: {} ({oldest})", f.seen);
            f.pending.push_back(error_line(410, "Expired", &message));
            f.ended = true;
            continue;
        }
        f.seen = f.seen.max(version);
        if !lines.is_empty() {
            if let Some(faults) = &f.faults {
                let what = format!("watch of {}", f.gvk.kind);
                if faults.watch_dropped(&what) {
                    f.note(&format!("{what} dropped"));
                    return None;
                }
                if let Some(delay) = faults.watch_delay(&what) {
                    let ms = delay.as_millis();
                    f.note(&format!("{what} delayed {ms} ms"));
                    tokio::time::sleep(delay).await;
                }
            }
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

/// A watch `ERROR` event carrying a `Status`.
fn error_line(code: u16, reason: &str, message: &str) -> Bytes {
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
