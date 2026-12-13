//! The simulated Kubernetes API server, exposed as a `tower::Service` so an
//! ordinary `kube::Client` can be built on top of it with no network involved.

mod handlers;
mod reads;
mod registry;
mod request;
mod response;
mod watch;

pub use registry::{Registry, ResourceType, ScopeKind};
pub use response::ResponseBody;

use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use http::{Method, Request, Response};
use http_body_util::BodyExt;
use tower::Service;

use crate::cluster::Cluster;
use crate::faults::FaultLayer;
use crate::selector::Selection;
use crate::sim::CrashSwitch;
use crate::store::PatchTarget;
use crate::trace::Trace;
use handlers::Addressed;
use serde_json::json;

/// The simulated API server: routes REST requests for registered resource types
/// to the cluster's ground-truth store.
#[derive(Debug, Clone)]
pub struct ApiServer {
    cluster: Cluster,
    registry: Arc<Registry>,
    /// Where requests are recorded, and the client name recorded with them.
    trace: Option<(Trace, Arc<str>)>,
    /// Latency and injected errors for this server's clients.
    faults: Option<Arc<FaultLayer>>,
    /// Tripped when a crash is drawn for the process using this server.
    crash: Option<Arc<CrashSwitch>>,
}

impl ApiServer {
    /// A server for `cluster` serving the types in `registry`.
    pub fn new(cluster: Cluster, registry: Registry) -> Self {
        cluster.with(|store, _| {
            for rt in registry.types().filter(|rt| rt.status_subresource) {
                store.serve_status(&rt.gvk);
            }
        });
        Self {
            cluster,
            registry: Arc::new(registry),
            trace: None,
            faults: None,
            crash: None,
        }
    }

    /// The same server, delaying and failing requests as `faults` decides.
    pub(crate) fn with_faults(&self, faults: Arc<FaultLayer>) -> Self {
        Self {
            faults: Some(faults),
            ..self.clone()
        }
    }

    /// The same server, for a process that dies when `switch` is tripped.
    pub(crate) fn crashable(&self, switch: Arc<CrashSwitch>) -> Self {
        Self {
            crash: Some(switch),
            ..self.clone()
        }
    }

    /// The same server, recording every request in `trace` as made by `client`.
    pub fn traced(&self, trace: Trace, client: &str) -> Self {
        Self {
            trace: Some((trace, Arc::from(client))),
            ..self.clone()
        }
    }

    /// A `kube::Client` whose every request is served by this simulator.
    /// Must be called inside a tokio runtime: the client spawns a buffer task.
    pub fn client(&self, default_namespace: &str) -> kube::Client {
        kube::Client::new(self.clone(), default_namespace)
    }

    async fn handle(self, request: Request<kube::client::Body>) -> Response<ResponseBody> {
        let (parts, body) = request.into_parts();
        let Some(target) = request::parse_path(parts.uri.path()) else {
            return response::not_served();
        };
        let Some(rt) = self
            .registry
            .lookup(&target.group, &target.version, &target.plural)
        else {
            return response::not_served();
        };
        if target.namespace.is_some() && !rt.namespaced {
            return response::not_served();
        }
        let on_status = match target.subresource.as_deref() {
            None => false,
            Some("status") if rt.status_subresource => true,
            Some(_) => return response::not_served(),
        };
        let query = request::parse_query(parts.uri.query());
        // Dry runs must not persist; refusing them beats silently writing.
        if query.contains_key("dryRun") {
            return response::bad_request("dryRun is not supported by the simulator");
        }
        let selection = match Selection::parse(
            query.get("labelSelector").map(String::as_str),
            query.get("fieldSelector").map(String::as_str),
        ) {
            Ok(selection) => selection,
            Err(message) => return response::bad_request(&message),
        };
        let body = match body.collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(err) => return response::bad_request(&format!("unreadable body: {err}")),
        };

        let namespace = target.namespace.as_deref();
        let addressed = target
            .name
            .as_deref()
            .map(|name| Addressed { namespace, name });
        // A single namespaced object is only reachable through its namespace.
        if addressed.is_some() && rt.namespaced && namespace.is_none() {
            return response::not_served();
        }
        let cluster = &self.cluster;
        let faults = self.faults.as_deref();
        let is_watch = query.get("watch").is_some_and(|w| w == "true" || w == "1");
        let view = if parts.method == Method::GET && !is_watch {
            let (current, oldest) =
                cluster.read(|store| (store.resource_version(), store.compacted_through()));
            let what = format!("{} {}", parts.method, parts.uri.path());
            match reads::choose(&query, current, oldest, faults, &what) {
                Ok(view) => view,
                Err(reply) => return *reply,
            }
        } else {
            reads::View::Latest
        };
        let content_type = parts
            .headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok());
        if on_status {
            // The status endpoint reads the whole object and writes only its status.
            return match (&parts.method, addressed) {
                (&Method::GET, Some(at)) => handlers::get(cluster, rt, &at, view),
                (&Method::PUT, Some(at)) => handlers::replace_status(cluster, rt, &at, &body),
                (&Method::PATCH, Some(at)) => {
                    handlers::patch(cluster, rt, &at, content_type, &body, PatchTarget::Status)
                }
                _ => response::method_not_allowed(),
            };
        }
        match (&parts.method, addressed) {
            (&Method::GET, Some(at)) => stale(view, handlers::get(cluster, rt, &at, view)),
            (&Method::GET, None) if is_watch => watch::watch(
                cluster,
                rt,
                namespace,
                &query,
                selection,
                self.faults.clone(),
                self.trace.clone(),
            ),
            (&Method::GET, None) => stale(
                view,
                handlers::list(cluster, rt, namespace, &selection, view),
            ),
            (&Method::POST, None) if !rt.namespaced || namespace.is_some() => {
                handlers::create(cluster, rt, namespace, &body)
            }
            (&Method::PUT, Some(at)) => handlers::replace(cluster, rt, &at, &body),
            (&Method::PATCH, Some(at)) => {
                handlers::patch(cluster, rt, &at, content_type, &body, PatchTarget::Main)
            }
            (&Method::DELETE, Some(at)) => handlers::delete(cluster, rt, &at, &body),
            _ => response::method_not_allowed(),
        }
    }
}

/// Marks a response served from an older state.
fn stale(view: reads::View, mut response: Response<ResponseBody>) -> Response<ResponseBody> {
    if let reads::View::At(version) = view {
        response.extensions_mut().insert(reads::StaleRead(version));
    }
    response
}

impl Service<Request<kube::client::Body>> for ApiServer {
    type Response = Response<ResponseBody>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<kube::client::Body>) -> Self::Future {
        let server = self.clone();
        let line = server.trace.as_ref().map(|(_, client)| {
            let uri = request.uri();
            let target = uri.path_and_query().map_or(uri.path(), |pq| pq.as_str());
            json!({ "client": &**client, "request": format!("{} {target}", request.method()) })
        });
        let trace = server.trace.as_ref().map(|(trace, _)| trace.clone());
        let crash = server.crash.clone();
        let is_write = request.method() != Method::GET;
        let what = format!("{} {}", request.method(), request.uri().path());
        let faults = server.faults.clone();
        Box::pin(async move {
            let mut injected = None;
            if let Some(faults) = &faults {
                tokio::time::sleep(faults.latency()).await;
                injected = faults.injected(is_write, &what);
            }
            let response = match injected {
                Some(fault) => response::injected(fault),
                None => server.handle(request).await,
            };
            if let (Some(trace), Some(mut line)) = (&trace, line) {
                line["status"] = response.status().as_u16().into();
                if let Some(fault) = injected {
                    line["fault"] = format!("{fault:?}").into();
                }
                if let Some(reads::StaleRead(version)) = response.extensions().get() {
                    line["fault"] = format!("stale read at rv {version}").into();
                }
                trace.record(line);
            }
            if let (Some(faults), Some(switch)) = (&faults, &crash)
                && faults.crashed(&what)
            {
                // The request took effect, but the process that sent it is
                // dead and must not see the answer. tower's Buffer runs this
                // future inside the caller's own task, so returning would let
                // the controller carry on until its next real await; never
                // answering stops it here, and the supervisor aborts it.
                if let Some(trace) = &trace {
                    trace.record(json!({ "fault": "crash before the response was seen" }));
                }
                switch.trip();
                std::future::pending::<()>().await;
            }
            Ok(response)
        })
    }
}
