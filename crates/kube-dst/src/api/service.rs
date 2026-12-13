//! The tower `Service` face of the API server: latency, injected faults,
//! tracing and crashes wrapped around each request.

use std::convert::Infallible;
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use http::{Method, Request, Response};
use serde_json::json;
use tower::Service;

use super::{ApiServer, ResponseBody, reads, response};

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
