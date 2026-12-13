//! Building HTTP responses: JSON bodies and Kubernetes `Status` errors.

use std::convert::Infallible;

use bytes::Bytes;
use http::{HeaderValue, Response, StatusCode, header::CONTENT_TYPE};
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use serde_json::{Value, json};

use super::registry::ResourceType;
use crate::faults::Injected;
use crate::store::StoreError;

/// Body type of every simulated API response, streaming or not.
pub type ResponseBody = UnsyncBoxBody<Bytes, Infallible>;

const SERIALIZATION_FAILED: &[u8] = br#"{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"the simulator could not serialize its response","reason":"InternalError","code":500}"#;

/// A JSON response with the given status code.
pub(crate) fn json(code: StatusCode, value: &Value) -> Response<ResponseBody> {
    // A JSON value always serializes; if that ever changed, answering with an
    // empty 200 would hide it, so the fallback is an explicit 500.
    let (code, bytes) = match serde_json::to_vec(value) {
        Ok(bytes) => (code, Bytes::from(bytes)),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Bytes::from_static(SERIALIZATION_FAILED),
        ),
    };
    let mut response = Response::new(Full::new(bytes).boxed_unsync());
    *response.status_mut() = code;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

/// A `Status` failure body, as the API server returns for every error.
pub(crate) fn status(
    code: StatusCode,
    reason: &str,
    message: &str,
    details: Option<Value>,
) -> Response<ResponseBody> {
    let mut body = json!({
        "kind": "Status",
        "apiVersion": "v1",
        "metadata": {},
        "status": "Failure",
        "message": message,
        "reason": reason,
        "code": code.as_u16(),
    });
    if let (Some(details), Some(map)) = (details, body.as_object_mut()) {
        map.insert("details".into(), details);
    }
    json(code, &body)
}

/// 404 for a path the server does not serve at all.
pub(crate) fn not_served() -> Response<ResponseBody> {
    status(
        StatusCode::NOT_FOUND,
        "NotFound",
        "the server could not find the requested resource",
        None,
    )
}

/// 400 for a request the server understands but rejects outright.
pub(crate) fn bad_request(message: &str) -> Response<ResponseBody> {
    status(StatusCode::BAD_REQUEST, "BadRequest", message, None)
}

/// 405 for a verb the resource does not support.
pub(crate) fn method_not_allowed() -> Response<ResponseBody> {
    status(
        StatusCode::METHOD_NOT_ALLOWED,
        "MethodNotAllowed",
        "the server does not allow this method on the requested resource",
        None,
    )
}

/// Maps a store rejection to the status the API server would send.
pub(crate) fn store_error(rt: &ResourceType, err: &StoreError) -> Response<ResponseBody> {
    let resource = rt.qualified_name();
    let details = |name: &str| json!({ "name": name, "group": rt.gvk.group, "kind": rt.plural });
    match err {
        StoreError::NotFound(key) => status(
            StatusCode::NOT_FOUND,
            "NotFound",
            &format!("{resource} \"{}\" not found", key.name),
            Some(details(&key.name)),
        ),
        StoreError::AlreadyExists(key) => status(
            StatusCode::CONFLICT,
            "AlreadyExists",
            &format!("{resource} \"{}\" already exists", key.name),
            Some(details(&key.name)),
        ),
        StoreError::Conflict { key, reason } => status(
            StatusCode::CONFLICT,
            "Conflict",
            &format!(
                "Operation cannot be fulfilled on {resource} \"{}\": {reason}",
                key.name
            ),
            Some(details(&key.name)),
        ),
        StoreError::BadRequest(message) => bad_request(message),
        StoreError::Gone { .. } => status(StatusCode::GONE, "Expired", &err.to_string(), None),
        StoreError::Invalid(message) => status(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Invalid",
            &format!("{resource} is invalid: {message}"),
            None,
        ),
    }
}

/// The answer a real server gives for each kind of injected failure.
pub(crate) fn injected(fault: Injected) -> Response<ResponseBody> {
    match fault {
        Injected::Conflict => status(
            StatusCode::CONFLICT,
            "Conflict",
            "Operation cannot be fulfilled: the object has been modified; please apply your changes to the latest version and try again",
            None,
        ),
        Injected::Throttled => status(
            StatusCode::TOO_MANY_REQUESTS,
            "TooManyRequests",
            "Too many requests, please try again later.",
            None,
        ),
        Injected::ServerError => status(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            "Internal error occurred: injected by the simulator",
            None,
        ),
    }
}
