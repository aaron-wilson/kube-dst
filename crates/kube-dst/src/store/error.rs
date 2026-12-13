use super::ObjectKey;

/// Why a store operation was rejected. Each variant maps to one API status reason.
/// Keys are boxed to keep `Result<_, StoreError>` small on the happy path.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// An object with this key already exists (HTTP 409, reason `AlreadyExists`).
    #[error("{0} already exists")]
    AlreadyExists(Box<ObjectKey>),
    /// No object with this key exists (HTTP 404, reason `NotFound`).
    #[error("{0} not found")]
    NotFound(Box<ObjectKey>),
    /// An optimistic-concurrency precondition failed (HTTP 409, reason `Conflict`).
    #[error("conflict on {key}: {reason}")]
    Conflict {
        /// The object whose precondition failed.
        key: Box<ObjectKey>,
        /// Human-readable explanation, as the API server would report it.
        reason: String,
    },
    /// The body is malformed or contradicts the request URL (HTTP 400, reason `BadRequest`).
    #[error("bad request: {0}")]
    BadRequest(String),
    /// The requested version has been compacted away (HTTP 410, reason `Expired`).
    #[error("too old resource version: {requested} ({oldest})")]
    Gone {
        /// The version asked for.
        requested: u64,
        /// The oldest version still available.
        oldest: u64,
    },
    /// The body is well-formed but not an acceptable object (HTTP 422, reason `Invalid`).
    #[error("invalid object: {0}")]
    Invalid(String),
}
