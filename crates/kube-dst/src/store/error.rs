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
    /// The request body is malformed or inconsistent with the request (HTTP 400/422).
    #[error("invalid object: {0}")]
    Invalid(String),
}
