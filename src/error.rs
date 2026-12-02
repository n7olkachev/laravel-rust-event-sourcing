//! Error types for `laravel-rust-event-sourcing`.

use std::fmt;

use crate::types::{ExpectedVersion, Sequence, StreamId, Version};

/// Convenience result alias using [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Errors returned by event sourcing operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Optimistic concurrency check failed because another writer appended to the stream first.
    #[error(
        "concurrency conflict on stream `{stream_id}`: expected {expected}, actual version is {actual}"
    )]
    ConcurrencyConflict {
        /// Stream on which the conflict occurred.
        stream_id: StreamId,
        /// Version precondition supplied by the caller.
        expected: ExpectedVersion,
        /// Actual current version in the event store (or best known version if detected by unique constraint).
        actual: Version,
    },

    /// An idempotency key was already committed on a different stream.
    #[error(
        "idempotency key `{key}` was already committed on stream `{existing_stream}`, cannot reuse on `{requested_stream}`"
    )]
    IdempotencyConflict {
        /// The conflicting idempotency key.
        key: String,
        /// Stream on which the key was originally committed.
        existing_stream: StreamId,
        /// Stream on which reuse was attempted.
        requested_stream: StreamId,
    },

    /// A command was rejected by an aggregate's business invariants.
    #[error("{0}")]
    Domain(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// Failed to serialize an event, snapshot, or metadata payload.
    #[error("serialization error: {0}")]
    Serialization(String),

    /// Failed to deserialize a stored event into its Rust domain type.
    #[error("failed to deserialize event `{event_type}` (v{event_version}): {message}")]
    Deserialization {
        /// Event type name.
        event_type: String,
        /// Event schema version.
        event_version: u32,
        /// Underlying deserialization error message.
        message: String,
    },

    /// An upcaster failed or entered a non-advancing loop while migrating an event.
    #[error("upcaster failed for event `{event_type}` (v{event_version}): {message}")]
    Upcast {
        /// Event type name.
        event_type: String,
        /// Event schema version.
        event_version: u32,
        /// Error description.
        message: String,
    },

    /// A projector failed while processing an event.
    #[error("projector `{projector}` failed at sequence {sequence}: {message}")]
    ProjectorFailed {
        /// Name of the failing projector.
        projector: String,
        /// Global sequence number of the event being processed.
        sequence: Sequence,
        /// Error message.
        message: String,
    },

    /// A reactor failed while reacting to a committed event.
    #[error("reactor `{reactor}` failed at sequence {sequence}: {message}")]
    ReactorFailed {
        /// Name of the failing reactor.
        reactor: String,
        /// Global sequence number of the event being processed.
        sequence: Sequence,
        /// Error message.
        message: String,
    },

    /// Referenced projector name is not registered on the engine.
    #[error("unknown projector `{0}`")]
    UnknownProjector(String),

    /// Referenced reactor name is not registered on the engine.
    #[error("unknown reactor `{0}`")]
    UnknownReactor(String),

    /// Failed to encode, decode, read, or write a snapshot.
    #[error("snapshot error on stream `{stream_id}`: {message}")]
    Snapshot {
        /// Target stream identifier.
        stream_id: StreamId,
        /// Error description.
        message: String,
    },

    /// Invalid configuration (such as an unsafe table name or invalid driver).
    #[error("invalid event sourcing configuration: {0}")]
    InvalidConfig(String),

    /// Underlying storage backend error.
    #[error("event store error: {0}")]
    Store(String),

    /// Error propagated from Laravel (database, queue, event bus, etc.).
    #[error("{0}")]
    Laravel(laravel::Error),
}

impl From<laravel::Error> for Error {
    fn from(error: laravel::Error) -> Self {
        Self::Laravel(error)
    }
}

impl Error {
    /// Wraps a typed aggregate domain error into [`Error::Domain`].
    #[must_use]
    pub fn domain<E: std::error::Error + Send + Sync + 'static>(error: E) -> Self {
        Self::Domain(Box::new(error))
    }

    /// Creates a [`Error::Serialization`] from any displayable error.
    #[must_use]
    pub fn serialization(error: impl fmt::Display) -> Self {
        Self::Serialization(error.to_string())
    }

    /// Creates a [`Error::Deserialization`] with event type and version context.
    #[must_use]
    pub fn deserialization(
        event_type: impl Into<String>,
        event_version: u32,
        error: impl fmt::Display,
    ) -> Self {
        Self::Deserialization {
            event_type: event_type.into(),
            event_version,
            message: error.to_string(),
        }
    }

    /// Creates a [`Error::Store`] from any displayable error.
    #[must_use]
    pub fn store(error: impl fmt::Display) -> Self {
        Self::Store(error.to_string())
    }

    /// Returns `true` if this error is an optimistic [`Error::ConcurrencyConflict`].
    #[must_use]
    pub const fn is_concurrency_conflict(&self) -> bool {
        matches!(self, Self::ConcurrencyConflict { .. })
    }

    /// Returns `true` if this error is a cross-stream [`Error::IdempotencyConflict`].
    #[must_use]
    pub const fn is_idempotency_conflict(&self) -> bool {
        matches!(self, Self::IdempotencyConflict { .. })
    }

    /// Returns `true` if this error is an aggregate [`Error::Domain`] rejection.
    #[must_use]
    pub const fn is_domain(&self) -> bool {
        matches!(self, Self::Domain(_))
    }

    /// Attempts to downcast a [`Error::Domain`] error to the concrete aggregate error type `E`.
    #[must_use]
    pub fn downcast_domain<E: std::error::Error + 'static>(&self) -> Option<&E> {
        match self {
            Self::Domain(inner) => inner.downcast_ref::<E>(),
            _ => None,
        }
    }

    /// Converts this error into a [`laravel::Error`] with sensible HTTP status codes:
    ///
    /// - [`Error::ConcurrencyConflict`] / [`Error::IdempotencyConflict`] -> `409 Conflict`
    /// - [`Error::Domain`] -> `422 Unprocessable Entity`
    /// - [`Error::UnknownProjector`] / [`Error::UnknownReactor`] -> `404 Not Found`
    /// - All other variants -> `500 Internal Server Error`
    pub fn into_http_error(self) -> laravel::Error {
        let status = match &self {
            Self::ConcurrencyConflict { .. } | Self::IdempotencyConflict { .. } => 409,
            Self::Domain(_) => 422,
            Self::UnknownProjector(_) | Self::UnknownReactor(_) => 404,
            _ => 500,
        };
        laravel::Error::new(status, self)
    }
}
