//! Core domain identifiers, versioning primitives, metadata, and event envelopes.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Deref;

use jiff::Timestamp;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::aggregate::Aggregate;
use crate::error::{Error, Result};

/// Returns the current UTC timestamp, honoring Laravel's controllable test clock
/// when running inside an application [`Context`](laravel::context::Context).
#[must_use]
pub fn now_timestamp() -> Timestamp {
    if laravel::context::Context::current().is_some() {
        laravel::now().timestamp()
    } else {
        Timestamp::now()
    }
}

/// Unique identifier for an event stream (typically `"{aggregate_type}:{aggregate_id}"`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StreamId(String);

impl StreamId {
    /// Creates a stream identifier from any string.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Creates a canonical stream identifier for aggregate type `A` and its identifier:
    /// `"{A::TYPE}:{aggregate_id}"`.
    #[must_use]
    pub fn for_aggregate<A: Aggregate>(aggregate_id: impl AsRef<str>) -> Self {
        Self::from_parts(A::TYPE, aggregate_id.as_ref())
    }

    /// Creates a canonical stream identifier from an explicit `aggregate_type` and `aggregate_id`.
    #[must_use]
    pub fn from_parts(aggregate_type: &str, aggregate_id: &str) -> Self {
        Self(format!("{aggregate_type}:{aggregate_id}"))
    }

    /// Returns the underlying string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consumes the `StreamId` and returns the inner `String`.
    #[must_use]
    pub fn into_inner(self) -> String {
        self.0
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for StreamId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<String> for StreamId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for StreamId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

/// Per-stream aggregate version (`0` = stream does not exist yet; `1` = first event).
///
/// Kept distinct from [`Sequence`] (the global event store position) to prevent
/// accidentally mixing stream-local and global positions.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Version(u64);

impl Version {
    /// Version of a brand-new stream with no persisted events.
    pub const INITIAL: Self = Self(0);

    /// Creates a `Version` from a `u64`.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns `true` if the stream has no persisted events (`0`).
    #[must_use]
    pub const fn is_initial(self) -> bool {
        self.0 == 0
    }

    /// Returns the next sequential version (`self + 1`).
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// Returns the numeric value as `u64`.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Returns the numeric value as `i64` for SQL bindings, saturating at `i64::MAX`.
    #[must_use]
    pub fn as_i64(self) -> i64 {
        i64::try_from(self.0).unwrap_or(i64::MAX)
    }

    /// Converts a non-negative SQL `i64` into a `Version`.
    #[must_use]
    pub fn from_i64(value: i64) -> Self {
        Self(u64::try_from(value).unwrap_or(0))
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<u64> for Version {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

/// Global, monotonically increasing event position across the entire event store.
///
/// Used for projector checkpoints, catch-up subscriptions, and deterministic replay ordering.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Sequence(u64);

impl Sequence {
    /// Position before the first event in the store (`0`).
    pub const ZERO: Self = Self(0);

    /// Creates a `Sequence` from a `u64`.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the next sequential position (`self + 1`).
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// Returns the numeric value as `u64`.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Returns the numeric value as `i64` for SQL bindings, saturating at `i64::MAX`.
    #[must_use]
    pub fn as_i64(self) -> i64 {
        i64::try_from(self.0).unwrap_or(i64::MAX)
    }

    /// Converts a non-negative SQL `i64` into a `Sequence`.
    #[must_use]
    pub fn from_i64(value: i64) -> Self {
        Self(u64::try_from(value).unwrap_or(0))
    }
}

impl fmt::Display for Sequence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<u64> for Sequence {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

/// Optimistic concurrency precondition checked atomically when appending events to a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExpectedVersion {
    /// The stream must not exist yet (current version must be `0`).
    NoStream,
    /// The stream must currently be at this exact [`Version`].
    Exact(Version),
    /// The stream must already exist (current version must be `>= 1`).
    StreamExists,
    /// Append unconditionally regardless of current stream version.
    Any,
}

impl ExpectedVersion {
    /// Returns `true` if `actual` satisfies this optimistic concurrency expectation.
    #[must_use]
    pub const fn matches(self, actual: Version) -> bool {
        match self {
            Self::NoStream => actual.is_initial(),
            Self::Exact(expected) => actual.0 == expected.0,
            Self::StreamExists => !actual.is_initial(),
            Self::Any => true,
        }
    }
}

impl fmt::Display for ExpectedVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoStream => f.write_str("no stream (version 0)"),
            Self::Exact(v) => write!(f, "exact version {v}"),
            Self::StreamExists => f.write_str("existing stream (version >= 1)"),
            Self::Any => f.write_str("any version"),
        }
    }
}

/// Source of causation/correlation metadata for chaining follow-up events or sagas.
pub trait CausationSource {
    /// Unique event identifier of the triggering event.
    fn causation_event_id(&self) -> Uuid;

    /// Correlation identifier of the triggering event, if set.
    fn causation_correlation_id(&self) -> Option<&str>;
}

/// Contextual metadata attached to every stored event.
///
/// Carries standard distributed-tracing identifiers (`correlation_id`, `causation_id`,
/// `actor_id`) plus arbitrary typed key-value attributes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventMetadata {
    /// Identifier grouping a chain of related commands and events (e.g. an HTTP request or workflow).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    /// Identifier of the event or command that directly caused this event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub causation_id: Option<String>,
    /// Identifier of the user, service, or system actor that initiated the change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_id: Option<String>,
    /// Arbitrary domain or infrastructure headers (IP address, tenant ID, user agent, etc.).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub custom: BTreeMap<String, serde_json::Value>,
}

impl EventMetadata {
    /// Creates empty event metadata.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the `correlation_id`.
    #[must_use]
    pub fn with_correlation_id(mut self, id: impl Into<String>) -> Self {
        self.correlation_id = Some(id.into());
        self
    }

    /// Sets the `causation_id`.
    #[must_use]
    pub fn with_causation_id(mut self, id: impl Into<String>) -> Self {
        self.causation_id = Some(id.into());
        self
    }

    /// Sets the `actor_id` (such as an authenticated user ID or service name).
    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    pub fn with_actor(mut self, actor: impl fmt::Display) -> Self {
        self.actor_id = Some(actor.to_string());
        self
    }

    /// Links this metadata to a triggering [`StoredEvent`] or [`EventEnvelope`]:
    ///
    /// - Sets `causation_id` to the triggering event's `event_id`.
    /// - Propagates the triggering event's `correlation_id`, falling back to its `event_id`.
    #[must_use]
    pub fn caused_by(mut self, source: &impl CausationSource) -> Self {
        let event_id = source.causation_event_id().to_string();
        let correlation = source
            .causation_correlation_id()
            .map_or_else(|| event_id.clone(), ToOwned::to_owned);
        self.correlation_id = Some(correlation);
        self.causation_id = Some(event_id);
        self
    }

    /// Inserts a serializable custom attribute.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Serialization`] if `value` cannot be serialized to JSON.
    pub fn try_with(mut self, key: impl Into<String>, value: impl Serialize) -> Result<Self> {
        let json = serde_json::to_value(value).map_err(Error::serialization)?;
        self.custom.insert(key.into(), json);
        Ok(self)
    }

    /// Inserts a custom JSON value attribute.
    #[must_use]
    pub fn with_value(mut self, key: impl Into<String>, value: serde_json::Value) -> Self {
        self.custom.insert(key.into(), value);
        self
    }

    /// Inserts a custom string attribute.
    #[must_use]
    pub fn with(self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.with_value(key, serde_json::Value::String(value.into()))
    }

    /// Reads and deserializes a custom attribute by key.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Serialization`] if the stored JSON value cannot be decoded as `T`.
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        self.custom
            .get(key)
            .cloned()
            .map(|val| serde_json::from_value(val).map_err(Error::serialization))
            .transpose()
    }

    /// Merges missing fields and custom keys from `defaults` without overwriting values
    /// already present on `self`.
    pub fn merge_defaults(&mut self, defaults: &Self) {
        if self.correlation_id.is_none() {
            self.correlation_id.clone_from(&defaults.correlation_id);
        }
        if self.causation_id.is_none() {
            self.causation_id.clone_from(&defaults.causation_id);
        }
        if self.actor_id.is_none() {
            self.actor_id.clone_from(&defaults.actor_id);
        }
        for (k, v) in &defaults.custom {
            self.custom.entry(k.clone()).or_insert_with(|| v.clone());
        }
    }

    /// Captures public key-value entries from [`laravel::context::all()`] when running inside
    /// an active Laravel application context.
    #[must_use]
    pub fn from_laravel_context() -> Self {
        let mut meta = Self::new();
        if laravel::context::Context::current().is_some() {
            for (key, value) in laravel::context::all() {
                match key.as_str() {
                    "correlation_id" if meta.correlation_id.is_none() => {
                        if let Some(s) = value.as_str() {
                            meta.correlation_id = Some(s.to_owned());
                            continue;
                        }
                    }
                    "causation_id" if meta.causation_id.is_none() => {
                        if let Some(s) = value.as_str() {
                            meta.causation_id = Some(s.to_owned());
                            continue;
                        }
                    }
                    "actor_id" | "user_id" if meta.actor_id.is_none() => {
                        if let Some(s) = value.as_str() {
                            meta.actor_id = Some(s.to_owned());
                            continue;
                        } else if value.is_number() {
                            meta.actor_id = Some(value.to_string());
                            continue;
                        }
                    }
                    _ => {}
                }
                meta.custom.insert(key, value);
            }
        }
        meta
    }
}

/// An unpersisted event ready to be appended to an [`EventStore`](crate::store::EventStore).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEvent {
    /// Globally unique time-ordered identifier (UUIDv7 by default).
    pub event_id: Uuid,
    /// Stable event type name (e.g. `"account.deposited"`).
    pub event_type: String,
    /// Schema version of the event payload.
    pub event_version: u32,
    /// Serialized JSON event payload.
    pub payload: serde_json::Value,
    /// Contextual metadata for this event.
    pub metadata: EventMetadata,
    /// UTC timestamp when the event occurred.
    pub occurred_at: Timestamp,
}

impl NewEvent {
    /// Creates a new unpersisted event with a freshly generated UUIDv7 and current timestamp.
    #[must_use]
    pub fn new(
        event_type: impl Into<String>,
        event_version: u32,
        payload: serde_json::Value,
        metadata: EventMetadata,
    ) -> Self {
        Self {
            event_id: Uuid::now_v7(),
            event_type: event_type.into(),
            event_version,
            payload,
            metadata,
            occurred_at: now_timestamp(),
        }
    }
}

/// An immutable event record persisted in the event store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredEvent {
    /// Global monotonically increasing sequence number assigned by the store.
    pub sequence: Sequence,
    /// Globally unique event identifier (UUIDv7).
    pub event_id: Uuid,
    /// Stream identifier (e.g. `"bank_account:acc-1"`).
    pub stream_id: StreamId,
    /// Aggregate type name (e.g. `"bank_account"`).
    pub aggregate_type: String,
    /// Aggregate instance identifier (e.g. `"acc-1"`).
    pub aggregate_id: String,
    /// 1-based version of this event within its stream.
    pub aggregate_version: Version,
    /// Stable event type name (e.g. `"account.deposited"`).
    pub event_type: String,
    /// Schema version of the stored payload.
    pub event_version: u32,
    /// Raw JSON event payload as stored.
    pub payload: serde_json::Value,
    /// Contextual metadata attached to the event.
    pub metadata: EventMetadata,
    /// UTC timestamp when the event occurred.
    pub occurred_at: Timestamp,
}

impl CausationSource for StoredEvent {
    fn causation_event_id(&self) -> Uuid {
        self.event_id
    }

    fn causation_correlation_id(&self) -> Option<&str> {
        self.metadata.correlation_id.as_deref()
    }
}

/// A strongly-typed, upcasted domain event paired with its full store envelope.
///
/// Implements [`Deref<Target = E>`] so callers can access fields on struct events directly
/// or pattern-match via `&envelope.event` / `&*envelope`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventEnvelope<E> {
    /// Global sequence number in the event store.
    pub sequence: Sequence,
    /// Globally unique event identifier.
    pub event_id: Uuid,
    /// Stream identifier.
    pub stream_id: StreamId,
    /// Aggregate type name.
    pub aggregate_type: String,
    /// Aggregate instance identifier.
    pub aggregate_id: String,
    /// Per-stream aggregate version.
    pub aggregate_version: Version,
    /// Event type name (post-upcasting).
    pub event_type: String,
    /// Event schema version (post-upcasting).
    pub event_version: u32,
    /// Decoded domain event.
    pub event: E,
    /// Event metadata (post-upcasting).
    pub metadata: EventMetadata,
    /// UTC timestamp when the event occurred.
    pub occurred_at: Timestamp,
}

impl<E> EventEnvelope<E> {
    /// Maps the inner domain event to another type while preserving all envelope metadata.
    #[must_use]
    pub fn map<T>(self, f: impl FnOnce(E) -> T) -> EventEnvelope<T> {
        EventEnvelope {
            sequence: self.sequence,
            event_id: self.event_id,
            stream_id: self.stream_id,
            aggregate_type: self.aggregate_type,
            aggregate_id: self.aggregate_id,
            aggregate_version: self.aggregate_version,
            event_type: self.event_type,
            event_version: self.event_version,
            event: f(self.event),
            metadata: self.metadata,
            occurred_at: self.occurred_at,
        }
    }
}

impl<E> Deref for EventEnvelope<E> {
    type Target = E;

    fn deref(&self) -> &Self::Target {
        &self.event
    }
}

impl<E> CausationSource for EventEnvelope<E> {
    fn causation_event_id(&self) -> Uuid {
        self.event_id
    }

    fn causation_correlation_id(&self) -> Option<&str> {
        self.metadata.correlation_id.as_deref()
    }
}

/// Summary statistics returned by [`EventStore::stats`](crate::store::EventStore::stats).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreStats {
    /// Total number of stored events.
    pub total_events: u64,
    /// Number of distinct streams.
    pub total_streams: u64,
    /// Highest global sequence number persisted (`Sequence::ZERO` when empty).
    pub head_sequence: Sequence,
    /// Distinct aggregate types present in the event store.
    pub aggregate_types: Vec<String>,
}

/// Summary of an individual stream in the event store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamSummary {
    /// Stream identifier.
    pub stream_id: StreamId,
    /// Aggregate type name.
    pub aggregate_type: String,
    /// Aggregate identifier.
    pub aggregate_id: String,
    /// Latest persisted aggregate version.
    pub version: Version,
    /// Total number of events in this stream.
    pub event_count: u64,
    /// Timestamp of the latest event in this stream.
    pub last_occurred_at: Timestamp,
}
