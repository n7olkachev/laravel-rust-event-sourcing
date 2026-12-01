//! Domain event contract and composable schema upcasting pipeline.

use std::fmt;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{Error, Result};
use crate::types::{EventEnvelope, EventMetadata, NewEvent, StoredEvent};

/// Maximum number of sequential upcasting transformations permitted on a single event
/// before aborting to prevent infinite cycles.
const MAX_UPCAST_STEPS: usize = 64;

/// A strongly-typed domain event persisted in an event stream.
///
/// Implement this trait on your aggregate's event `enum` (or event struct).
/// Only [`event_type`](Self::event_type) is required; serialization defaults to
/// `serde_json` and [`event_version`](Self::event_version) defaults to `1`.
///
/// # Example
///
/// ```
/// use laravel_rust_event_sourcing::DomainEvent;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
/// pub enum AccountEvent {
///     Opened { owner: String },
///     Deposited { amount: i64 },
/// }
///
/// impl DomainEvent for AccountEvent {
///     fn event_type(&self) -> &'static str {
///         match self {
///             Self::Opened { .. } => "account.opened",
///             Self::Deposited { .. } => "account.deposited",
///         }
///     }
/// }
/// ```
pub trait DomainEvent: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Stable, human-readable name stored in the `event_type` column
    /// (for example, `"account.deposited"`).
    fn event_type(&self) -> &'static str;

    /// Schema version written alongside this event. Bump this value and register an
    /// [`Upcaster`] whenever a breaking payload schema change is introduced.
    fn event_version(&self) -> u32 {
        1
    }

    /// Serializes this event into a JSON value for storage.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Serialization`] if serialization fails.
    fn to_payload(&self) -> Result<serde_json::Value> {
        serde_json::to_value(self).map_err(Error::serialization)
    }

    /// Deserializes an event from its (post-upcast) `event_type` and JSON `payload`.
    ///
    /// Override this together with [`to_payload`](Self::to_payload) if you want custom
    /// payload framing (such as flat untagged payloads dispatched by `event_type`) or
    /// field-level crypto-shredding.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Deserialization`] if the payload cannot be decoded.
    fn from_payload(
        event_type: &str,
        event_version: u32,
        payload: serde_json::Value,
    ) -> Result<Self> {
        serde_json::from_value(payload)
            .map_err(|err| Error::deserialization(event_type, event_version, err))
    }

    /// Encodes this event and its metadata into an unpersisted [`NewEvent`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Serialization`] if encoding fails.
    fn to_new_event(&self, metadata: EventMetadata) -> Result<NewEvent> {
        let payload = self.to_payload()?;
        Ok(NewEvent::new(
            self.event_type(),
            self.event_version(),
            payload,
            metadata,
        ))
    }
}

/// Mutable raw representation of a stored event passing through the [`UpcasterChain`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawEvent {
    /// Event type name (may be renamed by an upcaster).
    pub event_type: String,
    /// Schema version (typically incremented by an upcaster).
    pub event_version: u32,
    /// Raw JSON payload to transform.
    pub payload: serde_json::Value,
    /// Event metadata (may also be enriched or migrated).
    pub metadata: EventMetadata,
}

impl From<&StoredEvent> for RawEvent {
    fn from(stored: &StoredEvent) -> Self {
        Self {
            event_type: stored.event_type.clone(),
            event_version: stored.event_version,
            payload: stored.payload.clone(),
            metadata: stored.metadata.clone(),
        }
    }
}

/// Transforms historical events from older schemas into newer schemas on read,
/// keeping the append-only event log immutable while letting domain types evolve safely.
pub trait Upcaster: Send + Sync + 'static {
    /// Returns `true` if this upcaster handles the given `event_type` and `event_version`.
    fn supports(&self, event_type: &str, event_version: u32) -> bool;

    /// Upgrades `event` to the next schema version (or renames `event_type`).
    ///
    /// Must change either `event.event_version` or `event.event_type` so chained
    /// upcasting terminates cleanly.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Upcast`] (or any [`Error`]) if transformation fails.
    fn upcast(&self, event: RawEvent) -> Result<RawEvent>;
}

type PayloadTransform = Box<dyn Fn(serde_json::Value) -> Result<serde_json::Value> + Send + Sync>;

/// Ergonomic closure-based [`Upcaster`] for single-step version migrations or event renames.
///
/// # Example
///
/// ```
/// use laravel_rust_event_sourcing::UpcasterFn;
/// use serde_json::json;
///
/// let upcaster = UpcasterFn::new("account.opened", 1, 2, |mut payload| {
///     if let Some(obj) = payload.as_object_mut() {
///         obj.entry("currency").or_insert_with(|| json!("USD"));
///     }
///     Ok(payload)
/// });
/// ```
pub struct UpcasterFn {
    from_type: String,
    to_type: Option<String>,
    from_version: u32,
    to_version: u32,
    transform: PayloadTransform,
}

impl UpcasterFn {
    /// Creates an upcaster migrating `event_type` from `from_version` to `to_version`.
    #[must_use]
    pub fn new<F>(
        event_type: impl Into<String>,
        from_version: u32,
        to_version: u32,
        transform: F,
    ) -> Self
    where
        F: Fn(serde_json::Value) -> Result<serde_json::Value> + Send + Sync + 'static,
    {
        Self {
            from_type: event_type.into(),
            to_type: None,
            from_version,
            to_version,
            transform: Box::new(transform),
        }
    }

    /// Creates an upcaster that also renames `from_type` to `to_type`.
    #[must_use]
    pub fn rename<F>(
        from_type: impl Into<String>,
        to_type: impl Into<String>,
        from_version: u32,
        to_version: u32,
        transform: F,
    ) -> Self
    where
        F: Fn(serde_json::Value) -> Result<serde_json::Value> + Send + Sync + 'static,
    {
        Self {
            from_type: from_type.into(),
            to_type: Some(to_type.into()),
            from_version,
            to_version,
            transform: Box::new(transform),
        }
    }
}

impl fmt::Debug for UpcasterFn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UpcasterFn")
            .field("from_type", &self.from_type)
            .field("to_type", &self.to_type)
            .field("from_version", &self.from_version)
            .field("to_version", &self.to_version)
            .finish_non_exhaustive()
    }
}

impl Upcaster for UpcasterFn {
    fn supports(&self, event_type: &str, event_version: u32) -> bool {
        event_type == self.from_type && event_version == self.from_version
    }

    fn upcast(&self, mut event: RawEvent) -> Result<RawEvent> {
        event.payload = (self.transform)(event.payload)?;
        if let Some(ref target) = self.to_type {
            event.event_type = target.clone();
        }
        event.event_version = self.to_version;
        Ok(event)
    }
}

/// Composable, fixed-point pipeline of registered [`Upcaster`]s.
///
/// Upcasters run repeatedly until no registered upcaster matches the current
/// `(event_type, event_version)`, so multi-hop migrations (`v1 -> v2 -> v3`) work
/// regardless of registration order.
#[derive(Clone, Default)]
pub struct UpcasterChain {
    upcasters: Vec<Arc<dyn Upcaster>>,
}

impl UpcasterChain {
    /// Creates an empty upcaster chain.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends an [`Upcaster`] to the chain.
    pub fn register<U: Upcaster>(&mut self, upcaster: U) -> &mut Self {
        self.upcasters.push(Arc::new(upcaster));
        self
    }

    /// Appends a pre-wrapped `Arc<dyn Upcaster>` to the chain.
    pub fn register_arc(&mut self, upcaster: Arc<dyn Upcaster>) -> &mut Self {
        self.upcasters.push(upcaster);
        self
    }

    /// Returns the number of registered upcasters.
    #[must_use]
    pub fn len(&self) -> usize {
        self.upcasters.len()
    }

    /// Returns `true` if no upcasters are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.upcasters.is_empty()
    }

    /// Runs all matching upcasters until a fixed point is reached.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Upcast`] if an upcaster fails, fails to change
    /// `(event_type, event_version)`, or exceeds the maximum step limit.
    pub fn upcast(&self, mut raw: RawEvent) -> Result<RawEvent> {
        if self.upcasters.is_empty() {
            return Ok(raw);
        }

        for _ in 0..MAX_UPCAST_STEPS {
            let Some(upcaster) = self
                .upcasters
                .iter()
                .find(|u| u.supports(&raw.event_type, raw.event_version))
            else {
                return Ok(raw);
            };

            let prev_type = raw.event_type.clone();
            let prev_version = raw.event_version;
            let next = upcaster.upcast(raw).map_err(|err| match err {
                Error::Upcast { .. } => err,
                other => Error::Upcast {
                    event_type: prev_type.clone(),
                    event_version: prev_version,
                    message: other.to_string(),
                },
            })?;

            if next.event_type == prev_type && next.event_version == prev_version {
                return Err(Error::Upcast {
                    event_type: prev_type,
                    event_version: prev_version,
                    message: "upcaster did not change event_type or event_version".into(),
                });
            }

            raw = next;
        }

        Err(Error::Upcast {
            event_type: raw.event_type,
            event_version: raw.event_version,
            message: format!("exceeded maximum upcasting depth of {MAX_UPCAST_STEPS} steps"),
        })
    }

    /// Upcasts a [`StoredEvent`] and returns a new [`StoredEvent`] with the transformed
    /// `event_type`, `event_version`, `payload`, and `metadata`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Upcast`] if upcasting fails.
    pub fn upcast_stored(&self, stored: &StoredEvent) -> Result<StoredEvent> {
        if self.upcasters.is_empty() {
            return Ok(stored.clone());
        }
        let raw = self.upcast(RawEvent::from(stored))?;
        Ok(StoredEvent {
            sequence: stored.sequence,
            event_id: stored.event_id,
            stream_id: stored.stream_id.clone(),
            aggregate_type: stored.aggregate_type.clone(),
            aggregate_id: stored.aggregate_id.clone(),
            aggregate_version: stored.aggregate_version,
            event_type: raw.event_type,
            event_version: raw.event_version,
            payload: raw.payload,
            metadata: raw.metadata,
            occurred_at: stored.occurred_at,
        })
    }

    /// Upcasts and decodes a [`StoredEvent`] into a strongly-typed [`EventEnvelope<E>`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Upcast`] or [`Error::Deserialization`] on failure.
    pub fn decode<E: DomainEvent>(&self, stored: &StoredEvent) -> Result<EventEnvelope<E>> {
        let raw = if self.upcasters.is_empty() {
            RawEvent::from(stored)
        } else {
            self.upcast(RawEvent::from(stored))?
        };
        let event = E::from_payload(&raw.event_type, raw.event_version, raw.payload)?;
        Ok(EventEnvelope {
            sequence: stored.sequence,
            event_id: stored.event_id,
            stream_id: stored.stream_id.clone(),
            aggregate_type: stored.aggregate_type.clone(),
            aggregate_id: stored.aggregate_id.clone(),
            aggregate_version: stored.aggregate_version,
            event_type: raw.event_type,
            event_version: raw.event_version,
            event,
            metadata: raw.metadata,
            occurred_at: stored.occurred_at,
        })
    }
}

impl fmt::Debug for UpcasterChain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UpcasterChain")
            .field("count", &self.upcasters.len())
            .finish()
    }
}
