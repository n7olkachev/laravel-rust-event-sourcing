//! Side-effecting reactors and process managers (sagas) that run only on live commits.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::event::{DomainEvent, RawEvent, UpcasterChain};
use crate::types::{EventEnvelope, StoredEvent};

/// Controls how a reactor executes in response to newly committed events.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ReactionMode {
    /// Runs in-process immediately after events are committed.
    #[default]
    Sync,
    /// Dispatches a Laravel queue job after commit to run asynchronously on a worker.
    Queued {
        /// Optional Laravel queue name.
        queue: Option<String>,
        /// Optional Laravel queue connection.
        connection: Option<String>,
    },
}

impl ReactionMode {
    /// Creates a queued reaction mode using default queue settings.
    #[must_use]
    pub const fn queued() -> Self {
        Self::Queued {
            queue: None,
            connection: None,
        }
    }

    /// Creates a queued reaction mode targeting a specific queue.
    #[must_use]
    pub fn on_queue(queue: impl Into<String>) -> Self {
        Self::Queued {
            queue: Some(queue.into()),
            connection: None,
        }
    }

    /// Creates a queued reaction mode targeting a specific connection and queue.
    #[must_use]
    pub fn on_connection_and_queue(
        connection: impl Into<String>,
        queue: impl Into<String>,
    ) -> Self {
        Self::Queued {
            queue: Some(queue.into()),
            connection: Some(connection.into()),
        }
    }

    /// Short human-readable label.
    #[must_use]
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Sync => "sync",
            Self::Queued { .. } => "queued",
        }
    }
}

/// Strongly-typed side-effect handler or process manager (saga).
///
/// Unlike projectors, reactors **never run during replays** (`event-sourcing:replay`) and
/// always execute *after* events are durably committed. Use reactors for sending emails,
/// dispatching Laravel notifications/workflows, calling external APIs, or issuing
/// follow-up commands to other aggregates using `EventMetadata::new().caused_by(event)`.
pub trait TypedReactor: Send + Sync + 'static {
    /// Domain event type decoded and passed to [`handle`](Self::handle).
    type Event: DomainEvent;

    /// Stable, unique name identifying this reactor (used for queued job routing and logs).
    fn name(&self) -> &'static str;

    /// Aggregate types this reactor subscribes to (e.g. `&[Order::TYPE]`).
    fn aggregate_types(&self) -> &'static [&'static str];

    /// Optional explicit event type filter (empty = all events for `aggregate_types`).
    fn event_types(&self) -> &'static [&'static str] {
        &[]
    }

    /// Default delivery mode when registered via `.reactor(...)`.
    fn mode(&self) -> ReactionMode {
        ReactionMode::Sync
    }

    /// Reacts to a newly committed domain event.
    fn handle(&self, event: &EventEnvelope<Self::Event>)
    -> impl Future<Output = Result<()>> + Send;
}

/// Low-level, multi-aggregate reactor receiving raw [`StoredEvent`]s directly.
pub trait RawReactor: Send + Sync + 'static {
    /// Stable, unique name identifying this reactor.
    fn name(&self) -> &'static str;

    /// Optional aggregate type filter (empty = all aggregate types).
    fn aggregate_types(&self) -> &'static [&'static str] {
        &[]
    }

    /// Optional event type filter (empty = all event types).
    fn event_types(&self) -> &'static [&'static str] {
        &[]
    }

    /// Default delivery mode when registered via `.raw_reactor(...)`.
    fn mode(&self) -> ReactionMode {
        ReactionMode::Sync
    }

    /// Reacts to a newly committed, upcasted [`StoredEvent`].
    fn handle(&self, event: &StoredEvent) -> impl Future<Output = Result<()>> + Send;
}

/// Object-safe erased reactor stored inside the engine.
pub trait ErasedReactor: Send + Sync + 'static {
    /// Stable unique reactor name.
    fn name(&self) -> &'static str;

    /// Aggregate types this reactor subscribes to (empty = all).
    fn aggregate_types(&self) -> &'static [&'static str];

    /// Event types this reactor subscribes to (empty = all).
    fn event_types(&self) -> &'static [&'static str];

    /// Default delivery mode.
    fn default_mode(&self) -> ReactionMode;

    /// Fast pre-check for whether a stored event's aggregate type matches this reactor.
    fn accepts_aggregate(&self, aggregate_type: &str) -> bool {
        let types = self.aggregate_types();
        types.is_empty() || types.contains(&aggregate_type)
    }

    /// Upcasts, filters, and executes the reactor for a single stored event.
    ///
    /// Returns `Ok(true)` if the event matched and ran, or `Ok(false)` if skipped.
    fn react<'a>(
        &'a self,
        stored: &'a StoredEvent,
        upcasters: &'a UpcasterChain,
    ) -> BoxFuture<'a, Result<bool>>;
}

/// Adapter erasing a [`TypedReactor`] into an [`ErasedReactor`].
#[derive(Debug)]
pub struct TypedReactorAdapter<R> {
    inner: R,
}

impl<R: TypedReactor> TypedReactorAdapter<R> {
    /// Wraps a [`TypedReactor`].
    #[must_use]
    pub const fn new(inner: R) -> Self {
        Self { inner }
    }
}

impl<R: TypedReactor> ErasedReactor for TypedReactorAdapter<R> {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        self.inner.aggregate_types()
    }

    fn event_types(&self) -> &'static [&'static str] {
        self.inner.event_types()
    }

    fn default_mode(&self) -> ReactionMode {
        self.inner.mode()
    }

    fn react<'a>(
        &'a self,
        stored: &'a StoredEvent,
        upcasters: &'a UpcasterChain,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            if !self.accepts_aggregate(&stored.aggregate_type) {
                return Ok(false);
            }

            let raw = if upcasters.is_empty() {
                RawEvent::from(stored)
            } else {
                upcasters.upcast(RawEvent::from(stored))?
            };

            let allowed_events = self.inner.event_types();
            if !allowed_events.is_empty() && !allowed_events.contains(&raw.event_type.as_str()) {
                return Ok(false);
            }

            let event = R::Event::from_payload(&raw.event_type, raw.event_version, raw.payload)?;
            let envelope = EventEnvelope {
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
            };

            self.inner
                .handle(&envelope)
                .await
                .map_err(|err| Error::ReactorFailed {
                    reactor: self.inner.name().to_owned(),
                    sequence: stored.sequence,
                    message: err.to_string(),
                })?;

            Ok(true)
        })
    }
}

/// Adapter erasing a [`RawReactor`] into an [`ErasedReactor`].
#[derive(Debug)]
pub struct RawReactorAdapter<R> {
    inner: R,
}

impl<R: RawReactor> RawReactorAdapter<R> {
    /// Wraps a [`RawReactor`].
    #[must_use]
    pub const fn new(inner: R) -> Self {
        Self { inner }
    }
}

impl<R: RawReactor> ErasedReactor for RawReactorAdapter<R> {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        self.inner.aggregate_types()
    }

    fn event_types(&self) -> &'static [&'static str] {
        self.inner.event_types()
    }

    fn default_mode(&self) -> ReactionMode {
        self.inner.mode()
    }

    fn react<'a>(
        &'a self,
        stored: &'a StoredEvent,
        upcasters: &'a UpcasterChain,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            if !self.accepts_aggregate(&stored.aggregate_type) {
                return Ok(false);
            }

            let upcasted = upcasters.upcast_stored(stored)?;
            let allowed_events = self.inner.event_types();
            if !allowed_events.is_empty() && !allowed_events.contains(&upcasted.event_type.as_str())
            {
                return Ok(false);
            }

            self.inner
                .handle(&upcasted)
                .await
                .map_err(|err| Error::ReactorFailed {
                    reactor: self.inner.name().to_owned(),
                    sequence: stored.sequence,
                    message: err.to_string(),
                })?;

            Ok(true)
        })
    }
}

/// A registered reactor paired with its configured [`ReactionMode`].
#[derive(Clone)]
pub struct RegisteredReactor {
    /// Erased reactor implementation.
    pub reactor: Arc<dyn ErasedReactor>,
    /// Effective delivery mode.
    pub mode: ReactionMode,
}

impl RegisteredReactor {
    /// Creates a registration from a [`TypedReactor`] using its default mode.
    #[must_use]
    pub fn typed<R: TypedReactor>(reactor: R) -> Self {
        let mode = reactor.mode();
        Self {
            reactor: Arc::new(TypedReactorAdapter::new(reactor)),
            mode,
        }
    }

    /// Creates a registration from a [`TypedReactor`] with an explicit [`ReactionMode`].
    #[must_use]
    pub fn typed_with_mode<R: TypedReactor>(reactor: R, mode: ReactionMode) -> Self {
        Self {
            reactor: Arc::new(TypedReactorAdapter::new(reactor)),
            mode,
        }
    }

    /// Creates a registration from a [`RawReactor`] using its default mode.
    #[must_use]
    pub fn raw<R: RawReactor>(reactor: R) -> Self {
        let mode = reactor.mode();
        Self {
            reactor: Arc::new(RawReactorAdapter::new(reactor)),
            mode,
        }
    }

    /// Creates a registration from a [`RawReactor`] with an explicit [`ReactionMode`].
    #[must_use]
    pub fn raw_with_mode<R: RawReactor>(reactor: R, mode: ReactionMode) -> Self {
        Self {
            reactor: Arc::new(RawReactorAdapter::new(reactor)),
            mode,
        }
    }

    /// Returns the reactor's unique name.
    #[must_use]
    pub fn name(&self) -> &'static str {
        self.reactor.name()
    }
}

impl fmt::Debug for RegisteredReactor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegisteredReactor")
            .field("name", &self.reactor.name())
            .field("mode", &self.mode)
            .field("aggregate_types", &self.reactor.aggregate_types())
            .field("event_types", &self.reactor.event_types())
            .finish()
    }
}
