//! CQRS projectors for building and replaying read models from domain events.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::event::{DomainEvent, RawEvent, UpcasterChain};
use crate::types::{EventEnvelope, StoredEvent};

/// Controls when and how a projector processes newly committed events.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ProjectionMode {
    /// Runs synchronously inside the same database transaction as the event append.
    ///
    /// Guarantees atomic read-your-writes consistency: if the projection fails,
    /// the event append rolls back as well.
    Transactional,
    /// Runs synchronously in-process immediately after the event append commits.
    #[default]
    Sync,
    /// Dispatches a Laravel queue job after commit to process events asynchronously.
    Queued {
        /// Optional Laravel queue name (defaults to `EventSourcingConfig::queue` or app default).
        queue: Option<String>,
        /// Optional Laravel queue connection (defaults to `EventSourcingConfig::queue_connection` or app default).
        connection: Option<String>,
    },
    /// Transactional outbox mode: does zero work during the live commit; events are tailed
    /// strictly in ascending global sequence order by [`CatchUpWorker`](crate::worker::CatchUpWorker)
    /// (`laravel event-sourcing:work` or Laravel ticks).
    CatchUp,
}

impl ProjectionMode {
    /// Creates a queued projection mode targeting the default queue and connection.
    #[must_use]
    pub const fn queued() -> Self {
        Self::Queued {
            queue: None,
            connection: None,
        }
    }

    /// Creates a queued projection mode targeting a specific Laravel queue.
    #[must_use]
    pub fn on_queue(queue: impl Into<String>) -> Self {
        Self::Queued {
            queue: Some(queue.into()),
            connection: None,
        }
    }

    /// Creates a queued projection mode targeting a specific connection and queue.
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

    /// Short human-readable label for CLI status tables.
    #[must_use]
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Transactional => "transactional",
            Self::Sync => "sync",
            Self::Queued { .. } => "queued",
            Self::CatchUp => "catch_up",
        }
    }
}

/// Strongly-typed projector handling events of a single [`DomainEvent`] type.
///
/// Projectors build and update read models (SQL tables, caches, search indexes) and run
/// both on live commits and during `event-sourcing:replay`. Keep them deterministic and
/// free of external side effects (use [`TypedReactor`](crate::reactor::TypedReactor) for
/// side effects like emails or webhooks).
pub trait TypedProjector: Send + Sync + 'static {
    /// Domain event type decoded and passed to [`handle`](Self::handle).
    type Event: DomainEvent;

    /// Stable, unique name identifying this projector for checkpoints and CLI commands.
    fn name(&self) -> &'static str;

    /// Aggregate types this projector subscribes to (e.g. `&[BankAccount::TYPE]`).
    ///
    /// Events from other aggregate types are skipped prior to deserialization.
    fn aggregate_types(&self) -> &'static [&'static str];

    /// Optional explicit event type filter (e.g. `&["account.deposited", "account.withdrawn"]`).
    ///
    /// An empty slice subscribes to all events belonging to [`aggregate_types`](Self::aggregate_types).
    fn event_types(&self) -> &'static [&'static str] {
        &[]
    }

    /// Default delivery mode when registered via `.projector(...)`.
    fn mode(&self) -> ProjectionMode {
        ProjectionMode::Sync
    }

    /// Projects a single strongly-typed, upcasted event envelope into the read model.
    fn handle(&self, event: &EventEnvelope<Self::Event>)
    -> impl Future<Output = Result<()>> + Send;

    /// Optional reset hook invoked before a full `--reset` replay (e.g. truncating the
    /// read model table or clearing an in-memory projection).
    fn reset(&self) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
}

/// Low-level, multi-aggregate projector receiving raw [`StoredEvent`]s directly.
///
/// Ideal for cross-cutting audit logs, analytics pipelines, or projections spanning
/// multiple aggregate types without unifying their event enums.
pub trait RawProjector: Send + Sync + 'static {
    /// Stable, unique name identifying this projector.
    fn name(&self) -> &'static str;

    /// Optional aggregate type filter (empty = subscribe to all aggregate types).
    fn aggregate_types(&self) -> &'static [&'static str] {
        &[]
    }

    /// Optional event type filter (empty = subscribe to all event types).
    fn event_types(&self) -> &'static [&'static str] {
        &[]
    }

    /// Default delivery mode when registered via `.raw_projector(...)`.
    fn mode(&self) -> ProjectionMode {
        ProjectionMode::Sync
    }

    /// Projects a single upcasted [`StoredEvent`].
    fn handle(&self, event: &StoredEvent) -> impl Future<Output = Result<()>> + Send;

    /// Optional reset hook invoked before a full `--reset` replay.
    fn reset(&self) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
}

/// Object-safe erased projector stored inside the engine.
pub trait ErasedProjector: Send + Sync + 'static {
    /// Stable unique projector name.
    fn name(&self) -> &'static str;

    /// Aggregate types this projector subscribes to (empty = all).
    fn aggregate_types(&self) -> &'static [&'static str];

    /// Event types this projector subscribes to (empty = all).
    fn event_types(&self) -> &'static [&'static str];

    /// Default delivery mode declared by the projector.
    fn default_mode(&self) -> ProjectionMode;

    /// Fast pre-check for whether a stored event's aggregate type matches this projector.
    fn accepts_aggregate(&self, aggregate_type: &str) -> bool {
        let types = self.aggregate_types();
        types.is_empty() || types.contains(&aggregate_type)
    }

    /// Upcasts, filters, and projects a single stored event.
    ///
    /// Returns `Ok(true)` if the event matched and was handled, or `Ok(false)` if skipped.
    fn project<'a>(
        &'a self,
        stored: &'a StoredEvent,
        upcasters: &'a UpcasterChain,
    ) -> BoxFuture<'a, Result<bool>>;

    /// Runs the projector's reset hook.
    fn reset(&self) -> BoxFuture<'_, Result<()>>;
}

/// Adapter erasing a [`TypedProjector`] into an [`ErasedProjector`].
#[derive(Debug)]
pub struct TypedProjectorAdapter<P> {
    inner: P,
}

impl<P: TypedProjector> TypedProjectorAdapter<P> {
    /// Wraps a [`TypedProjector`].
    #[must_use]
    pub const fn new(inner: P) -> Self {
        Self { inner }
    }
}

impl<P: TypedProjector> ErasedProjector for TypedProjectorAdapter<P> {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        self.inner.aggregate_types()
    }

    fn event_types(&self) -> &'static [&'static str] {
        self.inner.event_types()
    }

    fn default_mode(&self) -> ProjectionMode {
        self.inner.mode()
    }

    fn project<'a>(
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

            let event = P::Event::from_payload(&raw.event_type, raw.event_version, raw.payload)?;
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
                .map_err(|err| Error::ProjectorFailed {
                    projector: self.inner.name().to_owned(),
                    sequence: stored.sequence,
                    message: err.to_string(),
                })?;

            Ok(true)
        })
    }

    fn reset(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.inner.reset())
    }
}

/// Adapter erasing a [`RawProjector`] into an [`ErasedProjector`].
#[derive(Debug)]
pub struct RawProjectorAdapter<P> {
    inner: P,
}

impl<P: RawProjector> RawProjectorAdapter<P> {
    /// Wraps a [`RawProjector`].
    #[must_use]
    pub const fn new(inner: P) -> Self {
        Self { inner }
    }
}

impl<P: RawProjector> ErasedProjector for RawProjectorAdapter<P> {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        self.inner.aggregate_types()
    }

    fn event_types(&self) -> &'static [&'static str] {
        self.inner.event_types()
    }

    fn default_mode(&self) -> ProjectionMode {
        self.inner.mode()
    }

    fn project<'a>(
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
                .map_err(|err| Error::ProjectorFailed {
                    projector: self.inner.name().to_owned(),
                    sequence: stored.sequence,
                    message: err.to_string(),
                })?;

            Ok(true)
        })
    }

    fn reset(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.inner.reset())
    }
}

/// A registered projector paired with its configured [`ProjectionMode`].
#[derive(Clone)]
pub struct RegisteredProjector {
    /// Erased projector implementation.
    pub projector: Arc<dyn ErasedProjector>,
    /// Effective delivery mode.
    pub mode: ProjectionMode,
}

impl RegisteredProjector {
    /// Creates a registration from a [`TypedProjector`] using its default mode.
    #[must_use]
    pub fn typed<P: TypedProjector>(projector: P) -> Self {
        let mode = projector.mode();
        Self {
            projector: Arc::new(TypedProjectorAdapter::new(projector)),
            mode,
        }
    }

    /// Creates a registration from a [`TypedProjector`] with an explicit [`ProjectionMode`].
    #[must_use]
    pub fn typed_with_mode<P: TypedProjector>(projector: P, mode: ProjectionMode) -> Self {
        Self {
            projector: Arc::new(TypedProjectorAdapter::new(projector)),
            mode,
        }
    }

    /// Creates a registration from a [`RawProjector`] using its default mode.
    #[must_use]
    pub fn raw<P: RawProjector>(projector: P) -> Self {
        let mode = projector.mode();
        Self {
            projector: Arc::new(RawProjectorAdapter::new(projector)),
            mode,
        }
    }

    /// Creates a registration from a [`RawProjector`] with an explicit [`ProjectionMode`].
    #[must_use]
    pub fn raw_with_mode<P: RawProjector>(projector: P, mode: ProjectionMode) -> Self {
        Self {
            projector: Arc::new(RawProjectorAdapter::new(projector)),
            mode,
        }
    }

    /// Returns the projector's unique name.
    #[must_use]
    pub fn name(&self) -> &'static str {
        self.projector.name()
    }
}

impl fmt::Debug for RegisteredProjector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegisteredProjector")
            .field("name", &self.projector.name())
            .field("mode", &self.mode)
            .field("aggregate_types", &self.projector.aggregate_types())
            .field("event_types", &self.projector.event_types())
            .finish()
    }
}
