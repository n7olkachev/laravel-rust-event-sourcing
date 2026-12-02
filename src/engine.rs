//! Central runtime orchestrating event storage, upcasting, projections, reactors,
//! snapshots, checkpoints, and Laravel event bus integration.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use tracing::Instrument;

use crate::aggregate::Aggregate;
use crate::checkpoint::{
    Checkpoint, CheckpointStatus, CheckpointStore, ErasedCheckpointStore, InMemoryCheckpointStore,
};
use crate::error::{Error, Result};
use crate::event::{DomainEvent, Upcaster, UpcasterChain};
use crate::jobs::{RunQueuedProjector, RunQueuedReactor};
use crate::projector::{ProjectionMode, RawProjector, RegisteredProjector, TypedProjector};
use crate::reactor::{RawReactor, ReactionMode, RegisteredReactor, TypedReactor};
use crate::replay::ReplayBuilder;
use crate::repository::Repository;
use crate::snapshot::{ErasedSnapshotStore, InMemorySnapshotStore, SnapshotPolicy, SnapshotStore};
use crate::store::{AppendOutcome, ErasedEventStore, EventStore, InMemoryEventStore};
use crate::types::{ExpectedVersion, NewEvent, Sequence, StoreStats, StoredEvent, StreamId};
use crate::worker::CatchUpWorker;
use crate::workflow::{WorkflowCancellerReactor, WorkflowResumerReactor, WorkflowStarterReactor};

/// Laravel event dispatched onto `laravel::event` after an event is durably persisted
/// when `dispatch_stored_events` is enabled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredEventCommitted {
    /// The committed stored event.
    pub event: StoredEvent,
}

/// Type-erased bridge dispatching committed domain events onto `laravel::event`.
pub(crate) trait EventBridge: Send + Sync + 'static {
    fn aggregate_type(&self) -> &'static str;

    fn dispatch<'a>(
        &'a self,
        stored: &'a StoredEvent,
        upcasters: &'a UpcasterChain,
    ) -> BoxFuture<'a, Result<()>>;
}

struct TypedEventBridge<E> {
    aggregate_type: &'static str,
    _marker: std::marker::PhantomData<fn() -> E>,
}

impl<E: DomainEvent> EventBridge for TypedEventBridge<E> {
    fn aggregate_type(&self) -> &'static str {
        self.aggregate_type
    }

    fn dispatch<'a>(
        &'a self,
        stored: &'a StoredEvent,
        upcasters: &'a UpcasterChain,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let envelope = upcasters.decode::<E>(stored)?;
            laravel::event::dispatch(envelope).await?;
            Ok(())
        })
    }
}

/// Runtime status snapshot for a single registered projector.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectorStatus {
    /// Registered projector name.
    pub name: String,
    /// Delivery mode (`"transactional"`, `"sync"`, or `"queued"`).
    pub mode: String,
    /// Current checkpoint status.
    pub status: CheckpointStatus,
    /// Last successfully projected global sequence number.
    pub last_sequence: Sequence,
    /// Current head sequence of the event store.
    pub head_sequence: Sequence,
    /// Number of matching events in the store after `last_sequence`.
    pub pending_events: u64,
    /// Last recorded error message, if any.
    pub last_error: Option<String>,
    /// Last checkpoint update timestamp, if the projector has ever updated.
    pub updated_at: Option<Timestamp>,
}

/// Aggregated health and lag report returned by [`EventSourcingEngine::status`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineStatus {
    /// Overall event store statistics.
    pub store: StoreStats,
    /// Total snapshots currently persisted.
    pub total_snapshots: u64,
    /// Status and lag for every registered projector.
    pub projectors: Vec<ProjectorStatus>,
    /// Names of all registered reactors.
    pub reactors: Vec<String>,
}

/// Runtime configuration options held by [`EventSourcingEngine`].
#[derive(Debug, Clone)]
pub struct EngineOptions {
    /// Automatically capture `laravel::context::all()` into event metadata.
    pub capture_context: bool,
    /// Default automatic snapshot policy for snapshot-enabled repositories.
    pub default_snapshot_policy: SnapshotPolicy,
    /// Default chunk size used by `engine.replay()`.
    pub replay_chunk_size: usize,
    /// Default Laravel queue name for queued projectors and reactors.
    pub default_queue: Option<String>,
    /// Default Laravel queue connection for queued projectors and reactors.
    pub default_queue_connection: Option<String>,
    /// Dispatch [`StoredEventCommitted`] onto `laravel::event` after commits.
    pub dispatch_stored_events: bool,
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            capture_context: true,
            default_snapshot_policy: SnapshotPolicy::Never,
            replay_chunk_size: 500,
            default_queue: None,
            default_queue_connection: None,
            dispatch_stored_events: false,
        }
    }
}

struct EngineInner {
    event_store: Arc<dyn ErasedEventStore>,
    snapshot_store: Arc<dyn ErasedSnapshotStore>,
    checkpoint_store: Arc<dyn ErasedCheckpointStore>,
    upcasters: UpcasterChain,
    projectors: Vec<RegisteredProjector>,
    reactors: Vec<RegisteredReactor>,
    bridges: Vec<Arc<dyn EventBridge>>,
    options: EngineOptions,
}

/// Central event sourcing engine registered as a singleton in Laravel's service container.
///
/// Cheaply cloneable (`Arc`-backed). Inject it in handlers, jobs, or commands via
/// `Inject<EventSourcingEngine>`, or create typed [`Repository<A>`] handles with
/// [`repository`](Self::repository) and [`repository_with_snapshots`](Self::repository_with_snapshots).
#[derive(Clone)]
pub struct EventSourcingEngine {
    inner: Arc<EngineInner>,
}

impl fmt::Debug for EventSourcingEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventSourcingEngine")
            .field("event_store", &self.inner.event_store)
            .field("snapshot_store", &self.inner.snapshot_store)
            .field("checkpoint_store", &self.inner.checkpoint_store)
            .field("upcasters", &self.inner.upcasters)
            .field("projectors", &self.inner.projectors)
            .field("reactors", &self.inner.reactors)
            .field("options", &self.inner.options)
            .finish()
    }
}

impl EventSourcingEngine {
    /// Starts building an [`EventSourcingEngine`] using in-memory stores by default.
    #[must_use]
    pub fn builder() -> EventSourcingEngineBuilder {
        EventSourcingEngineBuilder::new()
    }

    /// Creates a minimal in-memory engine with default settings (ideal for quick tests).
    #[must_use]
    pub fn in_memory() -> Self {
        Self {
            inner: Arc::new(EngineInner {
                event_store: Arc::new(InMemoryEventStore::new()),
                snapshot_store: Arc::new(InMemorySnapshotStore::new()),
                checkpoint_store: Arc::new(InMemoryCheckpointStore::new()),
                upcasters: UpcasterChain::new(),
                projectors: Vec::new(),
                reactors: Vec::new(),
                bridges: Vec::new(),
                options: EngineOptions::default(),
            }),
        }
    }

    /// Creates a strongly-typed [`Repository<A>`] for aggregate `A` (without snapshotting).
    #[must_use]
    pub fn repository<A: Aggregate>(&self) -> Repository<A> {
        Repository::new(self.clone())
    }

    /// Creates a strongly-typed [`Repository<A>`] with snapshotting enabled using the
    /// engine's configured default [`SnapshotPolicy`].
    #[must_use]
    pub fn repository_with_snapshots<A>(&self) -> Repository<A>
    where
        A: Aggregate + Serialize + serde::de::DeserializeOwned,
    {
        Repository::new(self.clone()).with_snapshots(self.inner.options.default_snapshot_policy)
    }

    /// Creates a [`ReplayBuilder`] for deterministically replaying stored events through
    /// registered projectors (never triggering reactors).
    #[must_use]
    pub fn replay(&self) -> ReplayBuilder {
        ReplayBuilder::new(self.clone(), self.inner.options.replay_chunk_size)
    }

    /// Creates a strictly ordered [`CatchUpWorker`] for polling [`ProjectionMode::CatchUp`]
    /// (and optionally lagging [`ProjectionMode::Queued`]) projectors from their checkpoints.
    #[must_use]
    pub fn catch_up(&self) -> CatchUpWorker {
        CatchUpWorker::new(self.clone())
    }

    /// Returns a reference to the configured event store.
    #[must_use]
    pub fn event_store(&self) -> &Arc<dyn ErasedEventStore> {
        &self.inner.event_store
    }

    /// Returns a reference to the configured snapshot store.
    #[must_use]
    pub fn snapshot_store(&self) -> &Arc<dyn ErasedSnapshotStore> {
        &self.inner.snapshot_store
    }

    /// Returns a reference to the configured checkpoint store.
    #[must_use]
    pub fn checkpoint_store(&self) -> &Arc<dyn ErasedCheckpointStore> {
        &self.inner.checkpoint_store
    }

    /// Returns the configured [`UpcasterChain`].
    #[must_use]
    pub fn upcasters(&self) -> &UpcasterChain {
        &self.inner.upcasters
    }

    /// Returns all registered projectors.
    #[must_use]
    pub fn projectors(&self) -> &[RegisteredProjector] {
        &self.inner.projectors
    }

    /// Finds a registered projector by its stable name.
    #[must_use]
    pub fn find_projector(&self, name: &str) -> Option<&RegisteredProjector> {
        self.inner.projectors.iter().find(|p| p.name() == name)
    }

    /// Returns all registered reactors.
    #[must_use]
    pub fn reactors(&self) -> &[RegisteredReactor] {
        &self.inner.reactors
    }

    /// Finds a registered reactor by its stable name.
    #[must_use]
    pub fn find_reactor(&self, name: &str) -> Option<&RegisteredReactor> {
        self.inner.reactors.iter().find(|r| r.name() == name)
    }

    /// Returns the engine's runtime [`EngineOptions`].
    #[must_use]
    pub fn options(&self) -> &EngineOptions {
        &self.inner.options
    }

    /// Computes a full operational status report (event store stats, snapshot count,
    /// and per-projector checkpoint & lag metrics).
    ///
    /// # Errors
    ///
    /// Returns an error if querying the event, snapshot, or checkpoint store fails.
    pub async fn status(&self) -> Result<EngineStatus> {
        let store = self.inner.event_store.stats().await?;
        let total_snapshots = self.inner.snapshot_store.count().await?;
        let checkpoints = self.inner.checkpoint_store.list().await?;

        let mut projectors = Vec::with_capacity(self.inner.projectors.len());
        for reg in &self.inner.projectors {
            let cp = checkpoints.iter().find(|c| c.projector == reg.name());
            let last_sequence = cp.map_or(Sequence::ZERO, |c| c.last_sequence);
            let agg_types: Vec<String> = reg
                .projector
                .aggregate_types()
                .iter()
                .map(|s| (*s).to_owned())
                .collect();
            let event_types: Vec<String> = reg
                .projector
                .event_types()
                .iter()
                .map(|s| (*s).to_owned())
                .collect();
            let pending_events = self
                .inner
                .event_store
                .count_matching(last_sequence, &agg_types, &event_types)
                .await?;

            projectors.push(ProjectorStatus {
                name: reg.name().to_owned(),
                mode: reg.mode.label().to_owned(),
                status: cp.map_or(CheckpointStatus::Active, |c| c.status),
                last_sequence,
                head_sequence: store.head_sequence,
                pending_events,
                last_error: cp.and_then(|c| c.last_error.clone()),
                updated_at: cp.map(|c| c.updated_at),
            });
        }

        let reactors = self
            .inner
            .reactors
            .iter()
            .map(|r| r.name().to_owned())
            .collect();

        Ok(EngineStatus {
            store,
            total_snapshots,
            projectors,
            reactors,
        })
    }

    /// Resets a projector's checkpoint to `Sequence::ZERO` and optionally invokes its
    /// [`reset`](crate::projector::ErasedProjector::reset) hook to clear its read model.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownProjector`] if `name` is not registered, or any error from
    /// the projector or checkpoint store.
    pub async fn reset_projector(&self, name: &str, clear_read_model: bool) -> Result<()> {
        let reg = self
            .find_projector(name)
            .ok_or_else(|| Error::UnknownProjector(name.to_owned()))?;
        if clear_read_model {
            reg.projector.reset().await?;
        }
        self.inner.checkpoint_store.reset(name).await
    }

    /// Appends raw events to `stream_id` and runs the full post-append pipeline:
    ///
    /// 1. Persists events atomically (wrapping `ProjectionMode::Transactional` projectors
    ///    and their checkpoints inside the same database transaction when supported).
    /// 2. Executes `ProjectionMode::Sync` projectors and updates their checkpoints.
    /// 3. Dispatches `ProjectionMode::Queued` projector jobs onto Laravel's queue.
    /// 4. Executes `ReactionMode::Sync` reactors and dispatches `ReactionMode::Queued` jobs.
    /// 5. Bridges committed events onto Laravel's event dispatcher (if configured).
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConcurrencyConflict`] on version mismatch, or any store, projector,
    /// reactor, or queue dispatch error.
    pub async fn commit(
        &self,
        stream_id: &StreamId,
        aggregate_type: &str,
        aggregate_id: &str,
        expected: ExpectedVersion,
        events: Vec<NewEvent>,
    ) -> Result<Vec<StoredEvent>> {
        let outcome = self
            .commit_idempotent(
                stream_id,
                aggregate_type,
                aggregate_id,
                expected,
                None,
                events,
            )
            .await?;
        Ok(outcome.events)
    }

    /// Appends raw events with optional command-level `idempotency_key` deduplication and
    /// executes the post-append pipeline only when the commit is fresh (not deduplicated).
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConcurrencyConflict`], [`Error::IdempotencyConflict`], or any
    /// store, projector, reactor, or queue dispatch error.
    pub async fn commit_idempotent(
        &self,
        stream_id: &StreamId,
        aggregate_type: &str,
        aggregate_id: &str,
        expected: ExpectedVersion,
        idempotency_key: Option<&str>,
        events: Vec<NewEvent>,
    ) -> Result<AppendOutcome> {
        let span = tracing::info_span!(
            "event_sourcing.commit",
            stream_id = %stream_id,
            aggregate_type = aggregate_type,
            event_count = events.len(),
            has_idempotency_key = idempotency_key.is_some(),
        );

        async move {
            let has_transactional = self
                .inner
                .projectors
                .iter()
                .any(|p| matches!(p.mode, ProjectionMode::Transactional));

            let outcome = if has_transactional {
                self.inner
                    .event_store
                    .run_in_transaction(Box::pin(async {
                        let appended = self
                            .inner
                            .event_store
                            .append_idempotent(
                                stream_id,
                                aggregate_type,
                                aggregate_id,
                                expected,
                                idempotency_key,
                                events,
                            )
                            .await?;

                        if !appended.deduplicated && !appended.events.is_empty() {
                            self.run_projectors_by_mode(&appended.events, true).await?;
                        }

                        Ok(appended)
                    }))
                    .await?
            } else {
                self.inner
                    .event_store
                    .append_idempotent(
                        stream_id,
                        aggregate_type,
                        aggregate_id,
                        expected,
                        idempotency_key,
                        events,
                    )
                    .await?
            };

            if outcome.deduplicated || outcome.events.is_empty() {
                return Ok(outcome);
            }

            // Post-commit: sync projectors, queued projectors, reactors, and Laravel event bus.
            // Note: `ProjectionMode::CatchUp` projectors intentionally do zero work here —
            // `stored_events` acts as their durable transactional outbox.
            self.run_projectors_by_mode(&outcome.events, false).await?;
            self.dispatch_queued_projectors(&outcome.events).await?;
            self.run_sync_reactors(&outcome.events).await?;
            self.dispatch_queued_reactors(&outcome.events).await?;
            self.dispatch_laravel_bridges(&outcome.events).await?;

            Ok(outcome)
        }
        .instrument(span)
        .await
    }

    async fn run_projectors_by_mode(
        &self,
        stored_events: &[StoredEvent],
        transactional_only: bool,
    ) -> Result<()> {
        for reg in &self.inner.projectors {
            let matches_mode = matches!(
                (&reg.mode, transactional_only),
                (ProjectionMode::Transactional, true) | (ProjectionMode::Sync, false)
            );
            if !matches_mode {
                continue;
            }

            let mut last_processed = None;
            for stored in stored_events {
                if !reg.projector.accepts_aggregate(&stored.aggregate_type) {
                    continue;
                }
                let span = tracing::debug_span!(
                    "event_sourcing.project",
                    projector = reg.name(),
                    sequence = stored.sequence.as_u64(),
                    event_type = stored.event_type.as_str(),
                );
                let result = reg
                    .projector
                    .project(stored, &self.inner.upcasters)
                    .instrument(span)
                    .await;
                match result {
                    Ok(handled) => {
                        if handled {
                            last_processed = Some(stored.sequence);
                        }
                    }
                    Err(err) => {
                        if !transactional_only {
                            let _ = self
                                .inner
                                .checkpoint_store
                                .mark_failed(reg.name(), stored.sequence, &err.to_string())
                                .await;
                        }
                        return Err(err);
                    }
                }
            }

            if let Some(seq) = last_processed {
                self.advance_checkpoint(reg.name(), seq).await?;
            }
        }

        Ok(())
    }

    async fn dispatch_queued_projectors(&self, stored_events: &[StoredEvent]) -> Result<()> {
        for reg in &self.inner.projectors {
            let ProjectionMode::Queued { queue, connection } = &reg.mode else {
                continue;
            };
            let sequences: Vec<u64> = stored_events
                .iter()
                .filter(|e| reg.projector.accepts_aggregate(&e.aggregate_type))
                .map(|e| e.sequence.as_u64())
                .collect();
            if sequences.is_empty() {
                continue;
            }

            if laravel::context::Context::current().is_none() {
                return Err(Error::InvalidConfig(format!(
                    "queued projector `{}` requires an active Laravel application context",
                    reg.name()
                )));
            }

            let mut pending = RunQueuedProjector {
                projector: reg.name().to_owned(),
                sequences,
            }
            .dispatch();

            if let Some(q) = queue
                .as_deref()
                .or(self.inner.options.default_queue.as_deref())
            {
                pending = pending.on_queue(q);
            }
            if let Some(c) =
                connection
                    .as_deref()
                    .or(self.inner.options.default_queue_connection.as_deref())
            {
                pending = pending.on_connection(c);
            }

            pending.await?;
        }
        Ok(())
    }

    async fn run_sync_reactors(&self, stored_events: &[StoredEvent]) -> Result<()> {
        for reg in &self.inner.reactors {
            if !matches!(reg.mode, ReactionMode::Sync) {
                continue;
            }
            for stored in stored_events {
                if !reg.reactor.accepts_aggregate(&stored.aggregate_type) {
                    continue;
                }
                let span = tracing::debug_span!(
                    "event_sourcing.react",
                    reactor = reg.name(),
                    sequence = stored.sequence.as_u64(),
                    event_type = stored.event_type.as_str(),
                );
                reg.reactor
                    .react(stored, &self.inner.upcasters)
                    .instrument(span)
                    .await?;
            }
        }
        Ok(())
    }

    async fn dispatch_queued_reactors(&self, stored_events: &[StoredEvent]) -> Result<()> {
        for reg in &self.inner.reactors {
            let ReactionMode::Queued { queue, connection } = &reg.mode else {
                continue;
            };
            let sequences: Vec<u64> = stored_events
                .iter()
                .filter(|e| reg.reactor.accepts_aggregate(&e.aggregate_type))
                .map(|e| e.sequence.as_u64())
                .collect();
            if sequences.is_empty() {
                continue;
            }

            if laravel::context::Context::current().is_none() {
                return Err(Error::InvalidConfig(format!(
                    "queued reactor `{}` requires an active Laravel application context",
                    reg.name()
                )));
            }

            let mut pending = RunQueuedReactor {
                reactor: reg.name().to_owned(),
                sequences,
            }
            .dispatch();

            if let Some(q) = queue
                .as_deref()
                .or(self.inner.options.default_queue.as_deref())
            {
                pending = pending.on_queue(q);
            }
            if let Some(c) =
                connection
                    .as_deref()
                    .or(self.inner.options.default_queue_connection.as_deref())
            {
                pending = pending.on_connection(c);
            }

            pending.await?;
        }
        Ok(())
    }

    async fn dispatch_laravel_bridges(&self, stored_events: &[StoredEvent]) -> Result<()> {
        if laravel::context::Context::current().is_none() {
            return Ok(());
        }

        if self.inner.options.dispatch_stored_events {
            for stored in stored_events {
                let upcasted = self.inner.upcasters.upcast_stored(stored)?;
                laravel::event::dispatch(StoredEventCommitted { event: upcasted }).await?;
            }
        }

        if !self.inner.bridges.is_empty() {
            for stored in stored_events {
                for bridge in &self.inner.bridges {
                    if bridge.aggregate_type() == stored.aggregate_type {
                        bridge.dispatch(stored, &self.inner.upcasters).await?;
                    }
                }
            }
        }

        Ok(())
    }

    /// Executes a queued projector batch idempotently using its persisted checkpoint.
    ///
    /// Called internally by [`RunQueuedProjector`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownProjector`], store errors, or projector failures.
    pub async fn process_queued_projector(
        &self,
        projector_name: &str,
        sequences: &[Sequence],
    ) -> Result<()> {
        let reg = self
            .find_projector(projector_name)
            .ok_or_else(|| Error::UnknownProjector(projector_name.to_owned()))?;

        let existing = self.inner.checkpoint_store.get(projector_name).await?;
        let mut last_sequence = existing.map_or(Sequence::ZERO, |c| c.last_sequence);

        let events = self.inner.event_store.load_by_sequences(sequences).await?;
        for stored in &events {
            if stored.sequence <= last_sequence {
                continue;
            }
            match reg.projector.project(stored, &self.inner.upcasters).await {
                Ok(_) => {
                    last_sequence = stored.sequence;
                    self.inner
                        .checkpoint_store
                        .save(Checkpoint::active(projector_name, last_sequence))
                        .await?;
                }
                Err(err) => {
                    let _ = self
                        .inner
                        .checkpoint_store
                        .mark_failed(projector_name, stored.sequence, &err.to_string())
                        .await;
                    return Err(err);
                }
            }
        }

        Ok(())
    }

    /// Executes a queued reactor batch for the specified event sequences.
    ///
    /// Called internally by [`RunQueuedReactor`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownReactor`], store errors, or reactor failures.
    pub async fn process_queued_reactor(
        &self,
        reactor_name: &str,
        sequences: &[Sequence],
    ) -> Result<()> {
        let reg = self
            .find_reactor(reactor_name)
            .ok_or_else(|| Error::UnknownReactor(reactor_name.to_owned()))?;

        let events = self.inner.event_store.load_by_sequences(sequences).await?;
        for stored in &events {
            reg.reactor.react(stored, &self.inner.upcasters).await?;
        }
        Ok(())
    }

    /// Advances a projector's checkpoint monotonically (never moving backwards).
    pub(crate) async fn advance_checkpoint(
        &self,
        projector: &str,
        sequence: Sequence,
    ) -> Result<()> {
        let existing = self.inner.checkpoint_store.get(projector).await?;
        let next = existing
            .map(|c| c.last_sequence.max(sequence))
            .unwrap_or(sequence);
        self.inner
            .checkpoint_store
            .save(Checkpoint::active(projector, next))
            .await
    }
}

/// Fluent builder for constructing an [`EventSourcingEngine`].
pub struct EventSourcingEngineBuilder {
    event_store: Option<Arc<dyn ErasedEventStore>>,
    snapshot_store: Option<Arc<dyn ErasedSnapshotStore>>,
    checkpoint_store: Option<Arc<dyn ErasedCheckpointStore>>,
    upcasters: UpcasterChain,
    projectors: Vec<RegisteredProjector>,
    reactors: Vec<RegisteredReactor>,
    bridges: Vec<Arc<dyn EventBridge>>,
    options: EngineOptions,
}

impl Default for EventSourcingEngineBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for EventSourcingEngineBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventSourcingEngineBuilder")
            .field("has_event_store", &self.event_store.is_some())
            .field("has_snapshot_store", &self.snapshot_store.is_some())
            .field("has_checkpoint_store", &self.checkpoint_store.is_some())
            .field("upcasters", &self.upcasters)
            .field("projectors", &self.projectors)
            .field("reactors", &self.reactors)
            .field("options", &self.options)
            .finish()
    }
}

impl EventSourcingEngineBuilder {
    /// Creates a new builder defaulting to in-memory stores.
    #[must_use]
    pub fn new() -> Self {
        Self {
            event_store: None,
            snapshot_store: None,
            checkpoint_store: None,
            upcasters: UpcasterChain::new(),
            projectors: Vec::new(),
            reactors: Vec::new(),
            bridges: Vec::new(),
            options: EngineOptions::default(),
        }
    }

    /// Configures a custom [`EventStore`].
    #[must_use]
    pub fn event_store<S: EventStore + fmt::Debug>(mut self, store: S) -> Self {
        self.event_store = Some(Arc::new(store));
        self
    }

    /// Configures a pre-wrapped erased event store.
    #[must_use]
    pub fn erased_event_store(mut self, store: Arc<dyn ErasedEventStore>) -> Self {
        self.event_store = Some(store);
        self
    }

    /// Configures a custom [`SnapshotStore`].
    #[must_use]
    pub fn snapshot_store<S: SnapshotStore + fmt::Debug>(mut self, store: S) -> Self {
        self.snapshot_store = Some(Arc::new(store));
        self
    }

    /// Configures a pre-wrapped erased snapshot store.
    #[must_use]
    pub fn erased_snapshot_store(mut self, store: Arc<dyn ErasedSnapshotStore>) -> Self {
        self.snapshot_store = Some(store);
        self
    }

    /// Configures a custom [`CheckpointStore`].
    #[must_use]
    pub fn checkpoint_store<S: CheckpointStore + fmt::Debug>(mut self, store: S) -> Self {
        self.checkpoint_store = Some(Arc::new(store));
        self
    }

    /// Configures a pre-wrapped erased checkpoint store.
    #[must_use]
    pub fn erased_checkpoint_store(mut self, store: Arc<dyn ErasedCheckpointStore>) -> Self {
        self.checkpoint_store = Some(store);
        self
    }

    /// Registers an [`Upcaster`] in the schema migration pipeline.
    #[must_use]
    pub fn upcaster<U: Upcaster>(mut self, upcaster: U) -> Self {
        self.upcasters.register(upcaster);
        self
    }

    /// Replaces the builder's [`UpcasterChain`].
    #[must_use]
    pub fn upcaster_chain(mut self, chain: UpcasterChain) -> Self {
        self.upcasters = chain;
        self
    }

    /// Registers a [`TypedProjector`] using its default [`ProjectionMode`].
    #[must_use]
    pub fn projector<P: TypedProjector>(mut self, projector: P) -> Self {
        self.projectors.push(RegisteredProjector::typed(projector));
        self
    }

    /// Registers a [`TypedProjector`] running in [`ProjectionMode::Transactional`].
    #[must_use]
    pub fn transactional_projector<P: TypedProjector>(mut self, projector: P) -> Self {
        self.projectors.push(RegisteredProjector::typed_with_mode(
            projector,
            ProjectionMode::Transactional,
        ));
        self
    }

    /// Registers a [`TypedProjector`] running in [`ProjectionMode::CatchUp`] (transactional
    /// outbox tailed sequentially by `event-sourcing:work` or [`EventSourcingEngine::catch_up`]).
    #[must_use]
    pub fn catch_up_projector<P: TypedProjector>(mut self, projector: P) -> Self {
        self.projectors.push(RegisteredProjector::typed_with_mode(
            projector,
            ProjectionMode::CatchUp,
        ));
        self
    }

    /// Registers a [`RawProjector`] running in [`ProjectionMode::CatchUp`].
    #[must_use]
    pub fn raw_catch_up_projector<P: RawProjector>(mut self, projector: P) -> Self {
        self.projectors.push(RegisteredProjector::raw_with_mode(
            projector,
            ProjectionMode::CatchUp,
        ));
        self
    }

    /// Registers a replay-safe reactor that starts a durable [`laravel::workflow::Workflow`]
    /// whenever matching events for aggregate `A` commit.
    #[must_use]
    pub fn start_workflow<A, W, S, F>(mut self, name: &'static str, mapper: F) -> Self
    where
        A: Aggregate,
        W: laravel::workflow::Workflow,
        S: Send + 'static,
        laravel::workflow::PendingStart<W, S>: std::future::IntoFuture<Output = laravel::Result<S>>,
        <laravel::workflow::PendingStart<W, S> as std::future::IntoFuture>::IntoFuture: Send,
        F: Fn(
                &crate::types::EventEnvelope<A::Event>,
            ) -> Option<laravel::workflow::PendingStart<W, S>>
            + Send
            + Sync
            + 'static,
    {
        self.reactors
            .push(RegisteredReactor::typed(WorkflowStarterReactor::new(
                name,
                &[A::TYPE],
                mapper,
            )));
        self
    }

    /// Registers a replay-safe reactor that resumes a waiting [`laravel::workflow::Workflow`]
    /// token whenever matching events for aggregate `A` commit.
    #[must_use]
    pub fn resume_workflow<A, V, F>(mut self, name: &'static str, mapper: F) -> Self
    where
        A: Aggregate,
        V: Serialize + Send + 'static,
        F: Fn(&crate::types::EventEnvelope<A::Event>) -> Option<(String, V)>
            + Send
            + Sync
            + 'static,
    {
        self.reactors
            .push(RegisteredReactor::typed(WorkflowResumerReactor::new(
                name,
                &[A::TYPE],
                mapper,
            )));
        self
    }

    /// Registers a replay-safe reactor that cancels a running [`laravel::workflow::Workflow`]
    /// whenever compensating events for aggregate `A` commit.
    #[must_use]
    pub fn cancel_workflow<A, F>(mut self, name: &'static str, mapper: F) -> Self
    where
        A: Aggregate,
        F: Fn(
                &crate::types::EventEnvelope<A::Event>,
            ) -> Option<(laravel::workflow::RunId, Option<String>)>
            + Send
            + Sync
            + 'static,
    {
        self.reactors
            .push(RegisteredReactor::typed(WorkflowCancellerReactor::new(
                name,
                &[A::TYPE],
                mapper,
            )));
        self
    }

    /// Registers a [`TypedProjector`] running asynchronously on a Laravel queue.
    #[must_use]
    pub fn queued_projector<P: TypedProjector>(
        mut self,
        projector: P,
        queue: impl Into<String>,
    ) -> Self {
        self.projectors.push(RegisteredProjector::typed_with_mode(
            projector,
            ProjectionMode::on_queue(queue),
        ));
        self
    }

    /// Registers a [`TypedProjector`] with an explicit [`ProjectionMode`].
    #[must_use]
    pub fn projector_with_mode<P: TypedProjector>(
        mut self,
        projector: P,
        mode: ProjectionMode,
    ) -> Self {
        self.projectors
            .push(RegisteredProjector::typed_with_mode(projector, mode));
        self
    }

    /// Registers a [`RawProjector`] using its default [`ProjectionMode`].
    #[must_use]
    pub fn raw_projector<P: RawProjector>(mut self, projector: P) -> Self {
        self.projectors.push(RegisteredProjector::raw(projector));
        self
    }

    /// Registers a [`RawProjector`] with an explicit [`ProjectionMode`].
    #[must_use]
    pub fn raw_projector_with_mode<P: RawProjector>(
        mut self,
        projector: P,
        mode: ProjectionMode,
    ) -> Self {
        self.projectors
            .push(RegisteredProjector::raw_with_mode(projector, mode));
        self
    }

    /// Appends a pre-built [`RegisteredProjector`].
    #[must_use]
    pub fn registered_projector(mut self, projector: RegisteredProjector) -> Self {
        self.projectors.push(projector);
        self
    }

    /// Registers a [`TypedReactor`] using its default [`ReactionMode`].
    #[must_use]
    pub fn reactor<R: TypedReactor>(mut self, reactor: R) -> Self {
        self.reactors.push(RegisteredReactor::typed(reactor));
        self
    }

    /// Registers a [`TypedReactor`] running asynchronously on a Laravel queue.
    #[must_use]
    pub fn queued_reactor<R: TypedReactor>(mut self, reactor: R, queue: impl Into<String>) -> Self {
        self.reactors.push(RegisteredReactor::typed_with_mode(
            reactor,
            ReactionMode::on_queue(queue),
        ));
        self
    }

    /// Registers a [`TypedReactor`] with an explicit [`ReactionMode`].
    #[must_use]
    pub fn reactor_with_mode<R: TypedReactor>(mut self, reactor: R, mode: ReactionMode) -> Self {
        self.reactors
            .push(RegisteredReactor::typed_with_mode(reactor, mode));
        self
    }

    /// Registers a [`RawReactor`] using its default [`ReactionMode`].
    #[must_use]
    pub fn raw_reactor<R: RawReactor>(mut self, reactor: R) -> Self {
        self.reactors.push(RegisteredReactor::raw(reactor));
        self
    }

    /// Appends a pre-built [`RegisteredReactor`].
    #[must_use]
    pub fn registered_reactor(mut self, reactor: RegisteredReactor) -> Self {
        self.reactors.push(reactor);
        self
    }

    /// Bridges committed events for aggregate `A` onto Laravel's event dispatcher as
    /// [`EventEnvelope<A::Event>`](crate::types::EventEnvelope), enabling standard
    /// `#[laravel::event::listener]` functions and Reverb broadcasting.
    #[must_use]
    pub fn bridge_aggregate<A: Aggregate>(mut self) -> Self {
        self.bridges.push(Arc::new(TypedEventBridge::<A::Event> {
            aggregate_type: A::TYPE,
            _marker: std::marker::PhantomData,
        }));
        self
    }

    /// Appends a pre-built internal bridge (used by `EventSourcingServiceProvider`).
    pub(crate) fn add_bridge(mut self, bridge: Arc<dyn EventBridge>) -> Self {
        self.bridges.push(bridge);
        self
    }

    /// Sets the [`EngineOptions`].
    #[must_use]
    pub fn options(mut self, options: EngineOptions) -> Self {
        self.options = options;
        self
    }

    /// Sets whether `laravel::context::all()` is automatically merged into event metadata.
    #[must_use]
    pub const fn capture_context(mut self, enabled: bool) -> Self {
        self.options.capture_context = enabled;
        self
    }

    /// Sets whether [`StoredEventCommitted`] is dispatched onto `laravel::event` after commits.
    #[must_use]
    pub const fn dispatch_stored_events(mut self, enabled: bool) -> Self {
        self.options.dispatch_stored_events = enabled;
        self
    }

    /// Sets the default automatic [`SnapshotPolicy`].
    #[must_use]
    pub const fn default_snapshot_policy(mut self, policy: SnapshotPolicy) -> Self {
        self.options.default_snapshot_policy = policy;
        self
    }

    /// Validates registrations and constructs the [`EventSourcingEngine`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if two projectors or two reactors share the same name.
    pub fn build(self) -> Result<EventSourcingEngine> {
        let mut projector_names = HashSet::new();
        for p in &self.projectors {
            if !projector_names.insert(p.name()) {
                return Err(Error::InvalidConfig(format!(
                    "duplicate projector name `{}`",
                    p.name()
                )));
            }
        }

        let mut reactor_names = HashSet::new();
        for r in &self.reactors {
            if !reactor_names.insert(r.name()) {
                return Err(Error::InvalidConfig(format!(
                    "duplicate reactor name `{}`",
                    r.name()
                )));
            }
        }

        Ok(EventSourcingEngine {
            inner: Arc::new(EngineInner {
                event_store: self
                    .event_store
                    .unwrap_or_else(|| Arc::new(InMemoryEventStore::new())),
                snapshot_store: self
                    .snapshot_store
                    .unwrap_or_else(|| Arc::new(InMemorySnapshotStore::new())),
                checkpoint_store: self
                    .checkpoint_store
                    .unwrap_or_else(|| Arc::new(InMemoryCheckpointStore::new())),
                upcasters: self.upcasters,
                projectors: self.projectors,
                reactors: self.reactors,
                bridges: self.bridges,
                options: self.options,
            }),
        })
    }
}

/// Helper to create a boxed bridge for aggregate `A` from the service provider.
pub(crate) fn make_aggregate_bridge<A: Aggregate>() -> Arc<dyn EventBridge> {
    Arc::new(TypedEventBridge::<A::Event> {
        aggregate_type: A::TYPE,
        _marker: std::marker::PhantomData,
    })
}
