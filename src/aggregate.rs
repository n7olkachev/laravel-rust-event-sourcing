//! Pure, deterministic aggregate roots and committed command results.

use crate::event::DomainEvent;
use crate::types::{EventEnvelope, EventMetadata, StreamId, Version};

/// A domain aggregate root following the pure Decider pattern.
///
/// - [`handle`](Self::handle) receives `&self` (immutable!) and a command, validates
///   business invariants, and returns the domain events to record — or a typed domain error.
/// - [`apply`](Self::apply) folds a single event deterministically into `&mut self`.
///
/// Because state transitions happen *only* inside `apply`, live command execution and
/// historical replay are guaranteed to produce identical state.
pub trait Aggregate: Default + Send + Sync + 'static {
    /// Stable aggregate type name persisted in `aggregate_type` and used to construct
    /// stream identifiers (e.g. `"bank_account"` -> stream `"bank_account:{id}"`).
    const TYPE: &'static str;

    /// Schema version for persisted snapshots (defaults to `1`).
    ///
    /// Incrementing this constant safely invalidates older snapshots so the repository
    /// automatically rebuilds the aggregate from its event stream.
    const SNAPSHOT_VERSION: u32 = 1;

    /// Commands accepted by this aggregate.
    type Command: Send + Sync;

    /// Domain events emitted and applied by this aggregate.
    type Event: DomainEvent;

    /// Typed domain error returned when a command violates business rules.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Validates business invariants against the current state and decides which
    /// events should be recorded.
    ///
    /// # Errors
    ///
    /// Returns `Self::Error` if the command is invalid for the aggregate's current state.
    fn handle(&self, command: Self::Command) -> std::result::Result<Vec<Self::Event>, Self::Error>;

    /// Deterministically mutates the aggregate's state in response to a single event.
    fn apply(&mut self, event: &Self::Event);
}

/// A hydrated aggregate root tracking its identity, persisted version, state, and
/// uncommitted domain events.
///
/// Obtained via [`Repository::load`](crate::repository::Repository::load) or
/// [`AggregateRoot::new`]. Mutate through [`execute`](Self::execute) (or
/// [`record`](Self::record)) and persist atomically with
/// [`Repository::save`](crate::repository::Repository::save).
#[derive(Debug, Clone)]
pub struct AggregateRoot<A: Aggregate> {
    aggregate_id: String,
    stream_id: StreamId,
    state: A,
    persisted_version: Version,
    uncommitted: Vec<A::Event>,
    metadata: EventMetadata,
}

impl<A: Aggregate> AggregateRoot<A> {
    /// Creates a brand-new, unpersisted aggregate root at [`Version::INITIAL`].
    #[must_use]
    pub fn new(aggregate_id: impl Into<String>) -> Self {
        let aggregate_id = aggregate_id.into();
        let stream_id = StreamId::for_aggregate::<A>(&aggregate_id);
        Self {
            aggregate_id,
            stream_id,
            state: A::default(),
            persisted_version: Version::INITIAL,
            uncommitted: Vec::new(),
            metadata: EventMetadata::new(),
        }
    }

    /// Reconstructs an `AggregateRoot` from hydrated state and its persisted version.
    #[must_use]
    pub fn from_rehydrated(
        aggregate_id: impl Into<String>,
        state: A,
        persisted_version: Version,
    ) -> Self {
        let aggregate_id = aggregate_id.into();
        let stream_id = StreamId::for_aggregate::<A>(&aggregate_id);
        Self {
            aggregate_id,
            stream_id,
            state,
            persisted_version,
            uncommitted: Vec::new(),
            metadata: EventMetadata::new(),
        }
    }

    /// Returns the aggregate's domain identifier (without the `"{TYPE}:"` prefix).
    #[must_use]
    pub fn id(&self) -> &str {
        &self.aggregate_id
    }

    /// Returns the canonical [`StreamId`] for this aggregate.
    #[must_use]
    pub fn stream_id(&self) -> &StreamId {
        &self.stream_id
    }

    /// Returns a read-only reference to the current aggregate state (including any
    /// uncommitted events already applied in memory).
    #[must_use]
    pub fn state(&self) -> &A {
        &self.state
    }

    /// Consumes this handle and returns the underlying aggregate state.
    #[must_use]
    pub fn into_state(self) -> A {
        self.state
    }

    /// Returns the last version persisted in the event store (`0` for a new aggregate).
    #[must_use]
    pub const fn persisted_version(&self) -> Version {
        self.persisted_version
    }

    /// Returns the projected version including uncommitted events recorded in memory.
    #[must_use]
    pub fn current_version(&self) -> Version {
        Version::new(
            self.persisted_version
                .as_u64()
                .saturating_add(self.uncommitted.len() as u64),
        )
    }

    /// Returns `true` if the aggregate has no persisted events yet.
    #[must_use]
    pub const fn is_new(&self) -> bool {
        self.persisted_version.is_initial()
    }

    /// Returns `true` if there are uncommitted events waiting to be saved.
    #[must_use]
    pub fn has_uncommitted_events(&self) -> bool {
        !self.uncommitted.is_empty()
    }

    /// Returns the slice of uncommitted events recorded since the last save.
    #[must_use]
    pub fn uncommitted_events(&self) -> &[A::Event] {
        &self.uncommitted
    }

    /// Returns the metadata attached to uncommitted events on this root.
    #[must_use]
    pub fn metadata(&self) -> &EventMetadata {
        &self.metadata
    }

    /// Replaces the metadata that will be attached to uncommitted events on save.
    #[must_use]
    pub fn with_metadata(mut self, metadata: EventMetadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Mutably borrows the metadata attached to this root.
    pub fn metadata_mut(&mut self) -> &mut EventMetadata {
        &mut self.metadata
    }

    /// Executes a command against the aggregate's current state, applies every resulting
    /// event to `state`, and appends them to the uncommitted buffer.
    ///
    /// Returns a slice of the events produced by this command.
    ///
    /// # Errors
    ///
    /// Returns `A::Error` if `A::handle` rejects the command. On error, the aggregate
    /// state and uncommitted events are untouched.
    pub fn execute(&mut self, command: A::Command) -> std::result::Result<&[A::Event], A::Error> {
        let produced = self.state.handle(command)?;
        let start = self.uncommitted.len();
        for event in produced {
            self.state.apply(&event);
            self.uncommitted.push(event);
        }
        Ok(&self.uncommitted[start..])
    }

    /// Records a domain event directly, applying it to `state` and queueing it for save.
    ///
    /// Prefer [`execute`](Self::execute) for command-driven workflows; use `record` when
    /// building imperative Spatie-style aggregate methods.
    pub fn record(&mut self, event: A::Event) {
        self.state.apply(&event);
        self.uncommitted.push(event);
    }

    /// Records multiple domain events directly in order.
    pub fn record_all(&mut self, events: impl IntoIterator<Item = A::Event>) {
        for event in events {
            self.record(event);
        }
    }

    /// Replays historical events into this root, advancing `persisted_version` without
    /// marking them as uncommitted.
    pub(crate) fn replay_event(&mut self, event: &A::Event, version: Version) {
        self.state.apply(event);
        self.persisted_version = version;
    }

    /// Drains uncommitted events after they have been durably committed and advances
    /// `persisted_version`.
    pub(crate) fn mark_committed(&mut self, new_version: Version) {
        self.uncommitted.clear();
        self.persisted_version = new_version;
    }

    /// Moves uncommitted events out of the buffer prior to persistence.
    pub(crate) fn take_uncommitted(&mut self) -> Vec<A::Event> {
        std::mem::take(&mut self.uncommitted)
    }

    /// Restores events into the uncommitted buffer if persistence fails so the caller
    /// does not lose them.
    pub(crate) fn restore_uncommitted(&mut self, events: Vec<A::Event>) {
        self.uncommitted = events;
    }
}

/// Result returned after committing events for an aggregate.
#[derive(Debug, Clone)]
pub struct Committed<E> {
    /// Stream identifier where events were appended.
    pub stream_id: StreamId,
    /// Aggregate identifier.
    pub aggregate_id: String,
    /// Resulting stream version after the commit.
    pub version: Version,
    /// Persisted event envelopes in commit order.
    pub events: Vec<EventEnvelope<E>>,
    /// `true` when an `idempotency_key` matched a prior commit and returned its original
    /// persisted events without writing duplicates or re-running projectors/reactors.
    pub deduplicated: bool,
}

impl<E> Committed<E> {
    /// Returns `true` if the command succeeded without producing any new events.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Returns the number of newly committed events.
    #[must_use]
    pub fn len(&self) -> usize {
        self.events.len()
    }
}
