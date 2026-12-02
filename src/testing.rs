//! Expressive Given-When-Then testing DSL, async integration harness, and reusable
//! [`EventStore`] contract test suite.

use std::fmt;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::aggregate::{Aggregate, AggregateRoot};
use crate::checkpoint::InMemoryCheckpointStore;
use crate::engine::{EventSourcingEngine, EventSourcingEngineBuilder};
use crate::event::{DomainEvent, Upcaster};
use crate::projector::{ProjectionMode, RawProjector, TypedProjector};
use crate::reactor::{RawReactor, ReactionMode, TypedReactor};
use crate::repository::Repository;
use crate::snapshot::{InMemorySnapshotStore, SnapshotPolicy};
use crate::store::{AllEventsQuery, EventStore, InMemoryEventStore, StreamQuery};
use crate::types::{
    EventMetadata, ExpectedVersion, NewEvent, Sequence, StoredEvent, StreamId, Version,
};

/// Fluent Given-When-Then specification builder for pure [`Aggregate`] unit tests.
///
/// Requires zero database, zero async runtime, and zero mocks.
///
/// # Example
///
/// ```
/// use laravel_rust_event_sourcing::prelude::*;
/// use laravel_rust_event_sourcing::testing::Scenario;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Debug, Default)]
/// struct Counter { value: i64 }
///
/// #[derive(Debug)]
/// enum CounterCmd { Increment(i64) }
///
/// #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
/// enum CounterEvent { Incremented(i64) }
///
/// impl DomainEvent for CounterEvent {
///     fn event_type(&self) -> &'static str { "counter.incremented" }
/// }
///
/// #[derive(Debug, PartialEq, Eq, thiserror::Error)]
/// #[error("amount must be positive")]
/// struct NonPositive;
///
/// impl Aggregate for Counter {
///     const TYPE: &'static str = "counter";
///     type Command = CounterCmd;
///     type Event = CounterEvent;
///     type Error = NonPositive;
///
///     fn handle(&self, cmd: Self::Command) -> Result<Vec<Self::Event>, Self::Error> {
///         match cmd {
///             CounterCmd::Increment(n) if n > 0 => Ok(vec![CounterEvent::Incremented(n)]),
///             _ => Err(NonPositive),
///         }
///     }
///
///     fn apply(&mut self, event: &Self::Event) {
///         let CounterEvent::Incremented(n) = event;
///         self.value += n;
///     }
/// }
///
/// Scenario::<Counter>::given([CounterEvent::Incremented(5)])
///     .when(CounterCmd::Increment(3))
///     .then_events([CounterEvent::Incremented(3)])
///     .and_state(|c| assert_eq!(c.value, 8));
///
/// Scenario::<Counter>::given_no_events()
///     .when(CounterCmd::Increment(0))
///     .then_error(NonPositive);
/// ```
pub struct Scenario<A: Aggregate> {
    root: AggregateRoot<A>,
}

impl<A: Aggregate> fmt::Debug for Scenario<A>
where
    A: fmt::Debug,
    A::Event: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scenario")
            .field("root", &self.root)
            .finish()
    }
}

impl<A: Aggregate> Scenario<A> {
    /// Starts a scenario with a fresh aggregate (no prior events).
    #[must_use]
    pub fn given_no_events() -> Self {
        Self {
            root: AggregateRoot::new("test-aggregate"),
        }
    }

    /// Starts a scenario by replaying `events` into the aggregate before executing commands.
    #[must_use]
    pub fn given(events: impl IntoIterator<Item = A::Event>) -> Self {
        let mut root = AggregateRoot::new("test-aggregate");
        let mut version = Version::INITIAL;
        for event in events {
            version = version.next();
            root.replay_event(&event, version);
        }
        Self { root }
    }

    /// Executes a single command against the given state and returns a [`ScenarioOutcome`].
    #[must_use]
    pub fn when(mut self, command: A::Command) -> ScenarioOutcome<A> {
        let result = match self.root.execute(command) {
            Ok(_) => Ok(self.root.take_uncommitted()),
            Err(err) => Err(err),
        };
        ScenarioOutcome {
            state: self.root.into_state(),
            result,
        }
    }

    /// Executes a sequence of commands in order, stopping at the first error and collecting
    /// all produced events on success.
    #[must_use]
    pub fn when_all(
        mut self,
        commands: impl IntoIterator<Item = A::Command>,
    ) -> ScenarioOutcome<A> {
        for command in commands {
            if let Err(err) = self.root.execute(command) {
                return ScenarioOutcome {
                    state: self.root.into_state(),
                    result: Err(err),
                };
            }
        }
        let all_events = self.root.take_uncommitted();
        ScenarioOutcome {
            state: self.root.into_state(),
            result: Ok(all_events),
        }
    }
}

/// Assertion handle returned by [`Scenario::when`] and [`Scenario::when_all`].
pub struct ScenarioOutcome<A: Aggregate> {
    state: A,
    result: std::result::Result<Vec<A::Event>, A::Error>,
}

impl<A: Aggregate> fmt::Debug for ScenarioOutcome<A>
where
    A: fmt::Debug,
    A::Event: fmt::Debug,
    A::Error: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScenarioOutcome")
            .field("state", &self.state)
            .field("result", &self.result)
            .finish()
    }
}

impl<A: Aggregate> ScenarioOutcome<A> {
    /// Asserts that the command succeeded and emitted exactly `expected` events in order.
    ///
    /// # Panics
    ///
    /// Panics if the command returned an error or emitted different events.
    #[track_caller]
    pub fn then_events(self, expected: impl IntoIterator<Item = A::Event>) -> StateAssertion<A>
    where
        A::Event: PartialEq + fmt::Debug,
    {
        let expected: Vec<A::Event> = expected.into_iter().collect();
        match self.result {
            Ok(actual) => {
                assert_eq!(actual, expected, "emitted events did not match expectation");
                StateAssertion {
                    state: self.state,
                    events: actual,
                }
            }
            Err(err) => {
                panic!("expected events {expected:?}, but command failed with error: {err:?}");
            }
        }
    }

    /// Asserts that the command succeeded without producing any events.
    ///
    /// # Panics
    ///
    /// Panics if the command returned an error or emitted one or more events.
    #[track_caller]
    pub fn then_no_events(self) -> StateAssertion<A>
    where
        A::Event: fmt::Debug,
    {
        match self.result {
            Ok(actual) => {
                assert!(actual.is_empty(), "expected no events, but got: {actual:?}");
                StateAssertion {
                    state: self.state,
                    events: actual,
                }
            }
            Err(err) => {
                panic!("expected no events, but command failed with error: {err:?}");
            }
        }
    }

    /// Asserts that the command succeeded and runs a custom predicate against the emitted events.
    ///
    /// # Panics
    ///
    /// Panics if the command returned an error or `check` panics.
    #[track_caller]
    pub fn then_events_where(self, check: impl FnOnce(&[A::Event])) -> StateAssertion<A> {
        match self.result {
            Ok(actual) => {
                check(&actual);
                StateAssertion {
                    state: self.state,
                    events: actual,
                }
            }
            Err(err) => {
                panic!("expected command to succeed, but failed with error: {err:?}");
            }
        }
    }

    /// Asserts that the command failed with an error equal to `expected`.
    ///
    /// # Panics
    ///
    /// Panics if the command succeeded or failed with a different error.
    #[track_caller]
    #[allow(clippy::needless_pass_by_value)]
    pub fn then_error(self, expected: A::Error) -> StateAssertion<A>
    where
        A::Error: PartialEq + fmt::Debug,
        A::Event: fmt::Debug,
    {
        match self.result {
            Err(actual) => {
                assert_eq!(actual, expected, "domain error did not match expectation");
                StateAssertion {
                    state: self.state,
                    events: Vec::new(),
                }
            }
            Ok(events) => {
                panic!(
                    "expected error {expected:?}, but command succeeded with events: {events:?}"
                );
            }
        }
    }

    /// Asserts that the command failed and passes the error to `check`.
    ///
    /// # Panics
    ///
    /// Panics if the command succeeded or `check` panics.
    #[track_caller]
    pub fn then_error_matches(self, check: impl FnOnce(&A::Error)) -> StateAssertion<A>
    where
        A::Event: fmt::Debug,
    {
        match self.result {
            Err(ref actual) => {
                check(actual);
                StateAssertion {
                    state: self.state,
                    events: Vec::new(),
                }
            }
            Ok(events) => {
                panic!("expected an error, but command succeeded with events: {events:?}");
            }
        }
    }
}

/// Final assertion handle for inspecting resulting aggregate state and events.
pub struct StateAssertion<A: Aggregate> {
    state: A,
    events: Vec<A::Event>,
}

impl<A: Aggregate> fmt::Debug for StateAssertion<A>
where
    A: fmt::Debug,
    A::Event: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateAssertion")
            .field("state", &self.state)
            .field("events", &self.events)
            .finish()
    }
}

impl<A: Aggregate> StateAssertion<A> {
    /// Runs assertions against the aggregate's resulting state.
    #[allow(clippy::return_self_not_must_use)]
    pub fn and_state(self, check: impl FnOnce(&A)) -> Self {
        check(&self.state);
        self
    }

    /// Asserts that the aggregate's resulting state equals `expected`.
    ///
    /// # Panics
    ///
    /// Panics if the resulting state does not equal `expected`.
    #[track_caller]
    #[allow(clippy::needless_pass_by_value, clippy::return_self_not_must_use)]
    pub fn then_state_eq(self, expected: A) -> Self
    where
        A: PartialEq + fmt::Debug,
    {
        assert_eq!(self.state, expected, "resulting aggregate state mismatch");
        self
    }

    /// Consumes the assertion and returns the resulting aggregate state.
    #[must_use]
    pub fn into_state(self) -> A {
        self.state
    }

    /// Returns the emitted events captured by this scenario.
    #[must_use]
    pub fn events(&self) -> &[A::Event] {
        &self.events
    }
}

/// Async in-memory test harness for testing full pipelines (repositories, projectors,
/// reactors, upcasters, snapshots, checkpoints, and replays) without a database.
#[derive(Debug, Clone)]
pub struct TestHarness {
    event_store: InMemoryEventStore,
    snapshot_store: InMemorySnapshotStore,
    checkpoint_store: InMemoryCheckpointStore,
    engine: EventSourcingEngine,
}

impl TestHarness {
    /// Starts configuring a [`TestHarness`].
    #[must_use]
    pub fn builder() -> TestHarnessBuilder {
        TestHarnessBuilder::new()
    }

    /// Creates a minimal empty `TestHarness` with default settings.
    #[must_use]
    pub fn new() -> Self {
        Self::builder().build()
    }

    /// Returns a reference to the underlying [`EventSourcingEngine`].
    #[must_use]
    pub fn engine(&self) -> &EventSourcingEngine {
        &self.engine
    }

    /// Returns direct access to the in-memory [`InMemoryEventStore`].
    #[must_use]
    pub fn event_store(&self) -> &InMemoryEventStore {
        &self.event_store
    }

    /// Returns direct access to the in-memory [`InMemorySnapshotStore`].
    #[must_use]
    pub fn snapshot_store(&self) -> &InMemorySnapshotStore {
        &self.snapshot_store
    }

    /// Returns direct access to the in-memory [`InMemoryCheckpointStore`].
    #[must_use]
    pub fn checkpoint_store(&self) -> &InMemoryCheckpointStore {
        &self.checkpoint_store
    }

    /// Returns a [`Repository<A>`] connected to this harness.
    #[must_use]
    pub fn repository<A: Aggregate>(&self) -> Repository<A> {
        self.engine.repository::<A>()
    }

    /// Returns a snapshot-enabled [`Repository<A>`] connected to this harness.
    #[must_use]
    pub fn repository_with_snapshots<A>(&self, policy: SnapshotPolicy) -> Repository<A>
    where
        A: Aggregate + Serialize + DeserializeOwned,
    {
        self.engine.repository::<A>().with_snapshots(policy)
    }

    /// Returns all stored events recorded in this harness so far.
    #[must_use]
    pub fn all_events(&self) -> Vec<StoredEvent> {
        self.event_store.all_events()
    }

    /// Asserts that exactly `expected` total events have been persisted.
    ///
    /// # Panics
    ///
    /// Panics if the stored event count differs from `expected`.
    #[track_caller]
    pub fn assert_event_count(&self, expected: usize) {
        let actual = self.event_store.all_events().len();
        assert_eq!(actual, expected, "unexpected total stored event count");
    }

    /// Asserts that `stream_id` contains the exact sequence of event types `expected`.
    ///
    /// # Panics
    ///
    /// Panics if the stream's event types do not match `expected`.
    #[track_caller]
    pub fn assert_stream_event_types(&self, stream_id: &StreamId, expected: &[&str]) {
        let actual: Vec<String> = self
            .event_store
            .all_events()
            .into_iter()
            .filter(|e| &e.stream_id == stream_id)
            .map(|e| e.event_type)
            .collect();
        let expected_owned: Vec<String> = expected.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(
            actual, expected_owned,
            "stream `{stream_id}` event types did not match"
        );
    }
}

impl Default for TestHarness {
    fn default() -> Self {
        Self::new()
    }
}

/// Builder for [`TestHarness`].
#[derive(Debug)]
pub struct TestHarnessBuilder {
    event_store: InMemoryEventStore,
    snapshot_store: InMemorySnapshotStore,
    checkpoint_store: InMemoryCheckpointStore,
    engine_builder: EventSourcingEngineBuilder,
}

impl Default for TestHarnessBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl TestHarnessBuilder {
    /// Creates a new harness builder.
    #[must_use]
    pub fn new() -> Self {
        let event_store = InMemoryEventStore::new();
        let snapshot_store = InMemorySnapshotStore::new();
        let checkpoint_store = InMemoryCheckpointStore::new();
        let engine_builder = EventSourcingEngine::builder()
            .erased_event_store(Arc::new(event_store.clone()))
            .erased_snapshot_store(Arc::new(snapshot_store.clone()))
            .erased_checkpoint_store(Arc::new(checkpoint_store.clone()))
            .capture_context(false);
        Self {
            event_store,
            snapshot_store,
            checkpoint_store,
            engine_builder,
        }
    }

    /// Registers an [`Upcaster`].
    #[must_use]
    pub fn upcaster<U: Upcaster>(mut self, upcaster: U) -> Self {
        self.engine_builder = self.engine_builder.upcaster(upcaster);
        self
    }

    /// Registers a [`TypedProjector`].
    #[must_use]
    pub fn projector<P: TypedProjector>(mut self, projector: P) -> Self {
        self.engine_builder = self.engine_builder.projector(projector);
        self
    }

    /// Registers a [`TypedProjector`] with an explicit [`ProjectionMode`].
    #[must_use]
    pub fn projector_with_mode<P: TypedProjector>(
        mut self,
        projector: P,
        mode: ProjectionMode,
    ) -> Self {
        self.engine_builder = self.engine_builder.projector_with_mode(projector, mode);
        self
    }

    /// Registers a [`TypedProjector`] in [`ProjectionMode::CatchUp`].
    #[must_use]
    pub fn catch_up_projector<P: TypedProjector>(mut self, projector: P) -> Self {
        self.engine_builder = self.engine_builder.catch_up_projector(projector);
        self
    }

    /// Registers a [`RawProjector`].
    #[must_use]
    pub fn raw_projector<P: RawProjector>(mut self, projector: P) -> Self {
        self.engine_builder = self.engine_builder.raw_projector(projector);
        self
    }

    /// Registers a [`TypedReactor`].
    #[must_use]
    pub fn reactor<R: TypedReactor>(mut self, reactor: R) -> Self {
        self.engine_builder = self.engine_builder.reactor(reactor);
        self
    }

    /// Registers a [`TypedReactor`] with an explicit [`ReactionMode`].
    #[must_use]
    pub fn reactor_with_mode<R: TypedReactor>(mut self, reactor: R, mode: ReactionMode) -> Self {
        self.engine_builder = self.engine_builder.reactor_with_mode(reactor, mode);
        self
    }

    /// Registers a [`RawReactor`].
    #[must_use]
    pub fn raw_reactor<R: RawReactor>(mut self, reactor: R) -> Self {
        self.engine_builder = self.engine_builder.raw_reactor(reactor);
        self
    }

    /// Builds the [`TestHarness`].
    ///
    /// # Panics
    ///
    /// Panics if duplicate projector or reactor names were registered.
    #[must_use]
    pub fn build(self) -> TestHarness {
        let engine = self
            .engine_builder
            .build()
            .expect("valid TestHarness configuration");
        TestHarness {
            event_store: self.event_store,
            snapshot_store: self.snapshot_store,
            checkpoint_store: self.checkpoint_store,
            engine,
        }
    }
}

/// Reusable contract test suite verifying that any [`EventStore`] implementation upholds
/// ordering, optimistic concurrency, stream queries, global queries, and stats invariants.
///
/// # Panics
///
/// Panics if `store` violates any [`EventStore`] contract invariant.
pub async fn verify_event_store_contract<S: EventStore>(store: &S) {
    let stream_a = StreamId::from_parts("widget", "w-1");
    let stream_b = StreamId::from_parts("widget", "w-2");
    let stream_c = StreamId::from_parts("gadget", "g-1");

    // 1. Fresh store starts empty
    assert_eq!(store.head_sequence().await.unwrap(), Sequence::ZERO);
    assert_eq!(
        store.stream_version(&stream_a).await.unwrap(),
        Version::INITIAL
    );

    // 2. StreamExists fails on empty stream
    let err = store
        .append(
            &stream_a,
            "widget",
            "w-1",
            ExpectedVersion::StreamExists,
            vec![NewEvent::new(
                "widget.created",
                1,
                serde_json::json!({"n": 1}),
                EventMetadata::new(),
            )],
        )
        .await
        .unwrap_err();
    assert!(err.is_concurrency_conflict());

    // 3. NoStream succeeds on new stream & assigns versions 1, 2
    let first_batch = store
        .append(
            &stream_a,
            "widget",
            "w-1",
            ExpectedVersion::NoStream,
            vec![
                NewEvent::new(
                    "widget.created",
                    1,
                    serde_json::json!({"n": 1}),
                    EventMetadata::new().with_actor("user-1"),
                ),
                NewEvent::new(
                    "widget.renamed",
                    1,
                    serde_json::json!({"name": "Alpha"}),
                    EventMetadata::new(),
                ),
            ],
        )
        .await
        .unwrap();
    assert_eq!(first_batch.len(), 2);
    assert_eq!(first_batch[0].aggregate_version, Version::new(1));
    assert_eq!(first_batch[1].aggregate_version, Version::new(2));
    assert!(first_batch[1].sequence > first_batch[0].sequence);
    assert_eq!(
        store.stream_version(&stream_a).await.unwrap(),
        Version::new(2)
    );

    // 4. Stale expected version returns ConcurrencyConflict
    let conflict = store
        .append(
            &stream_a,
            "widget",
            "w-1",
            ExpectedVersion::Exact(Version::new(1)),
            vec![NewEvent::new(
                "widget.renamed",
                1,
                serde_json::json!({"name": "Stale"}),
                EventMetadata::new(),
            )],
        )
        .await
        .unwrap_err();
    assert!(conflict.is_concurrency_conflict());

    // 5. Append to second and third streams
    let b_batch = store
        .append(
            &stream_b,
            "widget",
            "w-2",
            ExpectedVersion::NoStream,
            vec![NewEvent::new(
                "widget.created",
                1,
                serde_json::json!({"n": 2}),
                EventMetadata::new(),
            )],
        )
        .await
        .unwrap();
    let c_batch = store
        .append(
            &stream_c,
            "gadget",
            "g-1",
            ExpectedVersion::Any,
            vec![NewEvent::new(
                "gadget.activated",
                1,
                serde_json::json!({"ok": true}),
                EventMetadata::new(),
            )],
        )
        .await
        .unwrap();

    // 6. Stream slice query (from_version..=to_version)
    let slice = store
        .load_stream(
            &stream_a,
            StreamQuery::all()
                .from_version(Version::new(2))
                .to_version(Version::new(2)),
        )
        .await
        .unwrap();
    assert_eq!(slice.len(), 1);
    assert_eq!(slice[0].event_type, "widget.renamed");

    // 7. Global load_all pagination & filtering
    let all = store
        .load_all(AllEventsQuery::new().limit(10))
        .await
        .unwrap();
    assert_eq!(all.len(), 4);
    assert!(all.windows(2).all(|w| w[0].sequence < w[1].sequence));

    let only_widgets = store
        .load_all(AllEventsQuery::new().aggregate_types(["widget"]).limit(10))
        .await
        .unwrap();
    assert_eq!(only_widgets.len(), 3);

    let only_created = store
        .load_all(
            AllEventsQuery::new()
                .event_types(["widget.created"])
                .limit(10),
        )
        .await
        .unwrap();
    assert_eq!(only_created.len(), 2);

    // 8. load_by_sequences preserves ascending sequence order
    let by_seq = store
        .load_by_sequences(&[
            c_batch[0].sequence,
            first_batch[0].sequence,
            b_batch[0].sequence,
        ])
        .await
        .unwrap();
    assert_eq!(by_seq.len(), 3);
    assert_eq!(by_seq[0].sequence, first_batch[0].sequence);
    assert_eq!(by_seq[1].sequence, b_batch[0].sequence);
    assert_eq!(by_seq[2].sequence, c_batch[0].sequence);

    // 9. Stats & list_streams
    let stats = store.stats().await.unwrap();
    assert_eq!(stats.total_events, 4);
    assert_eq!(stats.total_streams, 3);
    assert_eq!(stats.head_sequence, c_batch[0].sequence);
    assert_eq!(
        stats.aggregate_types,
        vec!["gadget".to_owned(), "widget".to_owned()]
    );

    let widget_streams = store.list_streams(Some("widget"), 10, 0).await.unwrap();
    assert_eq!(widget_streams.len(), 2);
}

/// Helper to encode a [`DomainEvent`] into an unpersisted [`NewEvent`] in tests.
///
/// # Errors
///
/// Returns [`Error::Serialization`](crate::Error::Serialization) if serialization fails.
pub fn encode_domain_event<E: DomainEvent>(
    event: &E,
    metadata: EventMetadata,
) -> crate::Result<NewEvent> {
    event.to_new_event(metadata)
}
