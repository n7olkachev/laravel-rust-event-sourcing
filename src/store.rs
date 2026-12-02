//! Event store traits, query filters, and in-memory implementation.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, PoisonError, RwLock};

use futures_util::future::BoxFuture;
use jiff::Timestamp;

use crate::error::{Error, Result};
use crate::types::{
    ExpectedVersion, NewEvent, Sequence, StoreStats, StoredEvent, StreamId, StreamSummary, Version,
};

/// Query filter for loading events from a single stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamQuery {
    /// Load events starting at or after this aggregate version (inclusive).
    pub from_version: Option<Version>,
    /// Load events up to and including this aggregate version (inclusive).
    pub to_version: Option<Version>,
    /// Load only events that occurred at or before this UTC timestamp (inclusive).
    pub until_time: Option<Timestamp>,
    /// Optional upper bound on the number of returned events.
    pub limit: Option<usize>,
}

impl StreamQuery {
    /// Creates an unbounded query reading the entire stream from version 1.
    #[must_use]
    pub fn all() -> Self {
        Self::default()
    }

    /// Starts reading strictly after `version` (i.e. `from_version = version.next()`).
    #[must_use]
    pub const fn after_version(mut self, version: Version) -> Self {
        self.from_version = Some(version.next());
        self
    }

    /// Starts reading at `version` (inclusive).
    #[must_use]
    pub const fn from_version(mut self, version: Version) -> Self {
        self.from_version = Some(version);
        self
    }

    /// Stops reading at `version` (inclusive).
    #[must_use]
    pub const fn to_version(mut self, version: Version) -> Self {
        self.to_version = Some(version);
        self
    }

    /// Restricts results to events that occurred at or before `timestamp` (inclusive).
    #[must_use]
    pub const fn until_time(mut self, timestamp: Timestamp) -> Self {
        self.until_time = Some(timestamp);
        self
    }

    /// Limits the number of returned events.
    #[must_use]
    pub const fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }
}

/// Query filter for scanning events across the global event log in sequence order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllEventsQuery {
    /// Return only events with `sequence > after_sequence`.
    pub after_sequence: Sequence,
    /// Optional inclusive upper bound on `sequence`.
    pub to_sequence: Option<Sequence>,
    /// Restrict results to a specific stream.
    pub stream_id: Option<StreamId>,
    /// Restrict results to events belonging to any of these aggregate types (empty = all).
    pub aggregate_types: Vec<String>,
    /// Restrict results to events matching any of these event types (empty = all).
    pub event_types: Vec<String>,
    /// Maximum number of events to return in one page.
    pub limit: usize,
}

impl Default for AllEventsQuery {
    fn default() -> Self {
        Self {
            after_sequence: Sequence::ZERO,
            to_sequence: None,
            stream_id: None,
            aggregate_types: Vec::new(),
            event_types: Vec::new(),
            limit: 500,
        }
    }
}

impl AllEventsQuery {
    /// Creates a new global log query starting after `Sequence::ZERO` with a default limit of 500.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Starts scanning strictly after `sequence`.
    #[must_use]
    pub const fn after(mut self, sequence: Sequence) -> Self {
        self.after_sequence = sequence;
        self
    }

    /// Stops scanning at `sequence` (inclusive).
    #[must_use]
    pub const fn to(mut self, sequence: Sequence) -> Self {
        self.to_sequence = Some(sequence);
        self
    }

    /// Filters to a single stream.
    #[must_use]
    pub fn stream(mut self, stream_id: StreamId) -> Self {
        self.stream_id = Some(stream_id);
        self
    }

    /// Filters to specific aggregate types.
    #[must_use]
    pub fn aggregate_types(mut self, types: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.aggregate_types = types.into_iter().map(Into::into).collect();
        self
    }

    /// Filters to specific event types.
    #[must_use]
    pub fn event_types(mut self, types: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.event_types = types.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the page size limit (clamped to at least 1).
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit.max(1);
        self
    }
}

/// Result returned by [`EventStore::append_idempotent`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendOutcome {
    /// Persisted events for this command (either freshly appended or retrieved from the
    /// prior commit matched by `idempotency_key`).
    pub events: Vec<StoredEvent>,
    /// `true` when an existing `idempotency_key` matched and no new events were written.
    pub deduplicated: bool,
}

impl AppendOutcome {
    /// Creates an outcome for freshly appended events.
    #[must_use]
    pub const fn committed(events: Vec<StoredEvent>) -> Self {
        Self {
            events,
            deduplicated: false,
        }
    }

    /// Creates an outcome for a deduplicated idempotent retry.
    #[must_use]
    pub const fn deduplicated(events: Vec<StoredEvent>) -> Self {
        Self {
            events,
            deduplicated: true,
        }
    }
}

/// Append-only persistence contract for domain events.
///
/// Implement this trait to plug in any custom backend (EventStoreDB, DynamoDB,
/// Redis Streams, etc.). Built-in implementations include [`InMemoryEventStore`]
/// and (with the `database` feature) `DatabaseEventStore`.
pub trait EventStore: Send + Sync + 'static {
    /// Atomically appends `events` to `stream_id` if `expected` matches the stream's
    /// current version, returning the persisted [`StoredEvent`]s with assigned versions
    /// and global sequence numbers.
    ///
    /// Appending an empty slice is a no-op that still validates `expected` if non-`Any`
    /// or returns an empty `Vec` immediately.
    fn append(
        &self,
        stream_id: &StreamId,
        aggregate_type: &str,
        aggregate_id: &str,
        expected: ExpectedVersion,
        events: Vec<NewEvent>,
    ) -> impl Future<Output = Result<Vec<StoredEvent>>> + Send;

    /// Atomically appends `events` with optional command-level `idempotency_key` deduplication.
    ///
    /// When `idempotency_key` is `Some(key)`:
    /// - If `key` was already committed on `stream_id`, returns [`AppendOutcome::deduplicated`]
    ///   containing the originally persisted events without writing duplicates.
    /// - If `key` was already committed on a *different* stream, returns
    ///   [`Error::IdempotencyConflict`].
    /// - Otherwise appends `events` and records `key` atomically in the same transaction.
    ///
    /// Custom stores that do not override this method still support `idempotency_key = None`
    /// via [`append`](Self::append), and return [`Error::InvalidConfig`] if a key is provided.
    fn append_idempotent(
        &self,
        stream_id: &StreamId,
        aggregate_type: &str,
        aggregate_id: &str,
        expected: ExpectedVersion,
        idempotency_key: Option<&str>,
        events: Vec<NewEvent>,
    ) -> impl Future<Output = Result<AppendOutcome>> + Send {
        async move {
            if let Some(key) = idempotency_key {
                return Err(Error::InvalidConfig(format!(
                    "event store does not implement idempotency_key support (got `{key}`)"
                )));
            }
            let events = self
                .append(stream_id, aggregate_type, aggregate_id, expected, events)
                .await?;
            Ok(AppendOutcome::committed(events))
        }
    }

    /// Loads events for a single stream in ascending `aggregate_version` order.
    fn load_stream(
        &self,
        stream_id: &StreamId,
        query: StreamQuery,
    ) -> impl Future<Output = Result<Vec<StoredEvent>>> + Send;

    /// Loads events across the global store in ascending `sequence` order.
    fn load_all(
        &self,
        query: AllEventsQuery,
    ) -> impl Future<Output = Result<Vec<StoredEvent>>> + Send;

    /// Loads events by their global sequence numbers, returned in ascending `sequence` order.
    fn load_by_sequences(
        &self,
        sequences: &[Sequence],
    ) -> impl Future<Output = Result<Vec<StoredEvent>>> + Send;

    /// Returns the current persisted [`Version`] of `stream_id` (`Version::INITIAL` if absent).
    fn stream_version(&self, stream_id: &StreamId) -> impl Future<Output = Result<Version>> + Send;

    /// Returns the highest persisted global [`Sequence`] (`Sequence::ZERO` if the store is empty).
    fn head_sequence(&self) -> impl Future<Output = Result<Sequence>> + Send;

    /// Counts events with `sequence > after_sequence` matching optional aggregate/event filters.
    fn count_matching(
        &self,
        after_sequence: Sequence,
        aggregate_types: &[String],
        event_types: &[String],
    ) -> impl Future<Output = Result<u64>> + Send;

    /// Returns high-level statistics about the event store.
    fn stats(&self) -> impl Future<Output = Result<StoreStats>> + Send;

    /// Lists stream summaries, optionally filtered by `aggregate_type`.
    fn list_streams(
        &self,
        aggregate_type: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> impl Future<Output = Result<Vec<StreamSummary>>> + Send;

    /// Optional transactional scope hook used by the engine to wrap event appends and
    /// `ProjectionMode::Transactional` projectors in a single atomic database transaction.
    ///
    /// Non-transactional stores keep the default implementation, which awaits `work` directly.
    fn run_in_transaction<'a>(
        &'a self,
        work: BoxFuture<'a, Result<AppendOutcome>>,
    ) -> BoxFuture<'a, Result<AppendOutcome>> {
        work
    }
}

/// Object-safe erased wrapper over any [`EventStore`].
pub trait ErasedEventStore: Send + Sync + std::fmt::Debug + 'static {
    /// See [`EventStore::append`].
    fn append<'a>(
        &'a self,
        stream_id: &'a StreamId,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
        expected: ExpectedVersion,
        events: Vec<NewEvent>,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>>>;

    /// See [`EventStore::append_idempotent`].
    fn append_idempotent<'a>(
        &'a self,
        stream_id: &'a StreamId,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
        expected: ExpectedVersion,
        idempotency_key: Option<&'a str>,
        events: Vec<NewEvent>,
    ) -> BoxFuture<'a, Result<AppendOutcome>>;

    /// See [`EventStore::load_stream`].
    fn load_stream<'a>(
        &'a self,
        stream_id: &'a StreamId,
        query: StreamQuery,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>>>;

    /// See [`EventStore::load_all`].
    fn load_all<'a>(&'a self, query: AllEventsQuery) -> BoxFuture<'a, Result<Vec<StoredEvent>>>;

    /// See [`EventStore::load_by_sequences`].
    fn load_by_sequences<'a>(
        &'a self,
        sequences: &'a [Sequence],
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>>>;

    /// See [`EventStore::stream_version`].
    fn stream_version<'a>(&'a self, stream_id: &'a StreamId) -> BoxFuture<'a, Result<Version>>;

    /// See [`EventStore::head_sequence`].
    fn head_sequence(&self) -> BoxFuture<'_, Result<Sequence>>;

    /// See [`EventStore::count_matching`].
    fn count_matching<'a>(
        &'a self,
        after_sequence: Sequence,
        aggregate_types: &'a [String],
        event_types: &'a [String],
    ) -> BoxFuture<'a, Result<u64>>;

    /// See [`EventStore::stats`].
    fn stats(&self) -> BoxFuture<'_, Result<StoreStats>>;

    /// See [`EventStore::list_streams`].
    fn list_streams<'a>(
        &'a self,
        aggregate_type: Option<&'a str>,
        limit: usize,
        offset: usize,
    ) -> BoxFuture<'a, Result<Vec<StreamSummary>>>;

    /// See [`EventStore::run_in_transaction`].
    fn run_in_transaction<'a>(
        &'a self,
        work: BoxFuture<'a, Result<AppendOutcome>>,
    ) -> BoxFuture<'a, Result<AppendOutcome>>;
}

impl<S: EventStore + std::fmt::Debug> ErasedEventStore for S {
    fn append<'a>(
        &'a self,
        stream_id: &'a StreamId,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
        expected: ExpectedVersion,
        events: Vec<NewEvent>,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>>> {
        Box::pin(EventStore::append(
            self,
            stream_id,
            aggregate_type,
            aggregate_id,
            expected,
            events,
        ))
    }

    fn append_idempotent<'a>(
        &'a self,
        stream_id: &'a StreamId,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
        expected: ExpectedVersion,
        idempotency_key: Option<&'a str>,
        events: Vec<NewEvent>,
    ) -> BoxFuture<'a, Result<AppendOutcome>> {
        Box::pin(EventStore::append_idempotent(
            self,
            stream_id,
            aggregate_type,
            aggregate_id,
            expected,
            idempotency_key,
            events,
        ))
    }

    fn load_stream<'a>(
        &'a self,
        stream_id: &'a StreamId,
        query: StreamQuery,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>>> {
        Box::pin(EventStore::load_stream(self, stream_id, query))
    }

    fn load_all<'a>(&'a self, query: AllEventsQuery) -> BoxFuture<'a, Result<Vec<StoredEvent>>> {
        Box::pin(EventStore::load_all(self, query))
    }

    fn load_by_sequences<'a>(
        &'a self,
        sequences: &'a [Sequence],
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>>> {
        Box::pin(EventStore::load_by_sequences(self, sequences))
    }

    fn stream_version<'a>(&'a self, stream_id: &'a StreamId) -> BoxFuture<'a, Result<Version>> {
        Box::pin(EventStore::stream_version(self, stream_id))
    }

    fn head_sequence(&self) -> BoxFuture<'_, Result<Sequence>> {
        Box::pin(EventStore::head_sequence(self))
    }

    fn count_matching<'a>(
        &'a self,
        after_sequence: Sequence,
        aggregate_types: &'a [String],
        event_types: &'a [String],
    ) -> BoxFuture<'a, Result<u64>> {
        Box::pin(EventStore::count_matching(
            self,
            after_sequence,
            aggregate_types,
            event_types,
        ))
    }

    fn stats(&self) -> BoxFuture<'_, Result<StoreStats>> {
        Box::pin(EventStore::stats(self))
    }

    fn list_streams<'a>(
        &'a self,
        aggregate_type: Option<&'a str>,
        limit: usize,
        offset: usize,
    ) -> BoxFuture<'a, Result<Vec<StreamSummary>>> {
        Box::pin(EventStore::list_streams(
            self,
            aggregate_type,
            limit,
            offset,
        ))
    }

    fn run_in_transaction<'a>(
        &'a self,
        work: BoxFuture<'a, Result<AppendOutcome>>,
    ) -> BoxFuture<'a, Result<AppendOutcome>> {
        EventStore::run_in_transaction(self, work)
    }
}

/// Thread-safe in-memory [`EventStore`] ideal for fast unit tests, prototyping, and
/// [`TestHarness`](crate::testing::TestHarness).
#[derive(Debug, Clone, Default)]
pub struct InMemoryEventStore {
    state: Arc<RwLock<MemoryState>>,
}

#[derive(Debug, Default)]
struct MemoryState {
    next_sequence: u64,
    events: Vec<StoredEvent>,
    stream_versions: BTreeMap<StreamId, Version>,
    idempotency: BTreeMap<String, (StreamId, Vec<Sequence>)>,
}

impl InMemoryEventStore {
    /// Creates an empty in-memory event store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a snapshot of all stored events currently in memory.
    #[must_use]
    pub fn all_events(&self) -> Vec<StoredEvent> {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .events
            .clone()
    }

    /// Clears all stored events and resets sequence numbering to 0.
    pub fn clear(&self) {
        let mut guard = self.state.write().unwrap_or_else(PoisonError::into_inner);
        guard.next_sequence = 0;
        guard.events.clear();
        guard.stream_versions.clear();
        guard.idempotency.clear();
    }
}

impl EventStore for InMemoryEventStore {
    async fn append(
        &self,
        stream_id: &StreamId,
        aggregate_type: &str,
        aggregate_id: &str,
        expected: ExpectedVersion,
        events: Vec<NewEvent>,
    ) -> Result<Vec<StoredEvent>> {
        let outcome = EventStore::append_idempotent(
            self,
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

    async fn append_idempotent(
        &self,
        stream_id: &StreamId,
        aggregate_type: &str,
        aggregate_id: &str,
        expected: ExpectedVersion,
        idempotency_key: Option<&str>,
        events: Vec<NewEvent>,
    ) -> Result<AppendOutcome> {
        let mut guard = self.state.write().unwrap_or_else(PoisonError::into_inner);

        if let Some(key) = idempotency_key
            && let Some((existing_stream, seqs)) = guard.idempotency.get(key)
        {
            if existing_stream != stream_id {
                return Err(Error::IdempotencyConflict {
                    key: key.to_owned(),
                    existing_stream: existing_stream.clone(),
                    requested_stream: stream_id.clone(),
                });
            }
            let wanted: BTreeSet<Sequence> = seqs.iter().copied().collect();
            let prior: Vec<StoredEvent> = guard
                .events
                .iter()
                .filter(|e| wanted.contains(&e.sequence))
                .cloned()
                .collect();
            return Ok(AppendOutcome::deduplicated(prior));
        }

        let current = guard
            .stream_versions
            .get(stream_id)
            .copied()
            .unwrap_or(Version::INITIAL);

        if !expected.matches(current) {
            return Err(Error::ConcurrencyConflict {
                stream_id: stream_id.clone(),
                expected,
                actual: current,
            });
        }

        let mut version = current;
        let mut stored = Vec::with_capacity(events.len());
        let mut seqs = Vec::with_capacity(events.len());
        for new_event in events {
            guard.next_sequence = guard.next_sequence.saturating_add(1);
            let seq = Sequence::new(guard.next_sequence);
            version = version.next();

            let record = StoredEvent {
                sequence: seq,
                event_id: new_event.event_id,
                stream_id: stream_id.clone(),
                aggregate_type: aggregate_type.to_owned(),
                aggregate_id: aggregate_id.to_owned(),
                aggregate_version: version,
                event_type: new_event.event_type,
                event_version: new_event.event_version,
                payload: new_event.payload,
                metadata: new_event.metadata,
                occurred_at: new_event.occurred_at,
            };
            guard.events.push(record.clone());
            stored.push(record);
            seqs.push(seq);
        }

        if !stored.is_empty() {
            guard.stream_versions.insert(stream_id.clone(), version);
        }
        if let Some(key) = idempotency_key {
            guard
                .idempotency
                .insert(key.to_owned(), (stream_id.clone(), seqs));
        }
        Ok(AppendOutcome::committed(stored))
    }

    async fn load_stream(
        &self,
        stream_id: &StreamId,
        query: StreamQuery,
    ) -> Result<Vec<StoredEvent>> {
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let mut iter = guard
            .events
            .iter()
            .filter(|e| &e.stream_id == stream_id)
            .filter(|e| {
                query
                    .from_version
                    .is_none_or(|min| e.aggregate_version >= min)
            })
            .filter(|e| {
                query
                    .to_version
                    .is_none_or(|max| e.aggregate_version <= max)
            })
            .filter(|e| query.until_time.is_none_or(|t| e.occurred_at <= t))
            .cloned();

        let result = match query.limit {
            Some(limit) => iter.by_ref().take(limit).collect(),
            None => iter.collect(),
        };
        Ok(result)
    }

    async fn load_all(&self, query: AllEventsQuery) -> Result<Vec<StoredEvent>> {
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let result = guard
            .events
            .iter()
            .filter(|e| e.sequence > query.after_sequence)
            .filter(|e| query.to_sequence.is_none_or(|max| e.sequence <= max))
            .filter(|e| query.stream_id.as_ref().is_none_or(|s| &e.stream_id == s))
            .filter(|e| {
                query.aggregate_types.is_empty()
                    || query.aggregate_types.iter().any(|t| t == &e.aggregate_type)
            })
            .filter(|e| {
                query.event_types.is_empty() || query.event_types.iter().any(|t| t == &e.event_type)
            })
            .take(query.limit)
            .cloned()
            .collect();
        Ok(result)
    }

    async fn load_by_sequences(&self, sequences: &[Sequence]) -> Result<Vec<StoredEvent>> {
        if sequences.is_empty() {
            return Ok(Vec::new());
        }
        let wanted: BTreeSet<Sequence> = sequences.iter().copied().collect();
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let result = guard
            .events
            .iter()
            .filter(|e| wanted.contains(&e.sequence))
            .cloned()
            .collect();
        Ok(result)
    }

    async fn stream_version(&self, stream_id: &StreamId) -> Result<Version> {
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        Ok(guard
            .stream_versions
            .get(stream_id)
            .copied()
            .unwrap_or(Version::INITIAL))
    }

    async fn head_sequence(&self) -> Result<Sequence> {
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        Ok(Sequence::new(guard.next_sequence))
    }

    async fn count_matching(
        &self,
        after_sequence: Sequence,
        aggregate_types: &[String],
        event_types: &[String],
    ) -> Result<u64> {
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let count = guard
            .events
            .iter()
            .filter(|e| e.sequence > after_sequence)
            .filter(|e| {
                aggregate_types.is_empty() || aggregate_types.iter().any(|t| t == &e.aggregate_type)
            })
            .filter(|e| event_types.is_empty() || event_types.iter().any(|t| t == &e.event_type))
            .count();
        Ok(count as u64)
    }

    async fn stats(&self) -> Result<StoreStats> {
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let mut agg_types = BTreeSet::new();
        for event in &guard.events {
            agg_types.insert(event.aggregate_type.clone());
        }
        Ok(StoreStats {
            total_events: guard.events.len() as u64,
            total_streams: guard.stream_versions.len() as u64,
            head_sequence: Sequence::new(guard.next_sequence),
            aggregate_types: agg_types.into_iter().collect(),
        })
    }

    async fn list_streams(
        &self,
        aggregate_type: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<StreamSummary>> {
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let mut summaries: BTreeMap<StreamId, StreamSummary> = BTreeMap::new();
        for event in &guard.events {
            if let Some(filter) = aggregate_type
                && event.aggregate_type != filter
            {
                continue;
            }
            summaries
                .entry(event.stream_id.clone())
                .and_modify(|s| {
                    s.version = event.aggregate_version;
                    s.event_count += 1;
                    s.last_occurred_at = event.occurred_at;
                })
                .or_insert_with(|| StreamSummary {
                    stream_id: event.stream_id.clone(),
                    aggregate_type: event.aggregate_type.clone(),
                    aggregate_id: event.aggregate_id.clone(),
                    version: event.aggregate_version,
                    event_count: 1,
                    last_occurred_at: event.occurred_at,
                });
        }
        Ok(summaries.into_values().skip(offset).take(limit).collect())
    }
}
