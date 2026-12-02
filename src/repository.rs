//! Strongly-typed aggregate repository supporting command execution, optimistic
//! concurrency retries, transparent snapshotting, and time-travel state reconstruction.

use std::fmt;
use std::future::IntoFuture;
use std::marker::PhantomData;
use std::time::Duration;

use futures_util::future::BoxFuture;
use jiff::Timestamp;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tracing::Instrument;

use crate::aggregate::{Aggregate, AggregateRoot, Committed};
use crate::engine::EventSourcingEngine;
use crate::error::{Error, Result};
use crate::event::DomainEvent;
use crate::snapshot::{SnapshotPolicy, StoredSnapshot};
use crate::store::StreamQuery;
use crate::types::{
    EventEnvelope, EventMetadata, ExpectedVersion, StreamId, Version, now_timestamp,
};

struct SnapshotCodec<A> {
    policy: SnapshotPolicy,
    encode: fn(&A) -> Result<serde_json::Value>,
    decode: fn(&StreamId, serde_json::Value) -> Result<A>,
}

impl<A> Clone for SnapshotCodec<A> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<A> Copy for SnapshotCodec<A> {}

impl<A> fmt::Debug for SnapshotCodec<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotCodec")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

/// Strongly-typed repository for loading, mutating, snapshotting, and inspecting
/// instances of [`Aggregate`] `A`.
///
/// Cheaply cloneable (`Arc`-backed via [`EventSourcingEngine`]). Can be obtained via
/// `engine.repository::<A>()` or injected directly via `Inject<Repository<A>>` when
/// registered on [`EventSourcingServiceProvider`](crate::provider::EventSourcingServiceProvider).
pub struct Repository<A: Aggregate> {
    engine: EventSourcingEngine,
    snapshots: Option<SnapshotCodec<A>>,
    _marker: PhantomData<fn() -> A>,
}

impl<A: Aggregate> Clone for Repository<A> {
    fn clone(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            snapshots: self.snapshots,
            _marker: PhantomData,
        }
    }
}

impl<A: Aggregate> fmt::Debug for Repository<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Repository")
            .field("aggregate_type", &A::TYPE)
            .field("snapshots", &self.snapshots)
            .finish()
    }
}

impl<A: Aggregate> Repository<A> {
    /// Creates a new repository backed by `engine` (without snapshotting).
    #[must_use]
    pub fn new(engine: EventSourcingEngine) -> Self {
        Self {
            engine,
            snapshots: None,
            _marker: PhantomData,
        }
    }

    /// Enables snapshotting for this repository with the given [`SnapshotPolicy`].
    ///
    /// Only requires `A: Serialize + DeserializeOwned` when snapshotting is opted into.
    #[must_use]
    pub fn with_snapshots(mut self, policy: SnapshotPolicy) -> Self
    where
        A: Serialize + DeserializeOwned,
    {
        self.snapshots = Some(SnapshotCodec {
            policy,
            encode: |state| serde_json::to_value(state).map_err(Error::serialization),
            decode: |stream_id, value| {
                serde_json::from_value(value).map_err(|err| Error::Snapshot {
                    stream_id: stream_id.clone(),
                    message: err.to_string(),
                })
            },
        });
        self
    }

    /// Convenience shorthand for `.with_snapshots(SnapshotPolicy::every(interval))`.
    #[must_use]
    pub fn snapshot_every(self, interval: u64) -> Self
    where
        A: Serialize + DeserializeOwned,
    {
        self.with_snapshots(SnapshotPolicy::every(interval))
    }

    /// Returns a reference to the underlying [`EventSourcingEngine`].
    #[must_use]
    pub fn engine(&self) -> &EventSourcingEngine {
        &self.engine
    }

    /// Loads the current state of aggregate `id` by replaying its event stream
    /// (starting from the latest valid snapshot when snapshotting is enabled).
    ///
    /// If no events exist yet for `id`, returns a fresh [`AggregateRoot`] with
    /// `is_new() == true` and `persisted_version() == Version::INITIAL`.
    ///
    /// # Errors
    ///
    /// Returns an error if reading from the store, upcasting, or deserializing fails.
    pub async fn load(&self, id: impl AsRef<str>) -> Result<AggregateRoot<A>> {
        let aggregate_id = id.as_ref();
        let stream_id = StreamId::for_aggregate::<A>(aggregate_id);
        let span = tracing::debug_span!(
            "event_sourcing.load",
            aggregate_type = A::TYPE,
            stream_id = %stream_id,
        );

        async move {
            let mut root = self
                .try_load_snapshot(&stream_id, aggregate_id, None)
                .await?;
            let query = if root.persisted_version().is_initial() {
                StreamQuery::all()
            } else {
                StreamQuery::all().after_version(root.persisted_version())
            };

            let stored_events = self
                .engine
                .event_store()
                .load_stream(&stream_id, query)
                .await?;
            for stored in &stored_events {
                let envelope = self.engine.upcasters().decode::<A::Event>(stored)?;
                root.replay_event(&envelope.event, envelope.aggregate_version);
            }

            Ok(root)
        }
        .instrument(span)
        .await
    }

    /// Reconstructs the exact historical state of aggregate `id` at `version` (inclusive).
    ///
    /// Uses a snapshot at or before `version` if available and schema-compatible; otherwise
    /// replays deterministically from version 1 up to `version`.
    ///
    /// # Errors
    ///
    /// Returns an error if reading, upcasting, or deserializing fails.
    pub async fn load_at_version(
        &self,
        id: impl AsRef<str>,
        version: Version,
    ) -> Result<AggregateRoot<A>> {
        let aggregate_id = id.as_ref();
        let stream_id = StreamId::for_aggregate::<A>(aggregate_id);

        if version.is_initial() {
            return Ok(AggregateRoot::new(aggregate_id));
        }

        let mut root = self
            .try_load_snapshot(&stream_id, aggregate_id, Some(version))
            .await?;

        let mut query = StreamQuery::all().to_version(version);
        if !root.persisted_version().is_initial() {
            query = query.after_version(root.persisted_version());
        }

        let stored_events = self
            .engine
            .event_store()
            .load_stream(&stream_id, query)
            .await?;
        for stored in &stored_events {
            let envelope = self.engine.upcasters().decode::<A::Event>(stored)?;
            root.replay_event(&envelope.event, envelope.aggregate_version);
        }

        Ok(root)
    }

    /// Reconstructs the exact historical state of aggregate `id` as of UTC timestamp `at`
    /// (including all events with `occurred_at <= at`).
    ///
    /// # Errors
    ///
    /// Returns an error if reading, upcasting, or deserializing fails.
    pub async fn load_at_time(
        &self,
        id: impl AsRef<str>,
        at: Timestamp,
    ) -> Result<AggregateRoot<A>> {
        let aggregate_id = id.as_ref();
        let stream_id = StreamId::for_aggregate::<A>(aggregate_id);
        let stored_events = self
            .engine
            .event_store()
            .load_stream(&stream_id, StreamQuery::all().until_time(at))
            .await?;

        let mut root = AggregateRoot::new(aggregate_id);
        for stored in &stored_events {
            let envelope = self.engine.upcasters().decode::<A::Event>(stored)?;
            root.replay_event(&envelope.event, envelope.aggregate_version);
        }
        Ok(root)
    }

    /// Loads and decodes all upcasted event envelopes for aggregate `id`.
    ///
    /// # Errors
    ///
    /// Returns an error if reading, upcasting, or deserializing fails.
    pub async fn events(&self, id: impl AsRef<str>) -> Result<Vec<EventEnvelope<A::Event>>> {
        let stream_id = StreamId::for_aggregate::<A>(id.as_ref());
        let stored = self
            .engine
            .event_store()
            .load_stream(&stream_id, StreamQuery::all())
            .await?;
        stored
            .iter()
            .map(|e| self.engine.upcasters().decode::<A::Event>(e))
            .collect()
    }

    /// Returns `true` if aggregate `id` has at least one persisted event.
    ///
    /// # Errors
    ///
    /// Returns an error if querying the event store fails.
    pub async fn exists(&self, id: impl AsRef<str>) -> Result<bool> {
        let stream_id = StreamId::for_aggregate::<A>(id.as_ref());
        let version = self.engine.event_store().stream_version(&stream_id).await?;
        Ok(!version.is_initial())
    }

    /// Atomically persists all uncommitted events on `root` with optimistic concurrency
    /// checking against `root.persisted_version()`.
    ///
    /// On success, advances `root.persisted_version()`, clears uncommitted events, triggers
    /// automatic snapshotting if the configured [`SnapshotPolicy`] fires, and returns the
    /// [`Committed`] event envelopes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConcurrencyConflict`] if another writer appended to the stream
    /// since `root` was loaded, or any store/projector/reactor error. If persistence fails,
    /// uncommitted events are restored onto `root`.
    pub async fn save(&self, root: &mut AggregateRoot<A>) -> Result<Committed<A::Event>> {
        self.save_with_expected(root, ExpectedVersion::Exact(root.persisted_version()))
            .await
    }

    /// Persists uncommitted events on `root` with an explicit [`ExpectedVersion`] override.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConcurrencyConflict`] or any persistence/projection error.
    pub async fn save_with_expected(
        &self,
        root: &mut AggregateRoot<A>,
        expected: ExpectedVersion,
    ) -> Result<Committed<A::Event>> {
        self.save_idempotent(root, expected, None).await
    }

    /// Persists uncommitted events on `root` with an explicit [`ExpectedVersion`] and
    /// optional command-level `idempotency_key`.
    ///
    /// If `idempotency_key` matches a previously committed execution on the same stream,
    /// returns the original committed events with `deduplicated == true` without writing
    /// duplicates or re-running projectors, reactors, or snapshots.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConcurrencyConflict`], [`Error::IdempotencyConflict`], or any
    /// persistence/projection error.
    pub async fn save_idempotent(
        &self,
        root: &mut AggregateRoot<A>,
        expected: ExpectedVersion,
        idempotency_key: Option<&str>,
    ) -> Result<Committed<A::Event>> {
        let previous_version = root.persisted_version();
        let uncommitted = root.take_uncommitted();
        if uncommitted.is_empty() && idempotency_key.is_none() {
            return Ok(Committed {
                stream_id: root.stream_id().clone(),
                aggregate_id: root.id().to_owned(),
                version: previous_version,
                events: Vec::new(),
                deduplicated: false,
            });
        }

        let mut effective_metadata = root.metadata().clone();
        if self.engine.options().capture_context {
            let ctx_meta = EventMetadata::from_laravel_context();
            effective_metadata.merge_defaults(&ctx_meta);
        }

        let mut new_events = Vec::with_capacity(uncommitted.len());
        for event in &uncommitted {
            match event.to_new_event(effective_metadata.clone()) {
                Ok(encoded) => new_events.push(encoded),
                Err(err) => {
                    root.restore_uncommitted(uncommitted);
                    return Err(err);
                }
            }
        }

        let outcome = match self
            .engine
            .commit_idempotent(
                root.stream_id(),
                A::TYPE,
                root.id(),
                expected,
                idempotency_key,
                new_events,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                root.restore_uncommitted(uncommitted);
                return Err(err);
            }
        };

        let new_version = outcome
            .events
            .last()
            .map_or(previous_version, |e| e.aggregate_version);
        root.mark_committed(new_version);

        if outcome.deduplicated {
            let envelopes = outcome
                .events
                .iter()
                .map(|stored| self.engine.upcasters().decode::<A::Event>(stored))
                .collect::<Result<Vec<_>>>()?;

            return Ok(Committed {
                stream_id: root.stream_id().clone(),
                aggregate_id: root.id().to_owned(),
                version: new_version,
                events: envelopes,
                deduplicated: true,
            });
        }

        // Auto-snapshot if policy triggers.
        if let Some(codec) = self.snapshots
            && codec.policy.should_snapshot(previous_version, new_version)
        {
            self.write_snapshot_with_codec(root, codec).await?;
        }

        let envelopes = outcome
            .events
            .into_iter()
            .zip(uncommitted)
            .map(|(stored, event)| EventEnvelope {
                sequence: stored.sequence,
                event_id: stored.event_id,
                stream_id: stored.stream_id,
                aggregate_type: stored.aggregate_type,
                aggregate_id: stored.aggregate_id,
                aggregate_version: stored.aggregate_version,
                event_type: stored.event_type,
                event_version: stored.event_version,
                event,
                metadata: stored.metadata,
                occurred_at: stored.occurred_at,
            })
            .collect();

        Ok(Committed {
            stream_id: root.stream_id().clone(),
            aggregate_id: root.id().to_owned(),
            version: new_version,
            events: envelopes,
            deduplicated: false,
        })
    }

    /// Loads aggregate `id`, executes `command`, and commits any resulting events atomically.
    ///
    /// For attaching metadata, setting expected versions, or enabling automatic retries on
    /// optimistic concurrency conflicts, use [`execute_with`](Self::execute_with).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Domain`] if the command violates aggregate invariants,
    /// [`Error::ConcurrencyConflict`] on concurrent writes, or any store/projection error.
    pub async fn execute(
        &self,
        id: impl Into<String>,
        command: A::Command,
    ) -> Result<Committed<A::Event>> {
        self.execute_with(id, command).await
    }

    /// Starts a configurable command execution builder for aggregate `id`.
    ///
    /// Awaiting the returned [`PendingExecution`] runs the command.
    pub fn execute_with(&self, id: impl Into<String>, command: A::Command) -> PendingExecution<A> {
        PendingExecution {
            repo: self.clone(),
            aggregate_id: id.into(),
            command,
            metadata: None,
            expected_version: None,
            idempotency_key: None,
        }
    }

    /// Runs a multi-step async mutation closure against a freshly loaded aggregate root,
    /// committing any recorded events atomically and retrying on [`Error::ConcurrencyConflict`]
    /// up to `max_retries` times.
    ///
    /// # Errors
    ///
    /// Returns any error returned by `mutate_fn`, [`Error::ConcurrencyConflict`] once retries
    /// are exhausted, or any persistence/projection error.
    pub async fn update_with_retries<F>(
        &self,
        id: impl AsRef<str>,
        max_retries: usize,
        mut mutate_fn: F,
    ) -> Result<Committed<A::Event>>
    where
        F: AsyncFnMut(&mut AggregateRoot<A>) -> Result<()>,
    {
        let aggregate_id = id.as_ref();
        let mut attempt = 0_usize;
        loop {
            let mut root = self.load(aggregate_id).await?;
            mutate_fn(&mut root).await?;
            match self.save(&mut root).await {
                Ok(committed) => return Ok(committed),
                Err(err) if err.is_concurrency_conflict() && attempt < max_retries => {
                    attempt += 1;
                    let delay_ms = 5_u64.saturating_mul(1_u64 << attempt.min(6));
                    tracing::debug!(
                        aggregate_type = A::TYPE,
                        aggregate_id,
                        attempt,
                        delay_ms,
                        "retrying aggregate update after concurrency conflict"
                    );
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Explicitly takes and persists a snapshot of the current state of aggregate `id`.
    ///
    /// Returns `Ok(None)` if the aggregate does not exist yet (version 0).
    ///
    /// # Errors
    ///
    /// Returns an error if loading the aggregate, serializing state, or saving the snapshot fails.
    pub async fn take_snapshot(&self, id: impl AsRef<str>) -> Result<Option<StoredSnapshot>>
    where
        A: Serialize + DeserializeOwned,
    {
        let root = self.load(id.as_ref()).await?;
        if root.is_new() {
            return Ok(None);
        }
        let snapshot = StoredSnapshot {
            stream_id: root.stream_id().clone(),
            aggregate_type: A::TYPE.to_owned(),
            aggregate_id: root.id().to_owned(),
            aggregate_version: root.persisted_version(),
            snapshot_version: A::SNAPSHOT_VERSION,
            state: serde_json::to_value(root.state()).map_err(Error::serialization)?,
            created_at: now_timestamp(),
        };
        self.engine.snapshot_store().save(snapshot.clone()).await?;
        Ok(Some(snapshot))
    }

    async fn try_load_snapshot(
        &self,
        stream_id: &StreamId,
        aggregate_id: &str,
        max_version: Option<Version>,
    ) -> Result<AggregateRoot<A>> {
        let Some(codec) = self.snapshots else {
            return Ok(AggregateRoot::new(aggregate_id));
        };

        let maybe_snap = match max_version {
            Some(max_v) => {
                self.engine
                    .snapshot_store()
                    .load_at_or_before(stream_id, max_v)
                    .await?
            }
            None => self.engine.snapshot_store().load(stream_id).await?,
        };

        let Some(snap) = maybe_snap else {
            return Ok(AggregateRoot::new(aggregate_id));
        };

        if snap.snapshot_version != A::SNAPSHOT_VERSION {
            tracing::debug!(
                stream_id = %stream_id,
                stored_snapshot_version = snap.snapshot_version,
                expected_snapshot_version = A::SNAPSHOT_VERSION,
                "ignoring stale snapshot version; rebuilding from event stream"
            );
            return Ok(AggregateRoot::new(aggregate_id));
        }

        match (codec.decode)(stream_id, snap.state) {
            Ok(state) => Ok(AggregateRoot::from_rehydrated(
                aggregate_id,
                state,
                snap.aggregate_version,
            )),
            Err(err) => {
                tracing::warn!(
                    stream_id = %stream_id,
                    version = %snap.aggregate_version,
                    error = %err,
                    "failed to decode snapshot; falling back to full event replay"
                );
                Ok(AggregateRoot::new(aggregate_id))
            }
        }
    }

    async fn write_snapshot_with_codec(
        &self,
        root: &AggregateRoot<A>,
        codec: SnapshotCodec<A>,
    ) -> Result<()> {
        let state = (codec.encode)(root.state())?;
        let snapshot = StoredSnapshot {
            stream_id: root.stream_id().clone(),
            aggregate_type: A::TYPE.to_owned(),
            aggregate_id: root.id().to_owned(),
            aggregate_version: root.persisted_version(),
            snapshot_version: A::SNAPSHOT_VERSION,
            state,
            created_at: now_timestamp(),
        };
        self.engine.snapshot_store().save(snapshot).await
    }
}

/// Configurable command execution builder returned by [`Repository::execute_with`].
#[must_use = "await the PendingExecution to run the command"]
pub struct PendingExecution<A: Aggregate> {
    repo: Repository<A>,
    aggregate_id: String,
    command: A::Command,
    metadata: Option<EventMetadata>,
    expected_version: Option<ExpectedVersion>,
    idempotency_key: Option<String>,
}

impl<A: Aggregate> fmt::Debug for PendingExecution<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingExecution")
            .field("aggregate_type", &A::TYPE)
            .field("aggregate_id", &self.aggregate_id)
            .field("expected_version", &self.expected_version)
            .field("idempotency_key", &self.idempotency_key)
            .finish_non_exhaustive()
    }
}

impl<A: Aggregate> PendingExecution<A> {
    /// Attaches [`EventMetadata`] (actor, correlation ID, causation ID, custom headers)
    /// to every event produced by this command.
    pub fn metadata(mut self, metadata: EventMetadata) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// Overrides the optimistic concurrency precondition checked when saving.
    pub const fn expected_version(mut self, expected: ExpectedVersion) -> Self {
        self.expected_version = Some(expected);
        self
    }

    /// Attaches a unique command idempotency key (such as an HTTP `Idempotency-Key` header
    /// or webhook event ID).
    ///
    /// Re-executing with the same key on the same stream safely returns the previously
    /// committed [`Committed`] result with `deduplicated == true` without double-writing
    /// events or re-triggering projectors and reactors. Reusing the key on a *different*
    /// stream fails with [`Error::IdempotencyConflict`].
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Reloads the aggregate and retries the command up to `max_retries` times if a
    /// concurrent writer triggers an [`Error::ConcurrencyConflict`].
    ///
    /// Requires `A::Command: Clone`.
    pub fn retry_on_conflict(self, max_retries: usize) -> RetryingExecution<A>
    where
        A::Command: Clone,
    {
        RetryingExecution {
            inner: self,
            max_retries,
        }
    }

    async fn run_once(self) -> Result<Committed<A::Event>> {
        let mut root = self.repo.load(&self.aggregate_id).await?;
        if let Some(meta) = self.metadata {
            root = root.with_metadata(meta);
        }
        root.execute(self.command).map_err(Error::domain)?;
        let expected = self
            .expected_version
            .unwrap_or_else(|| ExpectedVersion::Exact(root.persisted_version()));
        self.repo
            .save_idempotent(&mut root, expected, self.idempotency_key.as_deref())
            .await
    }
}

impl<A: Aggregate> IntoFuture for PendingExecution<A> {
    type Output = Result<Committed<A::Event>>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run_once())
    }
}

/// Retry-enabled command execution returned by [`PendingExecution::retry_on_conflict`].
#[must_use = "await the RetryingExecution to run the command"]
pub struct RetryingExecution<A: Aggregate> {
    inner: PendingExecution<A>,
    max_retries: usize,
}

impl<A: Aggregate> fmt::Debug for RetryingExecution<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetryingExecution")
            .field("inner", &self.inner)
            .field("max_retries", &self.max_retries)
            .finish()
    }
}

impl<A: Aggregate> IntoFuture for RetryingExecution<A>
where
    A::Command: Clone,
{
    type Output = Result<Committed<A::Event>>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let repo = self.inner.repo;
            let aggregate_id = self.inner.aggregate_id;
            let command = self.inner.command;
            let metadata = self.inner.metadata;
            let expected_override = self.inner.expected_version;
            let idempotency_key = self.inner.idempotency_key;

            let mut attempt = 0_usize;
            loop {
                let mut root = repo.load(&aggregate_id).await?;
                if let Some(ref meta) = metadata {
                    root = root.with_metadata(meta.clone());
                }
                root.execute(command.clone()).map_err(Error::domain)?;
                let expected = expected_override
                    .unwrap_or_else(|| ExpectedVersion::Exact(root.persisted_version()));

                match repo
                    .save_idempotent(&mut root, expected, idempotency_key.as_deref())
                    .await
                {
                    Ok(committed) => return Ok(committed),
                    Err(err)
                        if err.is_concurrency_conflict()
                            && expected_override.is_none()
                            && attempt < self.max_retries =>
                    {
                        attempt += 1;
                        let delay_ms = 5_u64.saturating_mul(1_u64 << attempt.min(6));
                        tracing::debug!(
                            aggregate_type = A::TYPE,
                            aggregate_id = aggregate_id.as_str(),
                            attempt,
                            delay_ms,
                            "retrying command after concurrency conflict"
                        );
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                    Err(err) => return Err(err),
                }
            }
        })
    }
}
