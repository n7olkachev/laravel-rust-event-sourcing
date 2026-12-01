//! Aggregate snapshotting policies, store trait, and in-memory implementation.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, PoisonError, RwLock};

use futures_util::future::BoxFuture;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::types::{StreamId, Version};

/// A persisted point-in-time snapshot of an aggregate's state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredSnapshot {
    /// Stream identifier the snapshot belongs to.
    pub stream_id: StreamId,
    /// Aggregate type name.
    pub aggregate_type: String,
    /// Aggregate instance identifier.
    pub aggregate_id: String,
    /// Aggregate version captured by this snapshot.
    pub aggregate_version: Version,
    /// Schema version (`Aggregate::SNAPSHOT_VERSION`) used when serializing `state`.
    pub snapshot_version: u32,
    /// Serialized JSON state of the aggregate.
    pub state: serde_json::Value,
    /// UTC timestamp when the snapshot was written.
    pub created_at: Timestamp,
}

/// Controls when a [`Repository`](crate::repository::Repository) automatically writes snapshots.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SnapshotPolicy {
    /// Never automatically take snapshots (manual `take_snapshot` still works).
    #[default]
    Never,
    /// Automatically take a snapshot whenever the aggregate version crosses a multiple of `interval`
    /// (e.g., `every(50)` snapshots at versions 50, 100, 150, ...).
    Every(u64),
    /// Automatically take a snapshot after every commit that produces at least one event.
    Always,
}

impl SnapshotPolicy {
    /// Snapshots every `n` aggregate versions (`0` disables automatic snapshotting).
    #[must_use]
    pub const fn every(n: u64) -> Self {
        if n == 0 { Self::Never } else { Self::Every(n) }
    }

    /// Returns `true` if a snapshot should be written when transitioning from
    /// `previous_version` to `new_version`.
    #[must_use]
    pub const fn should_snapshot(self, previous_version: Version, new_version: Version) -> bool {
        if new_version.as_u64() <= previous_version.as_u64() {
            return false;
        }
        match self {
            Self::Never => false,
            Self::Always => true,
            Self::Every(0) => false,
            Self::Every(interval) => {
                (new_version.as_u64() / interval) > (previous_version.as_u64() / interval)
            }
        }
    }
}

/// Persistence contract for aggregate state snapshots.
pub trait SnapshotStore: Send + Sync + 'static {
    /// Loads the latest snapshot for `stream_id`, if any.
    fn load(
        &self,
        stream_id: &StreamId,
    ) -> impl Future<Output = Result<Option<StoredSnapshot>>> + Send;

    /// Loads the newest snapshot for `stream_id` with `aggregate_version <= max_version`.
    fn load_at_or_before(
        &self,
        stream_id: &StreamId,
        max_version: Version,
    ) -> impl Future<Output = Result<Option<StoredSnapshot>>> + Send;

    /// Persists a snapshot (replacing an existing snapshot at the same `(stream_id, aggregate_version)`).
    fn save(&self, snapshot: StoredSnapshot) -> impl Future<Output = Result<()>> + Send;

    /// Deletes all snapshots for `stream_id`, returning the number of deleted rows.
    fn delete_for_stream(&self, stream_id: &StreamId) -> impl Future<Output = Result<u64>> + Send;

    /// Keeps only the latest `keep_latest` snapshots for `stream_id`, deleting older ones.
    fn prune_stream(
        &self,
        stream_id: &StreamId,
        keep_latest: usize,
    ) -> impl Future<Output = Result<u64>> + Send;

    /// Returns the total number of persisted snapshots across all streams.
    fn count(&self) -> impl Future<Output = Result<u64>> + Send;
}

/// Object-safe erased wrapper over any [`SnapshotStore`].
pub trait ErasedSnapshotStore: Send + Sync + std::fmt::Debug + 'static {
    /// See [`SnapshotStore::load`].
    fn load<'a>(&'a self, stream_id: &'a StreamId)
    -> BoxFuture<'a, Result<Option<StoredSnapshot>>>;

    /// See [`SnapshotStore::load_at_or_before`].
    fn load_at_or_before<'a>(
        &'a self,
        stream_id: &'a StreamId,
        max_version: Version,
    ) -> BoxFuture<'a, Result<Option<StoredSnapshot>>>;

    /// See [`SnapshotStore::save`].
    fn save(&self, snapshot: StoredSnapshot) -> BoxFuture<'_, Result<()>>;

    /// See [`SnapshotStore::delete_for_stream`].
    fn delete_for_stream<'a>(&'a self, stream_id: &'a StreamId) -> BoxFuture<'a, Result<u64>>;

    /// See [`SnapshotStore::prune_stream`].
    fn prune_stream<'a>(
        &'a self,
        stream_id: &'a StreamId,
        keep_latest: usize,
    ) -> BoxFuture<'a, Result<u64>>;

    /// See [`SnapshotStore::count`].
    fn count(&self) -> BoxFuture<'_, Result<u64>>;
}

impl<S: SnapshotStore + std::fmt::Debug> ErasedSnapshotStore for S {
    fn load<'a>(
        &'a self,
        stream_id: &'a StreamId,
    ) -> BoxFuture<'a, Result<Option<StoredSnapshot>>> {
        Box::pin(SnapshotStore::load(self, stream_id))
    }

    fn load_at_or_before<'a>(
        &'a self,
        stream_id: &'a StreamId,
        max_version: Version,
    ) -> BoxFuture<'a, Result<Option<StoredSnapshot>>> {
        Box::pin(SnapshotStore::load_at_or_before(
            self,
            stream_id,
            max_version,
        ))
    }

    fn save(&self, snapshot: StoredSnapshot) -> BoxFuture<'_, Result<()>> {
        Box::pin(SnapshotStore::save(self, snapshot))
    }

    fn delete_for_stream<'a>(&'a self, stream_id: &'a StreamId) -> BoxFuture<'a, Result<u64>> {
        Box::pin(SnapshotStore::delete_for_stream(self, stream_id))
    }

    fn prune_stream<'a>(
        &'a self,
        stream_id: &'a StreamId,
        keep_latest: usize,
    ) -> BoxFuture<'a, Result<u64>> {
        Box::pin(SnapshotStore::prune_stream(self, stream_id, keep_latest))
    }

    fn count(&self) -> BoxFuture<'_, Result<u64>> {
        Box::pin(SnapshotStore::count(self))
    }
}

/// Thread-safe in-memory [`SnapshotStore`].
#[derive(Debug, Clone, Default)]
pub struct InMemorySnapshotStore {
    snapshots: Arc<RwLock<BTreeMap<StreamId, BTreeMap<Version, StoredSnapshot>>>>,
}

impl InMemorySnapshotStore {
    /// Creates an empty in-memory snapshot store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl SnapshotStore for InMemorySnapshotStore {
    async fn load(&self, stream_id: &StreamId) -> Result<Option<StoredSnapshot>> {
        let guard = self
            .snapshots
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(guard
            .get(stream_id)
            .and_then(|versions| versions.values().next_back().cloned()))
    }

    async fn load_at_or_before(
        &self,
        stream_id: &StreamId,
        max_version: Version,
    ) -> Result<Option<StoredSnapshot>> {
        let guard = self
            .snapshots
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(guard.get(stream_id).and_then(|versions| {
            versions
                .range(..=max_version)
                .next_back()
                .map(|(_, s)| s.clone())
        }))
    }

    async fn save(&self, snapshot: StoredSnapshot) -> Result<()> {
        let mut guard = self
            .snapshots
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .entry(snapshot.stream_id.clone())
            .or_default()
            .insert(snapshot.aggregate_version, snapshot);
        Ok(())
    }

    async fn delete_for_stream(&self, stream_id: &StreamId) -> Result<u64> {
        let mut guard = self
            .snapshots
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(guard.remove(stream_id).map_or(0, |m| m.len() as u64))
    }

    async fn prune_stream(&self, stream_id: &StreamId, keep_latest: usize) -> Result<u64> {
        let mut guard = self
            .snapshots
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(versions) = guard.get_mut(stream_id) else {
            return Ok(0);
        };
        if versions.len() <= keep_latest {
            return Ok(0);
        }
        let remove_count = versions.len() - keep_latest;
        let keys_to_remove: Vec<Version> = versions.keys().take(remove_count).copied().collect();
        for key in &keys_to_remove {
            versions.remove(key);
        }
        Ok(keys_to_remove.len() as u64)
    }

    async fn count(&self) -> Result<u64> {
        let guard = self
            .snapshots
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(guard.values().map(|m| m.len() as u64).sum())
    }
}
