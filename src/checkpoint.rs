//! Projector checkpoint tracking for idempotent delivery, catch-up, and status monitoring.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, PoisonError, RwLock};

use futures_util::future::BoxFuture;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::types::{Sequence, now_timestamp};

/// Operational status of a projector's checkpoint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointStatus {
    /// Projector is healthy and tracking live or queued events.
    #[default]
    Active,
    /// Projector is currently undergoing a replay.
    Replaying,
    /// Projector encountered an error and stopped advancing.
    Failed,
    /// Projector has been paused manually.
    Paused,
}

impl CheckpointStatus {
    /// Canonical snake_case database representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Replaying => "replaying",
            Self::Failed => "failed",
            Self::Paused => "paused",
        }
    }

    /// Parses a stored status string (unknown strings fall back to `Active`).
    #[must_use]
    pub fn from_str_lossy(value: &str) -> Self {
        match value {
            "replaying" => Self::Replaying,
            "failed" => Self::Failed,
            "paused" => Self::Paused,
            _ => Self::Active,
        }
    }
}

impl fmt::Display for CheckpointStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Persisted progress record for a named projector.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    /// Stable projector name.
    pub projector: String,
    /// Highest global [`Sequence`] successfully processed by this projector.
    pub last_sequence: Sequence,
    /// Current operational status.
    pub status: CheckpointStatus,
    /// Most recent error message if `status == CheckpointStatus::Failed`.
    pub last_error: Option<String>,
    /// UTC timestamp of the last checkpoint update.
    pub updated_at: Timestamp,
}

impl Checkpoint {
    /// Creates an active checkpoint positioned at `last_sequence`.
    #[must_use]
    pub fn active(projector: impl Into<String>, last_sequence: Sequence) -> Self {
        Self {
            projector: projector.into(),
            last_sequence,
            status: CheckpointStatus::Active,
            last_error: None,
            updated_at: now_timestamp(),
        }
    }

    /// Creates an initial active checkpoint at [`Sequence::ZERO`].
    #[must_use]
    pub fn initial(projector: impl Into<String>) -> Self {
        Self::active(projector, Sequence::ZERO)
    }
}

/// Persistence contract for projector checkpoints.
pub trait CheckpointStore: Send + Sync + 'static {
    /// Fetches the checkpoint for `projector`, or `None` if it has never run.
    fn get(&self, projector: &str) -> impl Future<Output = Result<Option<Checkpoint>>> + Send;

    /// Creates or updates the checkpoint for `checkpoint.projector`.
    fn save(&self, checkpoint: Checkpoint) -> impl Future<Output = Result<()>> + Send;

    /// Lists all persisted checkpoints ordered by projector name.
    fn list(&self) -> impl Future<Output = Result<Vec<Checkpoint>>> + Send;

    /// Resets `projector` back to [`Sequence::ZERO`] with status `Active` and clears `last_error`.
    fn reset(&self, projector: &str) -> impl Future<Output = Result<()>> + Send;

    /// Marks `projector` as [`CheckpointStatus::Failed`], preserving its last successful
    /// sequence while recording `error`.
    fn mark_failed(
        &self,
        projector: &str,
        failed_at: Sequence,
        error: &str,
    ) -> impl Future<Output = Result<()>> + Send;
}

/// Object-safe erased wrapper over any [`CheckpointStore`].
pub trait ErasedCheckpointStore: Send + Sync + std::fmt::Debug + 'static {
    /// See [`CheckpointStore::get`].
    fn get<'a>(&'a self, projector: &'a str) -> BoxFuture<'a, Result<Option<Checkpoint>>>;

    /// See [`CheckpointStore::save`].
    fn save(&self, checkpoint: Checkpoint) -> BoxFuture<'_, Result<()>>;

    /// See [`CheckpointStore::list`].
    fn list(&self) -> BoxFuture<'_, Result<Vec<Checkpoint>>>;

    /// See [`CheckpointStore::reset`].
    fn reset<'a>(&'a self, projector: &'a str) -> BoxFuture<'a, Result<()>>;

    /// See [`CheckpointStore::mark_failed`].
    fn mark_failed<'a>(
        &'a self,
        projector: &'a str,
        failed_at: Sequence,
        error: &'a str,
    ) -> BoxFuture<'a, Result<()>>;
}

impl<S: CheckpointStore + std::fmt::Debug> ErasedCheckpointStore for S {
    fn get<'a>(&'a self, projector: &'a str) -> BoxFuture<'a, Result<Option<Checkpoint>>> {
        Box::pin(CheckpointStore::get(self, projector))
    }

    fn save(&self, checkpoint: Checkpoint) -> BoxFuture<'_, Result<()>> {
        Box::pin(CheckpointStore::save(self, checkpoint))
    }

    fn list(&self) -> BoxFuture<'_, Result<Vec<Checkpoint>>> {
        Box::pin(CheckpointStore::list(self))
    }

    fn reset<'a>(&'a self, projector: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(CheckpointStore::reset(self, projector))
    }

    fn mark_failed<'a>(
        &'a self,
        projector: &'a str,
        failed_at: Sequence,
        error: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(CheckpointStore::mark_failed(
            self, projector, failed_at, error,
        ))
    }
}

/// Thread-safe in-memory [`CheckpointStore`].
#[derive(Debug, Clone, Default)]
pub struct InMemoryCheckpointStore {
    checkpoints: Arc<RwLock<BTreeMap<String, Checkpoint>>>,
}

impl InMemoryCheckpointStore {
    /// Creates an empty in-memory checkpoint store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl CheckpointStore for InMemoryCheckpointStore {
    async fn get(&self, projector: &str) -> Result<Option<Checkpoint>> {
        let guard = self
            .checkpoints
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(guard.get(projector).cloned())
    }

    async fn save(&self, checkpoint: Checkpoint) -> Result<()> {
        let mut guard = self
            .checkpoints
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        guard.insert(checkpoint.projector.clone(), checkpoint);
        Ok(())
    }

    async fn list(&self) -> Result<Vec<Checkpoint>> {
        let guard = self
            .checkpoints
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(guard.values().cloned().collect())
    }

    async fn reset(&self, projector: &str) -> Result<()> {
        CheckpointStore::save(self, Checkpoint::initial(projector)).await
    }

    async fn mark_failed(&self, projector: &str, failed_at: Sequence, error: &str) -> Result<()> {
        let mut guard = self
            .checkpoints
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = guard
            .entry(projector.to_owned())
            .or_insert_with(|| Checkpoint::initial(projector));
        entry.status = CheckpointStatus::Failed;
        entry.last_error = Some(format!("sequence {failed_at}: {error}"));
        entry.updated_at = now_timestamp();
        Ok(())
    }
}
