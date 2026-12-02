//! Typed configuration section for `laravel-rust-event-sourcing`.

use laravel::config::Section;

use crate::snapshot::SnapshotPolicy;

/// Configuration section loaded from environment variables or overridden via
/// `config.section_mut::<EventSourcingConfig>()` in `src/app.rs`.
#[derive(Debug, Clone, Section)]
pub struct EventSourcingConfig {
    /// Storage backend driver: `"database"` (requires the `database` feature) or `"memory"`.
    #[cfg(feature = "database")]
    #[env("EVENT_SOURCING_DRIVER", default = "database")]
    pub driver: String,

    /// Storage backend driver: `"memory"` (enable the `database` feature for SQL persistence).
    #[cfg(not(feature = "database"))]
    #[env("EVENT_SOURCING_DRIVER", default = "memory")]
    pub driver: String,

    /// Optional named database connection (uses the application's default connection when `None`).
    #[env("EVENT_SOURCING_CONNECTION")]
    pub connection: Option<String>,

    /// Table name for persisted domain events.
    #[env("EVENT_SOURCING_EVENTS_TABLE", default = "stored_events")]
    pub events_table: String,

    /// Table name for aggregate snapshots.
    #[env("EVENT_SOURCING_SNAPSHOTS_TABLE", default = "event_sourcing_snapshots")]
    pub snapshots_table: String,

    /// Table name for projector checkpoints.
    #[env(
        "EVENT_SOURCING_CHECKPOINTS_TABLE",
        default = "event_sourcing_checkpoints"
    )]
    pub checkpoints_table: String,

    /// Table name for command idempotency keys.
    #[env(
        "EVENT_SOURCING_IDEMPOTENCY_TABLE",
        default = "event_sourcing_idempotency"
    )]
    pub idempotency_table: String,

    /// Default automatic snapshot interval (number of events between snapshots; `0` disables).
    #[env("EVENT_SOURCING_SNAPSHOT_EVERY", default = 0)]
    pub snapshot_every: u64,

    /// Default number of events loaded per chunk during replay.
    #[env("EVENT_SOURCING_REPLAY_CHUNK_SIZE", default = 500)]
    pub replay_chunk_size: usize,

    /// Default Laravel queue name for queued projectors and reactors.
    #[env("EVENT_SOURCING_QUEUE")]
    pub queue: Option<String>,

    /// Default Laravel queue connection for queued projectors and reactors.
    #[env("EVENT_SOURCING_QUEUE_CONNECTION")]
    pub queue_connection: Option<String>,

    /// Automatically enrich event metadata with public values from `laravel::context::all()`.
    #[env("EVENT_SOURCING_CAPTURE_CONTEXT", default = true)]
    pub capture_context: bool,

    /// Dispatch [`StoredEventCommitted`](crate::engine::StoredEventCommitted) onto Laravel's
    /// event bus after every commit.
    #[env("EVENT_SOURCING_DISPATCH_STORED_EVENTS", default = false)]
    pub dispatch_stored_events: bool,
}

impl EventSourcingConfig {
    /// Returns the configured default [`SnapshotPolicy`].
    #[must_use]
    pub const fn default_snapshot_policy(&self) -> SnapshotPolicy {
        SnapshotPolicy::every(self.snapshot_every)
    }

    /// Returns the replay chunk size clamped to at least `1`.
    #[must_use]
    pub fn effective_replay_chunk_size(&self) -> usize {
        self.replay_chunk_size.max(1)
    }
}
