//! # `laravel-rust-event-sourcing`
//!
//! Idiomatic Event Sourcing and CQRS for [Laravel for Rust](https://laravel.com/rust).
//!
//! ## Core Features
//!
//! - **Pure, Deterministic Aggregates ([`Aggregate`] & [`AggregateRoot`])** — commands validate
//!   invariants against `&self` and emit strongly-typed domain events; state transitions occur
//!   exclusively inside `apply(&mut self, &Event)`.
//! - **Append-Only Event Store ([`EventStore`])** — optimistic concurrency control via
//!   [`ExpectedVersion`], global monotonic [`Sequence`] numbers, stream-local [`Version`]s,
//!   UUIDv7 event IDs, and SQL backends for SQLite, PostgreSQL, and MySQL / MariaDB via `laravel::db`.
//! - **CQRS Projectors ([`TypedProjector`], [`RawProjector`])** — build read models with
//!   [`ProjectionMode::Transactional`] (atomic read-your-writes inside the append transaction),
//!   [`ProjectionMode::Sync`], or [`ProjectionMode::Queued`] (via Laravel's queue workers),
//!   with persistent checkpoints and lag tracking.
//! - **Side-Effect Reactors & Sagas ([`TypedReactor`], [`RawReactor`])** — run external side
//!   effects or cross-aggregate workflows strictly post-commit and *never* during replays, with
//!   automatic correlation/causation propagation via [`EventMetadata::caused_by`].
//! - **Schema Evolution & Upcasting ([`Upcaster`], [`UpcasterFn`], [`UpcasterChain`])** — fixed-point
//!   multi-hop payload migrations (`v1 -> v2 -> v3`) and event renames without touching immutable history.
//! - **Snapshots ([`SnapshotPolicy`], [`SnapshotStore`])** — automatic interval snapshots with
//!   schema-version safety (`Aggregate::SNAPSHOT_VERSION`) and transparent fallback to event replay.
//! - **Deterministic Replay & Time-Travel ([`ReplayBuilder`], `load_at_version`, `load_at_time`)** —
//!   bounded-memory chunked replays, checkpoint catch-up, dry-run inspection, and point-in-time
//!   state reconstruction.
//! - **Laravel Native Integration** — drop-in [`EventSourcingServiceProvider`],
//!   `#[derive(Section)]` [`EventSourcingConfig`], `tables!()` migration macro, Artisan CLI commands
//!   (`event-sourcing:status`, `event-sourcing:replay`, `event-sourcing:list`, `event-sourcing:reset`,
//!   `event-sourcing:snapshots`), automatic `laravel::context` metadata enrichment, Laravel event bus
//!   bridging, and OpenTelemetry-ready `tracing` spans.
//! - **Given-When-Then Testing ([`testing::Scenario`], [`testing::TestHarness`])** — test aggregate
//!   rules synchronously with zero boilerplate, or run full async pipelines in memory.
//!
//! ## Quick Start
//!
//! ```no_run
//! use laravel::Application;
//! use laravel_rust_event_sourcing::prelude::*;
//!
//! Application::configure().with_providers(|providers| {
//!     providers.add(
//!         EventSourcingServiceProvider::new()
//!             .in_memory()
//!     );
//! });
//! ```
//!
//! ## Enabling SQL Persistence
//!
//! Enable the `database` feature alongside your Laravel database driver (`database-sqlite`,
//! `database-postgres`, or `database-mysql`), or use the convenience features `sqlite`,
//! `postgres`, or `mysql`:
//!
//! ```toml
//! [dependencies]
//! laravel-rust = { version = "0.1", features = ["database-postgres"] }
//! laravel-rust-event-sourcing = { version = "0.1", features = ["database"] }
//! ```
//!
//! Then either call `.with_migrations()` on [`EventSourcingServiceProvider`] or create a
//! migration file containing:
//!
//! ```ignore
//! // database/migrations/2026_01_01_000001_create_event_sourcing_tables.rs
//! laravel_rust_event_sourcing::tables!();
//! ```

pub mod aggregate;
pub mod checkpoint;
pub mod commands;
pub mod config;
#[cfg(feature = "database")]
pub mod database;
pub mod engine;
pub mod error;
pub mod event;
pub mod jobs;
pub mod projector;
pub mod provider;
pub mod reactor;
pub mod replay;
pub mod repository;
pub mod snapshot;
pub mod store;
pub mod testing;
pub mod types;
pub mod worker;
pub mod workflow;

pub use crate::aggregate::{Aggregate, AggregateRoot, Committed};
pub use crate::checkpoint::{
    Checkpoint, CheckpointStatus, CheckpointStore, ErasedCheckpointStore, InMemoryCheckpointStore,
};
pub use crate::config::EventSourcingConfig;
#[cfg(feature = "database")]
pub use crate::database::{
    DatabaseCheckpointStore, DatabaseEventStore, DatabaseSnapshotStore, TableNames,
};
pub use crate::engine::{
    EngineOptions, EngineStatus, EventSourcingEngine, EventSourcingEngineBuilder, ProjectorStatus,
    StoredEventCommitted,
};
pub use crate::error::{Error, Result};
pub use crate::event::{DomainEvent, RawEvent, Upcaster, UpcasterChain, UpcasterFn};
pub use crate::jobs::{RunQueuedProjector, RunQueuedReactor};
pub use crate::projector::{
    ErasedProjector, ProjectionMode, RawProjector, RegisteredProjector, TypedProjector,
};
pub use crate::provider::EventSourcingServiceProvider;
pub use crate::reactor::{
    ErasedReactor, RawReactor, ReactionMode, RegisteredReactor, TypedReactor,
};
pub use crate::replay::{ReplayBuilder, ReplayProgress, ReplayReport};
pub use crate::repository::{PendingExecution, Repository, RetryingExecution};
pub use crate::snapshot::{
    ErasedSnapshotStore, InMemorySnapshotStore, SnapshotPolicy, SnapshotStore, StoredSnapshot,
};
pub use crate::store::{
    AllEventsQuery, AppendOutcome, ErasedEventStore, EventStore, InMemoryEventStore, StreamQuery,
};
pub use crate::types::{
    CausationSource, EventEnvelope, EventMetadata, ExpectedVersion, NewEvent, Sequence, StoreStats,
    StoredEvent, StreamId, StreamSummary, Version,
};
pub use crate::worker::{CatchUpReport, CatchUpWorker, ProjectorCatchUpError};
pub use crate::workflow::{
    WorkflowCancellerReactor, WorkflowResumerReactor, WorkflowStarterReactor,
};

/// Commonly used traits and types imported with `use laravel_rust_event_sourcing::prelude::*;`.
pub mod prelude {
    pub use crate::aggregate::{Aggregate, AggregateRoot, Committed};
    pub use crate::checkpoint::{Checkpoint, CheckpointStatus, CheckpointStore};
    pub use crate::config::EventSourcingConfig;
    pub use crate::engine::{
        EngineStatus, EventSourcingEngine, ProjectorStatus, StoredEventCommitted,
    };
    pub use crate::error::{Error, Result};
    pub use crate::event::{DomainEvent, RawEvent, Upcaster, UpcasterChain, UpcasterFn};
    pub use crate::projector::{ProjectionMode, RawProjector, TypedProjector};
    pub use crate::provider::EventSourcingServiceProvider;
    pub use crate::reactor::{RawReactor, ReactionMode, TypedReactor};
    pub use crate::replay::{ReplayBuilder, ReplayProgress, ReplayReport};
    pub use crate::repository::Repository;
    pub use crate::snapshot::{SnapshotPolicy, SnapshotStore, StoredSnapshot};
    pub use crate::store::{
        AllEventsQuery, AppendOutcome, EventStore, InMemoryEventStore, StreamQuery,
    };
    pub use crate::types::{
        CausationSource, EventEnvelope, EventMetadata, ExpectedVersion, NewEvent, Sequence,
        StoreStats, StoredEvent, StreamId, StreamSummary, Version,
    };
    pub use crate::worker::{CatchUpReport, CatchUpWorker};
    pub use crate::workflow::{
        WorkflowCancellerReactor, WorkflowResumerReactor, WorkflowStarterReactor,
    };
}

/// Defines a Laravel migration's `migrate` function that creates the event sourcing tables
/// (`stored_events`, `event_sourcing_snapshots`, and `event_sourcing_checkpoints`).
///
/// Put this macro alone in a migration file (matching `laravel::workflow::tables!()` and
/// `laravel::queue::tables!()`):
///
/// ```ignore
/// // database/migrations/2026_01_01_000001_create_event_sourcing_tables.rs
/// laravel_rust_event_sourcing::tables!();
/// ```
///
/// To customize table names, pass them explicitly:
///
/// ```ignore
/// laravel_rust_event_sourcing::tables!(
///     events = "my_stored_events",
///     snapshots = "my_snapshots",
///     checkpoints = "my_checkpoints",
/// );
/// ```
#[cfg(feature = "database")]
#[macro_export]
macro_rules! tables {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::AnyTransaction<'_>) -> ::laravel::Result<()> {
            $crate::database::create_tables(tx).await
        }
    };
    (events = $events:expr, snapshots = $snapshots:expr, checkpoints = $checkpoints:expr $(,)?) => {
        pub async fn migrate(tx: &mut ::laravel::db::AnyTransaction<'_>) -> ::laravel::Result<()> {
            let names = $crate::database::TableNames {
                events: ($events).into(),
                snapshots: ($snapshots).into(),
                checkpoints: ($checkpoints).into(),
                idempotency: $crate::database::DEFAULT_IDEMPOTENCY_TABLE.into(),
            };
            $crate::database::create_tables_with_names(tx, &names).await
        }
    };
    (events = $events:expr, snapshots = $snapshots:expr, checkpoints = $checkpoints:expr, idempotency = $idempotency:expr $(,)?) => {
        pub async fn migrate(tx: &mut ::laravel::db::AnyTransaction<'_>) -> ::laravel::Result<()> {
            let names = $crate::database::TableNames {
                events: ($events).into(),
                snapshots: ($snapshots).into(),
                checkpoints: ($checkpoints).into(),
                idempotency: ($idempotency).into(),
            };
            $crate::database::create_tables_with_names(tx, &names).await
        }
    };
}

/// Declarative helper macro implementing [`DomainEvent`] for an enum with zero boilerplate.
///
/// Supports struct (`Variant { .. }`), tuple (`Variant(..)`), and unit (`Variant`) variants,
/// mapping each to its stable string `event_type` and optional `@ <version>` (defaulting to `1`).
///
/// # Example
///
/// ```
/// use laravel_rust_event_sourcing::{DomainEvent, domain_events};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
/// pub enum OrderEvent {
///     Placed { total_cents: i64 },
///     Paid(String),
///     Cancelled,
/// }
///
/// domain_events!(OrderEvent {
///     Placed { .. } => "order.placed",
///     Paid(..) => "order.paid" @ 2,
///     Cancelled => "order.cancelled",
/// });
///
/// assert_eq!(OrderEvent::Cancelled.event_type(), "order.cancelled");
/// assert_eq!(OrderEvent::Cancelled.event_version(), 1);
/// assert_eq!(OrderEvent::Paid("p1".into()).event_type(), "order.paid");
/// assert_eq!(OrderEvent::Paid("p1".into()).event_version(), 2);
/// ```
#[macro_export]
macro_rules! domain_events {
    ($enum_name:ty { $($body:tt)* }) => {
        impl $crate::event::DomainEvent for $enum_name {
            fn event_type(&self) -> &'static str {
                $crate::__domain_events_match!(type self; [] $($body)*)
            }

            fn event_version(&self) -> u32 {
                $crate::__domain_events_match!(version self; [] $($body)*)
            }
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __domain_events_match {
    (type $self:ident; [ $($arms:tt)* ]) => {
        match $self { $($arms)* }
    };
    (version $self:ident; [ $($arms:tt)* ]) => {
        match $self { $($arms)* }
    };
    // Struct variant: `Variant { .. } => "name" [@ ver],`
    (type $self:ident; [ $($arms:tt)* ] $variant:ident { .. } => $name:literal $(@ $ver:expr)? $(, $($rest:tt)*)?) => {
        $crate::__domain_events_match!(
            type $self;
            [ $($arms)* Self::$variant { .. } => $name, ]
            $($($rest)*)?
        )
    };
    (version $self:ident; [ $($arms:tt)* ] $variant:ident { .. } => $name:literal $(@ $ver:expr)? $(, $($rest:tt)*)?) => {
        $crate::__domain_events_match!(
            version $self;
            [ $($arms)* Self::$variant { .. } => $crate::__event_version_or_default!($($ver)?), ]
            $($($rest)*)?
        )
    };
    // Tuple variant: `Variant(..) => "name" [@ ver],`
    (type $self:ident; [ $($arms:tt)* ] $variant:ident ( .. ) => $name:literal $(@ $ver:expr)? $(, $($rest:tt)*)?) => {
        $crate::__domain_events_match!(
            type $self;
            [ $($arms)* Self::$variant(..) => $name, ]
            $($($rest)*)?
        )
    };
    (version $self:ident; [ $($arms:tt)* ] $variant:ident ( .. ) => $name:literal $(@ $ver:expr)? $(, $($rest:tt)*)?) => {
        $crate::__domain_events_match!(
            version $self;
            [ $($arms)* Self::$variant(..) => $crate::__event_version_or_default!($($ver)?), ]
            $($($rest)*)?
        )
    };
    // Unit variant: `Variant => "name" [@ ver],`
    (type $self:ident; [ $($arms:tt)* ] $variant:ident => $name:literal $(@ $ver:expr)? $(, $($rest:tt)*)?) => {
        $crate::__domain_events_match!(
            type $self;
            [ $($arms)* Self::$variant => $name, ]
            $($($rest)*)?
        )
    };
    (version $self:ident; [ $($arms:tt)* ] $variant:ident => $name:literal $(@ $ver:expr)? $(, $($rest:tt)*)?) => {
        $crate::__domain_events_match!(
            version $self;
            [ $($arms)* Self::$variant => $crate::__event_version_or_default!($($ver)?), ]
            $($($rest)*)?
        )
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __event_version_or_default {
    () => {
        1_u32
    };
    ($v:expr) => {
        $v
    };
}
