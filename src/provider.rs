//! Drop-in [`ServiceProvider`] wiring `laravel-rust-event-sourcing` into any Laravel for Rust app.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use laravel::config::{Config, Env};
use laravel::container::{Container, Inject, Registrar};
use laravel::foundation::ServiceProvider;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::aggregate::Aggregate;
use crate::checkpoint::{CheckpointStore, ErasedCheckpointStore, InMemoryCheckpointStore};
use crate::commands;
use crate::config::EventSourcingConfig;
use crate::engine::{EngineOptions, EventBridge, EventSourcingEngine, make_aggregate_bridge};
use crate::error::Error;
use crate::event::{Upcaster, UpcasterChain};
use crate::projector::{ProjectionMode, RawProjector, RegisteredProjector, TypedProjector};
use crate::reactor::{RawReactor, ReactionMode, RegisteredReactor, TypedReactor};
use crate::snapshot::{ErasedSnapshotStore, InMemorySnapshotStore, SnapshotPolicy, SnapshotStore};
use crate::store::{ErasedEventStore, EventStore, InMemoryEventStore};
use crate::workflow::{WorkflowCancellerReactor, WorkflowResumerReactor, WorkflowStarterReactor};

type AggregateRegistrar = Box<dyn Fn(&mut Registrar) + Send + Sync>;

/// Drop-in Laravel [`ServiceProvider`] for event sourcing and CQRS.
///
/// Register it in `src/app.rs`:
///
/// ```no_run
/// use laravel::Application;
/// use laravel_rust_event_sourcing::EventSourcingServiceProvider;
///
/// Application::configure().with_providers(|providers| {
///     providers.add(
///         EventSourcingServiceProvider::new()
///             .in_memory()
///     );
/// });
/// ```
///
/// Automatically registers:
/// - [`EventSourcingConfig`] from `EVENT_SOURCING_*` environment variables
/// - [`EventSourcingEngine`] as a shared container singleton
/// - Any typed [`Repository<A>`](crate::repository::Repository) declared via `.aggregate::<A>()` or `.aggregate_with_snapshots::<A>(...)`
/// - All `event-sourcing:*` Artisan console commands
/// - Optional package database migrations when `.with_migrations()` is called (requires `database` feature)
#[derive(Default)]
pub struct EventSourcingServiceProvider {
    force_in_memory: bool,
    #[cfg(feature = "database")]
    register_migrations: bool,
    custom_event_store: Option<Arc<dyn ErasedEventStore>>,
    custom_snapshot_store: Option<Arc<dyn ErasedSnapshotStore>>,
    custom_checkpoint_store: Option<Arc<dyn ErasedCheckpointStore>>,
    upcasters: UpcasterChain,
    projectors: Vec<RegisteredProjector>,
    reactors: Vec<RegisteredReactor>,
    bridges: Vec<Arc<dyn EventBridge>>,
    aggregate_registrars: Vec<AggregateRegistrar>,
    catch_up_tick_interval: Option<Duration>,
    catch_up_include_queued: bool,
}

impl fmt::Debug for EventSourcingServiceProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventSourcingServiceProvider")
            .field("force_in_memory", &self.force_in_memory)
            .field("has_custom_event_store", &self.custom_event_store.is_some())
            .field(
                "has_custom_snapshot_store",
                &self.custom_snapshot_store.is_some(),
            )
            .field(
                "has_custom_checkpoint_store",
                &self.custom_checkpoint_store.is_some(),
            )
            .field("upcasters", &self.upcasters)
            .field("projectors", &self.projectors)
            .field("reactors", &self.reactors)
            .field("aggregates_registered", &self.aggregate_registrars.len())
            .finish()
    }
}

impl EventSourcingServiceProvider {
    /// Creates a new `EventSourcingServiceProvider` using settings from [`EventSourcingConfig`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Forces in-memory event, snapshot, and checkpoint stores regardless of environment variables.
    #[must_use]
    pub const fn in_memory(mut self) -> Self {
        self.force_in_memory = true;
        self
    }

    /// Registers the package's built-in database migration (`stored_events`,
    /// `event_sourcing_snapshots`, and `event_sourcing_checkpoints`) automatically so
    /// `laravel migrate` creates them without writing a separate migration file.
    #[cfg(feature = "database")]
    #[must_use]
    pub const fn with_migrations(mut self) -> Self {
        self.register_migrations = true;
        self
    }

    /// Uses a custom [`EventStore`] backend instead of the default configured driver.
    #[must_use]
    pub fn event_store<S: EventStore + fmt::Debug>(mut self, store: S) -> Self {
        self.custom_event_store = Some(Arc::new(store));
        self
    }

    /// Uses a custom [`SnapshotStore`] backend instead of the default configured driver.
    #[must_use]
    pub fn snapshot_store<S: SnapshotStore + fmt::Debug>(mut self, store: S) -> Self {
        self.custom_snapshot_store = Some(Arc::new(store));
        self
    }

    /// Uses a custom [`CheckpointStore`] backend instead of the default configured driver.
    #[must_use]
    pub fn checkpoint_store<S: CheckpointStore + fmt::Debug>(mut self, store: S) -> Self {
        self.custom_checkpoint_store = Some(Arc::new(store));
        self
    }

    /// Registers `Repository<A>` as a singleton in Laravel's DI container so handlers, jobs,
    /// and commands can take `Inject<Repository<A>>` directly.
    #[must_use]
    pub fn aggregate<A: Aggregate>(mut self) -> Self {
        self.aggregate_registrars.push(Box::new(|app| {
            app.singleton(async |container| {
                let engine = container.resolve::<EventSourcingEngine>().await?;
                Ok((*engine).repository::<A>())
            });
        }));
        self
    }

    /// Registers `Repository<A>` with automatic snapshotting as a singleton in Laravel's DI
    /// container so handlers can inject `Inject<Repository<A>>` directly.
    #[must_use]
    pub fn aggregate_with_snapshots<A>(mut self, policy: SnapshotPolicy) -> Self
    where
        A: Aggregate + Serialize + DeserializeOwned,
    {
        self.aggregate_registrars.push(Box::new(move |app| {
            app.singleton(move |container| async move {
                let engine = container.resolve::<EventSourcingEngine>().await?;
                Ok((*engine).repository::<A>().with_snapshots(policy))
            });
        }));
        self
    }

    /// Registers a [`Upcaster`] in the schema evolution pipeline.
    #[must_use]
    pub fn upcaster<U: Upcaster>(mut self, upcaster: U) -> Self {
        self.upcasters.register(upcaster);
        self
    }

    /// Registers a [`TypedProjector`] using its default [`ProjectionMode`].
    #[must_use]
    pub fn projector<P: TypedProjector>(mut self, projector: P) -> Self {
        self.projectors.push(RegisteredProjector::typed(projector));
        self
    }

    /// Registers a [`TypedProjector`] running atomically inside the append DB transaction.
    #[must_use]
    pub fn transactional_projector<P: TypedProjector>(mut self, projector: P) -> Self {
        self.projectors.push(RegisteredProjector::typed_with_mode(
            projector,
            ProjectionMode::Transactional,
        ));
        self
    }

    /// Registers a [`TypedProjector`] running asynchronously on the named Laravel queue.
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

    /// Registers a [`TypedProjector`] running in [`ProjectionMode::CatchUp`] (transactional
    /// outbox tailed sequentially by `event-sourcing:work` or [`with_catch_up_ticks`](Self::with_catch_up_ticks)).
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

    /// Enables an in-process Laravel [`Ticks`](laravel::task::Ticks) loop named
    /// `"event-sourcing:catch-up"` that drains [`ProjectionMode::CatchUp`] projectors every
    /// `interval` inside long-lived server and queue worker processes.
    #[must_use]
    pub const fn with_catch_up_ticks(mut self, interval: Duration) -> Self {
        self.catch_up_tick_interval = Some(interval);
        self
    }

    /// When [`with_catch_up_ticks`](Self::with_catch_up_ticks) is enabled, also heals any
    /// lagging [`ProjectionMode::Queued`] projectors (outbox-healing safety net).
    #[must_use]
    pub const fn catch_up_include_queued(mut self, enabled: bool) -> Self {
        self.catch_up_include_queued = enabled;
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

    /// Registers a [`TypedReactor`] using its default [`ReactionMode`].
    #[must_use]
    pub fn reactor<R: TypedReactor>(mut self, reactor: R) -> Self {
        self.reactors.push(RegisteredReactor::typed(reactor));
        self
    }

    /// Registers a [`TypedReactor`] running asynchronously on the named Laravel queue.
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

    /// Bridges newly committed events for aggregate `A` onto Laravel's event dispatcher
    /// as [`EventEnvelope<A::Event>`](crate::types::EventEnvelope).
    #[must_use]
    pub fn bridge_aggregate<A: Aggregate>(mut self) -> Self {
        self.bridges.push(make_aggregate_bridge::<A>());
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
}

impl ServiceProvider for EventSourcingServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        commands::register(app.commands());

        if let Some(interval) = self.catch_up_tick_interval {
            let include_queued = self.catch_up_include_queued;
            let span = jiff::SignedDuration::try_from(interval)
                .unwrap_or(jiff::SignedDuration::from_secs(1));
            app.ticks()
                .every(
                    span,
                    move |engine: Inject<EventSourcingEngine>| async move {
                        let _ = engine
                            .catch_up()
                            .include_queued(include_queued)
                            .run_once()
                            .await?;
                        Ok(())
                    },
                )
                .name("event-sourcing:catch-up");
        }

        #[cfg(feature = "database")]
        if self.register_migrations {
            app.migrations().add(crate::database::package_migrations());
        }

        let force_in_memory = self.force_in_memory;
        let custom_event_store = self.custom_event_store.clone();
        let custom_snapshot_store = self.custom_snapshot_store.clone();
        let custom_checkpoint_store = self.custom_checkpoint_store.clone();
        let upcasters = self.upcasters.clone();
        let projectors = self.projectors.clone();
        let reactors = self.reactors.clone();
        let bridges = self.bridges.clone();

        app.singleton(move |container| {
            let custom_event_store = custom_event_store.clone();
            let custom_snapshot_store = custom_snapshot_store.clone();
            let custom_checkpoint_store = custom_checkpoint_store.clone();
            let upcasters = upcasters.clone();
            let projectors = projectors.clone();
            let reactors = reactors.clone();
            let bridges = bridges.clone();

            async move {
                let cfg = container.config().section::<EventSourcingConfig>().clone();
                let use_memory =
                    force_in_memory || cfg.driver.eq_ignore_ascii_case("memory");

                let (event_store, snapshot_store, checkpoint_store): (
                    Arc<dyn ErasedEventStore>,
                    Arc<dyn ErasedSnapshotStore>,
                    Arc<dyn ErasedCheckpointStore>,
                ) = if use_memory {
                    (
                        custom_event_store
                            .unwrap_or_else(|| Arc::new(InMemoryEventStore::new())),
                        custom_snapshot_store
                            .unwrap_or_else(|| Arc::new(InMemorySnapshotStore::new())),
                        custom_checkpoint_store
                            .unwrap_or_else(|| Arc::new(InMemoryCheckpointStore::new())),
                    )
                } else {
                    #[cfg(feature = "database")]
                    {
                        if !cfg.driver.eq_ignore_ascii_case("database") {
                            return Err(Error::InvalidConfig(format!(
                                "unsupported EVENT_SOURCING_DRIVER `{}` (expected `database` or `memory`)",
                                cfg.driver
                            ))
                            .into());
                        }
                        let db_arc = container.resolve::<laravel::db::DatabaseManager>().await?;

                        let es: Arc<dyn ErasedEventStore> = match custom_event_store {
                            Some(store) => store,
                            None => Arc::new(
                                crate::database::DatabaseEventStore::new(
                                    Arc::clone(&db_arc),
                                    cfg.connection.clone(),
                                    cfg.events_table.clone(),
                                )?
                                .with_idempotency_table(cfg.idempotency_table.clone())?,
                            ),
                        };
                        let ss: Arc<dyn ErasedSnapshotStore> = match custom_snapshot_store {
                            Some(store) => store,
                            None => Arc::new(crate::database::DatabaseSnapshotStore::new(
                                Arc::clone(&db_arc),
                                cfg.connection.clone(),
                                cfg.snapshots_table.clone(),
                            )?),
                        };
                        let cs: Arc<dyn ErasedCheckpointStore> = match custom_checkpoint_store {
                            Some(store) => store,
                            None => Arc::new(crate::database::DatabaseCheckpointStore::new(
                                db_arc,
                                cfg.connection.clone(),
                                cfg.checkpoints_table.clone(),
                            )?),
                        };
                        (es, ss, cs)
                    }
                    #[cfg(not(feature = "database"))]
                    {
                        return Err(Error::InvalidConfig(format!(
                            "EVENT_SOURCING_DRIVER `{}` requires enabling the `database` feature on `laravel-rust-event-sourcing`",
                            cfg.driver
                        ))
                        .into());
                    }
                };

                let options = EngineOptions {
                    capture_context: cfg.capture_context,
                    default_snapshot_policy: cfg.default_snapshot_policy(),
                    replay_chunk_size: cfg.effective_replay_chunk_size(),
                    default_queue: cfg.queue.clone(),
                    default_queue_connection: cfg.queue_connection.clone(),
                    dispatch_stored_events: cfg.dispatch_stored_events,
                };

                let mut builder = EventSourcingEngine::builder()
                    .erased_event_store(event_store)
                    .erased_snapshot_store(snapshot_store)
                    .erased_checkpoint_store(checkpoint_store)
                    .upcaster_chain(upcasters)
                    .options(options);

                for p in projectors {
                    builder = builder.registered_projector(p);
                }
                for r in reactors {
                    builder = builder.registered_reactor(r);
                }
                for b in bridges {
                    builder = builder.add_bridge(b);
                }

                builder.build().map_err(laravel::Error::from)
            }
        });

        for register_aggregate in &self.aggregate_registrars {
            register_aggregate(app);
        }
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        // Eagerly resolve & validate configuration (catches duplicate projector/reactor names
        // or invalid table names at startup rather than on the first request).
        let _ = app.resolve::<EventSourcingEngine>().await?;
        Ok(())
    }
}
