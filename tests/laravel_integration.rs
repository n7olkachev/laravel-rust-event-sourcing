#![allow(missing_docs)]
#![cfg(feature = "database")]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use laravel::Application;
use laravel::config::database::ConnectionConfig;
use laravel::container::Inject;
use laravel::db::{self, col, values};
use laravel::event::Event;
use laravel::foundation::ApplicationBuilder;
use laravel::http::Json;
use laravel::queue;
use laravel::testing::prelude::*;
use laravel_rust_event_sourcing::domain_events;
use laravel_rust_event_sourcing::prelude::*;
use laravel_rust_event_sourcing::testing::verify_event_store_contract;
use laravel_rust_event_sourcing::{
    DatabaseEventStore, RunQueuedProjector, RunQueuedReactor, TableNames,
};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Domain Model
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Wallet {
    owner: String,
    balance: i64,
    active: bool,
}

#[derive(Debug, Clone)]
enum WalletCommand {
    Create { owner: String },
    Credit { amount: i64 },
    Debit { amount: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum WalletEvent {
    Created { owner: String },
    Credited { amount: i64 },
    Debited { amount: i64 },
}

domain_events!(WalletEvent {
    Created { .. } => "wallet.created",
    Credited { .. } => "wallet.credited",
    Debited { .. } => "wallet.debited",
});

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum WalletError {
    #[error("wallet already exists")]
    AlreadyExists,
    #[error("wallet not found")]
    NotFound,
    #[error("insufficient balance")]
    InsufficientBalance,
}

impl Aggregate for Wallet {
    const TYPE: &'static str = "wallet";
    type Command = WalletCommand;
    type Event = WalletEvent;
    type Error = WalletError;

    fn handle(&self, command: WalletCommand) -> std::result::Result<Vec<WalletEvent>, WalletError> {
        match command {
            WalletCommand::Create { owner } => {
                if self.active {
                    return Err(WalletError::AlreadyExists);
                }
                Ok(vec![WalletEvent::Created { owner }])
            }
            WalletCommand::Credit { amount } => {
                if !self.active {
                    return Err(WalletError::NotFound);
                }
                Ok(vec![WalletEvent::Credited { amount }])
            }
            WalletCommand::Debit { amount } => {
                if !self.active {
                    return Err(WalletError::NotFound);
                }
                if self.balance < amount {
                    return Err(WalletError::InsufficientBalance);
                }
                Ok(vec![WalletEvent::Debited { amount }])
            }
        }
    }

    fn apply(&mut self, event: &WalletEvent) {
        match event {
            WalletEvent::Created { owner } => {
                self.owner = owner.clone();
                self.active = true;
            }
            WalletEvent::Credited { amount } => {
                self.balance += amount;
            }
            WalletEvent::Debited { amount } => {
                self.balance -= amount;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// SQL Transactional Projector (writes to `wallet_balances` inside same DB tx)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct SqlWalletBalanceProjector {
    fail_on_amount: Arc<Mutex<Option<i64>>>,
}

impl TypedProjector for SqlWalletBalanceProjector {
    type Event = WalletEvent;

    fn name(&self) -> &'static str {
        "sql_wallet_balances"
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        &[Wallet::TYPE]
    }

    fn mode(&self) -> ProjectionMode {
        ProjectionMode::Transactional
    }

    async fn handle(&self, envelope: &EventEnvelope<WalletEvent>) -> Result<()> {
        match &envelope.event {
            WalletEvent::Created { owner } => {
                db::table("wallet_balances")
                    .insert(values! {
                        wallet_id: envelope.aggregate_id.as_str(),
                        owner: owner.as_str(),
                        balance: 0_i64,
                    })
                    .await?;
            }
            WalletEvent::Credited { amount } => {
                if *self.fail_on_amount.lock().unwrap() == Some(*amount) {
                    return Err(Error::Store("forced transactional rollback".into()));
                }
                let current: i64 = db::table("wallet_balances")
                    .select(["balance"])
                    .filter(col("wallet_id").eq(envelope.aggregate_id.as_str()))
                    .first()
                    .await?
                    .unwrap_or(0);
                db::table("wallet_balances")
                    .filter(col("wallet_id").eq(envelope.aggregate_id.as_str()))
                    .update(values! { balance: current + *amount })
                    .await?;
            }
            WalletEvent::Debited { amount } => {
                let current: i64 = db::table("wallet_balances")
                    .select(["balance"])
                    .filter(col("wallet_id").eq(envelope.aggregate_id.as_str()))
                    .first()
                    .await?
                    .unwrap_or(0);
                db::table("wallet_balances")
                    .filter(col("wallet_id").eq(envelope.aggregate_id.as_str()))
                    .update(values! { balance: current - *amount })
                    .await?;
            }
        }
        Ok(())
    }

    async fn reset(&self) -> Result<()> {
        db::table("wallet_balances").delete().await?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Queued Projector & Queued Reactor
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct QueuedAnalyticsProjector {
    events_seen: Arc<Mutex<Vec<u64>>>,
}

impl TypedProjector for QueuedAnalyticsProjector {
    type Event = WalletEvent;

    fn name(&self) -> &'static str {
        "wallet_analytics"
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        &[Wallet::TYPE]
    }

    async fn handle(&self, envelope: &EventEnvelope<WalletEvent>) -> Result<()> {
        self.events_seen
            .lock()
            .unwrap()
            .push(envelope.sequence.as_u64());
        Ok(())
    }
}

#[derive(Clone, Default)]
struct QueuedAlertReactor {
    large_credits: Arc<AtomicUsize>,
}

impl TypedReactor for QueuedAlertReactor {
    type Event = WalletEvent;

    fn name(&self) -> &'static str {
        "large_credit_alert"
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        &[Wallet::TYPE]
    }

    async fn handle(&self, envelope: &EventEnvelope<WalletEvent>) -> Result<()> {
        if let WalletEvent::Credited { amount } = envelope.event
            && amount >= 10_000
        {
            self.large_credits.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Helper to build an isolated SQLite Laravel Application
// ---------------------------------------------------------------------------

fn configure_sqlite_app(provider: EventSourcingServiceProvider) -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(|config, _| {
            let mut connection = ConnectionConfig::new("sqlite::memory:");
            connection.max_connections = 1;
            config.database.default = "sqlite".into();
            config.database.add_connection("sqlite", connection);
        })
        .with_providers(|providers| {
            providers.add(provider);
        })
}

async fn create_read_model_table() {
    db::transaction(async |tx| {
        tx.schema()
            .create("wallet_balances", |table| {
                table.string("wallet_id").primary();
                table.string("owner");
                table.big_integer("balance").default(0);
            })
            .await
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// Integration Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn database_event_store_passes_full_contract() {
    let app = configure_sqlite_app(EventSourcingServiceProvider::new().with_migrations()).create();

    app.command("migrate").await.assert_successful();

    app.scope(async || {
        let db_manager = laravel::resolve::<db::DatabaseManager>().await.unwrap();
        let store = DatabaseEventStore::new(db_manager, None, "stored_events").unwrap();
        verify_event_store_contract(&store).await;
    })
    .await;
}

#[tokio::test]
async fn custom_tables_macro_creates_custom_named_tables() {
    mod custom_migration {
        laravel_rust_event_sourcing::tables!(
            events = "custom_events",
            snapshots = "custom_snapshots",
            checkpoints = "custom_checkpoints",
        );
    }

    let app = configure_sqlite_app(EventSourcingServiceProvider::new()).create();
    app.scope(async || {
        db::transaction(async |tx| custom_migration::migrate(tx).await)
            .await
            .unwrap();

        let conn = db::default_connection().unwrap();
        assert!(conn.schema().has_table("custom_events").await.unwrap());
        assert!(conn.schema().has_table("custom_snapshots").await.unwrap());
        assert!(conn.schema().has_table("custom_checkpoints").await.unwrap());
    })
    .await;

    // Also verify unsafe table names are rejected cleanly
    let bad = TableNames {
        events: "stored_events; DROP TABLE users".into(),
        ..TableNames::default()
    };
    assert!(bad.validate().is_err());
}

#[tokio::test]
async fn transactional_projector_atomicity_rollback_and_replay_via_artisan_commands() {
    let projector = SqlWalletBalanceProjector::default();
    let bridged_seen = Arc::new(AtomicBool::new(false));
    let bridged_seen_clone = Arc::clone(&bridged_seen);

    let app = configure_sqlite_app(
        EventSourcingServiceProvider::new()
            .with_migrations()
            .aggregate_with_snapshots::<Wallet>(SnapshotPolicy::every(2))
            .transactional_projector(projector.clone())
            .bridge_aggregate::<Wallet>(),
    )
    .with_events(move |events, _| {
        let flag = Arc::clone(&bridged_seen_clone);
        events.listen(move |_ev: Event<EventEnvelope<WalletEvent>>| {
            let flag = Arc::clone(&flag);
            async move {
                flag.store(true, Ordering::SeqCst);
            }
        });
    })
    .with_routing(|routing, _| {
        routing.api(|route| {
            route.post(
                "/wallets",
                |wallets: Inject<Repository<Wallet>>| async move {
                    let committed = wallets
                        .execute(
                            "w-http",
                            WalletCommand::Create {
                                owner: "HTTP User".into(),
                            },
                        )
                        .await
                        .map_err(Error::into_http_error)?;
                    Ok::<_, laravel::Error>(Json(serde_json::json!({
                        "wallet_id": committed.aggregate_id,
                        "version": committed.version.as_u64(),
                    })))
                },
            );
        });
    })
    .create();

    app.command("migrate").await.assert_successful();

    // Test HTTP route using Inject<Repository<Wallet>> directly!
    app.scope(async || {
        create_read_model_table().await;
    })
    .await;

    app.post("/api/wallets")
        .await
        .assert_ok()
        .assert_json_path("wallet_id", "w-http")
        .assert_json_path("version", 1);

    assert!(
        bridged_seen.load(Ordering::SeqCst),
        "bridged Laravel event listener should have fired"
    );

    app.scope(async || {
        // Laravel context is automatically captured into event metadata
        laravel::context::add("tenant_id", "acme-corp");
        laravel::context::add("actor_id", "admin-7");

        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();
        let committed = wallets
            .execute("w-http", WalletCommand::Credit { amount: 500 })
            .await
            .unwrap();
        assert_eq!(committed.version, Version::new(2));
        assert_eq!(
            committed.events[0].metadata.actor_id.as_deref(),
            Some("admin-7")
        );
        assert_eq!(
            committed.events[0]
                .metadata
                .get::<String>("tenant_id")
                .unwrap()
                .as_deref(),
            Some("acme-corp")
        );

        // Snapshot was automatically written at version 2!
        let engine = laravel::resolve::<EventSourcingEngine>().await.unwrap();
        assert_eq!(engine.snapshot_store().count().await.unwrap(), 1);

        // Verify debit updates balance & insufficient balance returns domain error
        wallets
            .execute("w-http", WalletCommand::Debit { amount: 150 })
            .await
            .unwrap();
        let overdraw = wallets
            .execute("w-http", WalletCommand::Debit { amount: 10_000 })
            .await
            .unwrap_err();
        assert_eq!(
            overdraw.downcast_domain::<WalletError>(),
            Some(&WalletError::InsufficientBalance)
        );
        assert_eq!(overdraw.into_http_error().status(), 422);

        // Read model updated atomically inside the same transaction (500 - 150 = 350)
        let balance: i64 = db::table("wallet_balances")
            .select(["balance"])
            .filter(col("wallet_id").eq("w-http"))
            .first()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(balance, 350);

        // Now force the transactional projector to fail on amount == 666:
        // BOTH the stored event AND read model update MUST roll back!
        *projector.fail_on_amount.lock().unwrap() = Some(666);
        let err = wallets
            .execute("w-http", WalletCommand::Credit { amount: 666 })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ProjectorFailed { .. }));

        // Verify event store rolled back (still version 3, still 3 events!)
        let stream = StreamId::for_aggregate::<Wallet>("w-http");
        assert_eq!(
            engine.event_store().stream_version(&stream).await.unwrap(),
            Version::new(3)
        );
        let balance_after_rollback: i64 = db::table("wallet_balances")
            .select(["balance"])
            .filter(col("wallet_id").eq("w-http"))
            .first()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(balance_after_rollback, 350);

        // Clear failure trigger and corrupt read model to test Artisan replay
        *projector.fail_on_amount.lock().unwrap() = None;
        db::table("wallet_balances")
            .filter(col("wallet_id").eq("w-http"))
            .update(values! { balance: -12345_i64 })
            .await
            .unwrap();
    })
    .await;

    // Exercise ALL 5 Artisan CLI commands!
    app.command("event-sourcing:status")
        .await
        .assert_successful()
        .assert_output_contains("sql_wallet_balances");

    app.command("event-sourcing:status --json")
        .await
        .assert_successful()
        .assert_output_contains("\"total_events\": 3");

    app.command("event-sourcing:list --stream wallet:w-http --payload")
        .await
        .assert_successful()
        .assert_output_contains("wallet.credited");

    app.command("event-sourcing:replay --projector sql_wallet_balances --reset")
        .await
        .assert_successful();

    // Verify Artisan replay rebuilt SQL read model accurately!
    app.scope(async || {
        let rebuilt_balance: i64 = db::table("wallet_balances")
            .select(["balance"])
            .filter(col("wallet_id").eq("w-http"))
            .first()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rebuilt_balance, 350);
    })
    .await;

    app.command("event-sourcing:reset --projector sql_wallet_balances --clear-read-model")
        .await
        .assert_successful();

    app.scope(async || {
        let count = db::table("wallet_balances").count().await.unwrap();
        assert_eq!(count, 0);
    })
    .await;

    app.command("event-sourcing:snapshots --stream wallet:w-http")
        .await
        .assert_successful();
    app.command("event-sourcing:snapshots --stream wallet:w-http --delete")
        .await
        .assert_successful();

    app.scope(async || {
        let engine = laravel::resolve::<EventSourcingEngine>().await.unwrap();
        assert_eq!(engine.snapshot_store().count().await.unwrap(), 0);
    })
    .await;
}

#[tokio::test]
async fn queued_projectors_and_reactors_integrate_with_laravel_queue_and_are_idempotent() {
    let analytics = QueuedAnalyticsProjector::default();
    let alerts = QueuedAlertReactor::default();

    let app = configure_sqlite_app(
        EventSourcingServiceProvider::new()
            .with_migrations()
            .aggregate::<Wallet>()
            .queued_projector(analytics.clone(), "projections")
            .queued_reactor(alerts.clone(), "alerts"),
    )
    .create();

    app.command("migrate").await.assert_successful();

    // 1. With queue::fake(), verify jobs are pushed onto the configured queues
    app.scope(async || {
        let fake_queue = queue::fake();
        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();

        wallets
            .execute(
                "w-q1",
                WalletCommand::Create {
                    owner: "Queued User".into(),
                },
            )
            .await
            .unwrap();

        fake_queue.assert_pushed_where::<RunQueuedProjector>(|job| {
            job.projector == "wallet_analytics"
                && job.sequences == vec![1]
                && job.queue() == "projections"
        });
        fake_queue.assert_pushed_where::<RunQueuedReactor>(|job| {
            job.reactor == "large_credit_alert"
                && job.sequences == vec![1]
                && job.queue() == "alerts"
        });
    })
    .await;

    // 2. Without fake (default `sync` test queue driver), jobs actually execute end-to-end!
    app.scope(async || {
        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();
        let engine = laravel::resolve::<EventSourcingEngine>().await.unwrap();

        wallets
            .execute("w-q1", WalletCommand::Credit { amount: 25_000 })
            .await
            .unwrap();

        assert_eq!(*analytics.events_seen.lock().unwrap(), vec![2]);
        assert_eq!(alerts.large_credits.load(Ordering::SeqCst), 1);

        // Idempotency check: re-delivering sequence 2 to queued projector is a safe no-op!
        engine
            .process_queued_projector("wallet_analytics", &[Sequence::new(2)])
            .await
            .unwrap();
        assert_eq!(*analytics.events_seen.lock().unwrap(), vec![2]);
    })
    .await;
}

#[tokio::test]
async fn sqlite_concurrent_writes_with_retry_on_conflict_preserve_consistency() {
    let dir = std::env::temp_dir().join(format!("laravel-es-test-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("events.sqlite");
    let url = format!("sqlite://{}?mode=rwc", db_path.display());

    let app = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(move |config, _| {
            let mut connection = ConnectionConfig::new(url);
            connection.max_connections = 4;
            config.database.default = "sqlite".into();
            config.database.add_connection("sqlite", connection);
        })
        .with_providers(|providers| {
            providers.add(
                EventSourcingServiceProvider::new()
                    .with_migrations()
                    .aggregate::<Wallet>(),
            );
        })
        .create();

    app.command("migrate").await.assert_successful();

    app.scope(async || {
        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();
        wallets
            .execute(
                "w-concurrent",
                WalletCommand::Create {
                    owner: "Race Test".into(),
                },
            )
            .await
            .unwrap();

        let mut tasks = Vec::new();
        for _ in 0..8 {
            let repo = (*wallets).clone();
            tasks.push(laravel::task::spawn(async move {
                repo.execute_with("w-concurrent", WalletCommand::Credit { amount: 25 })
                    .retry_on_conflict(10)
                    .await
                    .unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }

        let loaded = wallets.load("w-concurrent").await.unwrap();
        assert_eq!(loaded.state().balance, 200); // 8 * 25
        assert_eq!(loaded.persisted_version(), Version::new(9)); // 1 create + 8 credits
    })
    .await;

    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn laravel_controllable_clock_drives_occurred_at_and_time_travel() {
    let app = configure_sqlite_app(
        EventSourcingServiceProvider::new()
            .with_migrations()
            .aggregate::<Wallet>(),
    )
    .create();

    app.command("migrate").await.assert_successful();

    let t1: laravel::time::Timestamp = "2026-06-01T10:00:00Z".parse().unwrap();
    let t2: laravel::time::Timestamp = "2026-06-02T10:00:00Z".parse().unwrap();
    let t3: laravel::time::Timestamp = "2026-06-03T10:00:00Z".parse().unwrap();

    app.travel_to(t1);
    app.scope(async || {
        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();
        wallets
            .execute(
                "w-clock",
                WalletCommand::Create {
                    owner: "Time Traveler".into(),
                },
            )
            .await
            .unwrap();
    })
    .await;

    app.travel_to(t2);
    app.scope(async || {
        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();
        wallets
            .execute("w-clock", WalletCommand::Credit { amount: 100 })
            .await
            .unwrap();
    })
    .await;

    app.travel_to(t3);
    app.scope(async || {
        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();
        wallets
            .execute("w-clock", WalletCommand::Credit { amount: 400 })
            .await
            .unwrap();

        // Point-in-time reconstruction at each historical timestamp!
        let at_t1 = wallets.load_at_time("w-clock", t1).await.unwrap();
        assert_eq!(at_t1.state().balance, 0);
        assert_eq!(at_t1.persisted_version(), Version::new(1));

        let at_t2 = wallets.load_at_time("w-clock", t2).await.unwrap();
        assert_eq!(at_t2.state().balance, 100);
        assert_eq!(at_t2.persisted_version(), Version::new(2));

        let at_t3 = wallets.load_at_time("w-clock", t3).await.unwrap();
        assert_eq!(at_t3.state().balance, 500);
        assert_eq!(at_t3.persisted_version(), Version::new(3));
    })
    .await;
}

#[tokio::test]
async fn sqlite_idempotency_keys_deduplicate_concurrent_requests() {
    let dir = std::env::temp_dir().join(format!("laravel-es-idem-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("idem.sqlite");
    let url = format!("sqlite://{}?mode=rwc", db_path.display());

    let app = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(move |config, _| {
            let mut connection = ConnectionConfig::new(url);
            connection.max_connections = 4;
            config.database.default = "sqlite".into();
            config.database.add_connection("sqlite", connection);
        })
        .with_providers(|providers| {
            providers.add(
                EventSourcingServiceProvider::new()
                    .with_migrations()
                    .aggregate::<Wallet>(),
            );
        })
        .create();

    app.command("migrate").await.assert_successful();

    app.scope(async || {
        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();
        wallets
            .execute(
                "w-idem",
                WalletCommand::Create {
                    owner: "Idem User".into(),
                },
            )
            .await
            .unwrap();

        // Fire 6 concurrent identical webhook retries with the exact same idempotency_key!
        let mut handles = Vec::new();
        for _ in 0..6 {
            let repo = (*wallets).clone();
            handles.push(laravel::task::spawn(async move {
                repo.execute_with("w-idem", WalletCommand::Credit { amount: 250 })
                    .idempotency_key("webhook:evt_999")
                    .retry_on_conflict(5)
                    .await
                    .unwrap()
            }));
        }

        let mut fresh_count = 0_usize;
        let mut dedup_count = 0_usize;
        for h in handles {
            let committed = h.await.unwrap();
            if committed.deduplicated {
                dedup_count += 1;
            } else {
                fresh_count += 1;
            }
            assert_eq!(committed.events.len(), 1);
        }

        assert_eq!(fresh_count, 1);
        assert_eq!(dedup_count, 5);

        let loaded = wallets.load("w-idem").await.unwrap();
        assert_eq!(loaded.state().balance, 250); // credited ONCE despite 6 concurrent retries!
        assert_eq!(loaded.persisted_version(), Version::new(2));

        // Cross-stream reuse rejected with 409 IdempotencyConflict
        let err = wallets
            .execute_with(
                "w-other",
                WalletCommand::Create {
                    owner: "Other".into(),
                },
            )
            .idempotency_key("webhook:evt_999")
            .await
            .unwrap_err();
        assert!(err.is_idempotency_conflict());
        assert_eq!(err.into_http_error().status(), 409);
    })
    .await;

    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn catch_up_work_command_ticks_and_queued_outbox_healing() {
    let catch_up_proj = SqlWalletBalanceProjector::default();
    let queued_analytics = QueuedAnalyticsProjector::default();

    let app = configure_sqlite_app(
        EventSourcingServiceProvider::new()
            .with_migrations()
            .aggregate::<Wallet>()
            .catch_up_projector(catch_up_proj)
            .queued_projector(queued_analytics.clone(), "projections")
            .with_catch_up_ticks(std::time::Duration::from_secs(1))
            .catch_up_include_queued(false),
    )
    .create();

    app.command("migrate").await.assert_successful();
    app.scope(async || {
        create_read_model_table().await;
    })
    .await;

    // Commit while faking queue (simulating dropped queue jobs for queued_analytics)
    app.scope(async || {
        let _fake_q = queue::fake();
        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();
        wallets
            .execute(
                "w-outbox",
                WalletCommand::Create {
                    owner: "Outbox".into(),
                },
            )
            .await
            .unwrap();
        wallets
            .execute("w-outbox", WalletCommand::Credit { amount: 400 })
            .await
            .unwrap();

        // CatchUp projector has not run yet!
        assert_eq!(db::table("wallet_balances").count().await.unwrap(), 0);
        assert!(queued_analytics.events_seen.lock().unwrap().is_empty());
    })
    .await;

    // 1. Run `event-sourcing:work --once` -> drains CatchUp projector in strict sequence order
    app.command("event-sourcing:work --once --json")
        .await
        .assert_successful()
        .assert_output_contains("\"events_handled\": 2");

    app.scope(async || {
        let bal: i64 = db::table("wallet_balances")
            .select(["balance"])
            .filter(col("wallet_id").eq("w-outbox"))
            .first()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bal, 400);
        // Queued projector still has missed events because --include-queued wasn't passed
        assert!(queued_analytics.events_seen.lock().unwrap().is_empty());
    })
    .await;

    // 2. Commit another event and drain via Laravel's native `app.tick("event-sourcing:catch-up")`!
    app.scope(async || {
        let _fake_q = queue::fake();
        let wallets = laravel::resolve::<Repository<Wallet>>().await.unwrap();
        wallets
            .execute("w-outbox", WalletCommand::Debit { amount: 125 })
            .await
            .unwrap();
    })
    .await;

    app.tick("event-sourcing:catch-up").await.unwrap();

    app.scope(async || {
        let bal: i64 = db::table("wallet_balances")
            .select(["balance"])
            .filter(col("wallet_id").eq("w-outbox"))
            .first()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bal, 275);
    })
    .await;

    // 3. Heal the dropped queued projector jobs using `event-sourcing:work --once --include-queued`!
    app.command("event-sourcing:work --once --include-queued")
        .await
        .assert_successful();

    assert_eq!(*queued_analytics.events_seen.lock().unwrap(), vec![1, 2, 3]);
}

// ---------------------------------------------------------------------------
// Durable Workflow Saga Domain + #[laravel::workflow::workflow]
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Order {
    placed: bool,
    paid: bool,
    fulfilled: bool,
    total_cents: i64,
}

#[derive(Debug, Clone)]
enum OrderCommand {
    Place { total_cents: i64 },
    CapturePayment { charge_id: String },
    MarkFulfilled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum OrderEvent {
    Placed { total_cents: i64 },
    PaymentCaptured { charge_id: String },
    Fulfilled,
}

domain_events!(OrderEvent {
    Placed { .. } => "order.placed",
    PaymentCaptured { .. } => "order.payment_captured",
    Fulfilled => "order.fulfilled",
});

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid order state")]
struct OrderError;

impl Aggregate for Order {
    const TYPE: &'static str = "order";
    type Command = OrderCommand;
    type Event = OrderEvent;
    type Error = OrderError;

    fn handle(&self, cmd: OrderCommand) -> std::result::Result<Vec<OrderEvent>, OrderError> {
        match cmd {
            OrderCommand::Place { total_cents } if !self.placed => {
                Ok(vec![OrderEvent::Placed { total_cents }])
            }
            OrderCommand::CapturePayment { charge_id } if self.placed && !self.paid => {
                Ok(vec![OrderEvent::PaymentCaptured { charge_id }])
            }
            OrderCommand::MarkFulfilled if self.paid && !self.fulfilled => {
                Ok(vec![OrderEvent::Fulfilled])
            }
            _ => Err(OrderError),
        }
    }

    fn apply(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::Placed { total_cents } => {
                self.placed = true;
                self.total_cents = *total_cents;
            }
            OrderEvent::PaymentCaptured { .. } => {
                self.paid = true;
            }
            OrderEvent::Fulfilled => {
                self.fulfilled = true;
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PaymentPayload {
    charge_id: String,
}

#[derive(Debug, Clone, laravel::queue::Queueable)]
struct FulfillOrderWorkflow {
    order_id: String,
}

#[laravel::workflow::workflow(name = "tests.fulfill_order")]
impl FulfillOrderWorkflow {
    async fn handle(
        self,
        run: &laravel::workflow::Run,
        orders: Inject<Repository<Order>>,
    ) -> laravel::Result<String> {
        let token = format!("order:{}:payment", self.order_id);
        let payment: PaymentPayload = run.wait_for(token).await?;

        run.step("mark_order_fulfilled", async {
            orders
                .execute(&self.order_id, OrderCommand::MarkFulfilled)
                .await
                .map_err(laravel::Error::from)?;
            Ok::<(), laravel::Error>(())
        })
        .await?;

        Ok(payment.charge_id)
    }
}

#[tokio::test]
async fn durable_laravel_workflow_saga_starts_waits_resumes_and_completes() {
    let app = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(|config, _| {
            let mut connection = ConnectionConfig::new("sqlite::memory:");
            connection.max_connections = 1;
            config.database.default = "sqlite".into();
            config.database.add_connection("sqlite", connection);
            config.workflow.default = "memory".into();
        })
        .with_providers(|providers| {
            providers.add(
                EventSourcingServiceProvider::new()
                    .with_migrations()
                    .aggregate::<Order>()
                    .start_workflow::<Order, FulfillOrderWorkflow, _, _>(
                        "start_order_fulfillment",
                        |env| match &env.event {
                            OrderEvent::Placed { .. } => Some(
                                FulfillOrderWorkflow {
                                    order_id: env.aggregate_id.clone(),
                                }
                                .start()
                                .unique(format!("order.fulfill.{}", env.aggregate_id)),
                            ),
                            _ => None,
                        },
                    )
                    .resume_workflow::<Order, PaymentPayload, _>(
                        "resume_order_on_payment",
                        |env| match &env.event {
                            OrderEvent::PaymentCaptured { charge_id } => Some((
                                format!("order:{}:payment", env.aggregate_id),
                                PaymentPayload {
                                    charge_id: charge_id.clone(),
                                },
                            )),
                            _ => None,
                        },
                    ),
            );
        })
        .create();

    app.command("migrate").await.assert_successful();

    app.scope(async || {
        let orders = laravel::resolve::<Repository<Order>>().await.unwrap();

        // 1. Place order -> start_workflow reactor starts FulfillOrderWorkflow,
        //    which advances synchronously on the test sync queue and suspends at wait_for!
        orders
            .execute("ord-42", OrderCommand::Place { total_cents: 4_999 })
            .await
            .unwrap();

        let waiting = laravel::workflow::waiting_for("order:ord-42:payment")
            .await
            .unwrap()
            .expect("workflow should be waiting on payment token");
        assert_eq!(waiting.status(), laravel::workflow::Status::Waiting);
        let run_id = waiting.id();

        // 2. Capture payment -> resume_workflow reactor delivers PaymentPayload,
        //    waking the workflow, which executes OrderCommand::MarkFulfilled!
        orders
            .execute(
                "ord-42",
                OrderCommand::CapturePayment {
                    charge_id: "ch_live_999".into(),
                },
            )
            .await
            .unwrap();

        let final_order = orders.load("ord-42").await.unwrap();
        assert!(final_order.state().placed);
        assert!(final_order.state().paid);
        assert!(final_order.state().fulfilled);
        assert_eq!(final_order.persisted_version(), Version::new(3));

        let run_info = laravel::workflow::find(run_id).await.unwrap().unwrap();
        assert_eq!(run_info.status(), laravel::workflow::Status::Completed);
        assert_eq!(
            run_info.output::<String>().unwrap().as_deref(),
            Some("ch_live_999")
        );

        // 3. Replaying events MUST NOT trigger workflow reactors!
        let engine = laravel::resolve::<EventSourcingEngine>().await.unwrap();
        engine.replay().reset(true).run().await.unwrap();
        assert!(
            laravel::workflow::waiting_for("order:ord-42:payment")
                .await
                .unwrap()
                .is_none()
        );
    })
    .await;
}
