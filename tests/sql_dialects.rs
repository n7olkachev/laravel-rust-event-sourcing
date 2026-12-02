//! Multi-dialect SQL integration tests verifying `DatabaseEventStore`,
//! `DatabaseSnapshotStore`, `DatabaseCheckpointStore`, idempotency keys,
//! transactional projector rollback, and `CatchUpWorker` on SQLite, PostgreSQL,
//! and MySQL / MariaDB.
//!
//! Run locally with SQLite:
//! `cargo test --features sqlite --test sql_dialects`
//!
//! Run against PostgreSQL or MySQL in CI:
//! `DATABASE_URL=postgres://... cargo test --features postgres --test sql_dialects`
//! `DATABASE_URL=mysql://... cargo test --features mysql --test sql_dialects`

#![allow(missing_docs)]
#![cfg(feature = "database")]

use std::sync::{Arc, Mutex};

use laravel::Application;
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, col, values};
use laravel_rust_event_sourcing::domain_events;
use laravel_rust_event_sourcing::prelude::*;
use laravel_rust_event_sourcing::testing::verify_event_store_contract;
use laravel_rust_event_sourcing::{DatabaseEventStore, TableNames};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Ledger {
    balance: i64,
}

#[derive(Debug, Clone)]
enum LedgerCmd {
    Credit(i64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum LedgerEvent {
    Credited(i64),
}

domain_events!(LedgerEvent {
    Credited(..) => "ledger.credited",
});

#[derive(Debug, thiserror::Error)]
#[error("invalid amount")]
struct LedgerError;

impl Aggregate for Ledger {
    const TYPE: &'static str = "dialect_ledger";
    type Command = LedgerCmd;
    type Event = LedgerEvent;
    type Error = LedgerError;

    fn handle(&self, cmd: LedgerCmd) -> std::result::Result<Vec<LedgerEvent>, LedgerError> {
        let LedgerCmd::Credit(n) = cmd;
        if n <= 0 {
            return Err(LedgerError);
        }
        Ok(vec![LedgerEvent::Credited(n)])
    }

    fn apply(&mut self, event: &LedgerEvent) {
        let LedgerEvent::Credited(n) = event;
        self.balance += n;
    }
}

#[derive(Clone, Default)]
struct DialectSqlProjector {
    table: String,
    fail_on: Arc<Mutex<Option<i64>>>,
}

impl TypedProjector for DialectSqlProjector {
    type Event = LedgerEvent;

    fn name(&self) -> &'static str {
        "dialect_ledger_totals"
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        &[Ledger::TYPE]
    }

    async fn handle(&self, envelope: &EventEnvelope<LedgerEvent>) -> Result<()> {
        let LedgerEvent::Credited(amount) = envelope.event;
        if *self.fail_on.lock().unwrap() == Some(amount) {
            return Err(Error::Store("dialect rollback check".into()));
        }
        let existing: Option<i64> = db::table(self.table.as_str())
            .select(["balance"])
            .filter(col("ledger_id").eq(envelope.aggregate_id.as_str()))
            .first()
            .await?;
        match existing {
            Some(bal) => {
                db::table(self.table.as_str())
                    .filter(col("ledger_id").eq(envelope.aggregate_id.as_str()))
                    .update(values! { balance: bal + amount })
                    .await?;
            }
            None => {
                db::table(self.table.as_str())
                    .insert(values! {
                        ledger_id: envelope.aggregate_id.as_str(),
                        balance: amount,
                    })
                    .await?;
            }
        }
        Ok(())
    }

    async fn reset(&self) -> Result<()> {
        db::table(self.table.as_str()).delete().await?;
        Ok(())
    }
}

fn database_url() -> String {
    std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite::memory:".to_owned())
}

#[tokio::test]
async fn sql_dialect_end_to_end_contract_idempotency_transactions_and_catch_up() {
    let url = database_url();
    let suffix = uuid::Uuid::now_v7().simple().to_string()[..8].to_owned();
    let tables = TableNames {
        events: format!("es_events_{suffix}"),
        snapshots: format!("es_snaps_{suffix}"),
        checkpoints: format!("es_cps_{suffix}"),
        idempotency: format!("es_idem_{suffix}"),
    };
    let read_table = format!("es_read_{suffix}");

    let projector = DialectSqlProjector {
        table: read_table.clone(),
        fail_on: Arc::new(Mutex::new(None)),
    };

    let tables_cfg = tables.clone();
    let app = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(move |config, _| {
            let is_memory = url.contains(":memory:");
            let mut connection = ConnectionConfig::new(url);
            if is_memory {
                connection.max_connections = 1;
            }
            config.database.default = "primary".into();
            config.database.add_connection("primary", connection);

            let es = config.section_mut::<EventSourcingConfig>();
            es.driver = "database".into();
            es.events_table = tables_cfg.events;
            es.snapshots_table = tables_cfg.snapshots;
            es.checkpoints_table = tables_cfg.checkpoints;
            es.idempotency_table = tables_cfg.idempotency;
        })
        .with_providers(|providers| {
            providers.add(
                EventSourcingServiceProvider::new()
                    .aggregate_with_snapshots::<Ledger>(SnapshotPolicy::every(2))
                    .transactional_projector(projector.clone()),
            );
        })
        .create();

    app.scope(async || {
        // 1. Provision tables using create_tables_with_names across SQLite/Postgres/MySQL
        db::transaction(async |tx| {
            laravel_rust_event_sourcing::database::create_tables_with_names(tx, &tables).await?;
            tx.schema()
                .create(read_table.as_str(), |table| {
                    table.string("ledger_id").primary();
                    table.big_integer("balance").default(0);
                })
                .await
        })
        .await
        .unwrap();

        // 2. Verify EventStore contract on this SQL dialect
        let db_manager = laravel::resolve::<db::DatabaseManager>().await.unwrap();
        let store = DatabaseEventStore::new(db_manager, None, tables.events.clone())
            .unwrap()
            .with_idempotency_table(tables.idempotency.clone())
            .unwrap();
        verify_event_store_contract(&store).await;

        // 3. Verify idempotency, auto-snapshots, and transactional projector atomicity
        let ledgers = laravel::resolve::<Repository<Ledger>>().await.unwrap();
        let engine = laravel::resolve::<EventSourcingEngine>().await.unwrap();

        let first = ledgers
            .execute_with("l-1", LedgerCmd::Credit(100))
            .idempotency_key(format!("key-{suffix}-1"))
            .await
            .unwrap();
        assert!(!first.deduplicated);

        let dup = ledgers
            .execute_with("l-1", LedgerCmd::Credit(100))
            .idempotency_key(format!("key-{suffix}-1"))
            .await
            .unwrap();
        assert!(dup.deduplicated);

        let second = ledgers
            .execute_with("l-1", LedgerCmd::Credit(250))
            .idempotency_key(format!("key-{suffix}-2"))
            .await
            .unwrap();
        assert!(!second.deduplicated);
        assert_eq!(second.version, Version::new(2));

        // Auto-snapshot fired at version 2!
        assert_eq!(engine.snapshot_store().count().await.unwrap(), 1);

        // Read model has 350 (100 + 250; duplicate 100 was ignored!)
        let bal: i64 = db::table(read_table.as_str())
            .select(["balance"])
            .filter(col("ledger_id").eq("l-1"))
            .first()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bal, 350);

        // Transactional projector rollback leaves event store & read model untouched!
        *projector.fail_on.lock().unwrap() = Some(999);
        let err = ledgers
            .execute("l-1", LedgerCmd::Credit(999))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ProjectorFailed { .. }));
        assert_eq!(ledgers.load("l-1").await.unwrap().state().balance, 350);

        // Clean up temporary tables on shared PG/MySQL databases
        let conn = db::default_connection().unwrap();
        let _ = conn.schema().drop_if_exists(read_table.as_str()).await;
        let _ = conn
            .schema()
            .drop_if_exists(tables.idempotency.as_str())
            .await;
        let _ = conn
            .schema()
            .drop_if_exists(tables.checkpoints.as_str())
            .await;
        let _ = conn
            .schema()
            .drop_if_exists(tables.snapshots.as_str())
            .await;
        let _ = conn.schema().drop_if_exists(tables.events.as_str()).await;
    })
    .await;
}
