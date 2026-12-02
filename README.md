# laravel-rust-event-sourcing

[![CI](https://github.com/n7olkachev/laravel-rust-event-sourcing/actions/workflows/ci.yml/badge.svg)](https://github.com/n7olkachev/laravel-rust-event-sourcing/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-1C1B18.svg)](LICENSE)
[![Laravel for Rust](https://img.shields.io/badge/Laravel%20for%20Rust-0.1-F53003.svg)](https://laravel.com/rust)

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/art/banner-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="docs/art/banner-light.png" />
    <img alt="laravel-rust-event-sourcing — Event sourcing and CQRS for Laravel for Rust" src="docs/art/banner-dark.png" width="100%" />
  </picture>
</p>

Event sourcing and CQRS for [Laravel for Rust](https://laravel.com/rust) — pure deterministic aggregate roots, append-only SQL & in-memory event stores, transactional / synchronous / queued projections, side-effecting reactors & sagas, snapshots, schema upcasting, deterministic state replay, and Artisan CLI tooling.

> **Interactive Playground:** Open [`docs/index.html`](docs/index.html) locally to explore live event appends, time-travel version scrubbing, auto-snapshots, and replay isolation in your browser.

## Architecture

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/art/architecture-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="docs/art/architecture-light.png" />
    <img alt="Commit lifecycle and transactional boundaries" src="docs/art/architecture-dark.png" width="100%" />
  </picture>
</p>

## Highlights

- **Pure, Deterministic Aggregates (`Aggregate` & `AggregateRoot`)** — `handle(&self, Command)` validates business invariants immutably and returns domain events; state transitions happen *only* inside `apply(&mut self, &Event)`.
- **Append-Only Event Store (`EventStore`)** — optimistic concurrency control (`ExpectedVersion`), command-level idempotency keys (`idempotency_key(...)`), monotonic global `Sequence` numbers, stream-local `Version`s, UUIDv7 event IDs, and automatic retry of transient SQL lock/deadlock errors across SQLite, PostgreSQL, and MySQL / MariaDB via `laravel::db`.
- **Four Projection Modes (`TypedProjector` & `RawProjector`)** —
  - `ProjectionMode::Transactional`: runs inside the **same database transaction** as the event append for atomic read-your-writes consistency.
  - `ProjectionMode::Sync`: runs in-process immediately after commit.
  - `ProjectionMode::Queued`: dispatches lightweight sequence-ID jobs onto Laravel's queue workers with idempotent checkpoint deduplication.
  - `ProjectionMode::CatchUp`: transactional outbox mode — zero work in the request path, tailed in strict global sequence order by `event-sourcing:work` or Laravel `Ticks` (with optional `--include-queued` outbox healing and distributed `laravel::cache::lock` coordination).
- **Durable Workflow Sagas (`laravel::workflow`)** — bridge committed domain events directly to `start_workflow`, `resume_workflow`, and `cancel_workflow` reactors (surviving deploys, multi-day sleeps, and wait tokens, and **never** firing during replays).
- **Reactors & Sagas (`TypedReactor` & `RawReactor`)** — external side effects (emails, webhooks, notifications, follow-up commands) run strictly post-commit and **never during replays**, with built-in correlation & causation chaining via `EventMetadata::caused_by`.
- **Schema Upcasting (`Upcaster`, `UpcasterFn`, `UpcasterChain`)** — fixed-point multi-hop payload migrations (`v1 -> v2 -> v3`) and event renames without rewriting immutable history.
- **Snapshots (`SnapshotPolicy`, `SnapshotStore`)** — automatic interval snapshotting (`SnapshotPolicy::every(50)`) with `Aggregate::SNAPSHOT_VERSION` invalidation and safe fallback to full replay.
- **Time-Travel & Bounded-Memory Replay** — reconstruct state at any version (`load_at_version`) or timestamp (`load_at_time`), and replay/catch-up projectors in bounded chunks (`engine.replay()`).
- **First-Class Laravel Integration** — drop-in `EventSourcingServiceProvider`, `#[derive(Section)]` `EventSourcingConfig`, `tables!()` migration macro, `Inject<Repository<A>>` DI bindings, automatic `laravel::context` metadata capture, Laravel event bus bridging, controllable test clock support, OpenTelemetry-ready `tracing` spans, and 6 `event-sourcing:*` Artisan CLI commands.
- **Given-When-Then Testing DSL (`Scenario<A>` & `TestHarness`)** — zero-boilerplate synchronous aggregate specs plus an in-memory async integration harness.

## Installation

Add `laravel-rust-event-sourcing` to your `Cargo.toml`.

If your application uses a Laravel database driver (`database-sqlite`, `database-postgres`, or `database-mysql`), enable the `database` feature:

```toml
[dependencies]
laravel-rust = { version = "0.1", features = ["database-postgres"] }
laravel-rust-event-sourcing = { version = "0.1", features = ["database"] }
```

Convenience driver features (`sqlite`, `postgres`, `mysql`) are also available. Without `database`, the crate runs with zero SQL dependencies using `InMemoryEventStore` or your own custom `EventStore`.

## Quick Start

### 1. Define Your Domain Events & Aggregate

```rust
use laravel_rust_event_sourcing::domain_events;
use laravel_rust_event_sourcing::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BankAccount {
    pub opened: bool,
    pub owner: String,
    pub balance: i64,
}

#[derive(Debug, Clone)]
pub enum AccountCommand {
    Open { owner: String },
    Deposit { amount: i64 },
    Withdraw { amount: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccountEvent {
    Opened { owner: String },
    Deposited { amount: i64 },
    Withdrawn { amount: i64 },
}

domain_events!(AccountEvent {
    Opened { .. } => "account.opened",
    Deposited { .. } => "account.deposited",
    Withdrawn { .. } => "account.withdrawn",
});

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum AccountError {
    #[error("account is already open")]
    AlreadyOpen,
    #[error("account is not open")]
    NotOpen,
    #[error("insufficient funds: available {available}, requested {requested}")]
    InsufficientFunds { available: i64, requested: i64 },
}

impl Aggregate for BankAccount {
    const TYPE: &'static str = "bank_account";
    type Command = AccountCommand;
    type Event = AccountEvent;
    type Error = AccountError;

    fn handle(&self, command: Self::Command) -> std::result::Result<Vec<Self::Event>, Self::Error> {
        match command {
            AccountCommand::Open { owner } => {
                if self.opened {
                    return Err(AccountError::AlreadyOpen);
                }
                Ok(vec![AccountEvent::Opened { owner }])
            }
            AccountCommand::Deposit { amount } => {
                if !self.opened {
                    return Err(AccountError::NotOpen);
                }
                Ok(vec![AccountEvent::Deposited { amount }])
            }
            AccountCommand::Withdraw { amount } => {
                if !self.opened {
                    return Err(AccountError::NotOpen);
                }
                if self.balance < amount {
                    return Err(AccountError::InsufficientFunds {
                        available: self.balance,
                        requested: amount,
                    });
                }
                Ok(vec![AccountEvent::Withdrawn { amount }])
            }
        }
    }

    fn apply(&mut self, event: &Self::Event) {
        match event {
            AccountEvent::Opened { owner } => {
                self.opened = true;
                self.owner = owner.clone();
            }
            AccountEvent::Deposited { amount } => self.balance += amount,
            AccountEvent::Withdrawn { amount } => self.balance -= amount,
        }
    }
}
```

### 2. Add a Projector & Reactor

```rust
use laravel::db::{self, col, values};
use laravel_rust_event_sourcing::prelude::*;

pub struct AccountBalanceProjector;

impl TypedProjector for AccountBalanceProjector {
    type Event = AccountEvent;

    fn name(&self) -> &'static str {
        "account_balances"
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        &[BankAccount::TYPE]
    }

    async fn handle(&self, envelope: &EventEnvelope<AccountEvent>) -> Result<()> {
        match &envelope.event {
            AccountEvent::Opened { owner } => {
                db::table("account_balances")
                    .insert(values! {
                        account_id: envelope.aggregate_id.as_str(),
                        owner: owner.as_str(),
                        balance: 0_i64,
                    })
                    .await?;
            }
            AccountEvent::Deposited { amount } => {
                let current: i64 = db::table("account_balances")
                    .select(["balance"])
                    .filter(col("account_id").eq(envelope.aggregate_id.as_str()))
                    .first()
                    .await?
                    .unwrap_or(0);
                db::table("account_balances")
                    .filter(col("account_id").eq(envelope.aggregate_id.as_str()))
                    .update(values! { balance: current + *amount })
                    .await?;
            }
            AccountEvent::Withdrawn { amount } => {
                let current: i64 = db::table("account_balances")
                    .select(["balance"])
                    .filter(col("account_id").eq(envelope.aggregate_id.as_str()))
                    .first()
                    .await?
                    .unwrap_or(0);
                db::table("account_balances")
                    .filter(col("account_id").eq(envelope.aggregate_id.as_str()))
                    .update(values! { balance: current - *amount })
                    .await?;
            }
        }
        Ok(())
    }

    async fn reset(&self) -> Result<()> {
        db::table("account_balances").delete().await?;
        Ok(())
    }
}

pub struct SendWelcomeEmailReactor;

impl TypedReactor for SendWelcomeEmailReactor {
    type Event = AccountEvent;

    fn name(&self) -> &'static str {
        "send_welcome_email"
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        &[BankAccount::TYPE]
    }

    fn event_types(&self) -> &'static [&'static str] {
        &["account.opened"]
    }

    async fn handle(&self, envelope: &EventEnvelope<AccountEvent>) -> Result<()> {
        // External side effects run strictly post-commit and NEVER during replay.
        tracing::info!(account_id = %envelope.aggregate_id, "Sending welcome email");
        Ok(())
    }
}
```

### 3. Register the Service Provider in `src/app.rs`

```rust
use laravel::Application;
use laravel_rust_event_sourcing::prelude::*;

Application::configure()
    .with_providers(|providers| {
        providers.add(
            EventSourcingServiceProvider::new()
                .with_migrations() // automatically registers stored_events, snapshots, checkpoints
                .aggregate_with_snapshots::<BankAccount>(SnapshotPolicy::every(50))
                .transactional_projector(AccountBalanceProjector)
                .queued_reactor(SendWelcomeEmailReactor, "emails")
                .bridge_aggregate::<BankAccount>(), // dispatches EventEnvelope<AccountEvent> to laravel::event
        );
    });
```

Alternatively, define the tables explicitly in your own migration file (just like `laravel::workflow::tables!()`):

```rust
// database/migrations/2026_01_01_000001_create_event_sourcing_tables.rs
laravel_rust_event_sourcing::tables!();
```

### 4. Execute Commands in Handlers

Inject `Repository<BankAccount>` (or `EventSourcingEngine`) directly into any Axum handler, job, or console command:

```rust
use laravel::container::Inject;
use laravel::http::{Json, Path};
use laravel_rust_event_sourcing::prelude::*;

async fn deposit(
    accounts: Inject<Repository<BankAccount>>,
    Path(account_id): Path<String>,
) -> laravel::Result<Json<serde_json::Value>> {
    let committed = accounts
        .execute_with(&account_id, AccountCommand::Deposit { amount: 500 })
        .idempotency_key("stripe:evt_123") // safe against duplicate retries!
        .metadata(EventMetadata::new().with_actor("user-42"))
        .retry_on_conflict(3)
        .await
        .map_err(Error::into_http_error)?;

    Ok(Json(serde_json::json!({
        "account_id": committed.aggregate_id,
        "version": committed.version.as_u64(),
        "deduplicated": committed.deduplicated,
    })))
}
```

Or use explicit Unit-of-Work loading/saving when executing multiple commands atomically:

```rust
let mut root = accounts.load("acc-1").await?;
root.execute(AccountCommand::Open { owner: "Nikita".into() }).map_err(Error::domain)?;
root.execute(AccountCommand::Deposit { amount: 1_000 }).map_err(Error::domain)?;
accounts.save(&mut root).await?;
```

## Durable Sagas on `laravel::workflow`

Bridge committed domain events directly to Laravel Rust's durable `#[workflow]` engine — start workflows on initial events, resume wait tokens on subsequent events, and cancel on compensating events (never firing during replays):

```rust
EventSourcingServiceProvider::new()
    .aggregate::<Order>()
    .start_workflow::<Order, FulfillOrderWorkflow, _, _>("start_fulfillment", |env| {
        match &env.event {
            OrderEvent::Placed { .. } => Some(
                FulfillOrderWorkflow { order_id: env.aggregate_id.clone() }
                    .start()
                    .unique(format!("order.fulfill.{}", env.aggregate_id)),
            ),
            _ => None,
        }
    })
    .resume_workflow::<Order, PaymentPayload, _>("resume_on_payment", |env| {
        match &env.event {
            OrderEvent::PaymentCaptured { charge_id } => Some((
                format!("order:{}:payment", env.aggregate_id),
                PaymentPayload { charge_id: charge_id.clone() },
            )),
            _ => None,
        }
    })
```

## Transactional Outbox Catch-Up (`event-sourcing:work`)

Register projectors with `.catch_up_projector(...)` to keep live writes fast while tailing `stored_events` in strict global sequence order — either via a dedicated worker (`laravel event-sourcing:work`) or automatically inside your server/queue processes via Laravel ticks (`.with_catch_up_ticks(Duration::from_millis(500))`):

```bash
# Run continuously with graceful Ctrl+C / SIGTERM shutdown
laravel event-sourcing:work --batch 250 --poll-ms 500

# Drain once and also heal any lagging queued projectors (cron / CI / serverless)
laravel event-sourcing:work --once --include-queued --json
```

## Schema Upcasting

Keep your event store immutable while evolving event payloads over time. `UpcasterChain` resolves multi-hop migrations (`v1 -> v2 -> v3`) automatically regardless of registration order:

```rust
use serde_json::json;

let provider = EventSourcingServiceProvider::new()
    .upcaster(UpcasterFn::rename("account.created", "account.opened", 1, 2, |payload| {
        let holder = payload["holder"].as_str().unwrap_or("Unknown");
        Ok(json!({ "Opened": { "owner": holder } }))
    }))
    .upcaster(UpcasterFn::new("account.opened", 2, 3, |mut payload| {
        if let Some(obj) = payload["Opened"].as_object_mut() {
            obj.entry("currency").or_insert_with(|| json!("USD"));
        }
        Ok(payload)
    }));
```

## Time-Travel & Deterministic Replay

```rust
// Reconstruct aggregate state at a specific version or timestamp
let at_v5 = accounts.load_at_version("acc-1", Version::new(5)).await?;
let yesterday = accounts.load_at_time("acc-1", cutoff_timestamp).await?;

// Rebuild a projector cleanly from scratch (reactors are NEVER invoked!)
let report = engine
    .replay()
    .projector("account_balances")
    .reset(true)
    .chunk_size(500)
    .run()
    .await?;

// Or catch up incrementally from the last persisted checkpoint
engine
    .replay()
    .projector("account_balances")
    .from_checkpoint()
    .run()
    .await?;
```

## Testing with `Scenario<A>` & `TestHarness`

Test aggregate invariants synchronously with zero DB or async boilerplate:

```rust
use laravel_rust_event_sourcing::testing::Scenario;

#[test]
fn cannot_overdraw_account() {
    Scenario::<BankAccount>::given([
        AccountEvent::Opened { owner: "Nikita".into() },
        AccountEvent::Deposited { amount: 100 },
    ])
    .when(AccountCommand::Withdraw { amount: 250 })
    .then_error(AccountError::InsufficientFunds {
        available: 100,
        requested: 250,
    })
    .and_state(|account| assert_eq!(account.balance, 100));
}
```

For full async pipelines (projectors, reactors, upcasters, snapshots, replays) without a database, use `TestHarness::builder()`.

## Artisan Console Commands

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/art/cli-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="docs/art/cli-light.png" />
    <img alt="Artisan console event-sourcing:status and replay output" src="docs/art/cli-dark.png" width="100%" />
  </picture>
</p>

Registered automatically by `EventSourcingServiceProvider`:

| Command | Description |
| --- | --- |
| `event-sourcing:status [--json]` | Event store stats, snapshot count, and per-projector checkpoint & lag table |
| `event-sourcing:replay [--projector NAME] [--reset] [--from-checkpoint] [--stream ID] [--from N] [--to N] [--chunk N] [--dry-run] [--json]` | Deterministically replay stored events through projectors (never runs reactors) |
| `event-sourcing:list [--stream ID] [--aggregate-type TYPE] [--event-type TYPE] [--after N] [--limit N] [--payload] [--json]` | Inspect stored events in global sequence order |
| `event-sourcing:reset [--projector NAME \| --all] [--clear-read-model]` | Reset projector checkpoint(s) and optionally clear read models |
| `event-sourcing:snapshots [--stream ID] [--prune --keep N \| --delete]` | Inspect, prune, or delete aggregate snapshots |
| `event-sourcing:work [--projector NAME] [--include-queued] [--retry-failed] [--batch N] [--poll-ms N] [--once] [--json]` | Run the strictly ordered transactional-outbox catch-up worker |

## Configuration (`EventSourcingConfig`)

| Environment Variable | Default | Meaning |
| --- | --- | --- |
| `EVENT_SOURCING_DRIVER` | `database` *(or `memory` without `database` feature)* | Event store driver (`database` or `memory`) |
| `EVENT_SOURCING_CONNECTION` | *(default DB connection)* | Named Laravel database connection |
| `EVENT_SOURCING_EVENTS_TABLE` | `stored_events` | Append-only events table name |
| `EVENT_SOURCING_SNAPSHOTS_TABLE` | `event_sourcing_snapshots` | Aggregate snapshots table name |
| `EVENT_SOURCING_CHECKPOINTS_TABLE` | `event_sourcing_checkpoints` | Projector checkpoints table name |
| `EVENT_SOURCING_IDEMPOTENCY_TABLE` | `event_sourcing_idempotency` | Command idempotency keys table name |
| `EVENT_SOURCING_SNAPSHOT_EVERY` | `0` | Default auto-snapshot interval (`0` = disabled) |
| `EVENT_SOURCING_REPLAY_CHUNK_SIZE` | `500` | Default replay page size |
| `EVENT_SOURCING_QUEUE` | *(default queue)* | Default queue for queued projectors & reactors |
| `EVENT_SOURCING_QUEUE_CONNECTION` | *(default connection)* | Default queue connection |
| `EVENT_SOURCING_CAPTURE_CONTEXT` | `true` | Auto-merge `laravel::context::all()` into `EventMetadata` |
| `EVENT_SOURCING_DISPATCH_STORED_EVENTS` | `false` | Dispatch `StoredEventCommitted` on `laravel::event` after commits |

## License

MIT
