#![allow(missing_docs)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use laravel_rust_event_sourcing::domain_events;
use laravel_rust_event_sourcing::prelude::*;
use laravel_rust_event_sourcing::testing::{Scenario, TestHarness, verify_event_store_contract};
use serde::{Deserialize, Serialize};
use serde_json::json;

// ---------------------------------------------------------------------------
// Example Domain: BankAccount + BonusLedger (for multi-aggregate / saga tests)
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BankAccount {
    opened: bool,
    closed: bool,
    owner: String,
    currency: String,
    balance: i64,
    tx_count: u64,
}

#[derive(Debug, Clone)]
enum AccountCommand {
    Open { owner: String, currency: String },
    Deposit { amount: i64, reference: String },
    Withdraw { amount: i64 },
    Close { reason: String },
    NoOp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum AccountEvent {
    Opened { owner: String, currency: String },
    Deposited { amount: i64, reference: String },
    Withdrawn { amount: i64 },
    Closed { reason: String },
}

domain_events!(AccountEvent {
    Opened { .. } => "account.opened" @ 3,
    Deposited { .. } => "account.deposited",
    Withdrawn { .. } => "account.withdrawn",
    Closed { .. } => "account.closed",
});

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum AccountError {
    #[error("account is already open")]
    AlreadyOpen,
    #[error("account is not open")]
    NotOpen,
    #[error("account is closed")]
    Closed,
    #[error("amount must be positive")]
    NonPositiveAmount,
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
            AccountCommand::Open { owner, currency } => {
                if self.opened {
                    return Err(AccountError::AlreadyOpen);
                }
                Ok(vec![AccountEvent::Opened { owner, currency }])
            }
            AccountCommand::Deposit { amount, reference } => {
                if !self.opened {
                    return Err(AccountError::NotOpen);
                }
                if self.closed {
                    return Err(AccountError::Closed);
                }
                if amount <= 0 {
                    return Err(AccountError::NonPositiveAmount);
                }
                Ok(vec![AccountEvent::Deposited { amount, reference }])
            }
            AccountCommand::Withdraw { amount } => {
                if !self.opened {
                    return Err(AccountError::NotOpen);
                }
                if self.closed {
                    return Err(AccountError::Closed);
                }
                if amount <= 0 {
                    return Err(AccountError::NonPositiveAmount);
                }
                if self.balance < amount {
                    return Err(AccountError::InsufficientFunds {
                        available: self.balance,
                        requested: amount,
                    });
                }
                Ok(vec![AccountEvent::Withdrawn { amount }])
            }
            AccountCommand::Close { reason } => {
                if !self.opened {
                    return Err(AccountError::NotOpen);
                }
                if self.closed {
                    return Err(AccountError::Closed);
                }
                Ok(vec![AccountEvent::Closed { reason }])
            }
            AccountCommand::NoOp => Ok(Vec::new()),
        }
    }

    fn apply(&mut self, event: &Self::Event) {
        match event {
            AccountEvent::Opened { owner, currency } => {
                self.opened = true;
                self.owner = owner.clone();
                self.currency = currency.clone();
            }
            AccountEvent::Deposited { amount, .. } => {
                self.balance += amount;
                self.tx_count += 1;
            }
            AccountEvent::Withdrawn { amount } => {
                self.balance -= amount;
                self.tx_count += 1;
            }
            AccountEvent::Closed { .. } => {
                self.closed = true;
            }
        }
    }
}

/// Second aggregate using a bumped `SNAPSHOT_VERSION` for testing schema invalidation.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BankAccountV2 {
    inner: BankAccount,
}

impl Aggregate for BankAccountV2 {
    const TYPE: &'static str = BankAccount::TYPE;
    const SNAPSHOT_VERSION: u32 = 2;
    type Command = AccountCommand;
    type Event = AccountEvent;
    type Error = AccountError;

    fn handle(&self, command: Self::Command) -> std::result::Result<Vec<Self::Event>, Self::Error> {
        self.inner.handle(command)
    }

    fn apply(&mut self, event: &Self::Event) {
        self.inner.apply(event);
    }
}

/// Unrelated second aggregate type to verify multi-aggregate projector isolation.
#[derive(Debug, Default)]
struct Invoice {
    total: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum InvoiceEvent {
    Issued { total: i64 },
}

domain_events!(InvoiceEvent {
    Issued { .. } => "invoice.issued",
});

#[derive(Debug, thiserror::Error)]
#[error("invalid invoice")]
struct InvoiceError;

impl Aggregate for Invoice {
    const TYPE: &'static str = "invoice";
    type Command = i64;
    type Event = InvoiceEvent;
    type Error = InvoiceError;

    fn handle(&self, total: i64) -> std::result::Result<Vec<InvoiceEvent>, InvoiceError> {
        Ok(vec![InvoiceEvent::Issued { total }])
    }

    fn apply(&mut self, event: &InvoiceEvent) {
        let InvoiceEvent::Issued { total } = event;
        self.total = *total;
    }
}

// ---------------------------------------------------------------------------
// Projectors & Reactors used across tests
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct BalanceProjection {
    balances: Arc<Mutex<BTreeMap<String, i64>>>,
    fail_on_reference: Arc<Mutex<Option<String>>>,
}

impl TypedProjector for BalanceProjection {
    type Event = AccountEvent;

    fn name(&self) -> &'static str {
        "account_balances"
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        &[BankAccount::TYPE]
    }

    async fn handle(&self, envelope: &EventEnvelope<AccountEvent>) -> Result<()> {
        let mut map = self.balances.lock().unwrap();
        match &envelope.event {
            AccountEvent::Opened { .. } => {
                map.insert(envelope.aggregate_id.clone(), 0);
            }
            AccountEvent::Deposited { amount, reference } => {
                if self.fail_on_reference.lock().unwrap().as_deref() == Some(reference.as_str()) {
                    return Err(Error::Store("simulated projection failure".into()));
                }
                *map.entry(envelope.aggregate_id.clone()).or_insert(0) += amount;
            }
            AccountEvent::Withdrawn { amount } => {
                *map.entry(envelope.aggregate_id.clone()).or_insert(0) -= amount;
            }
            AccountEvent::Closed { .. } => {}
        }
        Ok(())
    }

    async fn reset(&self) -> Result<()> {
        self.balances.lock().unwrap().clear();
        Ok(())
    }
}

#[derive(Clone, Default)]
struct GlobalAuditLog {
    entries: Arc<Mutex<Vec<(Sequence, String, String)>>>,
}

impl RawProjector for GlobalAuditLog {
    fn name(&self) -> &'static str {
        "global_audit_log"
    }

    async fn handle(&self, event: &StoredEvent) -> Result<()> {
        self.entries.lock().unwrap().push((
            event.sequence,
            event.aggregate_type.clone(),
            event.event_type.clone(),
        ));
        Ok(())
    }

    async fn reset(&self) -> Result<()> {
        self.entries.lock().unwrap().clear();
        Ok(())
    }
}

#[derive(Clone, Default)]
struct WelcomeEmailReactor {
    sent_to: Arc<Mutex<Vec<String>>>,
    call_count: Arc<AtomicUsize>,
}

impl TypedReactor for WelcomeEmailReactor {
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
        self.call_count.fetch_add(1, Ordering::SeqCst);
        if let AccountEvent::Opened { owner, .. } = &envelope.event {
            self.sent_to.lock().unwrap().push(owner.clone());
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn scenario_dsl_verifies_aggregate_invariants_and_state() {
    Scenario::<BankAccount>::given_no_events()
        .when(AccountCommand::Open {
            owner: "Nikita".into(),
            currency: "USD".into(),
        })
        .then_events([AccountEvent::Opened {
            owner: "Nikita".into(),
            currency: "USD".into(),
        }])
        .and_state(|acc| {
            assert!(acc.opened);
            assert_eq!(acc.owner, "Nikita");
            assert_eq!(acc.balance, 0);
        });

    Scenario::<BankAccount>::given([
        AccountEvent::Opened {
            owner: "Nikita".into(),
            currency: "USD".into(),
        },
        AccountEvent::Deposited {
            amount: 100,
            reference: "init".into(),
        },
    ])
    .when(AccountCommand::Withdraw { amount: 250 })
    .then_error(AccountError::InsufficientFunds {
        available: 100,
        requested: 250,
    })
    .and_state(|acc| assert_eq!(acc.balance, 100));

    Scenario::<BankAccount>::given([AccountEvent::Opened {
        owner: "Nikita".into(),
        currency: "EUR".into(),
    }])
    .when_all([
        AccountCommand::Deposit {
            amount: 500,
            reference: "r1".into(),
        },
        AccountCommand::Withdraw { amount: 120 },
        AccountCommand::NoOp,
    ])
    .then_events([
        AccountEvent::Deposited {
            amount: 500,
            reference: "r1".into(),
        },
        AccountEvent::Withdrawn { amount: 120 },
    ])
    .then_state_eq(BankAccount {
        opened: true,
        closed: false,
        owner: "Nikita".into(),
        currency: "EUR".into(),
        balance: 380,
        tx_count: 2,
    });

    Scenario::<BankAccount>::given_no_events()
        .when(AccountCommand::NoOp)
        .then_no_events();

    Scenario::<BankAccount>::given([AccountEvent::Opened {
        owner: "Nikita".into(),
        currency: "USD".into(),
    }])
    .when_all([
        AccountCommand::Close {
            reason: "customer requested".into(),
        },
        AccountCommand::Deposit {
            amount: 10,
            reference: "after-close".into(),
        },
    ])
    .then_error(AccountError::Closed);

    assert_eq!(
        AccountEvent::Opened {
            owner: "a".into(),
            currency: "USD".into()
        }
        .event_version(),
        3
    );
    assert_eq!(AccountEvent::Withdrawn { amount: 1 }.event_version(), 1);
}

#[tokio::test]
async fn in_memory_event_store_satisfies_contract() {
    let store = InMemoryEventStore::new();
    verify_event_store_contract(&store).await;
}

#[tokio::test]
async fn repository_unit_of_work_projectors_reactors_and_replay_isolation() {
    let projection = BalanceProjection::default();
    let audit = GlobalAuditLog::default();
    let reactor = WelcomeEmailReactor::default();

    let harness = TestHarness::builder()
        .projector(projection.clone())
        .raw_projector(audit.clone())
        .reactor(reactor.clone())
        .build();

    let accounts = harness.repository::<BankAccount>();
    let invoices = harness.repository::<Invoice>();

    // Unit-of-work style: load -> execute multiple commands -> save atomically
    let mut root = accounts.load("acc-1").await.unwrap();
    assert!(root.is_new());
    root = root.with_metadata(
        EventMetadata::new()
            .with_actor("user-42")
            .with("source", "api"),
    );
    root.execute(AccountCommand::Open {
        owner: "Alice".into(),
        currency: "USD".into(),
    })
    .unwrap();
    root.execute(AccountCommand::Deposit {
        amount: 1_000,
        reference: "seed".into(),
    })
    .unwrap();
    let committed = accounts.save(&mut root).await.unwrap();
    assert_eq!(committed.len(), 2);
    assert_eq!(committed.version, Version::new(2));
    assert!(!root.has_uncommitted_events());
    assert_eq!(root.persisted_version(), Version::new(2));
    assert_eq!(
        committed.events[0].metadata.actor_id.as_deref(),
        Some("user-42")
    );

    // Interleave an unrelated aggregate to ensure typed projectors skip it cleanly
    invoices.execute("inv-1", 9_900).await.unwrap();

    // Direct execute_with + metadata
    accounts
        .execute_with("acc-1", AccountCommand::Withdraw { amount: 250 })
        .metadata(EventMetadata::new().with_correlation_id("req-99"))
        .await
        .unwrap();

    // Verify projections and reactor ran live
    assert_eq!(projection.balances.lock().unwrap().get("acc-1"), Some(&750));
    assert_eq!(audit.entries.lock().unwrap().len(), 4);
    assert_eq!(*reactor.sent_to.lock().unwrap(), vec!["Alice".to_owned()]);
    assert_eq!(reactor.call_count.load(Ordering::SeqCst), 1);

    // Corrupt projection manually, then replay with reset(true)
    projection
        .balances
        .lock()
        .unwrap()
        .insert("acc-1".into(), -9999);
    let report = harness
        .engine()
        .replay()
        .projector("account_balances")
        .reset(true)
        .chunk_size(2)
        .run()
        .await
        .unwrap();

    assert_eq!(report.events_processed, 3); // only bank_account events fetched!
    assert_eq!(report.events_handled, 3);
    assert!(!report.dry_run);
    assert_eq!(projection.balances.lock().unwrap().get("acc-1"), Some(&750));

    // Critical guarantee: reactor MUST NOT have run again during replay!
    assert_eq!(reactor.call_count.load(Ordering::SeqCst), 1);

    // Dry-run does not alter state
    projection
        .balances
        .lock()
        .unwrap()
        .insert("acc-1".into(), 123);
    let dry = harness
        .engine()
        .replay()
        .projector("account_balances")
        .reset(true)
        .dry_run(true)
        .run()
        .await
        .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.events_handled, 3);
    assert_eq!(projection.balances.lock().unwrap().get("acc-1"), Some(&123));

    // Disjoint aggregate filter returns 0 events
    let disjoint = harness
        .engine()
        .replay()
        .projector("account_balances")
        .aggregate_type("invoice")
        .run()
        .await
        .unwrap();
    assert_eq!(disjoint.events_processed, 0);
    assert_eq!(disjoint.events_handled, 0);
}

#[tokio::test]
async fn optimistic_concurrency_conflict_and_retry_on_conflict() {
    let harness = TestHarness::new();
    let accounts = harness.repository::<BankAccount>();

    accounts
        .execute(
            "acc-race",
            AccountCommand::Open {
                owner: "Bob".into(),
                currency: "USD".into(),
            },
        )
        .await
        .unwrap();

    // Manual stale save triggers ConcurrencyConflict and preserves uncommitted events on root
    let mut stale_a = accounts.load("acc-race").await.unwrap();
    let mut stale_b = accounts.load("acc-race").await.unwrap();

    stale_a
        .execute(AccountCommand::Deposit {
            amount: 100,
            reference: "a".into(),
        })
        .unwrap();
    accounts.save(&mut stale_a).await.unwrap();

    stale_b
        .execute(AccountCommand::Deposit {
            amount: 200,
            reference: "b".into(),
        })
        .unwrap();
    let err = accounts.save(&mut stale_b).await.unwrap_err();
    assert!(err.is_concurrency_conflict());
    assert_eq!(err.into_http_error().status(), 409);
    // Uncommitted event was restored onto stale_b after failure
    assert_eq!(stale_b.uncommitted_events().len(), 1);

    // Concurrent tasks using retry_on_conflict all succeed with zero lost updates
    let mut handles = Vec::new();
    for i in 0..10 {
        let repo = accounts.clone();
        handles.push(tokio::spawn(async move {
            repo.execute_with(
                "acc-race",
                AccountCommand::Deposit {
                    amount: 10,
                    reference: format!("concurrent-{i}"),
                },
            )
            .retry_on_conflict(8)
            .await
            .unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let final_acc = accounts.load("acc-race").await.unwrap();
    assert_eq!(final_acc.state().balance, 200); // 100 + 10 * 10
    assert_eq!(final_acc.persisted_version(), Version::new(12));

    // Also exercise update_with_retries with a multi-command async closure
    accounts
        .update_with_retries("acc-race", 5, async |root| {
            root.execute(AccountCommand::Deposit {
                amount: 50,
                reference: "uow-1".into(),
            })
            .map_err(Error::domain)?;
            root.execute(AccountCommand::Withdraw { amount: 20 })
                .map_err(Error::domain)?;
            Ok(())
        })
        .await
        .unwrap();

    let after_uow = accounts.load("acc-race").await.unwrap();
    assert_eq!(after_uow.state().balance, 230);
    assert_eq!(after_uow.persisted_version(), Version::new(14));
}

#[tokio::test]
async fn multi_hop_upcasting_event_rename_and_cycle_guard() {
    // Register v2->v3 BEFORE v1->v2 to prove registration order doesn't matter!
    let v2_to_v3 = UpcasterFn::new("account.opened", 2, 3, |mut payload| {
        if let Some(opened) = payload.get_mut("Opened").and_then(|v| v.as_object_mut()) {
            opened.entry("currency").or_insert_with(|| json!("USD"));
        }
        Ok(payload)
    });
    let v1_rename_to_v2 =
        UpcasterFn::rename("account.created", "account.opened", 1, 2, |payload| {
            let holder = payload
                .get("holder")
                .and_then(|v| v.as_str())
                .unwrap_or("Unknown");
            Ok(json!({ "Opened": { "owner": holder } }))
        });

    let harness = TestHarness::builder()
        .upcaster(v2_to_v3)
        .upcaster(v1_rename_to_v2)
        .build();

    // Append legacy v1 event directly into the event store
    let stream = StreamId::for_aggregate::<BankAccount>("acc-legacy");
    harness
        .event_store()
        .append(
            &stream,
            BankAccount::TYPE,
            "acc-legacy",
            ExpectedVersion::NoStream,
            vec![NewEvent::new(
                "account.created",
                1,
                json!({ "holder": "Legacy Ada" }),
                EventMetadata::new(),
            )],
        )
        .await
        .unwrap();

    // Loading aggregate transparently upcasts v1 -> v2 -> v3!
    let accounts = harness.repository::<BankAccount>();
    let root = accounts.load("acc-legacy").await.unwrap();
    assert!(root.state().opened);
    assert_eq!(root.state().owner, "Legacy Ada");
    assert_eq!(root.state().currency, "USD");

    // Verify buggy non-advancing upcaster fails cleanly instead of hanging
    struct BadUpcaster;
    impl Upcaster for BadUpcaster {
        fn supports(&self, event_type: &str, event_version: u32) -> bool {
            event_type == "loop.event" && event_version == 1
        }
        fn upcast(&self, event: RawEvent) -> Result<RawEvent> {
            Ok(event) // forgot to increment version!
        }
    }
    let mut chain = UpcasterChain::new();
    chain.register(BadUpcaster);
    let err = chain
        .upcast(RawEvent {
            event_type: "loop.event".into(),
            event_version: 1,
            payload: json!({}),
            metadata: EventMetadata::new(),
        })
        .unwrap_err();
    assert!(matches!(err, Error::Upcast { .. }));
}

#[tokio::test]
async fn snapshots_auto_policy_version_invalidation_and_time_travel() {
    let harness = TestHarness::new();
    let accounts = harness.repository_with_snapshots::<BankAccount>(SnapshotPolicy::every(3));

    accounts
        .execute(
            "acc-snap",
            AccountCommand::Open {
                owner: "Clara".into(),
                currency: "GBP".into(),
            },
        )
        .await
        .unwrap();

    // Deposit 5 times -> versions 2, 3 (snapshot!), 4, 5, 6 (snapshot!)
    let mut mid_time = None;
    for i in 1..=5 {
        let committed = accounts
            .execute(
                "acc-snap",
                AccountCommand::Deposit {
                    amount: i * 10,
                    reference: format!("d{i}"),
                },
            )
            .await
            .unwrap();
        if i == 2 {
            mid_time = Some(committed.events[0].occurred_at);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    let stream = StreamId::for_aggregate::<BankAccount>("acc-snap");
    let latest_snap = harness
        .snapshot_store()
        .load(&stream)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest_snap.aggregate_version, Version::new(6));
    assert_eq!(harness.snapshot_store().count().await.unwrap(), 2); // v3 and v6

    // Add one more event after snapshot v6 -> version 7
    accounts
        .execute("acc-snap", AccountCommand::Withdraw { amount: 50 })
        .await
        .unwrap();

    // Load combines snapshot v6 + tail event v7
    let current = accounts.load("acc-snap").await.unwrap();
    assert_eq!(current.persisted_version(), Version::new(7));
    assert_eq!(current.state().balance, 100); // 10+20+30+40+50 - 50

    // Time travel by version: version 3 had Open + Deposit(10) + Deposit(20) = 30
    let at_v3 = accounts
        .load_at_version("acc-snap", Version::new(3))
        .await
        .unwrap();
    assert_eq!(at_v3.persisted_version(), Version::new(3));
    assert_eq!(at_v3.state().balance, 30);

    // Time travel by timestamp
    let at_mid = accounts
        .load_at_time("acc-snap", mid_time.unwrap())
        .await
        .unwrap();
    assert_eq!(at_mid.state().balance, 30);

    // Schema version bump: BankAccountV2 has SNAPSHOT_VERSION = 2, so stale v1 snapshot is
    // safely ignored and state rebuilds cleanly from events!
    let v2_repo = harness.repository_with_snapshots::<BankAccountV2>(SnapshotPolicy::Never);
    let rebuilt = v2_repo.load("acc-snap").await.unwrap();
    assert_eq!(rebuilt.state().inner.balance, 100);
    assert_eq!(rebuilt.persisted_version(), Version::new(7));

    // Prune older snapshots keeping latest 1
    let pruned = harness
        .snapshot_store()
        .prune_stream(&stream, 1)
        .await
        .unwrap();
    assert_eq!(pruned, 1);
    assert_eq!(harness.snapshot_store().count().await.unwrap(), 1);
}

#[tokio::test]
async fn failing_projector_records_failed_checkpoint_and_catches_up_from_checkpoint() {
    let projection = BalanceProjection::default();
    *projection.fail_on_reference.lock().unwrap() = Some("boom".into());

    let harness = TestHarness::builder().projector(projection.clone()).build();
    let accounts = harness.repository::<BankAccount>();

    accounts
        .execute(
            "acc-fail",
            AccountCommand::Open {
                owner: "Dan".into(),
                currency: "USD".into(),
            },
        )
        .await
        .unwrap();

    // This deposit persists to event store, then sync projector fails and records Failed checkpoint
    let err = accounts
        .execute(
            "acc-fail",
            AccountCommand::Deposit {
                amount: 500,
                reference: "boom".into(),
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::ProjectorFailed { .. }));

    let status = harness.engine().status().await.unwrap();
    assert_eq!(status.projectors[0].status, CheckpointStatus::Failed);
    assert_eq!(status.projectors[0].last_sequence, Sequence::new(1));
    assert_eq!(status.projectors[0].pending_events, 1);
    assert!(status.projectors[0].last_error.is_some());

    // Fix the failure and catch up from checkpoint!
    *projection.fail_on_reference.lock().unwrap() = None;
    let catchup = harness
        .engine()
        .replay()
        .projector("account_balances")
        .from_checkpoint()
        .run()
        .await
        .unwrap();
    assert_eq!(catchup.events_processed, 1);
    assert_eq!(
        projection.balances.lock().unwrap().get("acc-fail"),
        Some(&500)
    );

    let recovered = harness.engine().status().await.unwrap();
    assert_eq!(recovered.projectors[0].status, CheckpointStatus::Active);
    assert_eq!(recovered.projectors[0].pending_events, 0);
    assert!(recovered.projectors[0].last_error.is_none());
}

#[tokio::test]
async fn saga_causation_and_correlation_chain() {
    type CapturedIds = Arc<Mutex<Option<(Option<String>, Option<String>)>>>;

    let seen_causation: CapturedIds = Arc::new(Mutex::new(None));
    let seen_clone = Arc::clone(&seen_causation);
    let triggered = Arc::new(AtomicBool::new(false));
    let triggered_clone = Arc::clone(&triggered);

    struct CaptureMetaProjector {
        seen: CapturedIds,
    }
    impl RawProjector for CaptureMetaProjector {
        fn name(&self) -> &'static str {
            "capture_invoice_meta"
        }
        fn aggregate_types(&self) -> &'static [&'static str] {
            &[Invoice::TYPE]
        }
        async fn handle(&self, event: &StoredEvent) -> Result<()> {
            *self.seen.lock().unwrap() = Some((
                event.metadata.correlation_id.clone(),
                event.metadata.causation_id.clone(),
            ));
            Ok(())
        }
    }

    let harness = TestHarness::builder()
        .raw_projector(CaptureMetaProjector { seen: seen_clone })
        .build();

    let accounts = harness.repository::<BankAccount>();
    let invoices = harness.repository::<Invoice>();

    let committed = accounts
        .execute_with(
            "acc-saga",
            AccountCommand::Open {
                owner: "Eve".into(),
                currency: "USD".into(),
            },
        )
        .metadata(EventMetadata::new().with_correlation_id("corr-abc"))
        .await
        .unwrap();

    let opening_envelope = &committed.events[0];
    // Simulate a saga issuing a downstream command caused by the opening event
    invoices
        .execute_with("inv-welcome", 0)
        .metadata(EventMetadata::new().caused_by(opening_envelope))
        .await
        .unwrap();
    triggered_clone.store(true, Ordering::SeqCst);

    assert!(triggered.load(Ordering::SeqCst));
    let (corr, caus) = seen_causation.lock().unwrap().clone().unwrap();
    assert_eq!(corr.as_deref(), Some("corr-abc"));
    assert_eq!(
        caus.as_deref(),
        Some(opening_envelope.event_id.to_string().as_str())
    );
}

#[test]
fn duplicate_projector_and_reactor_names_are_rejected() {
    let err = EventSourcingEngine::builder()
        .projector(BalanceProjection::default())
        .projector(BalanceProjection::default())
        .build()
        .unwrap_err();
    assert!(matches!(err, Error::InvalidConfig(_)));

    let err = EventSourcingEngine::builder()
        .reactor(WelcomeEmailReactor::default())
        .reactor(WelcomeEmailReactor::default())
        .build()
        .unwrap_err();
    assert!(matches!(err, Error::InvalidConfig(_)));
}

#[tokio::test]
async fn idempotency_keys_deduplicate_retries_and_reject_cross_stream_reuse() {
    let projection = BalanceProjection::default();
    let reactor = WelcomeEmailReactor::default();

    let harness = TestHarness::builder()
        .projector(projection.clone())
        .reactor(reactor.clone())
        .build();
    let accounts = harness.repository::<BankAccount>();

    // Open account with idempotency key
    let first_open = accounts
        .execute_with(
            "acc-idem-1",
            AccountCommand::Open {
                owner: "Grace".into(),
                currency: "USD".into(),
            },
        )
        .idempotency_key("open-grace-1")
        .await
        .unwrap();
    assert!(!first_open.deduplicated);
    assert_eq!(first_open.len(), 1);
    assert_eq!(reactor.call_count.load(Ordering::SeqCst), 1);

    // Retry with same idempotency key on same stream: returns original event, does NOT
    // re-run reactor or fail with AccountError::AlreadyOpen (wait: if loaded state already
    // opened, let's test deposit where handle() would succeed and double-charge without idempotency!)
    let first_dep = accounts
        .execute_with(
            "acc-idem-1",
            AccountCommand::Deposit {
                amount: 500,
                reference: "stripe-ch-1".into(),
            },
        )
        .idempotency_key("stripe:ch_1")
        .await
        .unwrap();
    assert!(!first_dep.deduplicated);
    assert_eq!(first_dep.version, Version::new(2));
    assert_eq!(
        projection.balances.lock().unwrap().get("acc-idem-1"),
        Some(&500)
    );

    // Exact retry of the same webhook/command -> deduplicated, balance stays 500 (NOT 1000!)
    let dup_dep = accounts
        .execute_with(
            "acc-idem-1",
            AccountCommand::Deposit {
                amount: 500,
                reference: "stripe-ch-1".into(),
            },
        )
        .idempotency_key("stripe:ch_1")
        .await
        .unwrap();
    assert!(dup_dep.deduplicated);
    assert_eq!(dup_dep.version, Version::new(2));
    assert_eq!(dup_dep.events.len(), 1);
    assert_eq!(dup_dep.events[0].event_id, first_dep.events[0].event_id);
    assert_eq!(
        projection.balances.lock().unwrap().get("acc-idem-1"),
        Some(&500)
    );
    assert_eq!(
        accounts.load("acc-idem-1").await.unwrap().state().balance,
        500
    );
    harness.assert_event_count(2);

    // Multi-event unit-of-work save_idempotent deduplicates all events atomically
    let mut root = accounts.load("acc-idem-1").await.unwrap();
    root.execute(AccountCommand::Deposit {
        amount: 100,
        reference: "multi-1".into(),
    })
    .unwrap();
    root.execute(AccountCommand::Deposit {
        amount: 200,
        reference: "multi-2".into(),
    })
    .unwrap();
    let multi_first = accounts
        .save_idempotent(
            &mut root,
            ExpectedVersion::Exact(Version::new(2)),
            Some("batch-key-1"),
        )
        .await
        .unwrap();
    assert!(!multi_first.deduplicated);
    assert_eq!(multi_first.len(), 2);
    assert_eq!(
        projection.balances.lock().unwrap().get("acc-idem-1"),
        Some(&800)
    );

    let mut root_retry = accounts.load("acc-idem-1").await.unwrap();
    root_retry
        .execute(AccountCommand::Deposit {
            amount: 100,
            reference: "multi-1".into(),
        })
        .unwrap();
    let multi_dup = accounts
        .save_idempotent(
            &mut root_retry,
            ExpectedVersion::Exact(Version::new(4)),
            Some("batch-key-1"),
        )
        .await
        .unwrap();
    assert!(multi_dup.deduplicated);
    assert_eq!(multi_dup.len(), 2);
    assert_eq!(
        projection.balances.lock().unwrap().get("acc-idem-1"),
        Some(&800)
    );

    // Reusing an existing idempotency key on a DIFFERENT stream fails with IdempotencyConflict (409)
    let cross_err = accounts
        .execute_with(
            "acc-idem-2",
            AccountCommand::Open {
                owner: "Other".into(),
                currency: "USD".into(),
            },
        )
        .idempotency_key("stripe:ch_1")
        .await
        .unwrap_err();
    assert!(cross_err.is_idempotency_conflict());
    assert_eq!(cross_err.into_http_error().status(), 409);
}

#[tokio::test]
async fn catch_up_worker_drains_in_order_handles_paused_and_failed_and_shuts_down() {
    let projection = BalanceProjection::default();
    let harness = TestHarness::builder()
        .catch_up_projector(projection.clone())
        .build();
    let accounts = harness.repository::<BankAccount>();

    // Committing events does NOT execute CatchUp projector during the write path
    accounts
        .execute(
            "acc-cu",
            AccountCommand::Open {
                owner: "Alan".into(),
                currency: "USD".into(),
            },
        )
        .await
        .unwrap();
    accounts
        .execute(
            "acc-cu",
            AccountCommand::Deposit {
                amount: 300,
                reference: "d1".into(),
            },
        )
        .await
        .unwrap();
    accounts
        .execute("acc-cu", AccountCommand::Withdraw { amount: 75 })
        .await
        .unwrap();

    assert!(projection.balances.lock().unwrap().is_empty());
    let before = harness.engine().status().await.unwrap();
    assert_eq!(before.projectors[0].mode, "catch_up");
    assert_eq!(before.projectors[0].pending_events, 3);

    // Drain in small batches (batch_size = 2) -> strict ascending sequence order!
    let report = harness
        .engine()
        .catch_up()
        .batch_size(2)
        .run_once()
        .await
        .unwrap();
    assert_eq!(
        report.projectors_polled,
        vec!["account_balances".to_owned()]
    );
    assert_eq!(report.events_processed, 3);
    assert_eq!(report.events_handled, 3);
    assert!(report.errors.is_empty());
    assert_eq!(
        projection.balances.lock().unwrap().get("acc-cu"),
        Some(&225)
    );

    let after = harness.engine().status().await.unwrap();
    assert_eq!(after.projectors[0].pending_events, 0);
    assert_eq!(after.projectors[0].last_sequence, Sequence::new(3));

    // Simulate failure on next event -> marks checkpoint Failed and records error
    *projection.fail_on_reference.lock().unwrap() = Some("poison".into());
    accounts
        .execute(
            "acc-cu",
            AccountCommand::Deposit {
                amount: 100,
                reference: "poison".into(),
            },
        )
        .await
        .unwrap();

    let fail_report = harness.engine().catch_up().run_once().await.unwrap();
    assert_eq!(fail_report.errors.len(), 1);
    assert_eq!(fail_report.errors[0].sequence, Sequence::new(4));

    // Next pass skips Failed projector unless retry_failed(true) is passed
    let skip_report = harness.engine().catch_up().run_once().await.unwrap();
    assert_eq!(
        skip_report.projectors_skipped_status,
        vec!["account_balances".to_owned()]
    );

    // Fix projector and retry_failed(true) -> drains cleanly!
    *projection.fail_on_reference.lock().unwrap() = None;
    let recovered = harness
        .engine()
        .catch_up()
        .retry_failed(true)
        .run_once()
        .await
        .unwrap();
    assert_eq!(recovered.events_handled, 1);
    assert_eq!(
        projection.balances.lock().unwrap().get("acc-cu"),
        Some(&325)
    );

    // Verify run_until drains events and exits promptly on shutdown signal
    accounts
        .execute(
            "acc-cu",
            AccountCommand::Deposit {
                amount: 25,
                reference: "async-loop".into(),
            },
        )
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let engine = harness.engine().clone();
    let worker_handle = tokio::spawn(async move {
        engine
            .catch_up()
            .run_until(
                async {
                    let _ = rx.await;
                },
                std::time::Duration::from_millis(20),
            )
            .await
            .unwrap()
    });
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    let _ = tx.send(());
    let loop_report = worker_handle.await.unwrap();
    assert_eq!(loop_report.events_handled, 1);
    assert_eq!(
        projection.balances.lock().unwrap().get("acc-cu"),
        Some(&350)
    );
}
