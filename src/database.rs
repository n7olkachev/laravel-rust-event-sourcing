//! Laravel SQL database backends for events, snapshots, checkpoints, and schema migrations.
//!
//! Works across SQLite, PostgreSQL, and MySQL / MariaDB via `laravel::db`.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::future::BoxFuture;
use jiff::Timestamp;
use laravel::db::{
    Builder, Connection, DatabaseManager, ErrorKind, FromRow, Transaction, col,
    is_unique_violation, values,
};
use uuid::Uuid;

use crate::checkpoint::{Checkpoint, CheckpointStatus, CheckpointStore};
use crate::error::{Error, Result};
use crate::snapshot::{SnapshotStore, StoredSnapshot};
use crate::store::{AllEventsQuery, AppendOutcome, EventStore, StreamQuery};
use crate::types::{
    EventMetadata, ExpectedVersion, NewEvent, Sequence, StoreStats, StoredEvent, StreamId,
    StreamSummary, Version, now_timestamp,
};

/// Default table name for stored domain events.
pub const DEFAULT_EVENTS_TABLE: &str = "stored_events";

/// Default table name for aggregate snapshots.
pub const DEFAULT_SNAPSHOTS_TABLE: &str = "event_sourcing_snapshots";

/// Default table name for projector checkpoints.
pub const DEFAULT_CHECKPOINTS_TABLE: &str = "event_sourcing_checkpoints";

/// Default table name for command idempotency keys.
pub const DEFAULT_IDEMPOTENCY_TABLE: &str = "event_sourcing_idempotency";

/// Table names used by the SQL event sourcing stores and migrations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableNames {
    /// Table holding append-only domain events (default: `"stored_events"`).
    pub events: String,
    /// Table holding aggregate snapshots (default: `"event_sourcing_snapshots"`).
    pub snapshots: String,
    /// Table holding projector checkpoints (default: `"event_sourcing_checkpoints"`).
    pub checkpoints: String,
    /// Table holding command idempotency keys (default: `"event_sourcing_idempotency"`).
    pub idempotency: String,
}

impl Default for TableNames {
    fn default() -> Self {
        Self {
            events: DEFAULT_EVENTS_TABLE.to_owned(),
            snapshots: DEFAULT_SNAPSHOTS_TABLE.to_owned(),
            checkpoints: DEFAULT_CHECKPOINTS_TABLE.to_owned(),
            idempotency: DEFAULT_IDEMPOTENCY_TABLE.to_owned(),
        }
    }
}

impl TableNames {
    /// Validates that every configured table name is a safe SQL identifier (or `schema.table`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if any table name contains unsafe characters.
    pub fn validate(&self) -> Result<()> {
        validate_table_name(&self.events)?;
        validate_table_name(&self.snapshots)?;
        validate_table_name(&self.checkpoints)?;
        validate_table_name(&self.idempotency)?;
        Ok(())
    }
}

/// Validates that `name` is an ASCII identifier or `schema.table` pair.
pub(crate) fn validate_table_name(name: &str) -> Result<()> {
    let valid_part = |part: &str| {
        let mut chars = part.chars();
        let Some(first) = chars.next() else {
            return false;
        };
        (first.is_ascii_alphabetic() || first == '_')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    };

    let mut parts = name.split('.');
    let valid = match (parts.next(), parts.next(), parts.next()) {
        (Some(table), None, None) => valid_part(table),
        (Some(schema), Some(table), None) => valid_part(schema) && valid_part(table),
        _ => false,
    };

    if valid {
        Ok(())
    } else {
        Err(Error::InvalidConfig(format!(
            "table name `{name}` must contain only ASCII letters, digits, underscores, and an optional schema prefix"
        )))
    }
}

/// Creates the default event sourcing tables (`stored_events`, `event_sourcing_snapshots`,
/// and `event_sourcing_checkpoints`) inside a Laravel database migration transaction.
///
/// # Errors
///
/// Returns any error produced by the database schema builder.
pub async fn create_tables(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    create_tables_with_names(tx, &TableNames::default()).await
}

/// Extracts the unqualified table name from an optional `schema.table` path for safe index naming.
fn unqualified_name(table: &str) -> &str {
    table.rsplit('.').next().unwrap_or(table)
}

/// Creates the event sourcing tables with custom [`TableNames`] inside a migration transaction.
///
/// # Errors
///
/// Returns an error if table names are invalid or if DDL execution fails.
pub async fn create_tables_with_names(
    tx: &mut Transaction<'_>,
    tables: &TableNames,
) -> laravel::Result<()> {
    tables.validate().map_err(laravel::Error::from)?;

    let events_prefix = unqualified_name(&tables.events).to_owned();
    let snaps_prefix = unqualified_name(&tables.snapshots).to_owned();

    tx.schema()
        .create(tables.events.as_str(), |table| {
            table.id();
            table.string("event_id").length(36).unique();
            table.string("stream_id");
            table.string("aggregate_type");
            table.string("aggregate_id");
            table.big_integer("aggregate_version");
            table.string("event_type");
            table.integer("event_version").default(1);
            table.long_text("payload");
            table.long_text("metadata");
            table.timestamp("occurred_at");

            table
                .unique(["stream_id", "aggregate_version"])
                .name(format!("{events_prefix}_stream_ver_uq"));
            table
                .index(["aggregate_type", "id"])
                .name(format!("{events_prefix}_agg_id_idx"));
            table
                .index(["event_type", "id"])
                .name(format!("{events_prefix}_type_id_idx"));
            table
                .index(["aggregate_type", "aggregate_id", "aggregate_version"])
                .name(format!("{events_prefix}_agg_ver_idx"));
            table
                .index("occurred_at")
                .name(format!("{events_prefix}_occurred_idx"));
        })
        .await?;

    tx.schema()
        .create(tables.snapshots.as_str(), |table| {
            table.id();
            table.string("stream_id");
            table.string("aggregate_type");
            table.string("aggregate_id");
            table.big_integer("aggregate_version");
            table.integer("snapshot_version").default(1);
            table.long_text("state");
            table.timestamp("created_at");

            table
                .unique(["stream_id", "aggregate_version"])
                .name(format!("{snaps_prefix}_stream_ver_uq"));
            table
                .index(["aggregate_type", "aggregate_id"])
                .name(format!("{snaps_prefix}_agg_idx"));
        })
        .await?;

    tx.schema()
        .create(tables.checkpoints.as_str(), |table| {
            table.string("projector").primary();
            table.big_integer("last_sequence").default(0);
            table.string("status").length(32).default("active");
            table.text("last_error").nullable();
            table.timestamp("updated_at");
        })
        .await?;

    create_idempotency_table_named(tx, tables.idempotency.as_str()).await
}

/// Creates the default `event_sourcing_idempotency` table if it does not already exist.
///
/// Safe to call from forward-only upgrade migrations on existing installations.
///
/// # Errors
///
/// Returns any schema error from the database.
pub async fn create_idempotency_table(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    create_idempotency_table_named(tx, DEFAULT_IDEMPOTENCY_TABLE).await
}

/// Creates a custom-named command idempotency table if it does not already exist.
///
/// # Errors
///
/// Returns an error if `table_name` is invalid or DDL fails.
pub async fn create_idempotency_table_named(
    tx: &mut Transaction<'_>,
    table_name: &str,
) -> laravel::Result<()> {
    validate_table_name(table_name).map_err(laravel::Error::from)?;
    if tx.schema().has_table(table_name).await? {
        return Ok(());
    }
    tx.schema()
        .create(table_name, |table| {
            table.string("idempotency_key").primary();
            table.string("stream_id").index();
            table.big_integer("aggregate_version").default(0);
            table.text("sequences");
            table.timestamp("created_at");
        })
        .await
}

laravel::db::migrations!(fn migrations = "database/migrations");

/// Returns the built-in package [`Migrations`](laravel::db::Migrations) containing the
/// default event sourcing tables migration.
#[must_use]
pub fn package_migrations() -> laravel::db::Migrations {
    migrations()
}

/// Returns `true` for database-level transient lock/deadlock/serialization errors that are
/// safe to retry cleanly after rollback:
/// - SQLite `SQLITE_BUSY` (`5`) and `SQLITE_LOCKED` (`6`)
/// - PostgreSQL `serialization_failure` (`40001`) and `deadlock_detected` (`40P01`)
/// - MySQL / MariaDB deadlock (`1213`), lock wait timeout (`1205`), and record changed (`1020`)
fn is_transient_lock_error(error: &laravel::Error) -> bool {
    let Some(db_err) = error.downcast_ref::<laravel::db::DatabaseError>() else {
        return false;
    };
    let Some(server) = db_err.as_server_error() else {
        return false;
    };
    matches!(
        server.kind,
        ErrorKind::Busy | ErrorKind::Locked | ErrorKind::Deadlock | ErrorKind::SerializationFailure
    ) || matches!(server.mysql_errno, Some(1020 | 1205 | 1213))
}

/// Runs `work` inside a database transaction on `connection`, preserving exact [`Error`] variants
/// if `work` fails and triggers a rollback, and returning whether this was a root transaction
/// (`tx.level() == 1`) vs a nested savepoint.
async fn run_preserved_transaction<T, F>(connection: &Connection, work: F) -> (Result<T>, bool)
where
    T: Send + 'static,
    F: std::future::Future<Output = Result<T>> + Send,
{
    let captured: Arc<Mutex<Option<Error>>> = Arc::new(Mutex::new(None));
    let captured_ref = Arc::clone(&captured);
    let is_root = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let is_root_ref = Arc::clone(&is_root);

    let outcome = connection
        .transaction(async move |tx| {
            is_root_ref.store(tx.level() == 1, std::sync::atomic::Ordering::Relaxed);
            match work.await {
                Ok(value) => Ok(value),
                Err(err) => {
                    *captured_ref.lock().unwrap_or_else(PoisonError::into_inner) = Some(err);
                    Err(laravel::Error::msg("event sourcing transaction aborted"))
                }
            }
        })
        .await;

    let was_root = is_root.load(std::sync::atomic::Ordering::Relaxed);
    let result = match outcome {
        Ok(value) => Ok(value),
        Err(laravel_err) => {
            if let Some(err) = captured
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                Err(err)
            } else {
                Err(Error::Laravel(laravel_err))
            }
        }
    };
    (result, was_root)
}

fn resolve_connection(database: &DatabaseManager, connection: Option<&str>) -> Result<Connection> {
    let conn = match connection {
        Some(name) => database.connection(name),
        None => database.default_connection(),
    };
    conn.map_err(Error::Laravel)
}

#[derive(Debug, FromRow)]
struct EventRow {
    id: i64,
    event_id: String,
    stream_id: String,
    aggregate_type: String,
    aggregate_id: String,
    aggregate_version: i64,
    event_type: String,
    event_version: i32,
    payload: String,
    metadata: String,
    occurred_at: Timestamp,
}

impl EventRow {
    fn into_stored(self) -> Result<StoredEvent> {
        let event_id = Uuid::parse_str(&self.event_id).map_err(|err| {
            Error::Store(format!(
                "invalid event_id `{}` at sequence {}: {err}",
                self.event_id, self.id
            ))
        })?;
        let payload: serde_json::Value = serde_json::from_str(&self.payload).map_err(|err| {
            Error::Store(format!(
                "invalid JSON payload at sequence {}: {err}",
                self.id
            ))
        })?;
        let metadata: EventMetadata = if self.metadata.trim().is_empty() {
            EventMetadata::default()
        } else {
            serde_json::from_str(&self.metadata).map_err(|err| {
                Error::Store(format!(
                    "invalid JSON metadata at sequence {}: {err}",
                    self.id
                ))
            })?
        };

        Ok(StoredEvent {
            sequence: Sequence::from_i64(self.id),
            event_id,
            stream_id: StreamId::new(self.stream_id),
            aggregate_type: self.aggregate_type,
            aggregate_id: self.aggregate_id,
            aggregate_version: Version::from_i64(self.aggregate_version),
            event_type: self.event_type,
            event_version: u32::try_from(self.event_version).unwrap_or(1),
            payload,
            metadata,
            occurred_at: self.occurred_at,
        })
    }
}

#[derive(Debug, FromRow)]
struct StreamSummaryRow {
    stream_id: String,
    aggregate_type: String,
    aggregate_id: String,
    version: i64,
    event_count: i64,
    last_occurred_at: Timestamp,
}

#[derive(Debug, FromRow)]
struct IdempotencyRow {
    stream_id: String,
    sequences: String,
}

/// SQL [`EventStore`] backed by Laravel's [`DatabaseManager`] (SQLite, PostgreSQL, MySQL).
#[derive(Debug, Clone)]
pub struct DatabaseEventStore {
    database: Arc<DatabaseManager>,
    connection: Option<String>,
    table: String,
    idempotency_table: String,
}

impl DatabaseEventStore {
    /// Creates a new `DatabaseEventStore` using the given events table and the default
    /// `event_sourcing_idempotency` table.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `table` is not a valid SQL identifier.
    pub fn new(
        database: impl Into<Arc<DatabaseManager>>,
        connection: Option<String>,
        table: impl Into<String>,
    ) -> Result<Self> {
        let table = table.into();
        validate_table_name(&table)?;
        Ok(Self {
            database: database.into(),
            connection,
            table,
            idempotency_table: DEFAULT_IDEMPOTENCY_TABLE.to_owned(),
        })
    }

    /// Configures a custom command idempotency table name.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `table` is not a valid SQL identifier.
    pub fn with_idempotency_table(mut self, table: impl Into<String>) -> Result<Self> {
        let table = table.into();
        validate_table_name(&table)?;
        self.idempotency_table = table;
        Ok(self)
    }

    fn connection(&self) -> Result<Connection> {
        resolve_connection(&self.database, self.connection.as_deref())
    }

    fn events(&self) -> Result<Builder> {
        Ok(self.connection()?.table(self.table.as_str()))
    }

    async fn resolve_existing_idempotency(
        &self,
        key: &str,
        requested_stream: &StreamId,
    ) -> Result<Option<AppendOutcome>> {
        let conn = self.connection()?;
        let row: Option<IdempotencyRow> = conn
            .table(self.idempotency_table.as_str())
            .select(["stream_id", "sequences"])
            .filter(col("idempotency_key").eq(key))
            .use_write_connection()
            .first()
            .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let existing_stream = StreamId::new(row.stream_id);
        if &existing_stream != requested_stream {
            return Err(Error::IdempotencyConflict {
                key: key.to_owned(),
                existing_stream,
                requested_stream: requested_stream.clone(),
            });
        }
        let seqs: Vec<u64> = serde_json::from_str(&row.sequences).map_err(|err| {
            Error::Store(format!(
                "invalid idempotency sequences JSON for `{key}`: {err}"
            ))
        })?;
        let sequences: Vec<Sequence> = seqs.into_iter().map(Sequence::new).collect();
        let events = EventStore::load_by_sequences(self, &sequences).await?;
        Ok(Some(AppendOutcome::deduplicated(events)))
    }
}

impl EventStore for DatabaseEventStore {
    async fn append(
        &self,
        stream_id: &StreamId,
        aggregate_type: &str,
        aggregate_id: &str,
        expected: ExpectedVersion,
        events: Vec<NewEvent>,
    ) -> Result<Vec<StoredEvent>> {
        let outcome = EventStore::append_idempotent(
            self,
            stream_id,
            aggregate_type,
            aggregate_id,
            expected,
            None,
            events,
        )
        .await?;
        Ok(outcome.events)
    }

    async fn append_idempotent(
        &self,
        stream_id: &StreamId,
        aggregate_type: &str,
        aggregate_id: &str,
        expected: ExpectedVersion,
        idempotency_key: Option<&str>,
        events: Vec<NewEvent>,
    ) -> Result<AppendOutcome> {
        let connection = self.connection()?;
        let table = self.table.clone();
        let idempotency_table = self.idempotency_table.clone();
        let stream_id_owned = stream_id.clone();
        let aggregate_type_owned = aggregate_type.to_owned();
        let aggregate_id_owned = aggregate_id.to_owned();
        let key_owned = idempotency_key.map(str::to_owned);

        let mut attempt = 0_u32;
        let max_lock_retries = 6_u32;

        loop {
            let events_clone = events.clone();
            let idempotency_raced = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let raced_ref = Arc::clone(&idempotency_raced);

            let (tx_outcome, was_root) = run_preserved_transaction(&connection, async {
                if let Some(ref key) = key_owned {
                    let existing: Option<IdempotencyRow> = connection
                        .table(idempotency_table.as_str())
                        .select(["stream_id", "sequences"])
                        .filter(col("idempotency_key").eq(key.as_str()))
                        .use_write_connection()
                        .first()
                        .await?;
                    if let Some(row) = existing {
                        let existing_stream = StreamId::new(row.stream_id);
                        if existing_stream != stream_id_owned {
                            return Err(Error::IdempotencyConflict {
                                key: key.clone(),
                                existing_stream,
                                requested_stream: stream_id_owned.clone(),
                            });
                        }
                        let seqs: Vec<u64> =
                            serde_json::from_str(&row.sequences).map_err(|err| {
                                Error::Store(format!(
                                    "invalid idempotency sequences JSON for `{key}`: {err}"
                                ))
                            })?;
                        let prior = if seqs.is_empty() {
                            Vec::new()
                        } else {
                            let ids: Vec<i64> = seqs
                                .into_iter()
                                .map(|s| Sequence::new(s).as_i64())
                                .collect();
                            let rows: Vec<EventRow> = connection
                                .table(table.as_str())
                                .filter(col("id").is_in(ids.as_slice()))
                                .order_by("id")
                                .get()
                                .await?;
                            rows.into_iter()
                                .map(EventRow::into_stored)
                                .collect::<Result<Vec<_>>>()?
                        };
                        return Ok(AppendOutcome::deduplicated(prior));
                    }
                }

                let current_max: Option<i64> = connection
                    .table(table.as_str())
                    .filter(col("stream_id").eq(stream_id_owned.as_str()))
                    .use_write_connection()
                    .max("aggregate_version")
                    .await?;
                let current = Version::from_i64(current_max.unwrap_or(0));

                if !expected.matches(current) {
                    return Err(Error::ConcurrencyConflict {
                        stream_id: stream_id_owned.clone(),
                        expected,
                        actual: current,
                    });
                }

                let mut version = current;
                let mut stored = Vec::with_capacity(events_clone.len());
                let mut seq_nums = Vec::with_capacity(events_clone.len());

                for new_event in events_clone {
                    version = version.next();
                    let payload_json =
                        serde_json::to_string(&new_event.payload).map_err(Error::serialization)?;
                    let metadata_json =
                        serde_json::to_string(&new_event.metadata).map_err(Error::serialization)?;
                    let event_version_i32 =
                        i32::try_from(new_event.event_version).unwrap_or(i32::MAX);
                    let event_id_str = new_event.event_id.to_string();

                    let insert_result = connection
                        .table(table.as_str())
                        .insert_get_id(
                            values! {
                                event_id: event_id_str.as_str(),
                                stream_id: stream_id_owned.as_str(),
                                aggregate_type: aggregate_type_owned.as_str(),
                                aggregate_id: aggregate_id_owned.as_str(),
                                aggregate_version: version.as_i64(),
                                event_type: new_event.event_type.as_str(),
                                event_version: event_version_i32,
                                payload: payload_json.as_str(),
                                metadata: metadata_json.as_str(),
                                occurred_at: new_event.occurred_at,
                            },
                            "id",
                        )
                        .await;

                    let seq_id = match insert_result {
                        Ok(id) => id,
                        Err(err) if is_unique_violation(&err) => {
                            return Err(Error::ConcurrencyConflict {
                                stream_id: stream_id_owned.clone(),
                                expected,
                                actual: current,
                            });
                        }
                        Err(err) => return Err(Error::Laravel(err)),
                    };

                    let seq = Sequence::from_i64(seq_id);
                    seq_nums.push(seq.as_u64());
                    stored.push(StoredEvent {
                        sequence: seq,
                        event_id: new_event.event_id,
                        stream_id: stream_id_owned.clone(),
                        aggregate_type: aggregate_type_owned.clone(),
                        aggregate_id: aggregate_id_owned.clone(),
                        aggregate_version: version,
                        event_type: new_event.event_type,
                        event_version: new_event.event_version,
                        payload: new_event.payload,
                        metadata: new_event.metadata,
                        occurred_at: new_event.occurred_at,
                    });
                }

                if let Some(ref key) = key_owned {
                    let seq_json =
                        serde_json::to_string(&seq_nums).map_err(Error::serialization)?;
                    let idem_res = connection
                        .table(idempotency_table.as_str())
                        .insert(values! {
                            idempotency_key: key.as_str(),
                            stream_id: stream_id_owned.as_str(),
                            aggregate_version: version.as_i64(),
                            sequences: seq_json.as_str(),
                            created_at: now_timestamp(),
                        })
                        .await;

                    if let Err(err) = idem_res {
                        if is_unique_violation(&err) {
                            raced_ref.store(true, std::sync::atomic::Ordering::SeqCst);
                            return Err(Error::Store(format!(
                                "concurrent idempotency race for `{key}`"
                            )));
                        }
                        return Err(Error::Laravel(err));
                    }
                }

                Ok(AppendOutcome::committed(stored))
            })
            .await;

            // Concurrent duplicate idempotency key race: resolve the winner outside the rolled-back tx.
            if idempotency_raced.load(std::sync::atomic::Ordering::SeqCst)
                && let Some(ref key) = key_owned
                && let Some(dedup) = self
                    .resolve_existing_idempotency(key, &stream_id_owned)
                    .await?
            {
                return Ok(dedup);
            }

            // If a concurrent duplicate request hit a stream version conflict right after the
            // identical idempotency key committed, return the deduplicated outcome cleanly!
            if matches!(tx_outcome, Err(Error::ConcurrencyConflict { .. }))
                && let Some(ref key) = key_owned
                && let Some(dedup) = self
                    .resolve_existing_idempotency(key, &stream_id_owned)
                    .await?
            {
                return Ok(dedup);
            }

            match tx_outcome {
                Err(Error::Laravel(ref err))
                    if was_root && is_transient_lock_error(err) && attempt < max_lock_retries =>
                {
                    attempt += 1;
                    let delay_ms = 5_u64.saturating_mul(1_u64 << attempt.min(6));
                    tracing::debug!(
                        stream_id = %stream_id_owned,
                        attempt,
                        delay_ms,
                        "retrying event append after transient database lock/serialization error"
                    );
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                Err(Error::ConcurrencyConflict {
                    stream_id: sid,
                    expected: exp,
                    actual,
                }) => {
                    let refreshed = self.stream_version(&sid).await.unwrap_or(actual);
                    return Err(Error::ConcurrencyConflict {
                        stream_id: sid,
                        expected: exp,
                        actual: refreshed,
                    });
                }
                other => return other,
            }
        }
    }

    async fn load_stream(
        &self,
        stream_id: &StreamId,
        query: StreamQuery,
    ) -> Result<Vec<StoredEvent>> {
        let mut builder = self
            .events()?
            .filter(col("stream_id").eq(stream_id.as_str()));

        if let Some(from) = query.from_version {
            builder = builder.filter(col("aggregate_version").ge(from.as_i64()));
        }
        if let Some(to) = query.to_version {
            builder = builder.filter(col("aggregate_version").le(to.as_i64()));
        }
        if let Some(until) = query.until_time {
            builder = builder.filter(col("occurred_at").le(until));
        }

        builder = builder.order_by("aggregate_version");
        if let Some(limit) = query.limit {
            builder = builder.limit(limit as u64);
        }

        let rows: Vec<EventRow> = builder.get().await?;
        rows.into_iter().map(EventRow::into_stored).collect()
    }

    async fn load_all(&self, query: AllEventsQuery) -> Result<Vec<StoredEvent>> {
        let mut builder = self
            .events()?
            .filter(col("id").gt(query.after_sequence.as_i64()));

        if let Some(to) = query.to_sequence {
            builder = builder.filter(col("id").le(to.as_i64()));
        }
        if let Some(ref stream_id) = query.stream_id {
            builder = builder.filter(col("stream_id").eq(stream_id.as_str()));
        }
        if !query.aggregate_types.is_empty() {
            builder = builder.filter(col("aggregate_type").is_in(query.aggregate_types.as_slice()));
        }
        if !query.event_types.is_empty() {
            builder = builder.filter(col("event_type").is_in(query.event_types.as_slice()));
        }

        let rows: Vec<EventRow> = builder
            .order_by("id")
            .limit(query.limit as u64)
            .get()
            .await?;
        rows.into_iter().map(EventRow::into_stored).collect()
    }

    async fn load_by_sequences(&self, sequences: &[Sequence]) -> Result<Vec<StoredEvent>> {
        if sequences.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<i64> = sequences.iter().map(|s| s.as_i64()).collect();
        let rows: Vec<EventRow> = self
            .events()?
            .filter(col("id").is_in(ids.as_slice()))
            .order_by("id")
            .get()
            .await?;
        rows.into_iter().map(EventRow::into_stored).collect()
    }

    async fn stream_version(&self, stream_id: &StreamId) -> Result<Version> {
        let max: Option<i64> = self
            .events()?
            .filter(col("stream_id").eq(stream_id.as_str()))
            .use_write_connection()
            .max("aggregate_version")
            .await?;
        Ok(Version::from_i64(max.unwrap_or(0)))
    }

    async fn head_sequence(&self) -> Result<Sequence> {
        let max: Option<i64> = self.events()?.use_write_connection().max("id").await?;
        Ok(Sequence::from_i64(max.unwrap_or(0)))
    }

    async fn count_matching(
        &self,
        after_sequence: Sequence,
        aggregate_types: &[String],
        event_types: &[String],
    ) -> Result<u64> {
        let mut builder = self.events()?.filter(col("id").gt(after_sequence.as_i64()));
        if !aggregate_types.is_empty() {
            builder = builder.filter(col("aggregate_type").is_in(aggregate_types));
        }
        if !event_types.is_empty() {
            builder = builder.filter(col("event_type").is_in(event_types));
        }
        Ok(builder.count().await?)
    }

    async fn stats(&self) -> Result<StoreStats> {
        let total_events = self.events()?.count().await?;
        let head_sequence = self.head_sequence().await?;
        let distinct_streams: Option<i64> = self
            .events()?
            .select([col("stream_id").count_distinct().alias("total_streams")])
            .first()
            .await?;
        let aggregate_types: Vec<String> = self
            .events()?
            .select(["aggregate_type"])
            .distinct()
            .order_by("aggregate_type")
            .get()
            .await?;

        Ok(StoreStats {
            total_events,
            total_streams: u64::try_from(distinct_streams.unwrap_or(0)).unwrap_or(0),
            head_sequence,
            aggregate_types,
        })
    }

    async fn list_streams(
        &self,
        aggregate_type: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<StreamSummary>> {
        let mut builder = self.events()?.select((
            "stream_id",
            "aggregate_type",
            "aggregate_id",
            col("aggregate_version").max().alias("version"),
            col("id").count().alias("event_count"),
            col("occurred_at").max().alias("last_occurred_at"),
        ));
        if let Some(filter) = aggregate_type {
            builder = builder.filter(col("aggregate_type").eq(filter));
        }
        let rows: Vec<StreamSummaryRow> = builder
            .group_by(["stream_id", "aggregate_type", "aggregate_id"])
            .order_by("stream_id")
            .limit(limit as u64)
            .offset(offset as u64)
            .get()
            .await?;

        Ok(rows
            .into_iter()
            .map(|row| StreamSummary {
                stream_id: StreamId::new(row.stream_id),
                aggregate_type: row.aggregate_type,
                aggregate_id: row.aggregate_id,
                version: Version::from_i64(row.version),
                event_count: u64::try_from(row.event_count).unwrap_or(0),
                last_occurred_at: row.last_occurred_at,
            })
            .collect())
    }

    fn run_in_transaction<'a>(
        &'a self,
        work: BoxFuture<'a, Result<AppendOutcome>>,
    ) -> BoxFuture<'a, Result<AppendOutcome>> {
        Box::pin(async move {
            let connection = self.connection()?;
            let (result, _) = run_preserved_transaction(&connection, work).await;
            result
        })
    }
}

#[derive(Debug, FromRow)]
struct SnapshotRow {
    stream_id: String,
    aggregate_type: String,
    aggregate_id: String,
    aggregate_version: i64,
    snapshot_version: i32,
    state: String,
    created_at: Timestamp,
}

impl SnapshotRow {
    fn into_stored(self) -> Result<StoredSnapshot> {
        let stream_id = StreamId::new(self.stream_id);
        let state: serde_json::Value =
            serde_json::from_str(&self.state).map_err(|err| Error::Snapshot {
                stream_id: stream_id.clone(),
                message: format!("failed to parse stored snapshot JSON: {err}"),
            })?;
        Ok(StoredSnapshot {
            stream_id,
            aggregate_type: self.aggregate_type,
            aggregate_id: self.aggregate_id,
            aggregate_version: Version::from_i64(self.aggregate_version),
            snapshot_version: u32::try_from(self.snapshot_version).unwrap_or(1),
            state,
            created_at: self.created_at,
        })
    }
}

/// SQL [`SnapshotStore`] backed by Laravel's [`DatabaseManager`].
#[derive(Debug, Clone)]
pub struct DatabaseSnapshotStore {
    database: Arc<DatabaseManager>,
    connection: Option<String>,
    table: String,
}

impl DatabaseSnapshotStore {
    /// Creates a new `DatabaseSnapshotStore`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `table` is not a valid SQL identifier.
    pub fn new(
        database: impl Into<Arc<DatabaseManager>>,
        connection: Option<String>,
        table: impl Into<String>,
    ) -> Result<Self> {
        let table = table.into();
        validate_table_name(&table)?;
        Ok(Self {
            database: database.into(),
            connection,
            table,
        })
    }

    fn snapshots(&self) -> Result<Builder> {
        Ok(
            resolve_connection(&self.database, self.connection.as_deref())?
                .table(self.table.as_str()),
        )
    }
}

impl SnapshotStore for DatabaseSnapshotStore {
    async fn load(&self, stream_id: &StreamId) -> Result<Option<StoredSnapshot>> {
        let row: Option<SnapshotRow> = self
            .snapshots()?
            .filter(col("stream_id").eq(stream_id.as_str()))
            .order_by(col("aggregate_version").desc())
            .first()
            .await?;
        row.map(SnapshotRow::into_stored).transpose()
    }

    async fn load_at_or_before(
        &self,
        stream_id: &StreamId,
        max_version: Version,
    ) -> Result<Option<StoredSnapshot>> {
        let row: Option<SnapshotRow> = self
            .snapshots()?
            .filter(
                col("stream_id").eq(stream_id.as_str())
                    & col("aggregate_version").le(max_version.as_i64()),
            )
            .order_by(col("aggregate_version").desc())
            .first()
            .await?;
        row.map(SnapshotRow::into_stored).transpose()
    }

    async fn save(&self, snapshot: StoredSnapshot) -> Result<()> {
        let state_json = serde_json::to_string(&snapshot.state).map_err(Error::serialization)?;
        let snapshot_version_i32 = i32::try_from(snapshot.snapshot_version).unwrap_or(i32::MAX);
        self.snapshots()?
            .upsert(
                values! {
                    stream_id: snapshot.stream_id.as_str(),
                    aggregate_type: snapshot.aggregate_type.as_str(),
                    aggregate_id: snapshot.aggregate_id.as_str(),
                    aggregate_version: snapshot.aggregate_version.as_i64(),
                    snapshot_version: snapshot_version_i32,
                    state: state_json.as_str(),
                    created_at: snapshot.created_at,
                },
                ["stream_id", "aggregate_version"],
                ["snapshot_version", "state", "created_at"],
            )
            .await?;
        Ok(())
    }

    async fn delete_for_stream(&self, stream_id: &StreamId) -> Result<u64> {
        Ok(self
            .snapshots()?
            .filter(col("stream_id").eq(stream_id.as_str()))
            .delete()
            .await?)
    }

    async fn prune_stream(&self, stream_id: &StreamId, keep_latest: usize) -> Result<u64> {
        if keep_latest == 0 {
            return self.delete_for_stream(stream_id).await;
        }
        let kept_versions: Vec<i64> = self
            .snapshots()?
            .select(["aggregate_version"])
            .filter(col("stream_id").eq(stream_id.as_str()))
            .order_by(col("aggregate_version").desc())
            .limit(keep_latest as u64)
            .get()
            .await?;
        let Some(&cutoff) = kept_versions.last() else {
            return Ok(0);
        };
        if kept_versions.len() < keep_latest {
            return Ok(0);
        }
        Ok(self
            .snapshots()?
            .filter(col("stream_id").eq(stream_id.as_str()) & col("aggregate_version").lt(cutoff))
            .delete()
            .await?)
    }

    async fn count(&self) -> Result<u64> {
        Ok(self.snapshots()?.count().await?)
    }
}

#[derive(Debug, FromRow)]
struct CheckpointRow {
    projector: String,
    last_sequence: i64,
    status: String,
    last_error: Option<String>,
    updated_at: Timestamp,
}

impl From<CheckpointRow> for Checkpoint {
    fn from(row: CheckpointRow) -> Self {
        Self {
            projector: row.projector,
            last_sequence: Sequence::from_i64(row.last_sequence),
            status: CheckpointStatus::from_str_lossy(&row.status),
            last_error: row.last_error,
            updated_at: row.updated_at,
        }
    }
}

/// SQL [`CheckpointStore`] backed by Laravel's [`DatabaseManager`].
#[derive(Debug, Clone)]
pub struct DatabaseCheckpointStore {
    database: Arc<DatabaseManager>,
    connection: Option<String>,
    table: String,
}

impl DatabaseCheckpointStore {
    /// Creates a new `DatabaseCheckpointStore`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `table` is not a valid SQL identifier.
    pub fn new(
        database: impl Into<Arc<DatabaseManager>>,
        connection: Option<String>,
        table: impl Into<String>,
    ) -> Result<Self> {
        let table = table.into();
        validate_table_name(&table)?;
        Ok(Self {
            database: database.into(),
            connection,
            table,
        })
    }

    fn checkpoints(&self) -> Result<Builder> {
        Ok(
            resolve_connection(&self.database, self.connection.as_deref())?
                .table(self.table.as_str()),
        )
    }
}

impl CheckpointStore for DatabaseCheckpointStore {
    async fn get(&self, projector: &str) -> Result<Option<Checkpoint>> {
        let row: Option<CheckpointRow> = self
            .checkpoints()?
            .filter(col("projector").eq(projector))
            .use_write_connection()
            .first()
            .await?;
        Ok(row.map(Checkpoint::from))
    }

    async fn save(&self, checkpoint: Checkpoint) -> Result<()> {
        self.checkpoints()?
            .upsert(
                values! {
                    projector: checkpoint.projector.as_str(),
                    last_sequence: checkpoint.last_sequence.as_i64(),
                    status: checkpoint.status.as_str(),
                    last_error: checkpoint.last_error.as_deref(),
                    updated_at: checkpoint.updated_at,
                },
                ["projector"],
                ["last_sequence", "status", "last_error", "updated_at"],
            )
            .await?;
        Ok(())
    }

    async fn list(&self) -> Result<Vec<Checkpoint>> {
        let rows: Vec<CheckpointRow> = self.checkpoints()?.order_by("projector").get().await?;
        Ok(rows.into_iter().map(Checkpoint::from).collect())
    }

    async fn reset(&self, projector: &str) -> Result<()> {
        CheckpointStore::save(self, Checkpoint::initial(projector)).await
    }

    async fn mark_failed(&self, projector: &str, failed_at: Sequence, error: &str) -> Result<()> {
        let existing = CheckpointStore::get(self, projector).await?;
        let last_sequence = existing.map_or(Sequence::ZERO, |c| c.last_sequence);
        CheckpointStore::save(
            self,
            Checkpoint {
                projector: projector.to_owned(),
                last_sequence,
                status: CheckpointStatus::Failed,
                last_error: Some(format!("sequence {failed_at}: {error}")),
                updated_at: now_timestamp(),
            },
        )
        .await
    }
}
