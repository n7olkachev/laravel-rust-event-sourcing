//! Laravel console commands for inspecting, replaying, resetting, and managing
//! event sourcing stores and projections.
//!
//! Registered automatically by [`EventSourcingServiceProvider`](crate::provider::EventSourcingServiceProvider):
//!
//! - `event-sourcing:status` — event store statistics and per-projector lag/checkpoint table
//! - `event-sourcing:replay` — deterministic projection replay (`--reset`, `--from-checkpoint`, `--dry-run`, etc.)
//! - `event-sourcing:list` — inspect stored events with stream/aggregate/type filters
//! - `event-sourcing:reset` — reset projector checkpoint(s) and optionally clear read models
//! - `event-sourcing:snapshots` — inspect, prune, or delete persisted snapshots
//! - `event-sourcing:work` — strictly ordered transactional-outbox catch-up worker

use std::time::Duration;

use laravel::console::{Commands, Console, clap, command};
use laravel::container::Inject;

use crate::engine::EventSourcingEngine;
use crate::store::AllEventsQuery;
use crate::types::{Sequence, StreamId};

/// Registers all event sourcing console commands with Laravel's command registry.
pub fn register(commands: &mut Commands) {
    commands
        .add::<StatusCommand>()
        .add::<ReplayCommand>()
        .add::<ListCommand>()
        .add::<ResetCommand>()
        .add::<SnapshotsCommand>()
        .add::<WorkCommand>();
}

/// Show event store statistics and the checkpoint status/lag of every registered projector.
#[derive(Debug, clap::Parser)]
#[command(name = "event-sourcing:status")]
pub struct StatusCommand {
    /// Output the status report as JSON.
    #[arg(long)]
    pub json: bool,
}

#[command]
impl StatusCommand {
    async fn handle(
        self,
        console: &mut Console,
        engine: Inject<EventSourcingEngine>,
    ) -> laravel::Result<()> {
        let status = engine.status().await?;
        if self.json {
            console.line(serde_json::to_string_pretty(&status)?);
            return Ok(());
        }

        console.info(format!(
            "Event Store: {} events across {} streams (head sequence: {}, snapshots: {})",
            status.store.total_events,
            status.store.total_streams,
            status.store.head_sequence,
            status.total_snapshots,
        ));

        if !status.store.aggregate_types.is_empty() {
            console.line(format!(
                "Aggregate types: {}",
                status.store.aggregate_types.join(", ")
            ));
        }

        if status.projectors.is_empty() {
            console.info("No projectors registered.");
        } else {
            console.new_line();
            let rows: Vec<[String; 6]> = status
                .projectors
                .iter()
                .map(|p| {
                    [
                        p.name.clone(),
                        p.mode.clone(),
                        p.status.to_string(),
                        p.last_sequence.to_string(),
                        p.pending_events.to_string(),
                        p.last_error.clone().unwrap_or_else(|| "-".to_owned()),
                    ]
                })
                .collect();
            console.table(
                [
                    "Projector",
                    "Mode",
                    "Status",
                    "Checkpoint",
                    "Pending",
                    "Last Error",
                ],
                rows,
            );
        }

        if !status.reactors.is_empty() {
            console.line(format!("Reactors: {}", status.reactors.join(", ")));
        }

        Ok(())
    }
}

/// Deterministically replay stored events through one or more projectors (never runs reactors).
#[derive(Debug, clap::Parser)]
#[command(name = "event-sourcing:replay")]
pub struct ReplayCommand {
    /// Only replay the named projector (repeatable; defaults to all registered projectors).
    #[arg(long = "projector", value_name = "NAME")]
    pub projectors: Vec<String>,

    /// Limit replay to events belonging to a single stream ID (e.g. `bank_account:acc-1`).
    #[arg(long, value_name = "STREAM_ID")]
    pub stream: Option<String>,

    /// Limit replay to one or more aggregate types (repeatable).
    #[arg(long = "aggregate-type", value_name = "TYPE")]
    pub aggregate_types: Vec<String>,

    /// Limit replay to one or more event types (repeatable).
    #[arg(long = "event-type", value_name = "TYPE")]
    pub event_types: Vec<String>,

    /// Start strictly after this global sequence number.
    #[arg(long, value_name = "SEQUENCE")]
    pub from: Option<u64>,

    /// Resume each projector from its persisted checkpoint instead of sequence 0.
    #[arg(long)]
    pub from_checkpoint: bool,

    /// Stop at this global sequence number (inclusive).
    #[arg(long, value_name = "SEQUENCE")]
    pub to: Option<u64>,

    /// Call each projector's reset hook and reset checkpoints to 0 before replaying.
    #[arg(long)]
    pub reset: bool,

    /// Number of events loaded per chunk.
    #[arg(long, value_name = "COUNT")]
    pub chunk: Option<usize>,

    /// Scan and count matching events without running projectors or updating checkpoints.
    #[arg(long)]
    pub dry_run: bool,

    /// Print the replay report as JSON.
    #[arg(long)]
    pub json: bool,
}

#[command]
impl ReplayCommand {
    async fn handle(
        self,
        console: &mut Console,
        engine: Inject<EventSourcingEngine>,
    ) -> laravel::Result<()> {
        let mut builder = engine
            .replay()
            .projectors(self.projectors)
            .reset(self.reset)
            .dry_run(self.dry_run);

        if let Some(stream) = self.stream {
            builder = builder.stream(StreamId::new(stream));
        }
        for agg in self.aggregate_types {
            builder = builder.aggregate_type(agg);
        }
        for ev in self.event_types {
            builder = builder.event_type(ev);
        }
        if self.from_checkpoint {
            builder = builder.from_checkpoint();
        } else if let Some(from) = self.from {
            builder = builder.from_sequence(Sequence::new(from));
        }
        if let Some(to) = self.to {
            builder = builder.to_sequence(Sequence::new(to));
        }
        if let Some(chunk) = self.chunk {
            builder = builder.chunk_size(chunk);
        }

        let report = builder.run().await?;

        if self.json {
            console.line(serde_json::to_string_pretty(&report)?);
            return Ok(());
        }

        if report.projectors.is_empty() {
            console.info("No projectors registered to replay.");
            return Ok(());
        }

        let mode = if report.dry_run { "Dry-run" } else { "Replay" };
        console.success(format!(
            "{mode} complete for [{}]: scanned {} events ({} handled) across {} chunk(s) up to sequence {} in {}ms.",
            report.projectors.join(", "),
            report.events_processed,
            report.events_handled,
            report.chunks_processed,
            report.last_sequence,
            report.elapsed_ms,
        ));
        Ok(())
    }
}

/// Inspect stored events in sequence order with optional filters.
#[derive(Debug, clap::Parser)]
#[command(name = "event-sourcing:list")]
pub struct ListCommand {
    /// Filter by stream ID.
    #[arg(long, value_name = "STREAM_ID")]
    pub stream: Option<String>,

    /// Filter by aggregate type (repeatable).
    #[arg(long = "aggregate-type", value_name = "TYPE")]
    pub aggregate_types: Vec<String>,

    /// Filter by event type (repeatable).
    #[arg(long = "event-type", value_name = "TYPE")]
    pub event_types: Vec<String>,

    /// Only show events with sequence greater than this value.
    #[arg(long, default_value_t = 0, value_name = "SEQUENCE")]
    pub after: u64,

    /// Maximum number of events to display.
    #[arg(long, default_value_t = 25, value_name = "COUNT")]
    pub limit: usize,

    /// Include JSON event payloads in table output.
    #[arg(long)]
    pub payload: bool,

    /// Print matching stored events as JSON.
    #[arg(long)]
    pub json: bool,
}

#[command]
impl ListCommand {
    async fn handle(
        self,
        console: &mut Console,
        engine: Inject<EventSourcingEngine>,
    ) -> laravel::Result<()> {
        let mut query = AllEventsQuery::new()
            .after(Sequence::new(self.after))
            .limit(self.limit);
        if let Some(stream) = self.stream {
            query = query.stream(StreamId::new(stream));
        }
        if !self.aggregate_types.is_empty() {
            query = query.aggregate_types(self.aggregate_types);
        }
        if !self.event_types.is_empty() {
            query = query.event_types(self.event_types);
        }

        let events = engine.event_store().load_all(query).await?;
        if self.json {
            console.line(serde_json::to_string_pretty(&events)?);
            return Ok(());
        }

        if events.is_empty() {
            console.info("No stored events found.");
            return Ok(());
        }

        if self.payload {
            let rows: Vec<[String; 6]> = events
                .iter()
                .map(|e| {
                    [
                        e.sequence.to_string(),
                        e.stream_id.to_string(),
                        format!("v{}", e.aggregate_version),
                        format!("{} (v{})", e.event_type, e.event_version),
                        e.occurred_at.to_string(),
                        e.payload.to_string(),
                    ]
                })
                .collect();
            console.table(
                ["Seq", "Stream", "Ver", "Event", "Occurred At", "Payload"],
                rows,
            );
        } else {
            let rows: Vec<[String; 5]> = events
                .iter()
                .map(|e| {
                    [
                        e.sequence.to_string(),
                        e.stream_id.to_string(),
                        format!("v{}", e.aggregate_version),
                        format!("{} (v{})", e.event_type, e.event_version),
                        e.occurred_at.to_string(),
                    ]
                })
                .collect();
            console.table(["Seq", "Stream", "Ver", "Event", "Occurred At"], rows);
        }

        Ok(())
    }
}

/// Reset checkpoints (and optionally clear read models) for one or all projectors.
#[derive(Debug, clap::Parser)]
#[command(name = "event-sourcing:reset")]
pub struct ResetCommand {
    /// Projector name(s) to reset (repeatable).
    #[arg(long = "projector", value_name = "NAME")]
    pub projectors: Vec<String>,

    /// Reset all registered projectors.
    #[arg(long)]
    pub all: bool,

    /// Also invoke each projector's `reset()` hook to clear its read model.
    #[arg(long)]
    pub clear_read_model: bool,
}

#[command]
impl ResetCommand {
    async fn handle(
        self,
        console: &mut Console,
        engine: Inject<EventSourcingEngine>,
    ) -> laravel::Result<()> {
        let targets: Vec<String> = if self.all {
            engine
                .projectors()
                .iter()
                .map(|p| p.name().to_owned())
                .collect()
        } else {
            self.projectors
        };

        if targets.is_empty() {
            console.warn("Specify `--projector <NAME>` or `--all`.");
            return Ok(());
        }

        for name in &targets {
            engine.reset_projector(name, self.clear_read_model).await?;
        }

        console.success(format!(
            "Reset {} projector(s): {}",
            targets.len(),
            targets.join(", ")
        ));
        Ok(())
    }
}

/// Inspect, prune, or delete persisted aggregate snapshots.
#[derive(Debug, clap::Parser)]
#[command(name = "event-sourcing:snapshots")]
pub struct SnapshotsCommand {
    /// Target stream ID (e.g. `bank_account:acc-1`).
    #[arg(long, value_name = "STREAM_ID")]
    pub stream: Option<String>,

    /// Prune older snapshots for `--stream`, keeping only the newest `--keep` snapshots.
    #[arg(long)]
    pub prune: bool,

    /// Number of latest snapshots to retain when using `--prune`.
    #[arg(long, default_value_t = 1, value_name = "COUNT")]
    pub keep: usize,

    /// Delete all snapshots for `--stream`.
    #[arg(long)]
    pub delete: bool,
}

#[command]
impl SnapshotsCommand {
    async fn handle(
        self,
        console: &mut Console,
        engine: Inject<EventSourcingEngine>,
    ) -> laravel::Result<()> {
        if let Some(stream) = self.stream {
            let stream_id = StreamId::new(stream);
            if self.delete {
                let removed = engine
                    .snapshot_store()
                    .delete_for_stream(&stream_id)
                    .await?;
                console.success(format!(
                    "Deleted {removed} snapshot(s) for stream `{stream_id}`."
                ));
                return Ok(());
            }
            if self.prune {
                let removed = engine
                    .snapshot_store()
                    .prune_stream(&stream_id, self.keep)
                    .await?;
                console.success(format!(
                    "Pruned {removed} snapshot(s) for stream `{stream_id}` (kept latest {}).",
                    self.keep
                ));
                return Ok(());
            }

            match engine.snapshot_store().load(&stream_id).await? {
                Some(snap) => {
                    console.info(format!(
                        "Latest snapshot for `{}`: aggregate version {}, snapshot schema v{}, created at {}",
                        snap.stream_id,
                        snap.aggregate_version,
                        snap.snapshot_version,
                        snap.created_at
                    ));
                }
                None => {
                    console.info(format!("No snapshots found for stream `{stream_id}`."));
                }
            }
            return Ok(());
        }

        let total = engine.snapshot_store().count().await?;
        console.info(format!("Total persisted snapshots: {total}"));
        Ok(())
    }
}

/// Run the strictly ordered transactional-outbox catch-up worker for projections.
#[derive(Debug, clap::Parser)]
#[command(name = "event-sourcing:work")]
pub struct WorkCommand {
    /// Only poll the named projector (repeatable; defaults to all `catch_up` projectors).
    #[arg(long = "projector", value_name = "NAME")]
    pub projectors: Vec<String>,

    /// Also poll `queued` projectors to heal any events missed during queue outages.
    #[arg(long)]
    pub include_queued: bool,

    /// Retry projectors currently marked `failed`.
    #[arg(long)]
    pub retry_failed: bool,

    /// Maximum number of stored events fetched per batch.
    #[arg(long, default_value_t = 250, value_name = "COUNT")]
    pub batch: usize,

    /// Idle polling interval in milliseconds when running continuously.
    #[arg(long, default_value_t = 500, value_name = "MS")]
    pub poll_ms: u64,

    /// Drain all currently pending events once and exit.
    #[arg(long)]
    pub once: bool,

    /// Print the catch-up report as JSON (intended for use with `--once`).
    #[arg(long)]
    pub json: bool,
}

#[command(long_running)]
impl WorkCommand {
    async fn handle(
        self,
        console: &mut Console,
        engine: Inject<EventSourcingEngine>,
    ) -> laravel::Result<()> {
        let worker = engine
            .catch_up()
            .projectors(self.projectors)
            .include_queued(self.include_queued)
            .retry_failed(self.retry_failed)
            .batch_size(self.batch);

        if self.once {
            let report = worker.run_once().await?;
            if self.json {
                console.line(serde_json::to_string_pretty(&report)?);
                return Ok(());
            }

            if report.projectors_polled.is_empty() && report.projectors_skipped_locked.is_empty() {
                console.info("No catch-up projectors eligible to run.");
                return Ok(());
            }

            console.success(format!(
                "Catch-up pass complete for [{}]: scanned {} events ({} handled) in {}ms.",
                report.projectors_polled.join(", "),
                report.events_processed,
                report.events_handled,
                report.elapsed_ms,
            ));
            for err in &report.errors {
                console.error(format!(
                    "Projector `{}` failed at sequence {}: {}",
                    err.projector, err.sequence, err.message
                ));
            }
            return Ok(());
        }

        let shutdown = console.trap_shutdown()?;
        let poll = Duration::from_millis(self.poll_ms.max(25));
        console.info(format!(
            "Event sourcing catch-up worker started (poll={}ms, batch={}). Press Ctrl+C to stop.",
            poll.as_millis(),
            self.batch.max(1),
        ));

        let report = worker.run_until(shutdown.wait(), poll).await?;
        console.info(format!(
            "Catch-up worker stopped after processing {} events ({} handled).",
            report.events_processed, report.events_handled
        ));
        Ok(())
    }
}
