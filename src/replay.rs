//! Deterministic, bounded-memory projection replay engine.
//!
//! Replays read stored events in chunks, pass every event through the [`UpcasterChain`](crate::event::UpcasterChain),
//! update checkpoints safely, and **never** execute side-effecting reactors.

use std::collections::BTreeSet;
use std::fmt;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tracing::Instrument;

use crate::checkpoint::{Checkpoint, CheckpointStatus};
use crate::engine::EventSourcingEngine;
use crate::error::{Error, Result};
use crate::projector::RegisteredProjector;
use crate::store::AllEventsQuery;
use crate::types::{Sequence, StreamId, now_timestamp};

/// Progress snapshot emitted after each processed chunk during a replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayProgress {
    /// Name of the projector currently being replayed.
    pub projector: String,
    /// Total events processed for this projector so far.
    pub events_processed: u64,
    /// Total chunks processed for this projector so far.
    pub chunks_processed: u64,
    /// Sequence number of the last event processed in this chunk.
    pub current_sequence: Sequence,
}

/// Summary report returned after [`ReplayBuilder::run`] completes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayReport {
    /// Names of projectors that were replayed.
    pub projectors: Vec<String>,
    /// Total stored events scanned and dispatched across all selected projectors.
    pub events_processed: u64,
    /// Total events actually handled (after aggregate/event filters).
    pub events_handled: u64,
    /// Number of pages/chunks read from the event store.
    pub chunks_processed: u64,
    /// Highest global sequence reached during the replay.
    pub last_sequence: Sequence,
    /// Total wall-clock elapsed time in milliseconds.
    pub elapsed_ms: u64,
    /// Whether the replay ran in dry-run mode (no writes or resets performed).
    pub dry_run: bool,
}

type ProgressCallback = Box<dyn FnMut(&ReplayProgress) + Send>;

/// Fluent builder for replaying stored events through one or more projectors.
pub struct ReplayBuilder {
    engine: EventSourcingEngine,
    projector_names: Vec<String>,
    stream_id: Option<StreamId>,
    aggregate_types: Vec<String>,
    event_types: Vec<String>,
    from_sequence: Option<Sequence>,
    from_checkpoint: bool,
    to_sequence: Option<Sequence>,
    reset: bool,
    dry_run: bool,
    chunk_size: usize,
    progress: Option<ProgressCallback>,
}

impl fmt::Debug for ReplayBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplayBuilder")
            .field("projector_names", &self.projector_names)
            .field("stream_id", &self.stream_id)
            .field("aggregate_types", &self.aggregate_types)
            .field("event_types", &self.event_types)
            .field("from_sequence", &self.from_sequence)
            .field("from_checkpoint", &self.from_checkpoint)
            .field("to_sequence", &self.to_sequence)
            .field("reset", &self.reset)
            .field("dry_run", &self.dry_run)
            .field("chunk_size", &self.chunk_size)
            .finish_non_exhaustive()
    }
}

impl ReplayBuilder {
    pub(crate) fn new(engine: EventSourcingEngine, default_chunk_size: usize) -> Self {
        Self {
            engine,
            projector_names: Vec::new(),
            stream_id: None,
            aggregate_types: Vec::new(),
            event_types: Vec::new(),
            from_sequence: None,
            from_checkpoint: false,
            to_sequence: None,
            reset: false,
            dry_run: false,
            chunk_size: default_chunk_size.max(1),
            progress: None,
        }
    }

    /// Limits the replay to a specific registered projector (may be called multiple times).
    #[must_use]
    pub fn projector(mut self, name: impl Into<String>) -> Self {
        self.projector_names.push(name.into());
        self
    }

    /// Limits the replay to a list of registered projector names.
    #[must_use]
    pub fn projectors(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.projector_names
            .extend(names.into_iter().map(Into::into));
        self
    }

    /// Limits the replay to events belonging to a single stream.
    #[must_use]
    pub fn stream(mut self, stream_id: StreamId) -> Self {
        self.stream_id = Some(stream_id);
        self
    }

    /// Limits the replay to events of a specific aggregate type (may be called multiple times).
    #[must_use]
    pub fn aggregate_type(mut self, aggregate_type: impl Into<String>) -> Self {
        self.aggregate_types.push(aggregate_type.into());
        self
    }

    /// Limits the replay to specific event types (may be called multiple times).
    #[must_use]
    pub fn event_type(mut self, event_type: impl Into<String>) -> Self {
        self.event_types.push(event_type.into());
        self
    }

    /// Starts replaying strictly after `sequence` (use `Sequence::ZERO` to replay from the beginning).
    #[must_use]
    pub const fn from_sequence(mut self, sequence: Sequence) -> Self {
        self.from_sequence = Some(sequence);
        self.from_checkpoint = false;
        self
    }

    /// Resumes each selected projector from its persisted checkpoint (`last_sequence`),
    /// enabling fast catch-up without rebuilding from scratch.
    #[must_use]
    pub const fn from_checkpoint(mut self) -> Self {
        self.from_checkpoint = true;
        self.from_sequence = None;
        self
    }

    /// Stops replaying at `sequence` (inclusive).
    #[must_use]
    pub const fn to_sequence(mut self, sequence: Sequence) -> Self {
        self.to_sequence = Some(sequence);
        self
    }

    /// Calls `projector.reset()` and resets each selected projector's checkpoint to
    /// `Sequence::ZERO` before replaying from the beginning.
    #[must_use]
    pub const fn reset(mut self, reset: bool) -> Self {
        self.reset = reset;
        self
    }

    /// Runs the replay in dry-run mode: scans matching events and counts them without
    /// calling `reset()`, invoking projectors, or mutating checkpoints.
    #[must_use]
    pub const fn dry_run(mut self, dry_run: bool) -> Self {
        self.dry_run = dry_run;
        self
    }

    /// Sets the number of events loaded from the store per chunk (clamped to at least 1).
    #[must_use]
    pub fn chunk_size(mut self, size: usize) -> Self {
        self.chunk_size = size.max(1);
        self
    }

    /// Registers a progress callback invoked after each chunk.
    #[must_use]
    pub fn on_progress(mut self, callback: impl FnMut(&ReplayProgress) + Send + 'static) -> Self {
        self.progress = Some(Box::new(callback));
        self
    }

    /// Executes the replay and returns a [`ReplayReport`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownProjector`] if any requested projector name is unregistered,
    /// or any error from storage, upcasting, resetting, or projection.
    pub async fn run(mut self) -> Result<ReplayReport> {
        let started = Instant::now();
        let selected = self.resolve_projectors()?;
        let projector_names: Vec<String> = selected.iter().map(|p| p.name().to_owned()).collect();

        let span = tracing::info_span!(
            "event_sourcing.replay",
            projectors = ?projector_names,
            reset = self.reset,
            dry_run = self.dry_run,
            chunk_size = self.chunk_size,
        );

        async move {
            let mut total_scanned = 0_u64;
            let mut total_handled = 0_u64;
            let mut total_chunks = 0_u64;
            let mut max_sequence = Sequence::ZERO;
            let is_filtered_subset = self.stream_id.is_some()
                || !self.aggregate_types.is_empty()
                || !self.event_types.is_empty()
                || self.to_sequence.is_some();

            for reg in &selected {
                let name = reg.name();
                let mut cursor = resolve_initial_cursor(
                    &self.engine,
                    self.reset,
                    self.from_sequence,
                    self.from_checkpoint,
                    name,
                )
                .await?;

                if self.reset && !self.dry_run {
                    reg.projector.reset().await?;
                    self.engine.checkpoint_store().reset(name).await?;
                    cursor = Sequence::ZERO;
                }

                if !self.dry_run && !is_filtered_subset {
                    self.engine
                        .checkpoint_store()
                        .save(Checkpoint {
                            projector: name.to_owned(),
                            last_sequence: cursor,
                            status: CheckpointStatus::Replaying,
                            last_error: None,
                            updated_at: now_timestamp(),
                        })
                        .await?;
                }

                let agg_filter =
                    effective_filter(&self.aggregate_types, reg.projector.aggregate_types());
                let mut proj_events = 0_u64;
                let mut proj_chunks = 0_u64;

                if !matches!(agg_filter, AggregateFilter::Empty) {
                    loop {
                        let mut query = AllEventsQuery::new().after(cursor).limit(self.chunk_size);
                        if let Some(to) = self.to_sequence {
                            query = query.to(to);
                        }
                        if let Some(ref stream_id) = self.stream_id {
                            query = query.stream(stream_id.clone());
                        }
                        if let AggregateFilter::Only(ref types) = agg_filter {
                            query = query.aggregate_types(types.clone());
                        }
                        if !self.event_types.is_empty() {
                            query = query.event_types(self.event_types.clone());
                        }

                        let batch = self.engine.event_store().load_all(query).await?;
                        if batch.is_empty() {
                            break;
                        }

                        proj_chunks += 1;
                        total_chunks += 1;

                        for stored in &batch {
                            cursor = stored.sequence;
                            max_sequence = max_sequence.max(stored.sequence);
                            total_scanned += 1;
                            proj_events += 1;

                            if self.dry_run {
                                if reg.projector.accepts_aggregate(&stored.aggregate_type) {
                                    total_handled += 1;
                                }
                                continue;
                            }

                            match reg.projector.project(stored, self.engine.upcasters()).await {
                                Ok(handled) => {
                                    if handled {
                                        total_handled += 1;
                                    }
                                }
                                Err(err) => {
                                    let _ = self
                                        .engine
                                        .checkpoint_store()
                                        .mark_failed(name, stored.sequence, &err.to_string())
                                        .await;
                                    return Err(err);
                                }
                            }
                        }

                        if !self.dry_run && !is_filtered_subset {
                            self.engine
                                .checkpoint_store()
                                .save(Checkpoint {
                                    projector: name.to_owned(),
                                    last_sequence: cursor,
                                    status: CheckpointStatus::Replaying,
                                    last_error: None,
                                    updated_at: now_timestamp(),
                                })
                                .await?;
                        }

                        if let Some(ref mut callback) = self.progress {
                            callback(&ReplayProgress {
                                projector: name.to_owned(),
                                events_processed: proj_events,
                                chunks_processed: proj_chunks,
                                current_sequence: cursor,
                            });
                        }

                        if batch.len() < self.chunk_size {
                            break;
                        }
                    }
                }

                if !self.dry_run && !is_filtered_subset {
                    let final_seq = if self.to_sequence.is_none() {
                        let head = self.engine.event_store().head_sequence().await?;
                        cursor.max(head)
                    } else {
                        cursor
                    };
                    self.engine
                        .checkpoint_store()
                        .save(Checkpoint::active(name, final_seq))
                        .await?;
                }
            }

            let elapsed: Duration = started.elapsed();
            Ok(ReplayReport {
                projectors: projector_names,
                events_processed: total_scanned,
                events_handled: total_handled,
                chunks_processed: total_chunks,
                last_sequence: max_sequence,
                elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                dry_run: self.dry_run,
            })
        }
        .instrument(span)
        .await
    }

    fn resolve_projectors(&self) -> Result<Vec<RegisteredProjector>> {
        if self.projector_names.is_empty() {
            return Ok(self.engine.projectors().to_vec());
        }

        let mut seen = BTreeSet::new();
        let mut selected = Vec::with_capacity(self.projector_names.len());
        for name in &self.projector_names {
            if !seen.insert(name.as_str()) {
                continue;
            }
            let reg = self
                .engine
                .find_projector(name)
                .ok_or_else(|| Error::UnknownProjector(name.clone()))?;
            selected.push(reg.clone());
        }
        Ok(selected)
    }
}

async fn resolve_initial_cursor(
    engine: &EventSourcingEngine,
    reset: bool,
    from_sequence: Option<Sequence>,
    from_checkpoint: bool,
    projector_name: &str,
) -> Result<Sequence> {
    if reset {
        return Ok(Sequence::ZERO);
    }
    if let Some(seq) = from_sequence {
        return Ok(seq);
    }
    if from_checkpoint {
        let cp = engine.checkpoint_store().get(projector_name).await?;
        return Ok(cp.map_or(Sequence::ZERO, |c| c.last_sequence));
    }
    Ok(Sequence::ZERO)
}

enum AggregateFilter {
    All,
    Empty,
    Only(Vec<String>),
}

/// Computes the intersection of a caller's aggregate-type filter and a projector's declared
/// `aggregate_types()`, minimizing rows fetched from the event store during replay.
fn effective_filter(requested: &[String], projector_types: &[&str]) -> AggregateFilter {
    match (requested.is_empty(), projector_types.is_empty()) {
        (true, true) => AggregateFilter::All,
        (false, true) => AggregateFilter::Only(requested.to_vec()),
        (true, false) => {
            AggregateFilter::Only(projector_types.iter().map(|s| (*s).to_owned()).collect())
        }
        (false, false) => {
            let intersection: Vec<String> = requested
                .iter()
                .filter(|req| projector_types.contains(&req.as_str()))
                .cloned()
                .collect();
            if intersection.is_empty() {
                AggregateFilter::Empty
            } else {
                AggregateFilter::Only(intersection)
            }
        }
    }
}
