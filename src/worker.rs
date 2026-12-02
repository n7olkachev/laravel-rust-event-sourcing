//! Strictly ordered transactional-outbox catch-up worker for projections.
//!
//! Projectors registered with [`ProjectionMode::CatchUp`] perform zero work inside live
//! write transactions — `stored_events` serves as the durable transactional outbox.
//! [`CatchUpWorker`] polls `stored_events` in ascending global [`Sequence`] order from each
//! projector's checkpoint, guaranteeing strict ordering and at-least-once delivery with
//! optional distributed locking via `laravel::cache::lock`.

use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::time::{Duration, Instant};

use laravel::time::ToSpan;
use serde::{Deserialize, Serialize};
use tracing::Instrument;

use crate::checkpoint::{Checkpoint, CheckpointStatus};
use crate::engine::EventSourcingEngine;
use crate::error::{Error, Result};
use crate::projector::{ProjectionMode, RegisteredProjector};
use crate::store::AllEventsQuery;
use crate::types::Sequence;

/// Summary report produced by a single [`CatchUpWorker::run_once`] pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatchUpReport {
    /// Names of projectors polled during this pass.
    pub projectors_polled: Vec<String>,
    /// Names of projectors skipped because another worker held their distributed lock.
    pub projectors_skipped_locked: Vec<String>,
    /// Names of projectors skipped because they are `Paused` or `Failed` (unless `retry_failed` is enabled).
    pub projectors_skipped_status: Vec<String>,
    /// Total stored events scanned across all polled projectors.
    pub events_processed: u64,
    /// Total events handled (matching aggregate/event filters).
    pub events_handled: u64,
    /// Non-fatal per-projector errors when `continue_on_error` is enabled.
    pub errors: Vec<ProjectorCatchUpError>,
    /// Elapsed wall-clock time in milliseconds.
    pub elapsed_ms: u64,
}

/// Per-projector error captured when [`CatchUpWorker::continue_on_error`] is enabled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectorCatchUpError {
    /// Name of the projector that failed.
    pub projector: String,
    /// Global sequence number at which projection failed.
    pub sequence: Sequence,
    /// Error message.
    pub message: String,
}

/// Configurable ordered catch-up worker polling `stored_events` sequentially per projector.
///
/// Build one via [`EventSourcingEngine::catch_up`]:
///
/// ```no_run
/// # use laravel_rust_event_sourcing::EventSourcingEngine;
/// # async fn example(engine: &EventSourcingEngine) -> laravel_rust_event_sourcing::Result<()> {
/// let report = engine
///     .catch_up()
///     .batch_size(250)
///     .include_queued(true) // also heal any missed queued projector events
///     .run_once()
///     .await?;
/// # let _ = report;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct CatchUpWorker {
    engine: EventSourcingEngine,
    projector_names: Vec<String>,
    include_queued: bool,
    retry_failed: bool,
    continue_on_error: bool,
    distributed_lock: bool,
    lock_ttl_seconds: i64,
    batch_size: usize,
}

impl fmt::Debug for CatchUpWorker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatchUpWorker")
            .field("projector_names", &self.projector_names)
            .field("include_queued", &self.include_queued)
            .field("retry_failed", &self.retry_failed)
            .field("continue_on_error", &self.continue_on_error)
            .field("distributed_lock", &self.distributed_lock)
            .field("lock_ttl_seconds", &self.lock_ttl_seconds)
            .field("batch_size", &self.batch_size)
            .finish()
    }
}

impl CatchUpWorker {
    pub(crate) fn new(engine: EventSourcingEngine) -> Self {
        Self {
            engine,
            projector_names: Vec::new(),
            include_queued: false,
            retry_failed: false,
            continue_on_error: true,
            distributed_lock: true,
            lock_ttl_seconds: 30,
            batch_size: 250,
        }
    }

    /// Limits catch-up polling to a specific registered projector (repeatable).
    ///
    /// When specified explicitly, named projectors are polled regardless of their
    /// [`ProjectionMode`]. When omitted, all [`ProjectionMode::CatchUp`] projectors
    /// are polled automatically.
    #[must_use]
    pub fn projector(mut self, name: impl Into<String>) -> Self {
        self.projector_names.push(name.into());
        self
    }

    /// Limits catch-up polling to a collection of registered projector names.
    #[must_use]
    pub fn projectors(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.projector_names
            .extend(names.into_iter().map(Into::into));
        self
    }

    /// Also polls [`ProjectionMode::Queued`] projectors (outbox-healing mode), ensuring
    /// any events dropped during a queue broker outage are recovered in strict order.
    #[must_use]
    pub const fn include_queued(mut self, enabled: bool) -> Self {
        self.include_queued = enabled;
        self
    }

    /// Re-attempts projectors whose checkpoint is currently [`CheckpointStatus::Failed`].
    #[must_use]
    pub const fn retry_failed(mut self, enabled: bool) -> Self {
        self.retry_failed = enabled;
        self
    }

    /// Controls whether a failure in one projector records the error and continues polling
    /// remaining projectors (`true`, default) or aborts the pass immediately (`false`).
    #[must_use]
    pub const fn continue_on_error(mut self, enabled: bool) -> Self {
        self.continue_on_error = enabled;
        self
    }

    /// Uses `laravel::cache::lock` (when running inside an active Laravel context) to prevent
    /// multiple worker processes from processing the same projector concurrently.
    #[must_use]
    pub const fn distributed_lock(mut self, enabled: bool) -> Self {
        self.distributed_lock = enabled;
        self
    }

    /// Sets the distributed cache lock TTL in seconds (clamped to at least 5 seconds).
    #[must_use]
    pub fn lock_ttl_seconds(mut self, seconds: i64) -> Self {
        self.lock_ttl_seconds = seconds.max(5);
        self
    }

    /// Sets the number of stored events fetched per SQL query batch (clamped to at least 1).
    #[must_use]
    pub fn batch_size(mut self, size: usize) -> Self {
        self.batch_size = size.max(1);
        self
    }

    /// Runs a single catch-up pass draining all currently available events for every selected
    /// projector up to the current head sequence.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownProjector`] if an explicit projector name is unregistered,
    /// or any store/projector error when `continue_on_error` is `false`.
    pub async fn run_once(&self) -> Result<CatchUpReport> {
        let started = Instant::now();
        let selected = self.resolve_projectors()?;
        let mut report = CatchUpReport::default();

        for reg in &selected {
            let name = reg.name();
            let span = tracing::debug_span!("event_sourcing.catch_up", projector = name);

            async {
                let cp = self.engine.checkpoint_store().get(name).await?;
                if let Some(ref existing) = cp {
                    match existing.status {
                        CheckpointStatus::Paused | CheckpointStatus::Replaying => {
                            report.projectors_skipped_status.push(name.to_owned());
                            return Ok::<(), Error>(());
                        }
                        CheckpointStatus::Failed if !self.retry_failed => {
                            report.projectors_skipped_status.push(name.to_owned());
                            return Ok(());
                        }
                        CheckpointStatus::Active | CheckpointStatus::Failed => {}
                    }
                }

                // Optionally acquire a distributed Laravel cache lock per projector.
                let lock = if self.distributed_lock
                    && laravel::context::Context::current().is_some()
                {
                    let lock_name = format!("event_sourcing:catch_up:{name}");
                    match laravel::cache::lock(&lock_name, self.lock_ttl_seconds.seconds()) {
                        Ok(lock) => match lock.acquire().await {
                            Ok(true) => Some(lock),
                            Ok(false) => {
                                report.projectors_skipped_locked.push(name.to_owned());
                                return Ok(());
                            }
                            Err(err) => {
                                tracing::warn!(
                                    projector = name,
                                    error = %err,
                                    "failed to acquire cache lock; proceeding without distributed lock"
                                );
                                None
                            }
                        },
                        Err(err) => {
                            tracing::warn!(
                                projector = name,
                                error = %err,
                                "cache store unavailable for catch-up lock; proceeding locally"
                            );
                            None
                        }
                    }
                } else {
                    None
                };

                report.projectors_polled.push(name.to_owned());
                let outcome = self.drain_projector(reg, &mut report).await;

                if let Some(lock) = lock {
                    let _ = lock.release().await;
                }

                outcome
            }
            .instrument(span)
            .await?;
        }

        report.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(report)
    }

    /// Continuously polls for new events every `poll_interval` until `shutdown` resolves.
    ///
    /// Immediately performs another pass whenever events were processed (zero artificial
    /// latency during backlog catch-up), sleeping `poll_interval` only when idle.
    ///
    /// # Errors
    ///
    /// Propagates errors from [`run_once`](Self::run_once).
    pub async fn run_until<F>(&self, shutdown: F, poll_interval: Duration) -> Result<CatchUpReport>
    where
        F: Future<Output = ()> + Send,
    {
        let mut cumulative = CatchUpReport::default();
        let started = Instant::now();
        tokio::pin!(shutdown);

        loop {
            let pass = self.run_once().await?;
            cumulative.events_processed += pass.events_processed;
            cumulative.events_handled += pass.events_handled;
            cumulative.errors.extend(pass.errors);

            if pass.events_processed > 0 {
                // Check shutdown without delaying backlog draining.
                tokio::select! {
                    biased;
                    () = &mut shutdown => break,
                    () = tokio::task::yield_now() => {}
                }
            } else {
                tokio::select! {
                    biased;
                    () = &mut shutdown => break,
                    () = tokio::time::sleep(poll_interval) => {}
                }
            }
        }

        cumulative.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(cumulative)
    }

    async fn drain_projector(
        &self,
        reg: &RegisteredProjector,
        report: &mut CatchUpReport,
    ) -> Result<()> {
        let name = reg.name();
        let mut cursor = self
            .engine
            .checkpoint_store()
            .get(name)
            .await?
            .map_or(Sequence::ZERO, |c| c.last_sequence);

        let agg_types: Vec<String> = reg
            .projector
            .aggregate_types()
            .iter()
            .map(|s| (*s).to_owned())
            .collect();

        loop {
            let mut query = AllEventsQuery::new().after(cursor).limit(self.batch_size);
            if !agg_types.is_empty() {
                query = query.aggregate_types(agg_types.clone());
            }

            let batch = self.engine.event_store().load_all(query).await?;
            if batch.is_empty() {
                break;
            }

            let mut advanced_to = None;
            for stored in &batch {
                report.events_processed += 1;
                match reg.projector.project(stored, self.engine.upcasters()).await {
                    Ok(handled) => {
                        if handled {
                            report.events_handled += 1;
                        }
                        cursor = stored.sequence;
                        advanced_to = Some(stored.sequence);
                    }
                    Err(err) => {
                        if let Some(last_ok) = advanced_to {
                            let _ = self
                                .engine
                                .checkpoint_store()
                                .save(Checkpoint::active(name, last_ok))
                                .await;
                        }
                        let _ = self
                            .engine
                            .checkpoint_store()
                            .mark_failed(name, stored.sequence, &err.to_string())
                            .await;
                        if self.continue_on_error {
                            report.errors.push(ProjectorCatchUpError {
                                projector: name.to_owned(),
                                sequence: stored.sequence,
                                message: err.to_string(),
                            });
                            return Ok(());
                        }
                        return Err(err);
                    }
                }
            }

            if let Some(seq) = advanced_to {
                self.engine
                    .checkpoint_store()
                    .save(Checkpoint::active(name, seq))
                    .await?;
            }

            if batch.len() < self.batch_size {
                break;
            }
        }

        Ok(())
    }

    fn resolve_projectors(&self) -> Result<Vec<RegisteredProjector>> {
        if !self.projector_names.is_empty() {
            let mut seen = BTreeSet::new();
            let mut out = Vec::with_capacity(self.projector_names.len());
            for name in &self.projector_names {
                if !seen.insert(name.as_str()) {
                    continue;
                }
                let reg = self
                    .engine
                    .find_projector(name)
                    .ok_or_else(|| Error::UnknownProjector(name.clone()))?;
                out.push(reg.clone());
            }
            return Ok(out);
        }

        Ok(self
            .engine
            .projectors()
            .iter()
            .filter(|reg| {
                matches!(reg.mode, ProjectionMode::CatchUp)
                    || (self.include_queued && matches!(reg.mode, ProjectionMode::Queued { .. }))
            })
            .cloned()
            .collect())
    }
}
