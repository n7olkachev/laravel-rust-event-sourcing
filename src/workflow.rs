//! Durable workflow sagas bridging domain events natively to [`laravel::workflow`].
//!
//! Because workflow bridges implement [`TypedReactor`], they execute strictly after
//! events are durably committed and **never** fire during `event-sourcing:replay`.

use std::fmt;
use std::future::IntoFuture;
use std::marker::PhantomData;

use laravel::workflow::{PendingStart, RunId, Workflow};
use serde::Serialize;

use crate::error::{Error, Result};
use crate::event::DomainEvent;
use crate::reactor::TypedReactor;
use crate::types::EventEnvelope;

type StarterMarker<E, W, S> = PhantomData<fn() -> (E, W, S)>;

/// A [`TypedReactor`] that starts a durable [`laravel::workflow::Workflow`] in response
/// to committed domain events.
///
/// The mapper closure receives `&EventEnvelope<E>` and returns `Option<PendingStart<W, S>>`
/// (supporting both `workflow.start()` and deduplicated `workflow.start().unique(...)`).
///
/// Register directly on [`EventSourcingServiceProvider::start_workflow`](crate::provider::EventSourcingServiceProvider::start_workflow)
/// or [`EventSourcingEngineBuilder::start_workflow`](crate::engine::EventSourcingEngineBuilder::start_workflow).
pub struct WorkflowStarterReactor<E, W, S, F> {
    name: &'static str,
    aggregate_types: &'static [&'static str],
    mapper: F,
    _marker: StarterMarker<E, W, S>,
}

impl<E, W, S, F> fmt::Debug for WorkflowStarterReactor<E, W, S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkflowStarterReactor")
            .field("name", &self.name)
            .field("aggregate_types", &self.aggregate_types)
            .finish_non_exhaustive()
    }
}

impl<E, W, S, F> WorkflowStarterReactor<E, W, S, F>
where
    E: DomainEvent,
    W: Workflow,
    PendingStart<W, S>: IntoFuture<Output = laravel::Result<S>>,
    <PendingStart<W, S> as IntoFuture>::IntoFuture: Send,
    F: Fn(&EventEnvelope<E>) -> Option<PendingStart<W, S>> + Send + Sync + 'static,
{
    /// Creates a new workflow-starter reactor for the specified aggregate types.
    #[must_use]
    pub const fn new(
        name: &'static str,
        aggregate_types: &'static [&'static str],
        mapper: F,
    ) -> Self {
        Self {
            name,
            aggregate_types,
            mapper,
            _marker: PhantomData,
        }
    }
}

impl<E, W, S, F> TypedReactor for WorkflowStarterReactor<E, W, S, F>
where
    E: DomainEvent,
    W: Workflow,
    S: Send + 'static,
    PendingStart<W, S>: IntoFuture<Output = laravel::Result<S>>,
    <PendingStart<W, S> as IntoFuture>::IntoFuture: Send,
    F: Fn(&EventEnvelope<E>) -> Option<PendingStart<W, S>> + Send + Sync + 'static,
{
    type Event = E;

    fn name(&self) -> &'static str {
        self.name
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        self.aggregate_types
    }

    async fn handle(&self, envelope: &EventEnvelope<E>) -> Result<()> {
        if laravel::context::Context::current().is_none() {
            return Err(Error::InvalidConfig(format!(
                "workflow reactor `{}` requires an active Laravel application context",
                self.name
            )));
        }

        if let Some(pending) = (self.mapper)(envelope) {
            let _ = pending.await?;
            tracing::debug!(
                reactor = self.name,
                workflow = W::NAME,
                stream_id = %envelope.stream_id,
                event_type = envelope.event_type.as_str(),
                "started durable workflow from domain event"
            );
        }

        Ok(())
    }
}

/// A [`TypedReactor`] that resumes a waiting durable [`laravel::workflow::Workflow`]
/// by delivering a typed value to a workflow wait token when a domain event commits.
///
/// The mapper closure returns `Option<(String, V)>` where the first tuple element is
/// the workflow wait token and the second is the serializable payload delivered via
/// [`laravel::workflow::resume`].
pub struct WorkflowResumerReactor<E, V, F> {
    name: &'static str,
    aggregate_types: &'static [&'static str],
    mapper: F,
    _marker: PhantomData<fn() -> (E, V)>,
}

impl<E, V, F> fmt::Debug for WorkflowResumerReactor<E, V, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkflowResumerReactor")
            .field("name", &self.name)
            .field("aggregate_types", &self.aggregate_types)
            .finish_non_exhaustive()
    }
}

impl<E, V, F> WorkflowResumerReactor<E, V, F>
where
    E: DomainEvent,
    V: Serialize + Send + 'static,
    F: Fn(&EventEnvelope<E>) -> Option<(String, V)> + Send + Sync + 'static,
{
    /// Creates a new workflow-resumer reactor for the specified aggregate types.
    #[must_use]
    pub const fn new(
        name: &'static str,
        aggregate_types: &'static [&'static str],
        mapper: F,
    ) -> Self {
        Self {
            name,
            aggregate_types,
            mapper,
            _marker: PhantomData,
        }
    }
}

impl<E, V, F> TypedReactor for WorkflowResumerReactor<E, V, F>
where
    E: DomainEvent,
    V: Serialize + Send + 'static,
    F: Fn(&EventEnvelope<E>) -> Option<(String, V)> + Send + Sync + 'static,
{
    type Event = E;

    fn name(&self) -> &'static str {
        self.name
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        self.aggregate_types
    }

    async fn handle(&self, envelope: &EventEnvelope<E>) -> Result<()> {
        if laravel::context::Context::current().is_none() {
            return Err(Error::InvalidConfig(format!(
                "workflow reactor `{}` requires an active Laravel application context",
                self.name
            )));
        }

        if let Some((token, value)) = (self.mapper)(envelope) {
            let outcome = laravel::workflow::resume(token.clone(), value).await?;
            tracing::debug!(
                reactor = self.name,
                token = token.as_str(),
                outcome = ?outcome,
                stream_id = %envelope.stream_id,
                "resumed durable workflow token from domain event"
            );
        }

        Ok(())
    }
}

/// A [`TypedReactor`] that cancels a running durable [`laravel::workflow::Workflow`]
/// when a compensating domain event (such as `OrderCancelled`) commits.
pub struct WorkflowCancellerReactor<E, F> {
    name: &'static str,
    aggregate_types: &'static [&'static str],
    mapper: F,
    _marker: PhantomData<fn() -> E>,
}

impl<E, F> fmt::Debug for WorkflowCancellerReactor<E, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkflowCancellerReactor")
            .field("name", &self.name)
            .field("aggregate_types", &self.aggregate_types)
            .finish_non_exhaustive()
    }
}

impl<E, F> WorkflowCancellerReactor<E, F>
where
    E: DomainEvent,
    F: Fn(&EventEnvelope<E>) -> Option<(RunId, Option<String>)> + Send + Sync + 'static,
{
    /// Creates a new workflow-canceller reactor.
    #[must_use]
    pub const fn new(
        name: &'static str,
        aggregate_types: &'static [&'static str],
        mapper: F,
    ) -> Self {
        Self {
            name,
            aggregate_types,
            mapper,
            _marker: PhantomData,
        }
    }
}

impl<E, F> TypedReactor for WorkflowCancellerReactor<E, F>
where
    E: DomainEvent,
    F: Fn(&EventEnvelope<E>) -> Option<(RunId, Option<String>)> + Send + Sync + 'static,
{
    type Event = E;

    fn name(&self) -> &'static str {
        self.name
    }

    fn aggregate_types(&self) -> &'static [&'static str] {
        self.aggregate_types
    }

    async fn handle(&self, envelope: &EventEnvelope<E>) -> Result<()> {
        if laravel::context::Context::current().is_none() {
            return Err(Error::InvalidConfig(format!(
                "workflow reactor `{}` requires an active Laravel application context",
                self.name
            )));
        }

        if let Some((run_id, reason)) = (self.mapper)(envelope) {
            let mut pending = laravel::workflow::cancel(run_id);
            if let Some(reason) = reason {
                pending = pending.reason(reason);
            }
            let cancelled = pending.await?;
            tracing::debug!(
                reactor = self.name,
                %run_id,
                cancelled,
                "processed durable workflow cancellation from domain event"
            );
        }

        Ok(())
    }
}
