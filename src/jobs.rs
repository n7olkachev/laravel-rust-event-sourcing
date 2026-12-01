//! Built-in Laravel queue jobs for asynchronous projectors and reactors.
//!
//! Jobs carry only lightweight event sequence numbers rather than duplicating event JSON
//! payloads onto the queue; workers load authoritative events directly from the event store.

use laravel::container::Inject;
use laravel::queue::{Queueable, job};

use crate::engine::EventSourcingEngine;
use crate::types::Sequence;

/// Laravel queue job that executes a registered async projector for a batch of stored event sequences.
#[derive(Debug, Clone, Queueable)]
pub struct RunQueuedProjector {
    /// Registered projector name.
    pub projector: String,
    /// Global event sequence numbers to project in ascending order.
    pub sequences: Vec<u64>,
}

#[job(name = "event_sourcing.run_projector")]
impl RunQueuedProjector {
    async fn handle(self, engine: Inject<EventSourcingEngine>) -> laravel::Result<()> {
        let sequences: Vec<Sequence> = self.sequences.into_iter().map(Sequence::new).collect();
        engine
            .process_queued_projector(&self.projector, &sequences)
            .await
            .map_err(laravel::Error::from)
    }
}

/// Laravel queue job that executes a registered async reactor for a batch of stored event sequences.
#[derive(Debug, Clone, Queueable)]
pub struct RunQueuedReactor {
    /// Registered reactor name.
    pub reactor: String,
    /// Global event sequence numbers to react to in ascending order.
    pub sequences: Vec<u64>,
}

#[job(name = "event_sourcing.run_reactor")]
impl RunQueuedReactor {
    async fn handle(self, engine: Inject<EventSourcingEngine>) -> laravel::Result<()> {
        let sequences: Vec<Sequence> = self.sequences.into_iter().map(Sequence::new).collect();
        engine
            .process_queued_reactor(&self.reactor, &sequences)
            .await
            .map_err(laravel::Error::from)
    }
}
