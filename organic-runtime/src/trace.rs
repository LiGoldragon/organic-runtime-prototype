//! The probe the tests read the order of dying through. It is compiled in
//! only under the `trace` feature, which only the tests enable; an ordinary
//! build holds none of it. It is not the introspective build (the
//! `introspective` feature, in `introspective.rs`): it is the least the
//! tests need to see an order, and the two share nothing but `Organ`.

use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use crate::Death;

/// Which organism a step was taken by: the one `Organ`, shared with the
/// introspective build.
pub use crate::organ::Organ;

/// What an organism did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// A signal was taken out of the receptor.
    Received,
    /// A signal was answered.
    Answered,
    /// The receptor was closed: every held sender is answered Dead.
    ReceptorClosed,
    /// The queued signals were taken out unanswered: each of their senders is answered Dead.
    Drained(i64),
    /// Every organ was stopped and awaited.
    OrgansStopped,
    /// The carrier of an end began to carry an emission.
    Carrying,
    /// The carrier of an end has the emission's outcome, or knows it unobserved.
    Carried,
    /// Every end was closed: what was queued in it dropped, what was in flight awaited.
    EndsClosed,
    /// The memory was dropped; recorded by the drop itself, on every path.
    MemoryDropped,
    /// The loop returned its death.
    DeathYielded(Death),
    /// The holder of the organism's life learned its death.
    DeathObserved(Death),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event {
    pub organ: Organ,
    pub step: Step,
}

/// One record of events, shared by every organism of a test.
#[derive(Clone, Default)]
pub struct Trace {
    events: Arc<Mutex<Vec<Event>>>,
    recorded: Arc<Notify>,
}

impl Trace {
    pub fn record(&self, organ: Organ, step: Step) {
        self.events
            .lock()
            .expect("the trace is never poisoned")
            .push(Event { organ, step });
        self.recorded.notify_waiters();
    }

    pub fn events(&self) -> Vec<Event> {
        self.events
            .lock()
            .expect("the trace is never poisoned")
            .clone()
    }

    /// Waits until the event has been recorded.
    pub async fn reached(&self, event: Event) {
        self.reached_times(event, 1).await;
    }

    /// Waits until the event has been recorded `times` times.
    pub async fn reached_times(&self, event: Event, times: usize) {
        loop {
            let recorded = self.recorded.notified();
            tokio::pin!(recorded);
            recorded.as_mut().enable();
            if self.count(event) >= times {
                return;
            }
            recorded.await;
        }
    }

    pub fn count(&self, event: Event) -> usize {
        self.events()
            .iter()
            .filter(|recorded| **recorded == event)
            .count()
    }

    pub fn witness(&self, organ: Organ, step: Step) -> Witness {
        Witness {
            trace: self.clone(),
            event: Event { organ, step },
        }
    }
}

/// Records its event when it is dropped: placed beside what it witnesses,
/// it records that drop on an unwinding as on an ordinary return.
pub struct Witness {
    trace: Trace,
    event: Event,
}

impl Drop for Witness {
    fn drop(&mut self) {
        self.trace.record(self.event.organ, self.event.step);
    }
}
