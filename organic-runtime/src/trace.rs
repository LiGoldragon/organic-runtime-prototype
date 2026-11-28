//! The probe the tests read the order of dying through. It is compiled in
//! only under the `trace` feature, which only the tests enable; an ordinary
//! build holds none of it. It is not the introspective build (the
//! `introspective` feature, in `introspective.rs`): it is the least the
//! tests need to see an order, and the two share nothing but the path of
//! an organ, each organism's own `Organ`.

use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use crate::Death;
use crate::organ::Path;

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

/// A step, and the organism that took it, as a path from the top organism.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event<Organ> {
    pub organ: Organ,
    pub step: Step,
}

/// One record of events, read by the test: every organism of a test records
/// into it, each through its trace.
pub struct Record<Organ> {
    store: Arc<Store<Organ>>,
}

struct Store<Organ> {
    events: Mutex<Vec<Event<Organ>>>,
    recorded: Notify,
}

impl<Organ> Default for Record<Organ> {
    fn default() -> Self {
        Self {
            store: Arc::new(Store {
                events: Mutex::new(Vec::new()),
                recorded: Notify::new(),
            }),
        }
    }
}

impl<Organ> Clone for Record<Organ> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
        }
    }
}

impl<Organ: Path> Record<Organ> {
    /// The trace that records into this record: the top organism's.
    pub fn trace(&self) -> Trace<Organ> {
        let store = Arc::clone(&self.store);
        Trace {
            recording: Arc::new(move |organ, step| {
                store
                    .events
                    .lock()
                    .expect("the record is never poisoned")
                    .push(Event { organ, step });
                store.recorded.notify_waiters();
            }),
        }
    }

    pub fn events(&self) -> Vec<Event<Organ>> {
        self.store
            .events
            .lock()
            .expect("the record is never poisoned")
            .clone()
    }

    /// Waits until the event has been recorded.
    pub async fn reached(&self, event: Event<Organ>) {
        self.reached_times(event, 1).await;
    }

    /// Waits until the event has been recorded `times` times.
    pub async fn reached_times(&self, event: Event<Organ>, times: usize) {
        loop {
            let recorded = self.store.recorded.notified();
            tokio::pin!(recorded);
            recorded.as_mut().enable();
            if self.count(event) >= times {
                return;
            }
            recorded.await;
        }
    }

    pub fn count(&self, event: Event<Organ>) -> usize {
        self.events()
            .iter()
            .filter(|recorded| **recorded == event)
            .count()
    }
}

/// Where an organism records its steps, in its own paths: into the record,
/// or into its holder's trace, its path carried into the holder's.
pub struct Trace<Organ> {
    recording: Arc<dyn Fn(Organ, Step) + Send + Sync>,
}

impl<Organ> Clone for Trace<Organ> {
    fn clone(&self) -> Self {
        Self {
            recording: Arc::clone(&self.recording),
        }
    }
}

impl<Organ: Path> Trace<Organ> {
    pub fn record(&self, organ: Organ, step: Step) {
        (self.recording)(organ, step);
    }

    pub fn witness(&self, organ: Organ, step: Step) -> Witness<Organ> {
        Witness {
            trace: self.clone(),
            event: Event { organ, step },
        }
    }

    /// The trace a holder hands an organ: what the organ records reaches
    /// this trace with the organ's path carried into the holder's, as
    /// `Organ::Lock(step's organ)`.
    pub fn within<Inner: Path>(&self, path: fn(Inner) -> Organ) -> Trace<Inner> {
        let holder = self.clone();
        Trace {
            recording: Arc::new(move |organ, step| holder.record(path(organ), step)),
        }
    }
}

/// Records its event when it is dropped: placed beside what it witnesses,
/// it records that drop on an unwinding as on an ordinary return.
pub struct Witness<Organ: Path> {
    trace: Trace<Organ>,
    event: Event<Organ>,
}

impl<Organ: Path> Drop for Witness<Organ> {
    fn drop(&mut self) {
        self.trace.record(self.event.organ, self.event.step);
    }
}
