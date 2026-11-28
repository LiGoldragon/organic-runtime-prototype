//! The emitter's runtime, written once for every organism: an end, and the
//! carrier behind it.
//!
//! ```ethos
//! Types
//! [ Rejection.[ Unadmitted Undecodable ]
//!   Unobserved.[ Unsubmitted
//!                Rejected.Rejection
//!                Unanswered ] ]
//! ```
//!
//! `Rejection` and `Unobserved` stand here in place of the `nexus` library,
//! which would hold them. `Emittable` stands in place of the translator
//! library: in this prototype an emission is carried in the same process,
//! by its own `emit`, where the translator program will later stand. That
//! seam is the one trait.

use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::Bound;
#[cfg(feature = "introspective")]
use crate::introspective::{Asker, Gauge};
#[cfg(feature = "trace")]
use crate::trace::{Organ, Step, Trace};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    Unadmitted,
    Undecodable,
}

/// How an emission ended without its outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unobserved {
    /// No translator took the emission; nothing was done.
    Unsubmitted,
    /// The translator refused it before the call; nothing was done.
    Rejected(Rejection),
    /// The outcome never came back; the call may have been made.
    Unanswered,
}

/// What an emission does: one call, one outcome. Written by hand on each
/// emission, as a translator writes it.
pub trait Emittable {
    type Outcome;
    fn emit(&self) -> Self::Outcome;
}

/// What the receptor of an organism takes from the carrier of one of its ends.
pub trait Deliverable<Sent: Emittable> {
    fn observed(outcome: Sent::Outcome) -> Self;
    fn unobserved(sent: Sent, unobserved: Unobserved) -> Self;
}

/// One end of the emitter. A send never waits.
pub struct End<Sent> {
    sender: mpsc::Sender<Sent>,
}

/// An emission the end did not take, given back.
#[derive(Debug, PartialEq, Eq)]
pub enum Unsent<Sent> {
    /// The end has no room.
    Saturated(Sent),
    /// The end is closed: the organism is dying.
    Dead(Sent),
}

impl<Sent> End<Sent> {
    pub fn send(&self, sent: Sent) -> Result<(), Unsent<Sent>> {
        self.sender.try_send(sent).map_err(|error| match error {
            mpsc::error::TrySendError::Full(sent) => Unsent::Saturated(sent),
            mpsc::error::TrySendError::Closed(sent) => Unsent::Dead(sent),
        })
    }
}

/// The life of the carrier behind an end, held by its organism beside the
/// lives of its organs. It carries one emission at a time and delivers what
/// came of it into the receptor. It reaches the receptor through a weak
/// sender, so it never keeps its organism reachable.
pub struct Carrier {
    close: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
    ended: bool,
}

/// What the carrier's task holds.
struct Carrying<Sent, Reception> {
    queue: mpsc::Receiver<Sent>,
    closing: oneshot::Receiver<()>,
    receptor: mpsc::WeakSender<Reception>,
    #[cfg(feature = "trace")]
    trace: Trace,
    #[cfg(feature = "trace")]
    organ: Organ,
    /// The gauge of the receptor it delivers into.
    #[cfg(feature = "introspective")]
    gauge: Arc<Gauge>,
}

impl Carrier {
    pub fn start<Sent, Reception>(
        bound: Bound,
        receptor: mpsc::WeakSender<Reception>,
        #[cfg(feature = "trace")] trace: Trace,
        #[cfg(feature = "trace")] organ: Organ,
        #[cfg(feature = "introspective")] gauge: Arc<Gauge>,
    ) -> (End<Sent>, Carrier)
    where
        Sent: Emittable + Send + Sync + 'static,
        Sent::Outcome: Send + 'static,
        Reception: Deliverable<Sent> + Send + 'static,
    {
        let (sender, queue) = mpsc::channel(bound.room());
        let (close, closing) = oneshot::channel();
        let carrying = Carrying {
            queue,
            closing,
            receptor,
            #[cfg(feature = "trace")]
            trace,
            #[cfg(feature = "trace")]
            organ,
            #[cfg(feature = "introspective")]
            gauge,
        };
        let task = tokio::spawn(carrying.carry());
        (
            End { sender },
            Carrier {
                close: Some(close),
                task,
                ended: false,
            },
        )
    }

    /// Resolves when the carrier's task has ended of itself.
    pub async fn ended(&mut self) {
        if !self.ended {
            let _ = (&mut self.task).await;
            self.ended = true;
        }
    }

    /// Closes the end: what is queued in it is dropped, what is in flight
    /// is awaited.
    pub async fn close(mut self) {
        if let Some(close) = self.close.take() {
            let _ = close.send(());
        }
        self.ended().await;
    }
}

impl<Sent, Reception> Carrying<Sent, Reception>
where
    Sent: Emittable + Send + Sync + 'static,
    Sent::Outcome: Send + 'static,
    Reception: Deliverable<Sent> + Send + 'static,
{
    async fn carry(mut self) {
        loop {
            tokio::select! {
                biased;
                _ = &mut self.closing => break,
                sent = self.queue.recv() => match sent {
                    None => break,
                    Some(sent) => self.deliver(sent).await,
                },
            }
        }
    }

    /// Carries one emission to its outcome and delivers it. An emit that
    /// panics is an outcome that never came back: Unanswered, delivered with
    /// its emission. A delivery waits for room in the receptor: a return is
    /// held, never dropped. A receptor no longer reachable takes nothing.
    async fn deliver(&mut self, sent: Sent) {
        #[cfg(feature = "trace")]
        self.trace.record(self.organ, Step::Carrying);
        let sent = Arc::new(sent);
        let carried = Arc::clone(&sent);
        let outcome = tokio::task::spawn_blocking(move || carried.emit()).await;
        let reception = match outcome {
            Ok(outcome) => Reception::observed(outcome),
            Err(_) => match Arc::try_unwrap(sent) {
                Ok(sent) => Reception::unobserved(sent, Unobserved::Unanswered),
                Err(_) => return,
            },
        };
        #[cfg(feature = "trace")]
        self.trace.record(self.organ, Step::Carried);
        if let Some(receptor) = self.receptor.upgrade() {
            #[cfg(not(feature = "introspective"))]
            let _ = receptor.send(reception).await;
            // The carrier is of the organism it delivers into: it asks as that organ.
            #[cfg(feature = "introspective")]
            let _ = self
                .gauge
                .send(&receptor, Asker::Organ(self.gauge.organ()), reception)
                .await;
        }
    }
}
