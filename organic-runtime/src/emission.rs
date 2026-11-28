//! The emitter's runtime, written once for every organism: an end, and the
//! carrier behind it.
//!
//! ```ethos
//! Types
//! [ Rejection.[ Unadmitted Undecodable ]
//!   Translated.[ Observed.Outcome
//!                Rejected.Rejection
//!                Unanswered ]
//!   Unobserved.[ Unsubmitted
//!                Rejected.Rejection
//!                Unanswered ] ]
//! ```
//!
//! `Rejection`, `Translated` and `Unobserved` stand here in place of the
//! `nexus` library, which would hold them. `Translating` is the seam to the translator: what
//! the carrier of an end holds is the translator of that end, and the
//! emission is its input. In this prototype the translator runs in the same
//! process, given at start by whoever starts the organism; where it stands
//! later is open, and moving it changes only what implements the trait.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::Bound;
#[cfg(feature = "introspective")]
use crate::introspective::{Asker, Gauge};
#[cfg(any(feature = "trace", feature = "introspective"))]
use crate::organ::Path;
#[cfg(feature = "trace")]
use crate::trace::{Step, Trace};

/// Why a translator refused an emission before its call. Under `datom` it
/// has its datom form, so a nexus that stores the rejection it was given
/// stores this one, not a copy of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Composing)
)]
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

/// What a translator yields of one emission. Unsubmitted is no part of it:
/// that is the carrier's own, for an emission no translator took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Translated<Outcome> {
    /// The call was made and its outcome came back.
    Observed(Outcome),
    /// The translator refused the emission before the call; nothing was done.
    Rejected(Rejection),
    /// The outcome never came back; the call may have been made.
    Unanswered,
}

/// The translator of one end: it takes an emission, makes its one call, and
/// yields what came of it. Held by the end's carrier, run on a blocking
/// thread. A translator panics for nothing it can foresee: what it can
/// foresee it yields, Rejected or Unanswered. A translation that panics is
/// Unanswered all the same.
pub trait Translating<Sent> {
    type Outcome;
    fn translate(&self, sent: &Sent) -> Translated<Self::Outcome>;
}

/// What the receptor of an organism takes from the carrier of one of its
/// ends: the emission, with the outcome its translator yielded, or
/// unobserved. A body matches what returns by the emission it is given
/// back, never by anything a translator copied into the outcome.
pub trait Deliverable<Sent, Outcome> {
    /// The organism delivered into, in its own paths: what its carrier
    /// records and asks as.
    #[cfg(any(feature = "trace", feature = "introspective"))]
    type Organ: Path;
    fn observed(sent: Sent, outcome: Outcome) -> Self;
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
/// lives of its organs. It holds the end's translator, carries one emission
/// at a time through it, and delivers what came of it into the receptor. It
/// reaches the receptor through a weak sender, so it never keeps its
/// organism reachable.
pub struct Carrier {
    close: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
    ended: bool,
}

/// What the carrier's task holds.
struct Carrying<Sent, Translator, Reception>
where
    Translator: Translating<Sent>,
    Reception: Deliverable<Sent, Translator::Outcome>,
{
    queue: mpsc::Receiver<Sent>,
    translator: Arc<Translator>,
    closing: oneshot::Receiver<()>,
    receptor: mpsc::WeakSender<Reception>,
    #[cfg(feature = "trace")]
    trace: Trace<Reception::Organ>,
    #[cfg(feature = "trace")]
    organ: Reception::Organ,
    /// The gauge of the receptor it delivers into.
    #[cfg(feature = "introspective")]
    gauge: Arc<Gauge<Reception::Organ>>,
}

impl Carrier {
    pub fn start<Sent, Translator, Reception>(
        bound: Bound,
        translator: Translator,
        receptor: mpsc::WeakSender<Reception>,
        #[cfg(feature = "trace")] trace: Trace<Reception::Organ>,
        #[cfg(feature = "trace")] organ: Reception::Organ,
        #[cfg(feature = "introspective")] gauge: Arc<Gauge<Reception::Organ>>,
    ) -> (End<Sent>, Carrier)
    where
        Sent: Send + 'static,
        Translator: Translating<Sent> + Send + Sync + 'static,
        Translator::Outcome: Send + 'static,
        Reception: Deliverable<Sent, Translator::Outcome> + Send + 'static,
    {
        let (sender, queue) = mpsc::channel(bound.room());
        let (close, closing) = oneshot::channel();
        let carrying = Carrying {
            queue,
            translator: Arc::new(translator),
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

impl<Sent, Translator, Reception> Carrying<Sent, Translator, Reception>
where
    Sent: Send + 'static,
    Translator: Translating<Sent> + Send + Sync + 'static,
    Translator::Outcome: Send + 'static,
    Reception: Deliverable<Sent, Translator::Outcome> + Send + 'static,
{
    async fn carry(mut self) {
        loop {
            tokio::select! {
                biased;
                _ = &mut self.closing => break,
                sent = self.queue.recv() => match sent {
                    None => break,
                    Some(sent) => {
                        if self.deliver(sent).await.is_err() {
                            break;
                        }
                    }
                },
            }
        }
    }

    /// Carries one emission through the translator and delivers it with
    /// what came of it: its outcome, or unobserved, Rejected or Unanswered.
    /// The emission goes into the blocking thread and comes back out of it
    /// beside what was translated; a translation that panics is caught
    /// there, and is Unanswered. A delivery waits for room in the receptor:
    /// a return is held, never dropped. A receptor no longer reachable
    /// takes nothing.
    ///
    /// The blocking thread gives nothing back only where it never ran, the
    /// runtime shutting down: then the emission is lost with the carrier,
    /// which ends, and its organism dies Failed.
    async fn deliver(&mut self, sent: Sent) -> Result<(), tokio::task::JoinError> {
        #[cfg(feature = "trace")]
        self.trace.record(self.organ, Step::Carrying);
        let translator = Arc::clone(&self.translator);
        let (sent, translated) = tokio::task::spawn_blocking(move || {
            let translated =
                std::panic::catch_unwind(AssertUnwindSafe(|| translator.translate(&sent)))
                    .unwrap_or(Translated::Unanswered);
            (sent, translated)
        })
        .await?;
        let reception = match translated {
            Translated::Observed(outcome) => Reception::observed(sent, outcome),
            Translated::Rejected(rejection) => {
                Reception::unobserved(sent, Unobserved::Rejected(rejection))
            }
            Translated::Unanswered => Reception::unobserved(sent, Unobserved::Unanswered),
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
        Ok(())
    }
}
