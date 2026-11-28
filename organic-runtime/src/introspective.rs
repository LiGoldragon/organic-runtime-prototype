//! The introspective build, written once for every organism. It is compiled
//! in only under the `introspective` feature, and an organism built with it
//! reports, at its receptor and at every send into it, what happens there.
//! An ordinary build holds none of it: no organism names anything of this
//! module but under the feature.
//!
//! ```ethos
//! Types
//! [ Filled.Integer
//!   Milliseconds.Integer
//!   Asker.[ Organ Holder Outside ]
//!   Wait.{ Asker Organ }
//!   Observation.[ Saturated.Organ
//!                 Filling.{ Organ Filled }
//!                 Surging.{ Organ Filled Milliseconds }
//!                 Held.Wait
//!                 HeldLong.{ Wait Milliseconds } ]
//!   Share.{ Integer Integer }
//!   Level.Share
//!   Rise.Share
//!   Surge.{ Rise Milliseconds }
//!   Watch.{ ⟦Level⟧ Surge Milliseconds }
//!   Signals.Integer ]
//! ```
//!
//! What is watched, and at what levels, is each organism's `Watch`, read
//! from the startup configuration into its seed. A level and a rise are
//! each a share of the receptor's bound, part then whole, so one watch
//! serves organisms of any bound: Filling at half and at three quarters of
//! the bound; Surging at a quarter of it more within 100 milliseconds;
//! HeldLong at 500 milliseconds:
//!
//! ```datom
//! { [ { 1 2 } { 3 4 } ] { { 1 4 } 100 } 500 }
//! ```
//!
//! A share and a count of milliseconds are each checked where the seed is
//! read: a share that is none and a negative count are refused.
//!
//! The number of signals each share stands for is worked out once at
//! start, from that organism's bound, rounded up: a share of a bound of 64
//! at { 1 2 } is 32 signals; of a bound of 3, 2.
//!
//! `Organ` is each organism's own, a path downward (see `organ.rs`): every
//! type here that names one is generic over it, and an organ's observer is
//! within its holder's, which carries each report's paths into its own.
//!
//! Nothing here runs unless a signal is sent or taken: a send is measured as
//! it is made, and the one timer is armed only while a sender is held.

#![allow(non_camel_case_types)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::Bound;
use crate::organ::Path;

/// How many signals a receptor's queue holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Filled(pub i64);

/// A count of milliseconds. Its Integer is private and checked where the
/// seed is read, so a watch cannot hold a time that is none: it is zero at
/// least.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Milliseconds {
    count: i64,
}

/// Why an Integer is not a count of milliseconds. Tentative.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MillisecondsRefusal {
    /// A count of milliseconds is zero at least.
    Negative(i64),
}

impl Milliseconds {
    pub fn new(count: i64) -> Result<Self, MillisecondsRefusal> {
        if count < 0 {
            Err(MillisecondsRefusal::Negative(count))
        } else {
            Ok(Self { count })
        }
    }

    pub fn count(&self) -> i64 {
        self.count
    }

    /// The count is zero at least, so its magnitude is the count itself.
    pub fn duration(&self) -> Duration {
        Duration::from_millis(self.count.unsigned_abs())
    }

    /// A duration measured, held at the largest count where it is longer.
    fn of(duration: Duration) -> Self {
        Self {
            count: i64::try_from(duration.as_millis()).unwrap_or(i64::MAX),
        }
    }
}

/// Who sends: the organism itself or one of its organs (an organism's
/// carrier asks as the organism), the organism holding it, or a sender that
/// is no organ, a test or a connection. A handle is stamped by its holder:
/// an organism cannot name its holder, so it is `Holder`, which the
/// holder's observer carries into its own paths as the holder itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asker<Organ> {
    Organ(Organ),
    Holder,
    Outside,
}

/// A sender held: the sender, then the organism whose receptor holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Wait<Organ> {
    pub asker: Asker<Organ>,
    pub organ: Organ,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Filling_Data<Organ> {
    pub organ: Organ,
    pub filled: Filled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Surging_Data<Organ> {
    pub organ: Organ,
    pub filled: Filled,
    pub milliseconds: Milliseconds,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldLong_Data<Organ> {
    pub wait: Wait<Organ>,
    pub milliseconds: Milliseconds,
}

/// What is reported: a signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Observation<Organ> {
    /// A send took a receptor's last room.
    Saturated(Organ),
    /// A send brought a receptor's queue up to a watched level.
    Filling(Filling_Data<Organ>),
    /// A receptor's queue rose by the watched rise within the watched time:
    /// how full it is now, and how long the rise took.
    Surging(Surging_Data<Organ>),
    /// A sender found no room.
    Held(Wait<Organ>),
    /// A sender has been held past the watched time.
    HeldLong(HeldLong_Data<Organ>),
}

/// How an organ's paths stand in its holder's: the holder itself, and the
/// holder's path of each of the organ's.
struct Within<Inner, Outer> {
    holder: Outer,
    path: fn(Inner) -> Outer,
}

impl<Inner: Path, Outer: Path> Within<Inner, Outer> {
    fn asker(&self, asker: Asker<Inner>) -> Asker<Outer> {
        match asker {
            Asker::Organ(organ) => Asker::Organ((self.path)(organ)),
            Asker::Holder => Asker::Organ(self.holder),
            Asker::Outside => Asker::Outside,
        }
    }

    fn wait(&self, wait: Wait<Inner>) -> Wait<Outer> {
        Wait {
            asker: self.asker(wait.asker),
            organ: (self.path)(wait.organ),
        }
    }

    fn observation(&self, observation: Observation<Inner>) -> Observation<Outer> {
        match observation {
            Observation::Saturated(organ) => Observation::Saturated((self.path)(organ)),
            Observation::Filling(Filling_Data { organ, filled }) => {
                Observation::Filling(Filling_Data {
                    organ: (self.path)(organ),
                    filled,
                })
            }
            Observation::Surging(Surging_Data {
                organ,
                filled,
                milliseconds,
            }) => Observation::Surging(Surging_Data {
                organ: (self.path)(organ),
                filled,
                milliseconds,
            }),
            Observation::Held(wait) => Observation::Held(self.wait(wait)),
            Observation::HeldLong(HeldLong_Data { wait, milliseconds }) => {
                Observation::HeldLong(HeldLong_Data {
                    wait: self.wait(wait),
                    milliseconds,
                })
            }
        }
    }
}

/// A share of a receptor's bound: a part of a whole. Its integers are
/// private and checked where the seed is read, so a seed cannot hold a
/// share that is none: the whole is one at least, and the part is between
/// one and the whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Share {
    part: i64,
    whole: i64,
}

/// Why two Integers are not a share. Tentative.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShareRefusal {
    /// A whole is one at least.
    WholeBelowOne(i64),
    /// A part is one at least.
    PartBelowOne(i64),
    /// A part is the whole at most.
    PartAboveWhole(i64),
}

impl Share {
    pub fn new(part: i64, whole: i64) -> Result<Self, ShareRefusal> {
        if whole < 1 {
            Err(ShareRefusal::WholeBelowOne(whole))
        } else if part < 1 {
            Err(ShareRefusal::PartBelowOne(part))
        } else if part > whole {
            Err(ShareRefusal::PartAboveWhole(part))
        } else {
            Ok(Self { part, whole })
        }
    }

    pub fn part(&self) -> i64 {
        self.part
    }

    pub fn whole(&self) -> i64 {
        self.whole
    }

    /// The number of signals this share of the bound stands for, rounded
    /// up: one at least, and the bound at most.
    pub fn signals(&self, bound: Bound) -> Signals {
        let (room, part, whole) = (bound.room() as u128, self.part as u128, self.whole as u128);
        Signals((room * part).div_ceil(whole) as i64)
    }
}

/// A number of signals: what a share stands for at one receptor, worked out
/// once at start from its bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Signals(pub i64);

/// A share of the bound queued at which Filling is reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Level(pub Share);

/// A share of the bound more that makes a surge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rise(pub Share);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Surge {
    pub rise: Rise,
    pub milliseconds: Milliseconds,
}

/// What is watched at one receptor: the levels, the surge, and how long a
/// sender is held before HeldLong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Watch {
    pub level_vector: Vec<Level>,
    pub surge: Surge,
    pub milliseconds: Milliseconds,
}

/// How many reports were dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dropped(pub u64);

/// Where every report goes, in an organism's own paths: into the receiver
/// of a Nexus, or into its holder's observer, its paths carried into the
/// holder's. A report never waits: where the receiver has no room, the
/// report is dropped and counted.
pub struct Observer<Organ> {
    reporting: Box<dyn Fn(Observation<Organ>) + Send + Sync>,
    /// The count of the receiver's observer, shared by every observer
    /// within it.
    dropped: Arc<AtomicU64>,
}

impl<Organ: Path> Observer<Organ> {
    /// The observer of the top organism of a Nexus, and its one receiver: a
    /// plain bounded queue. What it keeps is what each Watch asked to be
    /// reported.
    pub fn new(bound: Bound) -> (Arc<Observer<Organ>>, mpsc::Receiver<Observation<Organ>>) {
        let (sender, receiver) = mpsc::channel(bound.room());
        let dropped = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&dropped);
        (
            Arc::new(Observer {
                reporting: Box::new(move |observation| {
                    if sender.try_send(observation).is_err() {
                        counted.fetch_add(1, Ordering::Relaxed);
                    }
                }),
                dropped,
            }),
            receiver,
        )
    }

    /// The observer a holder hands an organ: what the organ reports reaches
    /// this observer with each of its paths carried into the holder's, and
    /// its holder named as the holder itself.
    pub fn within<Inner: Path>(
        self: &Arc<Self>,
        holder: Organ,
        path: fn(Inner) -> Organ,
    ) -> Arc<Observer<Inner>> {
        let outer = Arc::clone(self);
        let within = Within { holder, path };
        Arc::new(Observer {
            dropped: Arc::clone(&self.dropped),
            reporting: Box::new(move |observation| outer.report(within.observation(observation))),
        })
    }

    pub fn report(&self, observation: Observation<Organ>) {
        (self.reporting)(observation);
    }

    pub fn dropped(&self) -> Dropped {
        Dropped(self.dropped.load(Ordering::Relaxed))
    }
}

/// What the introspective build keeps of one receptor: the organism it is
/// of, its watch, the signals each of its shares stands for, where it
/// reports, and its reading. Shared by the organism, which takes signals
/// out, and every handle, which sends them in.
pub struct Gauge<Organ> {
    organ: Organ,
    watch: Watch,
    /// The signals queued at which Filling is reported, one for each level.
    filling: Vec<Signals>,
    /// The signals more that make a surge.
    surging: Signals,
    observer: Arc<Observer<Organ>>,
    reading: Mutex<Reading>,
}

/// How full the receptor is, and how it stood over the surge's time: one
/// sample at each send and each taking, the oldest standing at the start
/// of that time.
struct Reading {
    filled: Filled,
    sample_vector: VecDeque<Sample>,
}

#[derive(Clone, Copy)]
struct Sample {
    at: Instant,
    filled: Filled,
}

impl<Organ: Path> Gauge<Organ> {
    /// The gauge of a receptor of that bound: each share of its watch is
    /// worked out here, once, into signals.
    pub fn new(organ: Organ, watch: Watch, bound: Bound, observer: Arc<Observer<Organ>>) -> Self {
        let filled = Filled(0);
        Self {
            organ,
            filling: watch
                .level_vector
                .iter()
                .map(|level| level.0.signals(bound))
                .collect(),
            surging: watch.surge.rise.0.signals(bound),
            watch,
            observer,
            reading: Mutex::new(Reading {
                filled,
                sample_vector: VecDeque::from([Sample {
                    at: Instant::now(),
                    filled,
                }]),
            }),
        }
    }

    pub fn organ(&self) -> Organ {
        self.organ
    }

    /// The send into the receptor, in place of `sender.send(sent)`, which it
    /// is: the same queue, the same wait, the same refusal.
    pub async fn send<Sent>(
        &self,
        sender: &mpsc::Sender<Sent>,
        asker: Asker<Organ>,
        sent: Sent,
    ) -> Result<(), mpsc::error::SendError<Sent>> {
        let permit = match sender.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(mpsc::error::SendError(sent));
            }
            Err(mpsc::error::TrySendError::Full(())) => {
                let wait = Wait {
                    asker,
                    organ: self.organ,
                };
                match self.held(sender, wait).await {
                    Some(permit) => permit,
                    None => return Err(mpsc::error::SendError(sent)),
                }
            }
        };
        self.rose(sender.max_capacity());
        permit.send(sent);
        Ok(())
    }

    /// A sender with no room: Held at once, and HeldLong once it has been
    /// held past the watched time. It keeps its place in line throughout.
    async fn held<'sender, Sent>(
        &self,
        sender: &'sender mpsc::Sender<Sent>,
        wait: Wait<Organ>,
    ) -> Option<mpsc::Permit<'sender, Sent>> {
        self.observer.report(Observation::Held(wait));
        let held = Instant::now();
        let reserved = sender.reserve();
        tokio::pin!(reserved);
        match tokio::time::timeout(self.watch.milliseconds.duration(), &mut reserved).await {
            Ok(reserved) => reserved.ok(),
            Err(_) => {
                self.observer.report(Observation::HeldLong(HeldLong_Data {
                    wait,
                    milliseconds: Milliseconds::of(held.elapsed()),
                }));
                reserved.await.ok()
            }
        }
    }

    /// A signal was taken out of the receptor.
    pub fn taken(&self) {
        let mut reading = self.reading.lock().expect("a reading is never poisoned");
        reading.filled.0 -= 1;
        reading.record(Instant::now(), self.watch.surge.milliseconds.duration());
    }

    /// A send has room: the queue rises by one, and what it reached is
    /// reported.
    fn rose(&self, room: usize) {
        let now = Instant::now();
        let mut reading = self.reading.lock().expect("a reading is never poisoned");
        reading.filled.0 += 1;
        reading.record(now, self.watch.surge.milliseconds.duration());
        let filled = reading.filled;
        if self.filling.iter().any(|signals| signals.0 == filled.0) {
            self.observer.report(Observation::Filling(Filling_Data {
                organ: self.organ,
                filled,
            }));
        }
        if let Some(began) = reading.surged(self.surging) {
            self.observer.report(Observation::Surging(Surging_Data {
                organ: self.organ,
                filled,
                milliseconds: Milliseconds::of(now - began),
            }));
            reading.restart(now);
        }
        if usize::try_from(filled.0) == Ok(room) {
            self.observer.report(Observation::Saturated(self.organ));
        }
    }
}

impl Reading {
    /// Samples the queue as it now stands, and forgets every sample but the
    /// last that stood before the surge's time began.
    fn record(&mut self, at: Instant, within: Duration) {
        self.sample_vector.push_back(Sample {
            at,
            filled: self.filled,
        });
        if let Some(begun) = at.checked_sub(within) {
            while self.sample_vector.len() > 1 && self.sample_vector[1].at <= begun {
                self.sample_vector.pop_front();
            }
        }
    }

    /// When the queue last left its lowest within the surge's time, if it
    /// has risen from there by the rise.
    fn surged(&self, rise: Signals) -> Option<Instant> {
        let mut lowest = 0;
        for (index, sample) in self.sample_vector.iter().enumerate() {
            if sample.filled.0 <= self.sample_vector[lowest].filled.0 {
                lowest = index;
            }
        }
        if self.filled.0 - self.sample_vector[lowest].filled.0 >= rise.0 {
            self.sample_vector.get(lowest + 1).map(|sample| sample.at)
        } else {
            None
        }
    }

    /// After a surge, the next is counted from here.
    fn restart(&mut self, at: Instant) {
        self.sample_vector.clear();
        self.sample_vector.push_back(Sample {
            at,
            filled: self.filled,
        });
    }
}
