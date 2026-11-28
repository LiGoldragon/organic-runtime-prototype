//! The six things the prototype must show, each a test that runs.
//!
//! The tests run on Tokio's current-thread runtime unless named otherwise:
//! an organism's task then runs only when the test yields, so a sender can
//! be polled once and left queued or held at a known place.

use std::future::Future;
use std::pin::{Pin, pin};
use std::task::Poll;

use organic_runtime::trace::{Event, Record, Step};
use organic_runtime::{Bound, Death, Path, Refusal};

/// Builds the seeds of a test, every organism recording into one record, in
/// the paths of the organism the test starts, `Top`.
struct Probe<Top> {
    record: Record<Top>,
    /// Under the introspective build, an observer whose receiver is gone:
    /// every report is dropped and counted.
    #[cfg(feature = "introspective")]
    observer: std::sync::Arc<organic_runtime::introspective::Observer<Top>>,
}

/// A holder of the lock organism: its path of its lock organ.
trait HoldsLock {
    const LOCK: Self;
}

impl HoldsLock for flow::organism::Organ {
    const LOCK: Self = Self::Lock(lock::organism::Organ::Lock);
}

impl HoldsLock for fault::organism::Organ {
    const LOCK: Self = Self::Lock(lock::organism::Organ::Lock);
}

impl<Top: Path> Probe<Top> {
    fn new() -> Self {
        Self {
            record: Record::default(),
            #[cfg(feature = "introspective")]
            observer: organic_runtime::introspective::Observer::new(
                Bound::new(1).expect("a bound the queue takes"),
            )
            .0,
        }
    }

    fn lock_seed(&self, bound: i64, next_lock_id: i64) -> lock::organism::Seed {
        lock::organism::Seed {
            memory: lock::matrix::Memory {
                locks: lock::matrix::Locks {
                    lock_vector: Vec::new(),
                    lock_id: lock::signal::LockId(next_lock_id),
                },
            },
            bound: Bound::new(bound).expect("a bound the queue takes"),
            #[cfg(feature = "introspective")]
            watch: Self::watch(),
        }
    }

    fn flow_seed(&self, bound: i64, next_lock_id: i64) -> flow::organism::Seed {
        self.flow_seed_holding(bound, next_lock_id, flow::matrix::Flows(Vec::new()))
    }

    fn flow_seed_holding(
        &self,
        bound: i64,
        next_lock_id: i64,
        flows: flow::matrix::Flows,
    ) -> flow::organism::Seed {
        flow::organism::Seed {
            memory: flow::matrix::Memory { flows },
            bound: Bound::new(bound).expect("a bound the queue takes"),
            lock: self.lock_seed(64, next_lock_id),
            #[cfg(feature = "introspective")]
            watch: Self::watch(),
        }
    }

    fn fault_seed(&self, bound: i64) -> fault::organism::Seed {
        fault::organism::Seed {
            memory: fault::matrix::Memory {
                held: fault::matrix::Held(Vec::new()),
            },
            bound: Bound::new(bound).expect("a bound the queue takes"),
            lock: self.lock_seed(64, 0),
            #[cfg(feature = "introspective")]
            watch: Self::watch(),
        }
    }

    /// Under the introspective build, a watch that reports nothing these
    /// tests read.
    #[cfg(feature = "introspective")]
    fn watch() -> organic_runtime::introspective::Watch {
        use organic_runtime::introspective::{Milliseconds, Rise, Share, Surge, Watch};
        Watch {
            level_vector: Vec::new(),
            surge: Surge {
                // The whole bound more within no time: no surge.
                rise: Rise(Share::new(1, 1).expect("a share")),
                milliseconds: Milliseconds::new(0).expect("a count of milliseconds"),
            },
            milliseconds: Milliseconds::new(i64::MAX).expect("a count of milliseconds"),
        }
    }

    /// The steps of dying, every organism's, in the order they were taken.
    fn dying(&self) -> Vec<Event<Top>> {
        self.record
            .events()
            .into_iter()
            .filter(|event| !matches!(event.step, Step::Received | Step::Answered))
            .collect()
    }

    /// Every step of one organism, in order.
    fn steps(&self, organ: Top) -> Vec<Step> {
        self.record
            .events()
            .into_iter()
            .filter(|event| event.organ == organ)
            .map(|event| event.step)
            .collect()
    }

    fn event(organ: Top, step: Step) -> Event<Top> {
        Event { organ, step }
    }
}

impl<Top: Path + HoldsLock> Probe<Top> {
    /// The order of dying of a holder and its lock organ, the holder dying
    /// as `death` with `drained` signals still queued.
    fn ordered_dying(holder: Top, drained: i64, death: Death) -> Vec<Event<Top>> {
        vec![
            Self::event(holder, Step::ReceptorClosed),
            Self::event(holder, Step::Drained(drained)),
            Self::event(Top::LOCK, Step::ReceptorClosed),
            Self::event(Top::LOCK, Step::Drained(0)),
            Self::event(Top::LOCK, Step::MemoryDropped),
            Self::event(Top::LOCK, Step::DeathYielded(Death::Stopped)),
            Self::event(Top::LOCK, Step::DeathObserved(Death::Stopped)),
            Self::event(holder, Step::OrgansStopped),
            Self::event(holder, Step::MemoryDropped),
            Self::event(holder, Step::DeathYielded(death)),
            Self::event(holder, Step::DeathObserved(death)),
        ]
    }
}

impl Probe<lock::organism::Organ> {
    /// The live things given at start: the lock organism records into
    /// the record and gives its organs traces within its own.
    fn lock_probes(&self) -> lock::organism::Probes {
        lock::organism::Probes {
            trace: self.record.trace(),
            #[cfg(feature = "introspective")]
            observer: self.observer.clone(),
        }
    }
}

impl Probe<flow::organism::Organ> {
    /// The live things given at start: the flow organism records into
    /// the record and gives its organs traces within its own.
    fn flow_probes(&self) -> flow::organism::Probes {
        flow::organism::Probes {
            trace: self.record.trace(),
            #[cfg(feature = "introspective")]
            observer: self.observer.clone(),
        }
    }
}

impl Probe<fault::organism::Organ> {
    /// The live things given at start: the fault organism records into
    /// the record and gives its organs traces within its own.
    fn fault_probes(&self) -> fault::organism::Probes {
        fault::organism::Probes {
            trace: self.record.trace(),
            #[cfg(feature = "introspective")]
            observer: self.observer.clone(),
        }
    }
}

/// Polls a future once, without yielding to the organisms.
async fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    let mut future = Some(future);
    std::future::poll_fn(|context| Poll::Ready(future.take().expect("polled once").poll(context)))
        .await
}

fn lock_name(name: &str) -> lock::signal::LockName {
    lock::signal::LockName(name.to_owned())
}

fn flow_name(name: &str) -> flow::signal::FlowName {
    flow::signal::FlowName(name.to_owned())
}

/// 1. A saturated receptor holds its sender, and the sender goes on when a
/// signal is taken out.
#[tokio::test]
async fn a_saturated_receptor_holds_its_sender_until_a_signal_is_taken_out() {
    use lock::organism::Organ;
    use lock::signal::{Input, Output};

    // Held, and proved held: a held sender that gives up leaves no signal behind.
    let probe = Probe::new();
    let (handle, life) =
        lock::organism::Organism::start(probe.lock_seed(1, 0), probe.lock_probes());
    let mut queued = pin!(handle.ask(Input::Lock(lock_name("queued"))));
    assert!(poll_once(queued.as_mut()).await.is_pending());
    {
        let mut held = pin!(handle.ask(Input::Lock(lock_name("held"))));
        assert!(poll_once(held.as_mut()).await.is_pending());
    }
    assert_eq!(queued.await, Ok(Output::Locked(lock::signal::LockId(0))));
    assert_eq!(
        handle.ask(Input::Lock(lock_name("after"))).await,
        Ok(Output::Locked(lock::signal::LockId(1))),
        "the held signal never entered the receptor"
    );
    assert_eq!(life.stop().await, Death::Stopped);

    // The same, with room for both: a queued sender that gives up leaves its signal.
    let probe = Probe::new();
    let (handle, life) =
        lock::organism::Organism::start(probe.lock_seed(2, 0), probe.lock_probes());
    let mut queued = pin!(handle.ask(Input::Lock(lock_name("queued"))));
    assert!(poll_once(queued.as_mut()).await.is_pending());
    {
        let mut also_queued = pin!(handle.ask(Input::Lock(lock_name("also queued"))));
        assert!(poll_once(also_queued.as_mut()).await.is_pending());
    }
    assert_eq!(queued.await, Ok(Output::Locked(lock::signal::LockId(0))));
    assert_eq!(
        handle.ask(Input::Lock(lock_name("after"))).await,
        Ok(Output::Locked(lock::signal::LockId(2))),
        "a queued signal is taken out though its sender left"
    );
    assert_eq!(life.stop().await, Death::Stopped);

    // A held sender goes on once a signal is taken out.
    let probe = Probe::new();
    let (handle, life) =
        lock::organism::Organism::start(probe.lock_seed(1, 0), probe.lock_probes());
    let mut queued = pin!(handle.ask(Input::Lock(lock_name("queued"))));
    let mut held = pin!(handle.ask(Input::Lock(lock_name("held"))));
    assert!(poll_once(queued.as_mut()).await.is_pending());
    assert!(poll_once(held.as_mut()).await.is_pending());
    probe
        .record
        .reached(Probe::event(Organ::Lock, Step::Received))
        .await;
    assert_eq!(held.await, Ok(Output::Locked(lock::signal::LockId(1))));
    assert_eq!(queued.await, Ok(Output::Locked(lock::signal::LockId(0))));
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 2. Open on the flow organism waits downward on the lock organism and
/// answers Opened; no handle from the organ to its holder exists in the types.
#[tokio::test]
async fn open_waits_downward_on_the_lock_organism() {
    use flow::organism::Organ;

    use flow::signal::{Input, Output};

    let probe = Probe::new();
    let (handle, life) =
        flow::organism::Organism::start(probe.flow_seed(64, 0), probe.flow_probes());
    assert_eq!(
        handle.ask(Input::Open(flow_name("alpha"))).await,
        Ok(Output::Opened(flow_name("alpha")))
    );
    let answering: Vec<Event<Organ>> = probe
        .record
        .events()
        .into_iter()
        .filter(|event| matches!(event.step, Step::Received | Step::Answered))
        .collect();
    assert_eq!(
        answering,
        vec![
            Probe::event(Organ::Flow, Step::Received),
            Probe::event(Organ::LOCK, Step::Received),
            Probe::event(Organ::LOCK, Step::Answered),
            Probe::event(Organ::Flow, Step::Answered),
        ],
        "the flow organism's answer waits on its organ's"
    );
    assert_eq!(life.stop().await, Death::Stopped);

    // The lock organism's crate depends on no holder, so none of its types
    // can name one; a ring of organisms is a ring of crates, which Cargo refuses.
    let manifest =
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../lock/Cargo.toml"))
            .expect("the lock organism's manifest is readable");
    let dependencies: Vec<&str> = manifest
        .split("[dependencies]")
        .nth(1)
        .expect("the manifest has dependencies")
        .lines()
        .take_while(|line| !line.starts_with('['))
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    assert_eq!(dependencies, vec!["organic-runtime", "tokio"]);
}

/// Close releases the flow's lock in the organ, and is answered Closed only
/// on Released: the organ's answer is what the test sees. A flow whose lock
/// the organ does not hold is closed, and answered Refused.
#[tokio::test]
async fn close_releases_the_lock_in_the_organ() {
    use flow::organism::Organ;

    use flow::signal::{Input, Output};

    let probe = Probe::new();
    let (handle, life) = flow::organism::Organism::start(
        probe.flow_seed_holding(
            64,
            0,
            flow::matrix::Flows(vec![flow::matrix::Flow {
                flow_name: flow_name("ghost"),
                lock_id: lock::signal::LockId(7),
            }]),
        ),
        probe.flow_probes(),
    );
    assert_eq!(
        handle.ask(Input::Open(flow_name("alpha"))).await,
        Ok(Output::Opened(flow_name("alpha")))
    );
    assert_eq!(
        handle.ask(Input::Close(flow_name("alpha"))).await,
        Ok(Output::Closed(flow_name("alpha"))),
        "the organ answered Released: the lock is no longer held"
    );
    assert_eq!(
        handle.ask(Input::Close(flow_name("alpha"))).await,
        Ok(Output::Refused(flow_name("alpha"))),
        "the flow is gone"
    );
    assert_eq!(
        handle.ask(Input::Close(flow_name("ghost"))).await,
        Ok(Output::Refused(flow_name("ghost"))),
        "the organ answered Unknown: it held no lock 7"
    );
    assert_eq!(
        handle.ask(Input::Close(flow_name("ghost"))).await,
        Ok(Output::Refused(flow_name("ghost"))),
        "the ghost was removed though its lock was not released"
    );
    assert_eq!(
        probe.steps(Organ::LOCK),
        vec![
            Step::Received,
            Step::Answered,
            Step::Received,
            Step::Answered,
            Step::Received,
            Step::Answered,
        ],
        "the organ was asked by the open, the first close and the ghost's first close"
    );
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 3. A stop: the receptor closes, the held and the queued senders are each
/// answered Dead, the organ is stopped and awaited, the memory is dropped,
/// and only then the death is yielded, Stopped.
#[tokio::test]
async fn a_stop_dies_in_order() {
    use flow::organism::Organ;

    use flow::signal::{Input, Output};

    let probe = Probe::new();
    let (handle, life) =
        flow::organism::Organism::start(probe.flow_seed(1, 0), probe.flow_probes());
    assert_eq!(
        handle.ask(Input::Open(flow_name("alpha"))).await,
        Ok(Output::Opened(flow_name("alpha")))
    );
    let mut queued = pin!(handle.ask(Input::Open(flow_name("queued"))));
    let mut held = pin!(handle.ask(Input::Open(flow_name("held"))));
    assert!(poll_once(queued.as_mut()).await.is_pending());
    assert!(poll_once(held.as_mut()).await.is_pending());

    assert_eq!(life.stop().await, Death::Stopped);

    // Answered before the death was yielded: one poll finds each answer there.
    assert_eq!(
        poll_once(queued.as_mut()).await,
        Poll::Ready(Err(flow::organism::Dead))
    );
    assert_eq!(
        poll_once(held.as_mut()).await,
        Poll::Ready(Err(flow::organism::Dead))
    );
    assert_eq!(
        probe.dying(),
        Probe::ordered_dying(Organ::Flow, 1, Death::Stopped)
    );
}

/// 4. Every handle dropped: the organism dies Stopped. A life dropped
/// without stop: the same.
#[tokio::test]
async fn an_unreachable_organism_dies_stopped() {
    use flow::organism::Organ;

    use flow::signal::Input;

    // Every handle dropped; the death is learned before any stop is sent.
    let probe = Probe::new();
    let (handle, mut life) =
        flow::organism::Organism::start(probe.flow_seed(64, 0), probe.flow_probes());
    let other = handle.clone();
    drop(handle);
    drop(other);
    life.dead().await;
    assert_eq!(life.stop().await, Death::Stopped);
    assert_eq!(
        probe.dying(),
        Probe::ordered_dying(Organ::Flow, 0, Death::Stopped)
    );

    // The life dropped, a handle kept.
    let probe = Probe::new();
    let (handle, life) =
        flow::organism::Organism::start(probe.flow_seed(64, 0), probe.flow_probes());
    drop(life);
    probe
        .record
        .reached(Probe::event(
            Organ::Flow,
            Step::DeathYielded(Death::Stopped),
        ))
        .await;
    assert_eq!(
        handle.ask(Input::Open(flow_name("late"))).await,
        Err(flow::organism::Dead)
    );
    let mut dying = Probe::ordered_dying(Organ::Flow, 0, Death::Stopped);
    dying.pop(); // nobody holds the life to learn the death
    assert_eq!(probe.dying(), dying);
}

/// 5. The organ dies under its holder: the holder dies Failed. The lock
/// organism's bodies fail only by a panic: its next id at the largest
/// Integer, its `lock` body finds the ids exhausted and dies, in every
/// build.
#[tokio::test]
async fn an_organ_dying_kills_its_holder_failed() {
    use flow::organism::Organ;

    use flow::signal::{Input, Output};

    let probe = Probe::new();
    let (handle, mut life) =
        flow::organism::Organism::start(probe.flow_seed(64, i64::MAX), probe.flow_probes());
    assert_eq!(
        handle.ask(Input::Open(flow_name("alpha"))).await,
        Ok(Output::Refused(flow_name("alpha"))),
        "the organ died while the body waited on it"
    );
    life.dead().await;
    assert_eq!(life.stop().await, Death::Failed);
    assert_eq!(
        probe.dying(),
        vec![
            Probe::event(Organ::LOCK, Step::ReceptorClosed),
            Probe::event(Organ::LOCK, Step::Drained(0)),
            Probe::event(Organ::LOCK, Step::MemoryDropped),
            Probe::event(Organ::LOCK, Step::DeathYielded(Death::Failed)),
            Probe::event(Organ::LOCK, Step::DeathObserved(Death::Failed)),
            Probe::event(Organ::Flow, Step::ReceptorClosed),
            Probe::event(Organ::Flow, Step::Drained(0)),
            Probe::event(Organ::Flow, Step::OrgansStopped),
            Probe::event(Organ::Flow, Step::MemoryDropped),
            Probe::event(Organ::Flow, Step::DeathYielded(Death::Failed)),
            Probe::event(Organ::Flow, Step::DeathObserved(Death::Failed)),
        ]
    );
    assert_eq!(
        probe.steps(Organ::Flow),
        vec![
            Step::Received,
            Step::Answered,
            Step::ReceptorClosed,
            Step::Drained(0),
            Step::OrgansStopped,
            Step::MemoryDropped,
            Step::DeathYielded(Death::Failed),
            Step::DeathObserved(Death::Failed),
        ],
        "the flow organism answered Refused, then died of its organ"
    );
}

/// 6. A body panics: what happens to the order of dying. The fault
/// organism holds the lock organism; its `fail` body panics with one signal
/// queued behind it and one held.
#[tokio::test]
async fn a_body_panicking_dies_in_order() {
    use fault::organism::Organ;

    use fault::signal::{Input, Output};

    let probe = Probe::new();
    let (handle, mut life) =
        fault::organism::Organism::start(probe.fault_seed(2), probe.fault_probes());
    assert_eq!(
        handle.ask(Input::Lock(lock_name("alpha"))).await,
        Ok(Output::Locked(lock::signal::LockId(0)))
    );
    let mut failing = pin!(handle.ask(Input::Fail));
    let mut queued = pin!(handle.ask(Input::Lock(lock_name("queued"))));
    let mut held = pin!(handle.ask(Input::Lock(lock_name("held"))));
    assert!(poll_once(failing.as_mut()).await.is_pending());
    assert!(poll_once(queued.as_mut()).await.is_pending());
    assert!(poll_once(held.as_mut()).await.is_pending());

    life.dead().await;
    let observed = probe.dying();
    for (name, sender) in [
        ("failing", failing.as_mut()),
        ("queued", queued.as_mut()),
        ("held", held.as_mut()),
    ] {
        assert_eq!(
            poll_once(sender).await,
            Poll::Ready(Err(fault::organism::Dead)),
            "the {name} sender is answered Dead before the death is learned"
        );
    }
    assert_eq!(life.stop().await, Death::Failed);
    // The failing signal was taken out; the queued one is drained; the held
    // one never entered.
    assert_eq!(
        observed,
        Probe::ordered_dying(Organ::Fault, 1, Death::Failed)
    );
}

/// 3 and 6 again, on the multi-thread runtime, many times: the order must
/// not depend on which thread wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_order_of_dying_holds_across_threads() {
    use flow::signal::{Input, Output};

    let rounds = 500;
    let mut stop_misordered = 0;
    let mut panic_misordered = 0;
    for _ in 0..rounds {
        let probe = Probe::new();
        let (handle, life) =
            flow::organism::Organism::start(probe.flow_seed(64, 0), probe.flow_probes());
        assert_eq!(
            handle.ask(Input::Open(flow_name("alpha"))).await,
            Ok(Output::Opened(flow_name("alpha")))
        );
        assert_eq!(life.stop().await, Death::Stopped);
        if probe.dying() != Probe::ordered_dying(flow::organism::Organ::Flow, 0, Death::Stopped) {
            stop_misordered += 1;
        }

        let probe = Probe::new();
        let (handle, mut life) =
            fault::organism::Organism::start(probe.fault_seed(2), probe.fault_probes());
        let _ = handle.ask(fault::signal::Input::Fail).await;
        life.dead().await;
        if probe.dying() != Probe::ordered_dying(fault::organism::Organ::Fault, 0, Death::Failed) {
            panic_misordered += 1;
        }
    }
    println!(
        "of {rounds} rounds: a stop misordered {stop_misordered}, a panic misordered {panic_misordered}"
    );
    assert_eq!((stop_misordered, panic_misordered), (0, 0));
}

/// The seed is read before any start: an Integer the queue cannot take is
/// refused there, so no seed holds a bound that would panic the channel.
#[tokio::test]
async fn a_bound_the_queue_cannot_take_is_refused() {
    assert_eq!(Bound::new(0), Err(Refusal::BelowOne(0)));
    assert_eq!(Bound::new(-1), Err(Refusal::BelowOne(-1)));
    assert_eq!(Bound::new(i64::MAX), Err(Refusal::AboveQueue(i64::MAX)));
    let largest = tokio::sync::Semaphore::MAX_PERMITS as i64;
    assert_eq!(
        Bound::new(largest + 1),
        Err(Refusal::AboveQueue(largest + 1))
    );
    assert!(Bound::new(1).is_ok());
    assert!(Bound::new(largest).is_ok());

    // The largest bound taken starts an organism, which answers.
    let probe = Probe::new();
    let (handle, life) =
        lock::organism::Organism::start(probe.lock_seed(largest, 0), probe.lock_probes());
    assert_eq!(
        handle
            .ask(lock::signal::Input::Lock(lock_name("largest")))
            .await,
        Ok(lock::signal::Output::Locked(lock::signal::LockId(0)))
    );
    assert_eq!(life.stop().await, Death::Stopped);
}
