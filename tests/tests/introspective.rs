//! The introspective build: what the brief of task 6u6h asks, each a test
//! that runs. Compiled only under this crate's `introspective` feature:
//!
//! ```sh
//! cargo test -p organism-tests --features introspective -- --nocapture
//! ```
//!
//! The tests run on Tokio's current-thread runtime with its time paused:
//! an organism's task runs only when the test yields, and time moves only
//! when the test advances it or when every task waits on a timer.

#![cfg(feature = "introspective")]

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use organic_runtime::introspective::{
    Asker, Dropped, Filled, Filling_Data, HeldLong_Data, Level, Milliseconds, MillisecondsRefusal,
    Observation, Observer, Rise, Share, ShareRefusal, Signals, Surge, Surging_Data, Wait, Watch,
};
use organic_runtime::trace::Record;
use organic_runtime::{Bound, Death, Path};
use tokio::sync::mpsc;
use tokio::time::Instant;

/// Builds the seeds of a test, every organism reporting to one observer, in
/// the paths of the organism the test starts, `Top`.
struct Probe<Top> {
    record: Record<Top>,
    observer: Arc<Observer<Top>>,
    observations: mpsc::Receiver<Observation<Top>>,
}

impl<Top: Path> Probe<Top> {
    /// An observer whose receiver has room for `room` reports.
    fn new(room: i64) -> Self {
        let (observer, observations) = Observer::new(bound_of(room));
        Self {
            record: Record::default(),
            observer,
            observations,
        }
    }

    fn lock_seed(&self, bound: i64, watch: Watch) -> lock::organism::Seed {
        lock::organism::Seed {
            memory: lock::matrix::Memory {
                locks: lock::matrix::Locks {
                    lock_vector: Vec::new(),
                    lock_id: lock::signal::LockId(0),
                },
            },
            bound: bound_of(bound),
            watch,
        }
    }

    fn fault_seed(
        &self,
        bound: i64,
        watch: Watch,
        lock: lock::organism::Seed,
    ) -> fault::organism::Seed {
        fault::organism::Seed {
            memory: fault::matrix::Memory {
                held: fault::matrix::Held(Vec::new()),
            },
            bound: bound_of(bound),
            lock,
            watch,
        }
    }

    /// Every report the receiver holds now, in order.
    fn observed(&mut self) -> Vec<Observation<Top>> {
        let mut observed = Vec::new();
        while let Ok(observation) = self.observations.try_recv() {
            observed.push(observation);
        }
        observed
    }

    fn filling(organ: Top, filled: i64) -> Observation<Top> {
        Observation::Filling(Filling_Data {
            organ,
            filled: Filled(filled),
        })
    }
}

impl Probe<lock::organism::Organ> {
    /// The live things given at start: the lock organism records into
    /// the record, reports to the observer, and gives its organs a trace and
    /// an observer within its own.
    fn lock_probes(&self) -> lock::organism::Probes {
        lock::organism::Probes {
            trace: self.record.trace(),
            observer: self.observer.clone(),
        }
    }
}

impl Probe<fault::organism::Organ> {
    /// The live things given at start: the fault organism records into
    /// the record, reports to the observer, and gives its organs a trace and
    /// an observer within its own.
    fn fault_probes(&self) -> fault::organism::Probes {
        fault::organism::Probes {
            trace: self.record.trace(),
            observer: self.observer.clone(),
        }
    }
}

fn bound_of(integer: i64) -> Bound {
    Bound::new(integer).expect("a bound the queue takes")
}

/// Watches nothing: no level, no rise reaches a surge, no sender is held long.
fn quiet() -> Watch {
    Watch {
        level_vector: Vec::new(),
        surge: Surge {
            rise: Rise(share(1, 1)),
            milliseconds: milliseconds(0),
        },
        milliseconds: milliseconds(i64::MAX),
    }
}

fn milliseconds(count: i64) -> Milliseconds {
    Milliseconds::new(count).expect("a count of milliseconds")
}

fn share(part: i64, whole: i64) -> Share {
    Share::new(part, whole).expect("a share")
}

/// Filling at each share of the bound, part then whole.
fn levels(level_vector: &[(i64, i64)]) -> Watch {
    Watch {
        level_vector: level_vector
            .iter()
            .map(|(part, whole)| Level(share(*part, *whole)))
            .collect(),
        ..quiet()
    }
}

/// Surging at a share of the bound more, part then whole, within the time.
fn surge(rise: (i64, i64), within: i64) -> Watch {
    Watch {
        surge: Surge {
            rise: Rise(share(rise.0, rise.1)),
            milliseconds: milliseconds(within),
        },
        ..quiet()
    }
}

fn held_long(count: i64) -> Watch {
    Watch {
        milliseconds: milliseconds(count),
        ..quiet()
    }
}

/// Polls a future once, without yielding to the organisms.
async fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    let mut future = Some(future);
    std::future::poll_fn(|context| Poll::Ready(future.take().expect("polled once").poll(context)))
        .await
}

fn lock_input(name: &str) -> lock::signal::Input {
    lock::signal::Input::Lock(lock::signal::LockName(name.to_owned()))
}

fn fault_lock_input(name: &str) -> fault::signal::Input {
    fault::signal::Input::Lock(lock::signal::LockName(name.to_owned()))
}

/// Sends one ask to the lock organism and leaves it queued, the organism not
/// run: the asks stay alive in `asking`.
macro_rules! queue {
    ($asking:expr, $handle:expr, $input:expr) => {{
        let mut ask = Box::pin($handle.ask($input));
        assert!(
            poll_once(ask.as_mut()).await.is_pending(),
            "the ask is queued, unanswered"
        );
        $asking.push(ask);
    }};
}

/// 1. Saturated when a receptor has no room left: reported by the send that
/// takes the last room, and by none before it.
#[tokio::test(start_paused = true)]
async fn saturated_when_a_receptor_has_no_room_left() {
    use lock::organism::Organ;

    let mut probe = Probe::new(64);
    let (handle, life) =
        lock::organism::Organism::start(probe.lock_seed(3, quiet()), probe.lock_probes());
    let mut asking = Vec::new();
    queue!(asking, handle, lock_input("one"));
    queue!(asking, handle, lock_input("two"));
    assert_eq!(probe.observed(), vec![], "room is left");
    queue!(asking, handle, lock_input("three"));
    let observed = probe.observed();
    println!("the third of three: {observed:?}");
    assert_eq!(observed, vec![Observation::Saturated(Organ::Lock)]);
    for ask in asking {
        assert!(matches!(ask.await, Ok(lock::signal::Output::Locked(_))));
    }
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 2. Filling at each watched level, once as the level is reached: passing
/// beyond it reports nothing more, and a queue that falls below and rises
/// to it again reaches it again. The levels are half and three quarters of
/// a bound of 8: 4 and 6 signals.
#[tokio::test(start_paused = true)]
async fn filling_at_each_watched_level_once_as_it_is_reached() {
    use lock::organism::Organ;

    let mut probe = Probe::new(64);
    let (handle, life) = lock::organism::Organism::start(
        probe.lock_seed(8, levels(&[(1, 2), (3, 4)])),
        probe.lock_probes(),
    );
    let mut asking = Vec::new();
    for index in 0..7 {
        queue!(asking, handle, lock_input(&format!("rising {index}")));
    }
    let observed = probe.observed();
    println!("seven queued: {observed:?}");
    assert_eq!(
        observed,
        vec![
            Probe::filling(Organ::Lock, 4),
            Probe::filling(Organ::Lock, 6)
        ]
    );
    for ask in asking.drain(..) {
        ask.await.expect("answered");
    }
    assert_eq!(probe.observed(), vec![], "taking out reports nothing");
    for index in 0..5 {
        queue!(asking, handle, lock_input(&format!("again {index}")));
    }
    let observed = probe.observed();
    println!("emptied, then five queued: {observed:?}");
    assert_eq!(observed, vec![Probe::filling(Organ::Lock, 4)]);
    drop(asking);
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 3. Surging when the queue rises by the watched amount within the watched
/// time, and not when it rises slowly. The fault organism is stalled in a
/// body, so nothing is taken out while its queue rises: sixteen signals over
/// 150 milliseconds, then, 200 milliseconds later, sixteen at once. The rise
/// is a quarter of a bound of 64: 16 signals.
#[tokio::test(start_paused = true)]
async fn surging_when_the_queue_rises_fast_and_not_when_slowly() {
    use fault::organism::Organ;

    let mut probe = Probe::new(64);
    let lock = probe.lock_seed(64, quiet());
    let (handle, life) = fault::organism::Organism::start(
        probe.fault_seed(64, surge((1, 4), 100), lock),
        probe.fault_probes(),
    );
    let mut stalled = pin!(
        handle.ask(fault::signal::Input::Stall(fault::signal::Milliseconds(
            10_000
        )))
    );
    assert!(poll_once(stalled.as_mut()).await.is_pending());
    tokio::task::yield_now().await;

    let mut asking = Vec::new();
    for index in 0..16 {
        if index > 0 {
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        queue!(asking, handle, fault_lock_input(&format!("slow {index}")));
    }
    let observed = probe.observed();
    println!("sixteen over 150 ms: {observed:?}");
    assert_eq!(observed, vec![], "a slow rise is no surge");

    tokio::time::advance(Duration::from_millis(200)).await;
    for index in 0..16 {
        queue!(asking, handle, fault_lock_input(&format!("fast {index}")));
    }
    let observed = probe.observed();
    println!("sixteen at once: {observed:?}");
    assert_eq!(
        observed,
        vec![Observation::Surging(Surging_Data {
            organ: Organ::Fault,
            filled: Filled(32),
            milliseconds: milliseconds(0),
        })]
    );
    drop(asking);
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 4. Held, the sender then the receptor, when a holder is held by its
/// organ: the fault organism asks its lock organism three times at once, and
/// the lock organism has room for one. HeldLong past the watched time: a
/// sender from outside held by the fault organism, stalled in a body.
#[tokio::test(start_paused = true)]
async fn held_by_its_organ_and_held_long_past_the_watched_time() {
    use fault::organism::Organ;

    let mut probe = Probe::new(64);

    // Held: the holder by its organ.
    let lock = probe.lock_seed(1, held_long(500));
    let (handle, life) =
        fault::organism::Organism::start(probe.fault_seed(8, quiet(), lock), probe.fault_probes());
    let names = ["one", "two", "three"].map(|name| lock::signal::LockName(name.to_owned()));
    match handle.ask(fault::signal::Input::Crowd(names.into())).await {
        Ok(fault::signal::Output::Crowded(locked)) => assert_eq!(locked.len(), 3),
        other => panic!("Crowd was answered {other:?}"),
    }
    let observed = probe.observed();
    println!("three asks at once into a room of one: {observed:?}");
    let by_its_organ = Wait {
        asker: Asker::Organ(Organ::Fault),
        organ: Organ::Lock(lock::organism::Organ::Lock),
    };
    let held: Vec<_> = observed
        .iter()
        .filter(|observation| {
            matches!(observation, Observation::Held(_) | Observation::HeldLong(_))
        })
        .collect();
    assert_eq!(
        held,
        vec![
            &Observation::Held(by_its_organ),
            &Observation::Held(by_its_organ)
        ]
    );
    assert_eq!(life.stop().await, Death::Stopped);

    // HeldLong: a sender from outside, held past 500 milliseconds.
    let lock = probe.lock_seed(64, quiet());
    let (handle, life) = fault::organism::Organism::start(
        probe.fault_seed(1, held_long(500), lock),
        probe.fault_probes(),
    );
    let mut stalled = pin!(
        handle.ask(fault::signal::Input::Stall(fault::signal::Milliseconds(
            10_000
        )))
    );
    assert!(poll_once(stalled.as_mut()).await.is_pending());
    tokio::task::yield_now().await;
    let mut queued = pin!(handle.ask(fault_lock_input("queued")));
    assert!(poll_once(queued.as_mut()).await.is_pending());
    let held_handle = handle.clone();
    let held = tokio::spawn(async move { held_handle.ask(fault_lock_input("held")).await });
    tokio::task::yield_now().await;
    let from_outside = Wait {
        asker: Asker::Outside,
        organ: Organ::Fault,
    };
    let observed = probe.observed();
    println!("the stalled organism, its room taken, one more asked: {observed:?}");
    assert_eq!(
        observed,
        vec![
            Observation::Saturated(Organ::Fault),
            Observation::Saturated(Organ::Fault),
            Observation::Held(from_outside),
        ],
        "held, and not yet held long"
    );
    let held_at = Instant::now();
    let held_long = probe.observations.recv().await.expect("the observer lives");
    println!("after {:?}: {held_long:?}", held_at.elapsed());
    assert!(held_at.elapsed() >= Duration::from_millis(500));
    assert_eq!(
        held_long,
        Observation::HeldLong(HeldLong_Data {
            wait: from_outside,
            milliseconds: milliseconds(500),
        })
    );
    assert_eq!(life.stop().await, Death::Stopped);
    assert!(
        held.await.expect("the held ask ran").is_err(),
        "answered Dead"
    );
}

/// 5. The receiver full: each report beyond its room is dropped and counted,
/// and no organism is slowed by it. Nobody reads the receiver, which has
/// room for one; the lock organism answers every ask all the same, and no
/// time passes. The levels are a quarter, a half and three quarters of a
/// bound of 4.
#[tokio::test(start_paused = true)]
async fn the_receiver_full_drops_and_counts_and_slows_no_organism() {
    use lock::organism::Organ;

    let mut probe = Probe::new(1);
    let (handle, life) = lock::organism::Organism::start(
        probe.lock_seed(4, levels(&[(1, 4), (2, 4), (3, 4)])),
        probe.lock_probes(),
    );
    let mut asking = Vec::new();
    for index in 0..4 {
        queue!(asking, handle, lock_input(&format!("filling {index}")));
    }
    assert_eq!(
        probe.observer.dropped(),
        Dropped(3),
        "Filling 2, Filling 3, Saturated"
    );
    let began = Instant::now();
    tokio::time::timeout(Duration::from_secs(1), async {
        for ask in asking {
            ask.await.expect("answered");
        }
    })
    .await
    .expect("no organism slowed");
    assert_eq!(Instant::now(), began, "nothing waited");
    for index in 0..4 {
        handle
            .ask(lock_input(&format!("again {index}")))
            .await
            .expect("answered");
    }
    let observed = probe.observed();
    println!("dropped {:?}, kept {observed:?}", probe.observer.dropped());
    assert_eq!(
        observed,
        vec![Probe::filling(Organ::Lock, 1)],
        "the first report, kept"
    );
    assert_eq!(
        probe.observer.dropped(),
        Dropped(7),
        "each ask one by one reaches Filling 1 again, and is dropped"
    );
    assert_eq!(life.stop().await, Death::Stopped);
}

/// One watch serves organisms of any bound: Filling at half and three
/// quarters of the bound is at 4 and 6 signals for a bound of 8, at 2 and 3
/// for a bound of 4, and, rounded up, at 2 and 3 for a bound of 3.
#[tokio::test(start_paused = true)]
async fn one_watch_serves_organisms_of_any_bound() {
    use lock::organism::Organ;

    let mut probe = Probe::new(64);
    let watch = levels(&[(1, 2), (3, 4)]);
    for (bound, filled) in [(8, [4, 6]), (4, [2, 3]), (3, [2, 3])] {
        let (handle, life) = lock::organism::Organism::start(
            probe.lock_seed(bound, watch.clone()),
            probe.lock_probes(),
        );
        let mut asking = Vec::new();
        for index in 0..bound {
            queue!(asking, handle, lock_input(&format!("filling {index}")));
        }
        let observed: Vec<_> = probe
            .observed()
            .into_iter()
            .filter(|observation| matches!(observation, Observation::Filling(_)))
            .collect();
        println!("a bound of {bound}, filled: {observed:?}");
        assert_eq!(
            observed,
            filled
                .map(|filled| Probe::filling(Organ::Lock, filled))
                .to_vec()
        );
        drop(asking);
        assert_eq!(life.stop().await, Death::Stopped);
    }
}

/// A share is refused where the seed is read: a whole below one, a part
/// below one, a part above the whole. What it stands for is worked out from
/// a bound, rounded up, one signal at least and the bound at most.
#[test]
fn a_share_that_is_none_is_refused() {
    assert_eq!(Share::new(1, 0), Err(ShareRefusal::WholeBelowOne(0)));
    assert_eq!(Share::new(1, -2), Err(ShareRefusal::WholeBelowOne(-2)));
    assert_eq!(Share::new(0, 4), Err(ShareRefusal::PartBelowOne(0)));
    assert_eq!(Share::new(-1, 4), Err(ShareRefusal::PartBelowOne(-1)));
    assert_eq!(Share::new(5, 4), Err(ShareRefusal::PartAboveWhole(5)));
    assert_eq!(Share::new(0, 0), Err(ShareRefusal::WholeBelowOne(0)));
    let half = share(1, 2);
    assert_eq!((half.part(), half.whole()), (1, 2));
    assert!(Share::new(4, 4).is_ok());

    let largest = tokio::sync::Semaphore::MAX_PERMITS as i64;
    let signals = |part, whole, bound| share(part, whole).signals(bound_of(bound));
    assert_eq!(signals(1, 2, 8), Signals(4));
    assert_eq!(signals(3, 4, 8), Signals(6));
    assert_eq!(signals(1, 2, 3), Signals(2), "rounded up");
    assert_eq!(signals(1, i64::MAX, 1), Signals(1), "one at least");
    assert_eq!(
        signals(i64::MAX, i64::MAX, largest),
        Signals(largest),
        "the bound at most"
    );
    assert_eq!(signals(i64::MAX - 1, i64::MAX, largest), Signals(largest));
}

/// A count of milliseconds is refused where the seed is read if it is
/// negative, as a share that is none is: a watch cannot hold a hold or a
/// surge time below zero. Zero and the largest Integer are counts.
#[test]
fn a_negative_milliseconds_is_refused() {
    assert_eq!(
        Milliseconds::new(-1),
        Err(MillisecondsRefusal::Negative(-1))
    );
    assert_eq!(
        Milliseconds::new(i64::MIN),
        Err(MillisecondsRefusal::Negative(i64::MIN))
    );
    assert_eq!(milliseconds(0).count(), 0);
    assert_eq!(milliseconds(0).duration(), Duration::ZERO);
    assert_eq!(milliseconds(500).duration(), Duration::from_millis(500));
    assert_eq!(
        milliseconds(i64::MAX).duration(),
        Duration::from_millis(i64::MAX as u64)
    );
}
