//! The fault fixture measured on the multi-thread runtime, 1000 rounds: a
//! body panics in a holder of the lock organism. Before the body was caught
//! (commit 1b95581) the holder's memory was dropped before its organ died in
//! 1000 of 1000 rounds, and its death was learned first in about 900.

use fault::organism::Organ;
use organic_runtime::trace::{Event, Record, Step};
use organic_runtime::{Bound, Death};

struct Measure {
    record: Record<Organ>,
    /// Under the introspective build, an observer whose receiver is gone:
    /// every report is dropped and counted.
    #[cfg(feature = "introspective")]
    observer: std::sync::Arc<organic_runtime::introspective::Observer<Organ>>,
}

impl Measure {
    fn seed(&self) -> fault::organism::Seed {
        fault::organism::Seed {
            memory: fault::matrix::Memory {
                held: fault::matrix::Held(Vec::new()),
            },
            bound: Bound::new(64).expect("a bound the queue takes"),
            lock: lock::organism::Seed {
                memory: lock::matrix::Memory {
                    locks: lock::matrix::Locks {
                        lock_vector: Vec::new(),
                        lock_id: lock::signal::LockId(0),
                    },
                },
                bound: Bound::new(64).expect("a bound the queue takes"),
                #[cfg(feature = "introspective")]
                watch: Self::watch(),
            },
            #[cfg(feature = "introspective")]
            watch: Self::watch(),
        }
    }

    /// The live things given at start; the fault organism gives its organ
    /// a trace and an observer within its own.
    fn probes(&self) -> fault::organism::Probes {
        fault::organism::Probes {
            trace: self.record.trace(),
            #[cfg(feature = "introspective")]
            observer: self.observer.clone(),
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

    fn at(events: &[Event<Organ>], organ: Organ, step: Step) -> Option<usize> {
        events
            .iter()
            .position(|event| *event == Event { organ, step })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_panicking_measured() {
    let rounds = 1000;
    let (mut memory_first, mut death_first, mut organ_stop_noted, mut holder_closed) = (0, 0, 0, 0);
    for _ in 0..rounds {
        let measure = Measure {
            record: Record::default(),
            #[cfg(feature = "introspective")]
            observer: organic_runtime::introspective::Observer::new(
                Bound::new(1).expect("a bound the queue takes"),
            )
            .0,
        };
        let (handle, mut life) = fault::organism::Organism::start(measure.seed(), measure.probes());
        let _ = handle.ask(fault::signal::Input::Fail).await;
        life.dead().await;
        let events = measure.record.events();
        let observed = Measure::at(&events, Organ::Fault, Step::DeathObserved(Death::Failed))
            .expect("observed");
        let memory = Measure::at(&events, Organ::Fault, Step::MemoryDropped).expect("dropped");
        let organ = Measure::at(
            &events,
            Organ::Lock(lock::organism::Organ::Lock),
            Step::DeathYielded(Death::Stopped),
        );
        if organ.is_none_or(|organ| memory < organ) {
            memory_first += 1;
        }
        if organ.is_none_or(|organ| observed < organ) {
            death_first += 1;
        }
        if Measure::at(&events, Organ::Fault, Step::OrgansStopped).is_some() {
            organ_stop_noted += 1;
        }
        if Measure::at(&events, Organ::Fault, Step::ReceptorClosed).is_some() {
            holder_closed += 1;
        }
        measure
            .record
            .reached(Event {
                organ: Organ::Lock(lock::organism::Organ::Lock),
                step: Step::DeathYielded(Death::Stopped),
            })
            .await;
    }
    println!(
        "of {rounds}: holder memory dropped before its organ died {memory_first}; holder death learned before its organ died {death_first}; organs-stopped step taken {organ_stop_noted}; receptor-closed step taken {holder_closed}"
    );
    assert_eq!(
        (memory_first, death_first, organ_stop_noted, holder_closed),
        (0, 0, rounds, rounds)
    );
}
