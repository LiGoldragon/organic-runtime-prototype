//! A measurement of the design as written, kept for the record of the first
//! commit: a body panics in a holder, on the multi-thread runtime.

use organic_runtime::trace::{Event, Organ, Step, Trace};
use organic_runtime::{Bound, Death};

struct Measure {
    trace: Trace,
}

impl Measure {
    fn seed(&self) -> fault::organism::Seed {
        fault::organism::Seed {
            memory: fault::matrix::Memory { held: fault::Held(Vec::new()) },
            bound: Bound(64),
            lock: lock::organism::Seed {
                memory: lock::matrix::Memory {
                    locks: lock::Locks { lock_vector: Vec::new(), lock_id: lock::LockId(0) },
                },
                bound: Bound(64),
                trace: self.trace.clone(),
            },
            trace: self.trace.clone(),
        }
    }

    fn at(events: &[Event], organ: Organ, step: Step) -> Option<usize> {
        events.iter().position(|event| *event == Event { organ, step })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_panicking_as_written() {
    let rounds = 1000;
    let (mut memory_first, mut death_first, mut organ_stop_noted, mut holder_closed) = (0, 0, 0, 0);
    for _ in 0..rounds {
        let measure = Measure { trace: Trace::default() };
        let (handle, mut life) = fault::organism::Organism::start(measure.seed());
        let _ = handle.ask(fault::signal::Input::Fail).await;
        life.dead().await;
        let events = measure.trace.events();
        let observed = Measure::at(&events, Organ::Fault, Step::DeathObserved(Death::Failed)).expect("observed");
        let memory = Measure::at(&events, Organ::Fault, Step::MemoryDropped).expect("dropped");
        let organ = Measure::at(&events, Organ::Lock, Step::DeathYielded(Death::Stopped));
        if organ.is_none_or(|organ| memory < organ) { memory_first += 1; }
        if organ.is_none_or(|organ| observed < organ) { death_first += 1; }
        if Measure::at(&events, Organ::Fault, Step::OrgansStopped).is_some() { organ_stop_noted += 1; }
        if Measure::at(&events, Organ::Fault, Step::ReceptorClosed).is_some() { holder_closed += 1; }
        measure.trace.reached(Event { organ: Organ::Lock, step: Step::DeathYielded(Death::Stopped) }).await;
    }
    println!("of {rounds}: holder memory dropped before its organ died {memory_first}; holder death learned before its organ died {death_first}; organs-stopped step taken {organ_stop_noted}; receptor-closed step taken {holder_closed}");
}
