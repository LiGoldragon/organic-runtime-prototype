//! The sixth of the introspective build: the ordinary build holds none of
//! it. Compiled only without this crate's `introspective` feature; its proof
//! is that it compiles, and its test that the handles hold nothing but their
//! sender.
//!
//! Every place an organism reports names an item of the runtime's
//! `introspective` module (`Gauge`, `Asker`, `Watch`, `Observer`), so where
//! the module is absent none of that code can be compiled. Its absence is
//! proved at compile time: `absent` declares a module of the same name, and
//! both are glob-imported. Were the runtime to hold an `introspective`
//! module, the name would be ambiguous between the two globs and this file
//! would be refused (E0659). The seeds are written out with exactly their
//! ordinary fields, so a seed holding a Watch would be refused too (E0063);
//! and the live things given at start, `Probes`, with the trace alone, which
//! these tests turn on, so `Probes` holding an Observer would be refused the
//! same way.

#![cfg(not(feature = "introspective"))]

mod absent {
    /// Stands where the runtime's `introspective` module would.
    pub mod introspective {
        pub struct Absent;
    }
}

#[allow(unused_imports)]
use absent::*;
#[allow(unused_imports)]
use organic_runtime::*;

/// Resolves to `absent`'s module only if the runtime has none of its own.
const ABSENT: introspective::Absent = introspective::Absent;

use organic_runtime::trace::{Record, Trace};

fn bound() -> Bound {
    Bound::new(1).expect("a bound the queue takes")
}

fn lock_seed() -> lock::organism::Seed {
    lock::organism::Seed {
        memory: lock::matrix::Memory {
            locks: lock::matrix::Locks {
                lock_vector: Vec::new(),
                lock_id: lock::signal::LockId(0),
            },
        },
        bound: bound(),
    }
}

#[test]
fn the_ordinary_build_holds_none_of_it() {
    let _ = ABSENT;
    let _seeds = (
        flow::organism::Seed {
            memory: flow::matrix::Memory {
                flows: flow::matrix::Flows(Vec::new()),
            },
            bound: bound(),
            lock: lock_seed(),
        },
        fault::organism::Seed {
            memory: fault::matrix::Memory {
                held: fault::matrix::Held(Vec::new()),
            },
            bound: bound(),
            lock: lock_seed(),
        },
        note::organism::Seed {
            memory: note::matrix::Memory {
                notes: note::matrix::Notes {
                    note_vector: Vec::new(),
                    note_id: note::signal::NoteId(0),
                },
            },
            bound: bound(),
            emission: bound(),
        },
    );
    // The live things given at start hold the trace alone, which only these
    // tests turn on: no observer, and nothing else beside it.
    let _probes = (
        lock::organism::Probes {
            trace: Record::default().trace(),
        },
        flow::organism::Probes {
            trace: Record::default().trace(),
        },
        fault::organism::Probes {
            trace: Record::default().trace(),
        },
        note::organism::Probes {
            trace: Record::default().trace(),
        },
    );
    use std::mem::size_of;
    assert_eq!(
        size_of::<lock::organism::Probes>(),
        size_of::<Trace<lock::organism::Organ>>()
    );
    assert_eq!(
        size_of::<flow::organism::Probes>(),
        size_of::<Trace<flow::organism::Organ>>()
    );
    assert_eq!(
        size_of::<fault::organism::Probes>(),
        size_of::<Trace<fault::organism::Organ>>()
    );
    assert_eq!(
        size_of::<note::organism::Probes>(),
        size_of::<Trace<note::organism::Organ>>()
    );
    // A handle stamped by its holder, or holding a gauge, would be larger
    // than the sender it wraps.
    let sender = std::mem::size_of::<tokio::sync::mpsc::Sender<()>>();
    assert_eq!(std::mem::size_of::<lock::organism::Handle>(), sender);
    assert_eq!(std::mem::size_of::<flow::organism::Handle>(), sender);
    assert_eq!(std::mem::size_of::<fault::organism::Handle>(), sender);
    assert_eq!(std::mem::size_of::<note::organism::Handle>(), sender);
}
