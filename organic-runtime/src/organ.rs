//! Which organism a step or a report is of. The runtime does not know its
//! organisms: each organism generates its own `Organ`, naming itself and,
//! for each of its organs, that organ's `Organ`, a path downward. For the
//! flow organism, which holds the lock organism:
//!
//! ```ethos sketch
//! Types
//! [ Organ.[ Flow Lock.:lock:organism:Organ ] ]
//! ```
//!
//! The runtime is generic over it (`Gauge`, `Asker`, `Wait`,
//! `Observation`, `Observer`, `Trace`, `Event`), and compiled in only under
//! the `trace` feature or the `introspective` feature. A holder hands each
//! of its organs a trace and an observer within its own, which carry the
//! organ's path into the holder's before recording or reporting: the lock
//! organism records `Lock`, which reaches the holder's record as
//! `Lock(Lock)`. The receiver of a Nexus reads only the top organism's
//! paths.

/// What a generated `Organ` is to the runtime: a path, copied into every
/// step and every report.
pub trait Path: Copy + std::fmt::Debug + PartialEq + Send + Sync + 'static {}

impl<Organ: Copy + std::fmt::Debug + PartialEq + Send + Sync + 'static> Path for Organ {}
