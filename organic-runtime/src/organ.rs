//! Which organism of the Nexus a step or a report is of. Generated, one
//! variant for each organism of the Nexus. It is compiled in under the
//! `trace` feature or the `introspective` feature, and both name this one
//! enum: `trace::Organ` and `introspective::Organ` are the same type.
//!
//! ```ethos
//! Types
//! [ Organ.[ Lock Flow Fault Note Communication ] ]
//! ```
//!
//! It lives in the runtime crate for now. Generated per organism instead,
//! it would be a path downward: each organism's own `Organ` naming itself
//! and, for each of its organs, that organ's `Organ`, as
//! `flow::Organ::Lock(lock::Organ::Itself)`. The runtime would then take
//! the organ's type as a parameter (`Observer<Organ>`, `Gauge<Organ>`), and
//! a holder would hand each organ an observer that wraps the organ's path in
//! its own before reporting. Not done here: every organism would carry a
//! type parameter through its seed, and the receiver of a Nexus would read
//! only the top organism's path.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Organ {
    Lock,
    Flow,
    Fault,
    Note,
    Communication,
}
