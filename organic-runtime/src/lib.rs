//! What every organism shares: generated, as ethos-zero would generate it,
//! from the runtime's own types.
//!
//! ```ethos
//! Types
//! [ Bound.Integer
//!   Death.[ Stopped Failed ] ]
//! ```

#[cfg(feature = "trace")]
pub mod trace;

/// The room of a receptor: how many signals it queues before a sender is held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bound(pub i64);

/// How an organism died.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Death {
    Stopped,
    Failed,
}
