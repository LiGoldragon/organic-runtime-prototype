//! What every organism shares: generated, as ethos-zero would generate it,
//! from the runtime's own types.
//!
//! ```ethos
//! Types
//! [ Bound.Integer
//!   Death.[ Stopped Failed ] ]
//! ```

pub mod emission;
#[cfg(feature = "introspective")]
pub mod introspective;
#[cfg(any(feature = "trace", feature = "introspective"))]
mod organ;
#[cfg(any(feature = "trace", feature = "introspective"))]
pub use organ::Path;
#[cfg(feature = "trace")]
pub mod trace;

pub use emission::{
    Carrier, Deliverable, End, Rejection, Translated, Translating, Unobserved, Unsent,
};

/// The room of a receptor: how many signals it queues before a sender is
/// held. Its value is private and checked where the seed is read, so a seed
/// cannot hold a bound the queue refuses and a start cannot fail. Written by
/// hand here: whether Ethos gets an integer type that refuses is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bound(i64);

/// Why an Integer is not a bound. Tentative.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// A queue holds one signal at least.
    BelowOne(i64),
    /// Beyond what Tokio's bounded queue can count.
    AboveQueue(i64),
}

impl Bound {
    pub fn new(integer: i64) -> Result<Self, Refusal> {
        match usize::try_from(integer) {
            Err(_) | Ok(0) => Err(Refusal::BelowOne(integer)),
            Ok(room) if room > tokio::sync::Semaphore::MAX_PERMITS => {
                Err(Refusal::AboveQueue(integer))
            }
            Ok(_) => Ok(Self(integer)),
        }
    }

    /// The room, as the queue takes it.
    pub fn room(&self) -> usize {
        self.0 as usize
    }
}

/// How an organism died.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Death {
    Stopped,
    Failed,
}

/// The run of one body. A body that panics unwinds only to here: its run
/// yields the death, and the organism dies in its order, as on a stop.
pub struct Body<F> {
    future: F,
}

impl<F: std::future::Future> Body<F> {
    pub fn new(future: F) -> Self {
        Self { future }
    }

    /// A body that panics may leave the memory half changed. Nothing reads
    /// it afterward: the loop breaks, and the memory is dropped in its turn.
    pub async fn run(self) -> Result<F::Output, Death> {
        let mut future = std::pin::pin!(self.future);
        std::future::poll_fn(move |context| {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                future.as_mut().poll(context)
            })) {
                Ok(std::task::Poll::Ready(output)) => std::task::Poll::Ready(Ok(output)),
                Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
                Err(_) => std::task::Poll::Ready(Err(Death::Failed)),
            }
        })
        .await
    }
}
