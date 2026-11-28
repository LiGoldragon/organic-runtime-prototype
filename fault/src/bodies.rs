//! Written by hand: the bodies of the fault fixture, and nothing else.

use std::task::Poll;

use lock::signal::{LockId, LockName};

use crate::matrix::Memory;
use crate::organism::{Organs, Receptive};
use crate::signal::{Milliseconds, Output};

impl Receptive for Memory {
    async fn lock(&mut self, organs: &Organs, lock_name: LockName) -> Output {
        let refused = LockName(lock_name.0.clone());
        match organs.lock.ask(lock::signal::Input::Lock(lock_name)).await {
            Ok(lock::signal::Output::Locked(lock_id)) => {
                self.held.0.push(LockId(lock_id.0));
                Output::Locked(lock_id)
            }
            _ => Output::Refused(refused),
        }
    }

    /// Asks the lock organism for every lock at once, each ask polled in
    /// turn within one poll of this body: the first that finds no room in
    /// the organ's receptor is held, before the organ can take a signal out.
    async fn crowd(&mut self, organs: &Organs, lock_name_vector: Vec<LockName>) -> Output {
        let mut asking: Vec<_> = lock_name_vector
            .into_iter()
            .map(|lock_name| {
                Some(Box::pin(
                    organs.lock.ask(lock::signal::Input::Lock(lock_name)),
                ))
            })
            .collect();
        let mut answered = Vec::new();
        std::future::poll_fn(|context| {
            for ask in asking.iter_mut() {
                if let Some(future) = ask
                    && let Poll::Ready(answer) = future.as_mut().poll(context)
                {
                    answered.push(answer);
                    *ask = None;
                }
            }
            if asking.iter().all(Option::is_none) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        let mut locked = Vec::new();
        for answer in answered {
            if let Ok(lock::signal::Output::Locked(lock_id)) = answer {
                self.held.0.push(LockId(lock_id.0));
                locked.push(lock_id);
            }
        }
        Output::Crowded(locked)
    }

    async fn stall(&mut self, _organs: &Organs, milliseconds: Milliseconds) -> Output {
        let milliseconds = u64::try_from(milliseconds.0).unwrap_or(0);
        tokio::time::sleep(std::time::Duration::from_millis(milliseconds)).await;
        Output::Stalled
    }

    async fn fail(&mut self, _organs: &Organs) -> Output {
        panic!("the fault organism's fail body fails, as asked");
    }
}
