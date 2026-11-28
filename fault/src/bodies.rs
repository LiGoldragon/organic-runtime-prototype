//! Written by hand: the bodies of the fault fixture, and nothing else.

use lock::signal::{LockId, LockName};

use crate::matrix::Memory;
use crate::organism::{Organs, Receptive};
use crate::signal::Output;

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

    async fn fail(&mut self, _organs: &Organs) -> Output {
        panic!("the fault organism's fail body fails, as asked");
    }
}
