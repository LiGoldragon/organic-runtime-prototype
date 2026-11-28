//! Written by hand: the bodies of the lock organism, and nothing else.

use crate::matrix::Memory;
use crate::organism::Receptive;
use crate::signal::Output;
use crate::{Lock, LockId, LockName};

impl Receptive for Memory {
    async fn lock(&mut self, lock_name: LockName) -> Output {
        let lock_id = LockId(self.locks.lock_id.0);
        self.locks.lock_id.0 += 1;
        self.locks.lock_vector.push(Lock {
            lock_id: LockId(lock_id.0),
            lock_name,
        });
        Output::Locked(lock_id)
    }

    async fn release(&mut self, lock_id: LockId) -> Output {
        match self
            .locks
            .lock_vector
            .iter()
            .position(|lock| lock.lock_id.0 == lock_id.0)
        {
            Some(position) => Output::Released(self.locks.lock_vector.remove(position)),
            None => Output::Unknown(lock_id),
        }
    }
}
