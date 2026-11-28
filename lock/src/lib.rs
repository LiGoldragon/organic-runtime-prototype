//! Generated, by hand, as ethos-zero would generate it from the lock
//! organism's three files. Nothing here is written by hand in the real
//! system; the bodies are in `bodies.rs`.
//!
//! ```ethos
//! Signal
//! []
//! [ Lock.LockName
//!   Release.LockId ]
//! [ Locked.LockId
//!   Released.Lock
//!   Unknown.LockId ]
//! [ LockId.Integer
//!   LockName.String
//!   Lock.{ LockId LockName } ]
//! ```
//!
//! ```ethos sketch
//! Matrix
//! [ :lock:[ LockId Lock ] ]
//! [ Locks.{ ⟦Lock⟧ LockId } ]
//! ```
//!
//! ```ethos sketch
//! Organism
//! [ :lock:signal:[ Input Output ]
//!   :lock:matrix:[ Memory ] ]
//! [ Input Output ]
//! []
//! [ Memory ]
//! []
//! ```

mod bodies;

#[derive(Debug, PartialEq, Eq)]
pub struct LockId(pub i64);

#[derive(Debug, PartialEq, Eq)]
pub struct LockName(pub String);

#[derive(Debug, PartialEq, Eq)]
pub struct Lock {
    pub lock_id: LockId,
    pub lock_name: LockName,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Locks {
    pub lock_vector: Vec<Lock>,
    pub lock_id: LockId,
}

pub mod signal {
    use super::{Lock, LockId, LockName};

    #[derive(Debug, PartialEq, Eq)]
    pub enum Input {
        Lock(LockName),
        Release(LockId),
    }

    #[derive(Debug, PartialEq, Eq)]
    pub enum Output {
        Locked(LockId),
        Released(Lock),
        Unknown(LockId),
    }
}

pub mod matrix {
    use super::Locks;

    /// The whole of the Matrix file.
    #[derive(Debug, PartialEq, Eq)]
    pub struct Memory {
        pub locks: Locks,
    }
}

pub mod organism {
    use organic_runtime::{Bound, Death};
    #[cfg(feature = "trace")]
    use organic_runtime::trace::{Organ, Step, Trace, Witness};
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinHandle;

    use super::matrix::Memory;
    use super::signal::{Input, Output};
    use super::{LockId, LockName};

    pub struct Seed {
        pub memory: Memory,
        pub bound: Bound,
        #[cfg(feature = "trace")]
        pub trace: Trace,
    }

    pub struct Reception {
        input: Input,
        answer: oneshot::Sender<Output>,
    }

    pub struct Organism {
        receptor: mpsc::Receiver<Reception>,
        stopped: oneshot::Receiver<()>,
        memory: Memory,
        #[cfg(feature = "trace")]
        memory_witness: Witness,
        #[cfg(feature = "trace")]
        trace: Trace,
    }

    #[derive(Clone)]
    pub struct Handle {
        sender: mpsc::Sender<Reception>,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct Dead;

    pub struct Life {
        stop: Option<oneshot::Sender<()>>,
        task: JoinHandle<Death>,
        death: Option<Death>,
        #[cfg(feature = "trace")]
        trace: Trace,
    }

    /// The bodies: one for each input, written by hand on the memory.
    pub trait Receptive {
        async fn lock(&mut self, lock_name: LockName) -> Output;
        async fn release(&mut self, lock_id: LockId) -> Output;
    }

    impl Organism {
        pub fn start(seed: Seed) -> (Handle, Life) {
            let (sender, receptor) = mpsc::channel(seed.bound.0 as usize);
            let (stop, stopped) = oneshot::channel();
            let organism = Self {
                receptor,
                stopped,
                memory: seed.memory,
                #[cfg(feature = "trace")]
                memory_witness: seed.trace.witness(Organ::Lock, Step::MemoryDropped),
                #[cfg(feature = "trace")]
                trace: seed.trace.clone(),
            };
            let task = tokio::spawn(organism.live());
            (
                Handle { sender },
                Life {
                    stop: Some(stop),
                    task,
                    death: None,
                    #[cfg(feature = "trace")]
                    trace: seed.trace,
                },
            )
        }

        async fn live(mut self) -> Death {
            let death = loop {
                tokio::select! {
                    _ = &mut self.stopped => break Death::Stopped,
                    reception = self.receptor.recv() => match reception {
                        None => break Death::Stopped,
                        Some(Reception { input, answer }) => {
                            #[cfg(feature = "trace")]
                            self.trace.record(Organ::Lock, Step::Received);
                            let output = match input {
                                Input::Lock(lock_name) => self.memory.lock(lock_name).await,
                                Input::Release(lock_id) => self.memory.release(lock_id).await,
                            };
                            let _ = answer.send(output);
                            #[cfg(feature = "trace")]
                            self.trace.record(Organ::Lock, Step::Answered);
                        }
                    },
                }
            };
            self.receptor.close();
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Lock, Step::ReceptorClosed);
            let mut drained = 0;
            while self.receptor.try_recv().is_ok() {
                drained += 1;
            }
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Lock, Step::Drained(drained));
            #[cfg(not(feature = "trace"))]
            let _ = drained;
            drop(self.memory);
            #[cfg(feature = "trace")]
            drop(self.memory_witness);
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Lock, Step::DeathYielded(death));
            death
        }
    }

    impl Handle {
        pub async fn ask(&self, input: Input) -> Result<Output, Dead> {
            let (answer, answered) = oneshot::channel();
            self.sender
                .send(Reception { input, answer })
                .await
                .map_err(|_| Dead)?;
            answered.await.map_err(|_| Dead)
        }
    }

    impl Life {
        pub async fn dead(&mut self) {
            if self.death.is_none() {
                let death = (&mut self.task).await.unwrap_or(Death::Failed);
                #[cfg(feature = "trace")]
                self.trace.record(Organ::Lock, Step::DeathObserved(death));
                self.death = Some(death);
            }
        }

        pub async fn stop(mut self) -> Death {
            if let Some(stop) = self.stop.take() {
                let _ = stop.send(());
            }
            self.dead().await;
            self.death.take().unwrap_or(Death::Failed)
        }
    }
}
