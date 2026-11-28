//! A fixture for the tests, not part of the design: an organism holding
//! the lock organism, whose `fail` body panics. The flow organism's bodies
//! cannot panic, so a holder whose body panics needs an organism of its own.
//! Generated, by hand, as ethos-zero would generate it from its three
//! files; the bodies are in `bodies.rs`.
//!
//! ```ethos
//! Signal
//! [ :lock:[ LockId LockName ] ]
//! [ Lock.LockName
//!   Fail ]
//! [ Locked.LockId
//!   Refused.LockName ]
//! []
//! ```
//!
//! ```ethos sketch
//! Matrix
//! [ :lock:[ LockId ] ]
//! [ Held.⟦LockId⟧ ]
//! ```
//!
//! ```ethos sketch
//! Organism
//! [ :fault:signal:[ Input Output ]
//!   :fault:matrix:[ Memory ] ]
//! [ Input Output ]
//! []
//! [ Memory ]
//! [ :lock:organism:Organism ]
//! ```

mod bodies;

use lock::LockId;

#[derive(Debug, PartialEq, Eq)]
pub struct Held(pub Vec<LockId>);

pub mod signal {
    use lock::{LockId, LockName};

    #[derive(Debug, PartialEq, Eq)]
    pub enum Input {
        Lock(LockName),
        Fail,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub enum Output {
        Locked(LockId),
        Refused(LockName),
    }
}

pub mod matrix {
    use super::Held;

    /// The whole of the Matrix file.
    #[derive(Debug, PartialEq, Eq)]
    pub struct Memory {
        pub held: Held,
    }
}

pub mod organism {
    use organic_runtime::{Bound, Death};
    #[cfg(feature = "trace")]
    use organic_runtime::trace::{Organ, Step, Trace, Witness};
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinHandle;

    use lock::LockName;
    use super::matrix::Memory;
    use super::signal::{Input, Output};

    pub struct Seed {
        pub memory: Memory,
        pub bound: Bound,
        pub lock: lock::organism::Seed,
        #[cfg(feature = "trace")]
        pub trace: Trace,
    }

    /// The handles to the organs, the only thing of them a body is handed.
    pub struct Organs {
        pub lock: lock::organism::Handle,
    }

    struct Lives {
        lock: lock::organism::Life,
    }

    pub struct Reception {
        input: Input,
        answer: oneshot::Sender<Output>,
    }

    pub struct Organism {
        receptor: mpsc::Receiver<Reception>,
        stopped: oneshot::Receiver<()>,
        organs: Organs,
        lives: Lives,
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

    /// The bodies: one for each input, written by hand on the memory,
    /// handed the handles of the organs and never a life.
    pub trait Receptive {
        async fn lock(&mut self, organs: &Organs, lock_name: LockName) -> Output;
        async fn fail(&mut self, organs: &Organs) -> Output;
    }

    impl Organism {
        pub fn start(seed: Seed) -> (Handle, Life) {
            let (lock, lock_life) = lock::organism::Organism::start(seed.lock);
            let (sender, receptor) = mpsc::channel(seed.bound.0 as usize);
            let (stop, stopped) = oneshot::channel();
            let organism = Self {
                receptor,
                stopped,
                organs: Organs { lock },
                lives: Lives { lock: lock_life },
                memory: seed.memory,
                #[cfg(feature = "trace")]
                memory_witness: seed.trace.witness(Organ::Fault, Step::MemoryDropped),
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
                    _ = self.lives.lock.dead() => break Death::Failed,
                    reception = self.receptor.recv() => match reception {
                        None => break Death::Stopped,
                        Some(Reception { input, answer }) => {
                            #[cfg(feature = "trace")]
                            self.trace.record(Organ::Fault, Step::Received);
                            let output = match input {
                                Input::Lock(lock_name) => self.memory.lock(&self.organs, lock_name).await,
                                Input::Fail => self.memory.fail(&self.organs).await,
                            };
                            let _ = answer.send(output);
                            #[cfg(feature = "trace")]
                            self.trace.record(Organ::Fault, Step::Answered);
                        }
                    },
                }
            };
            self.receptor.close();
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Fault, Step::ReceptorClosed);
            let mut drained = 0;
            while self.receptor.try_recv().is_ok() {
                drained += 1;
            }
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Fault, Step::Drained(drained));
            #[cfg(not(feature = "trace"))]
            let _ = drained;
            self.lives.lock.stop().await;
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Fault, Step::OrgansStopped);
            drop(self.memory);
            #[cfg(feature = "trace")]
            drop(self.memory_witness);
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Fault, Step::DeathYielded(death));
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
                self.trace.record(Organ::Fault, Step::DeathObserved(death));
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
