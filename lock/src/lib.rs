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
//! [ :lock:signal:[ LockId Lock ] ]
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

pub mod signal {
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
    use super::signal::{Lock, LockId};

    #[derive(Debug, PartialEq, Eq)]
    pub struct Locks {
        pub lock_vector: Vec<Lock>,
        pub lock_id: LockId,
    }

    /// The whole of the Matrix file.
    #[derive(Debug, PartialEq, Eq)]
    pub struct Memory {
        pub locks: Locks,
    }
}

pub mod organism {
    #[cfg(feature = "introspective")]
    use std::sync::Arc;

    #[cfg(feature = "introspective")]
    use organic_runtime::introspective::{Asker, Gauge, Observer, Watch};
    #[cfg(feature = "trace")]
    use organic_runtime::trace::{Step, Trace, Witness};
    use organic_runtime::{Body, Bound, Death};
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinHandle;

    use super::matrix::Memory;
    use super::signal::{Input, LockId, LockName, Output};

    /// Which organism a step or a report is of, in this organism's own
    /// paths: itself. The runtime is generic over it.
    #[cfg(any(feature = "trace", feature = "introspective"))]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Organ {
        Lock,
    }

    pub struct Seed {
        pub memory: Memory,
        pub bound: Bound,
        #[cfg(feature = "introspective")]
        pub watch: Watch,
    }

    /// The live things given at start beside the seed: the trace it records
    /// into and the observer it reports to. They are live, not data, so they
    /// are no part of the seed, which is read from a datom. An ordinary build
    /// holds none of them, and this holds nothing.
    pub struct Probes {
        #[cfg(feature = "trace")]
        pub trace: Trace<Organ>,
        #[cfg(feature = "introspective")]
        pub observer: Arc<Observer<Organ>>,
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
        memory_witness: Witness<Organ>,
        #[cfg(feature = "trace")]
        trace: Trace<Organ>,
        #[cfg(feature = "introspective")]
        gauge: Arc<Gauge<Organ>>,
    }

    #[derive(Clone)]
    pub struct Handle {
        sender: mpsc::Sender<Reception>,
        #[cfg(feature = "introspective")]
        gauge: Arc<Gauge<Organ>>,
        #[cfg(feature = "introspective")]
        asker: Asker<Organ>,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct Dead;

    pub struct Life {
        stop: Option<oneshot::Sender<()>>,
        task: JoinHandle<Death>,
        death: Option<Death>,
        #[cfg(feature = "trace")]
        trace: Trace<Organ>,
    }

    /// The bodies: one for each input, written by hand on the memory.
    pub trait Receptive {
        fn lock(&mut self, lock_name: LockName)
        -> impl std::future::Future<Output = Output> + Send;
        fn release(&mut self, lock_id: LockId) -> impl std::future::Future<Output = Output> + Send;
    }

    impl Organism {
        pub fn start(seed: Seed, probes: Probes) -> (Handle, Life) {
            let Probes {
                #[cfg(feature = "trace")]
                trace,
                #[cfg(feature = "introspective")]
                observer,
            } = probes;
            let (sender, receptor) = mpsc::channel(seed.bound.room());
            #[cfg(feature = "introspective")]
            let gauge = Arc::new(Gauge::new(Organ::Lock, seed.watch, seed.bound, observer));
            let (stop, stopped) = oneshot::channel();
            let organism = Self {
                receptor,
                stopped,
                memory: seed.memory,
                #[cfg(feature = "trace")]
                memory_witness: trace.witness(Organ::Lock, Step::MemoryDropped),
                #[cfg(feature = "trace")]
                trace: trace.clone(),
                #[cfg(feature = "introspective")]
                gauge: Arc::clone(&gauge),
            };
            let task = tokio::spawn(organism.live());
            (
                Handle {
                    sender,
                    #[cfg(feature = "introspective")]
                    gauge,
                    #[cfg(feature = "introspective")]
                    asker: Asker::Outside,
                },
                Life {
                    stop: Some(stop),
                    task,
                    death: None,
                    #[cfg(feature = "trace")]
                    trace,
                },
            )
        }

        async fn live(mut self) -> Death {
            let death = loop {
                tokio::select! {
                    biased;
                    _ = &mut self.stopped => break Death::Stopped,
                    reception = self.receptor.recv() => match reception {
                        None => break Death::Stopped,
                        Some(Reception { input, answer }) => {
                            #[cfg(feature = "introspective")]
                            self.gauge.taken();
                            #[cfg(feature = "trace")]
                            self.trace.record(Organ::Lock, Step::Received);
                            let output = match input {
                                Input::Lock(lock_name) => Body::new(self.memory.lock(lock_name)).run().await,
                                Input::Release(lock_id) => Body::new(self.memory.release(lock_id)).run().await,
                            };
                            match output {
                                Ok(output) => {
                                    let _ = answer.send(output);
                                    #[cfg(feature = "trace")]
                                    self.trace.record(Organ::Lock, Step::Answered);
                                }
                                Err(death) => break death,
                            }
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
            let reception = Reception { input, answer };
            #[cfg(not(feature = "introspective"))]
            let sent = self.sender.send(reception).await;
            #[cfg(feature = "introspective")]
            let sent = self.gauge.send(&self.sender, self.asker, reception).await;
            sent.map_err(|_| Dead)?;
            answered.await.map_err(|_| Dead)
        }

        /// The handle stamped by its holder: who asks through it.
        #[cfg(feature = "introspective")]
        pub fn held_by(self, asker: Asker<Organ>) -> Self {
            Self { asker, ..self }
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
