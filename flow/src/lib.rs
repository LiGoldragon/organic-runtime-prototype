//! Generated, by hand, as ethos-zero would generate it from the flow
//! organism's three files. Nothing here is written by hand in the real
//! system; the bodies are in `bodies.rs`.
//!
//! ```ethos
//! Signal
//! []
//! [ Open.FlowName
//!   Close.FlowName ]
//! [ Opened.FlowName
//!   Closed.FlowName
//!   Refused.FlowName ]
//! [ FlowName.String ]
//! ```
//!
//! ```ethos sketch
//! Matrix
//! [ :flow:signal:[ FlowName ]
//!   :lock:signal:[ LockId ] ]
//! [ Flow.{ FlowName LockId }
//!   Flows.⟦Flow⟧ ]
//! ```
//!
//! ```ethos sketch
//! Organism
//! [ :flow:signal:[ Input Output ]
//!   :flow:matrix:[ Memory ] ]
//! [ Input Output ]
//! []
//! [ Memory ]
//! [ :lock:organism:Organism ]
//! ```

mod bodies;

pub mod signal {
    #[derive(Debug, PartialEq, Eq)]
    pub struct FlowName(pub String);

    #[derive(Debug, PartialEq, Eq)]
    pub enum Input {
        Open(FlowName),
        Close(FlowName),
    }

    #[derive(Debug, PartialEq, Eq)]
    pub enum Output {
        Opened(FlowName),
        Closed(FlowName),
        Refused(FlowName),
    }
}

pub mod matrix {
    use lock::signal::LockId;

    use super::signal::FlowName;

    /// An open flow, and the lock its organ holds for it.
    #[derive(Debug, PartialEq, Eq)]
    pub struct Flow {
        pub flow_name: FlowName,
        pub lock_id: LockId,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct Flows(pub Vec<Flow>);

    /// The whole of the Matrix file.
    #[derive(Debug, PartialEq, Eq)]
    pub struct Memory {
        pub flows: Flows,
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
    use super::signal::FlowName;
    use super::signal::{Input, Output};

    /// Which organism a step or a report is of, in this organism's own
    /// paths: itself, and its lock organ by that organ's own `Organ`. The
    /// runtime is generic over it.
    #[cfg(any(feature = "trace", feature = "introspective"))]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Organ {
        Flow,
        Lock(lock::organism::Organ),
    }

    pub struct Seed {
        pub memory: Memory,
        pub bound: Bound,
        pub lock: lock::organism::Seed,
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

    /// The bodies: one for each input, written by hand on the memory,
    /// handed the handles of the organs and never a life.
    pub trait Receptive {
        fn open(
            &mut self,
            organs: &Organs,
            flow_name: FlowName,
        ) -> impl std::future::Future<Output = Output> + Send;
        fn close(
            &mut self,
            organs: &Organs,
            flow_name: FlowName,
        ) -> impl std::future::Future<Output = Output> + Send;
    }

    impl Organism {
        pub fn start(seed: Seed, probes: Probes) -> (Handle, Life) {
            let Probes {
                #[cfg(feature = "trace")]
                trace,
                #[cfg(feature = "introspective")]
                observer,
            } = probes;
            // The organ records into this trace and reports to this observer,
            // its paths carried into this organism's.
            let (lock, lock_life) = lock::organism::Organism::start(
                seed.lock,
                lock::organism::Probes {
                    #[cfg(feature = "trace")]
                    trace: trace.within(Organ::Lock),
                    #[cfg(feature = "introspective")]
                    observer: observer.within(Organ::Flow, Organ::Lock),
                },
            );
            #[cfg(feature = "introspective")]
            let lock = lock.held_by(Asker::Holder);
            let (sender, receptor) = mpsc::channel(seed.bound.room());
            #[cfg(feature = "introspective")]
            let gauge = Arc::new(Gauge::new(Organ::Flow, seed.watch, seed.bound, observer));
            let (stop, stopped) = oneshot::channel();
            let organism = Self {
                receptor,
                stopped,
                organs: Organs { lock },
                lives: Lives { lock: lock_life },
                memory: seed.memory,
                #[cfg(feature = "trace")]
                memory_witness: trace.witness(Organ::Flow, Step::MemoryDropped),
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
                    _ = self.lives.lock.dead() => break Death::Failed,
                    reception = self.receptor.recv() => match reception {
                        None => break Death::Stopped,
                        Some(Reception { input, answer }) => {
                            #[cfg(feature = "introspective")]
                            self.gauge.taken();
                            #[cfg(feature = "trace")]
                            self.trace.record(Organ::Flow, Step::Received);
                            let output = match input {
                                Input::Open(flow_name) => Body::new(self.memory.open(&self.organs, flow_name)).run().await,
                                Input::Close(flow_name) => Body::new(self.memory.close(&self.organs, flow_name)).run().await,
                            };
                            match output {
                                Ok(output) => {
                                    let _ = answer.send(output);
                                    #[cfg(feature = "trace")]
                                    self.trace.record(Organ::Flow, Step::Answered);
                                }
                                Err(death) => break death,
                            }
                        }
                    },
                }
            };
            self.receptor.close();
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Flow, Step::ReceptorClosed);
            let mut drained = 0;
            while self.receptor.try_recv().is_ok() {
                drained += 1;
            }
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Flow, Step::Drained(drained));
            #[cfg(not(feature = "trace"))]
            let _ = drained;
            self.lives.lock.stop().await;
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Flow, Step::OrgansStopped);
            drop(self.memory);
            #[cfg(feature = "trace")]
            drop(self.memory_witness);
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Flow, Step::DeathYielded(death));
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
                self.trace.record(Organ::Flow, Step::DeathObserved(death));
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
