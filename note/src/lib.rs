//! Generated, by hand, as ethos-zero would generate it from the note
//! organism's four files. Nothing here is written by hand in the real
//! system: the bodies are in `bodies.rs`. The translator of its one end is
//! not of the organism: whoever starts it gives it, in `Translators`, beside
//! the seed.
//!
//! ```ethos
//! Signal
//! [ :nexus:[ Unobserved ] ]
//! [ Say.Text
//!   Show.NoteId ]
//! [ Said.NoteId
//!   Shown.Note
//!   Unknown.NoteId ]
//! [ NoteId.Integer
//!   Text.String
//!   State.[ Waiting Flying Posted Refused Unobserved ]
//!   Note.{ NoteId Text State } ]
//! ```
//!
//! `emission.ethos`, written as a Signal today:
//!
//! ```ethos
//! Signal
//! [ :note:signal:[ NoteId Text ] ]
//! [ Post.{ NoteId Text } ]
//! [ Posting.[ Posted.NoteId
//!             Refused.NoteId ] ]
//! []
//! ```
//!
//! ```ethos sketch
//! Matrix
//! [ :note:signal:[ NoteId Note ] ]
//! [ Notes.{ ⟦Note⟧ NoteId } ]
//! ```
//!
//! ```ethos sketch
//! Organism
//! []
//! [ :note:signal ]
//! [ :note:emission ]
//! [ :note:matrix ]
//! []
//! ```

mod bodies;

pub mod signal {
    use organic_runtime::Unobserved;

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct NoteId(pub i64);

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Text(pub String);

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum State {
        Waiting,
        Flying,
        Posted,
        Refused,
        Unobserved(Unobserved),
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Note {
        pub note_id: NoteId,
        pub text: Text,
        pub state: State,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub enum Input {
        Say(Text),
        Show(NoteId),
    }

    #[derive(Debug, PartialEq, Eq)]
    pub enum Output {
        Said(NoteId),
        Shown(Note),
        Unknown(NoteId),
    }
}

#[allow(non_camel_case_types)]
pub mod emission {
    use super::signal::{NoteId, Text};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Post_Data {
        pub note_id: NoteId,
        pub text: Text,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Posting_Data {
        Posted(NoteId),
        Refused(NoteId),
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Input {
        Post(Post_Data),
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Output {
        Posting(Posting_Data),
    }
}

pub mod matrix {
    use super::signal::{Note, NoteId};

    #[derive(Debug, PartialEq, Eq)]
    pub struct Notes {
        pub note_vector: Vec<Note>,
        pub note_id: NoteId,
    }

    /// The whole of the Matrix file.
    #[derive(Debug, PartialEq, Eq)]
    pub struct Memory {
        pub notes: Notes,
    }
}

pub mod organism {
    #[cfg(feature = "introspective")]
    use std::sync::Arc;

    #[cfg(feature = "introspective")]
    use organic_runtime::introspective::{Asker, Gauge, Observer, Watch};
    #[cfg(feature = "trace")]
    use organic_runtime::trace::{Step, Trace, Witness};
    use organic_runtime::{Body, Bound, Carrier, Death, Deliverable, End, Translating, Unobserved};
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinHandle;

    use super::emission;
    use super::matrix::Memory;
    use super::signal::{Input, NoteId, Output, Text};

    /// Which organism a step or a report is of, in this organism's own
    /// paths: itself. The runtime is generic over it.
    #[cfg(any(feature = "trace", feature = "introspective"))]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Organ {
        Note,
    }

    pub struct Seed {
        pub memory: Memory,
        pub bound: Bound,
        pub emission: Bound,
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

    /// The ends of the emitter, the only thing of it a body is handed.
    pub struct Emitter {
        pub emission: End<emission::Input>,
    }

    /// The translators of the emitter, one for each end, given at start
    /// beside the seed: a translator is live, not data, so it is no part of
    /// the seed.
    pub struct Translators<Emission> {
        pub emission: Emission,
    }

    struct Carriers {
        emission: Carrier,
    }

    pub enum Reception {
        Asked {
            input: Input,
            answer: oneshot::Sender<Output>,
        },
        /// An emission returned with its outcome.
        Emission(emission::Input, emission::Output),
        /// An emission returned unobserved.
        EmissionUnobserved(emission::Input, Unobserved),
    }

    impl Deliverable<emission::Input, emission::Output> for Reception {
        #[cfg(any(feature = "trace", feature = "introspective"))]
        type Organ = Organ;

        fn observed(sent: emission::Input, outcome: emission::Output) -> Self {
            Reception::Emission(sent, outcome)
        }

        fn unobserved(sent: emission::Input, unobserved: Unobserved) -> Self {
            Reception::EmissionUnobserved(sent, unobserved)
        }
    }

    pub struct Organism {
        receptor: mpsc::Receiver<Reception>,
        stopped: oneshot::Receiver<()>,
        emitter: Emitter,
        carriers: Carriers,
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

    /// The bodies: one for each input and one for each return, written by
    /// hand on the memory, handed the ends of the emitter. A body for a
    /// return answers nobody; it is given back the emission it returns, by
    /// which it matches what returned.
    pub trait Receptive {
        fn say(
            &mut self,
            emitter: &Emitter,
            text: Text,
        ) -> impl std::future::Future<Output = Output> + Send;
        fn show(
            &mut self,
            emitter: &Emitter,
            note_id: NoteId,
        ) -> impl std::future::Future<Output = Output> + Send;
        fn emission_posting(
            &mut self,
            emitter: &Emitter,
            post: emission::Input,
            posting: emission::Posting_Data,
        ) -> impl std::future::Future<Output = ()> + Send;
        fn emission_unobserved(
            &mut self,
            emitter: &Emitter,
            post: emission::Input,
            unobserved: Unobserved,
        ) -> impl std::future::Future<Output = ()> + Send;
    }

    impl Organism {
        pub fn start<Emission>(
            seed: Seed,
            translators: Translators<Emission>,
            probes: Probes,
        ) -> (Handle, Life)
        where
            Emission: Translating<emission::Input, Outcome = emission::Output>
                + Send
                + Sync
                + 'static,
        {
            let Probes {
                #[cfg(feature = "trace")]
                trace,
                #[cfg(feature = "introspective")]
                observer,
            } = probes;
            let (sender, receptor) = mpsc::channel(seed.bound.room());
            #[cfg(feature = "introspective")]
            let gauge = Arc::new(Gauge::new(Organ::Note, seed.watch, seed.bound, observer));
            let (emission, emission_carrier) = Carrier::start(
                seed.emission,
                translators.emission,
                sender.downgrade(),
                #[cfg(feature = "trace")]
                trace.clone(),
                #[cfg(feature = "trace")]
                Organ::Note,
                #[cfg(feature = "introspective")]
                Arc::clone(&gauge),
            );
            let (stop, stopped) = oneshot::channel();
            let organism = Self {
                receptor,
                stopped,
                emitter: Emitter { emission },
                carriers: Carriers {
                    emission: emission_carrier,
                },
                memory: seed.memory,
                #[cfg(feature = "trace")]
                memory_witness: trace.witness(Organ::Note, Step::MemoryDropped),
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
                    _ = self.carriers.emission.ended() => break Death::Failed,
                    reception = self.receptor.recv() => match reception {
                        None => break Death::Stopped,
                        Some(Reception::Asked { input, answer }) => {
                            #[cfg(feature = "introspective")]
                            self.gauge.taken();
                            #[cfg(feature = "trace")]
                            self.trace.record(Organ::Note, Step::Received);
                            let output = match input {
                                Input::Say(text) => Body::new(self.memory.say(&self.emitter, text)).run().await,
                                Input::Show(note_id) => Body::new(self.memory.show(&self.emitter, note_id)).run().await,
                            };
                            match output {
                                Ok(output) => {
                                    let _ = answer.send(output);
                                    #[cfg(feature = "trace")]
                                    self.trace.record(Organ::Note, Step::Answered);
                                }
                                Err(death) => break death,
                            }
                        }
                        Some(Reception::Emission(post, emission::Output::Posting(posting))) => {
                            #[cfg(feature = "introspective")]
                            self.gauge.taken();
                            #[cfg(feature = "trace")]
                            self.trace.record(Organ::Note, Step::Received);
                            if let Err(death) = Body::new(self.memory.emission_posting(&self.emitter, post, posting)).run().await {
                                break death;
                            }
                        }
                        Some(Reception::EmissionUnobserved(post, unobserved)) => {
                            #[cfg(feature = "introspective")]
                            self.gauge.taken();
                            #[cfg(feature = "trace")]
                            self.trace.record(Organ::Note, Step::Received);
                            if let Err(death) = Body::new(self.memory.emission_unobserved(&self.emitter, post, unobserved)).run().await {
                                break death;
                            }
                        }
                    },
                }
            };
            self.receptor.close();
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Note, Step::ReceptorClosed);
            let mut drained = 0;
            while self.receptor.try_recv().is_ok() {
                drained += 1;
            }
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Note, Step::Drained(drained));
            #[cfg(not(feature = "trace"))]
            let _ = drained;
            self.carriers.emission.close().await;
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Note, Step::EndsClosed);
            drop(self.memory);
            #[cfg(feature = "trace")]
            drop(self.memory_witness);
            #[cfg(feature = "trace")]
            self.trace.record(Organ::Note, Step::DeathYielded(death));
            death
        }
    }

    impl Handle {
        pub async fn ask(&self, input: Input) -> Result<Output, Dead> {
            let (answer, answered) = oneshot::channel();
            let reception = Reception::Asked { input, answer };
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
                self.trace.record(Organ::Note, Step::DeathObserved(death));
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
