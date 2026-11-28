//! The emitter in the runtime, shown by the note organism: what the brief
//! of the emitter wave asks, each a test that runs. The stand-in translator
//! of the note organism reads its rehearsal from the first word of a note:
//! `slow <milliseconds>`, `refuse`, `lose`.

use std::time::Duration;

use organic_runtime::trace::{Event, Organ, Step, Trace};
use organic_runtime::{Bound, Carrier, Death, Deliverable, Emittable, Unobserved, Unsent};
use tokio::time::Instant;

use note::signal::{Input, Note, NoteId, Output, State, Text};

/// Builds the seed of a note organism and reads it, recording into one trace.
struct Probe {
    trace: Trace,
    /// Under the introspective build, an observer whose receiver is gone:
    /// every report is dropped and counted.
    #[cfg(feature = "introspective")]
    observer: std::sync::Arc<organic_runtime::introspective::Observer>,
}

impl Probe {
    fn new() -> Self {
        Self {
            trace: Trace::default(),
            #[cfg(feature = "introspective")]
            observer: organic_runtime::introspective::Observer::new(
                Bound::new(1).expect("a bound the queue takes"),
            )
            .0,
        }
    }

    fn seed(&self, bound: i64, emission: i64) -> note::organism::Seed {
        note::organism::Seed {
            memory: note::matrix::Memory {
                notes: note::matrix::Notes {
                    note_vector: Vec::new(),
                    note_id: NoteId(0),
                },
            },
            bound: Bound::new(bound).expect("a bound the queue takes"),
            emission: Bound::new(emission).expect("a bound the queue takes"),
            trace: self.trace.clone(),
            #[cfg(feature = "introspective")]
            watch: Self::watch(),
            #[cfg(feature = "introspective")]
            observer: self.observer.clone(),
        }
    }

    /// Under the introspective build, a watch that reports nothing these
    /// tests read.
    #[cfg(feature = "introspective")]
    fn watch() -> organic_runtime::introspective::Watch {
        use organic_runtime::introspective::{Milliseconds, Rise, Surge, Watch};
        Watch {
            level_vector: Vec::new(),
            surge: Surge {
                rise: Rise(i64::MAX),
                milliseconds: Milliseconds(0),
            },
            milliseconds: Milliseconds(i64::MAX),
        }
    }

    fn event(step: Step) -> Event {
        Event {
            organ: Organ::Note,
            step,
        }
    }

    fn text(text: &str) -> Text {
        Text(text.to_owned())
    }

    async fn say(handle: &note::organism::Handle, text: &str) -> NoteId {
        match handle.ask(Input::Say(Self::text(text))).await {
            Ok(Output::Said(note_id)) => note_id,
            other => panic!("Say was answered {other:?}"),
        }
    }

    async fn show(handle: &note::organism::Handle, note_id: i64) -> Note {
        match handle.ask(Input::Show(NoteId(note_id))).await {
            Ok(Output::Shown(note)) => note,
            other => panic!("Show was answered {other:?}"),
        }
    }

    /// Waits, a few milliseconds at a time, until the note is neither
    /// Waiting nor Flying.
    async fn landed(handle: &note::organism::Handle, note_id: i64) -> State {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let note = Self::show(handle, note_id).await;
            if !matches!(note.state, State::Waiting | State::Flying) {
                return note.state;
            }
            assert!(Instant::now() < deadline, "note {note_id} never landed");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The carrier's steps, in order.
    fn carrying(&self) -> Vec<Step> {
        self.trace
            .events()
            .into_iter()
            .filter(|event| matches!(event.step, Step::Carrying | Step::Carried))
            .map(|event| event.step)
            .collect()
    }

    /// The steps of dying, in order, the carrier's among them.
    fn dying(&self) -> Vec<Step> {
        self.trace
            .events()
            .into_iter()
            .filter(|event| !matches!(event.step, Step::Received | Step::Answered | Step::Carrying))
            .map(|event| event.step)
            .collect()
    }
}

/// 1. Say is answered Said before the emission's outcome exists, the emit
/// made slow.
#[tokio::test]
async fn say_is_answered_before_the_outcome_exists() {
    let probe = Probe::new();
    let (handle, life) = note::organism::Organism::start(probe.seed(64, 4));
    let asked = Instant::now();
    let note_id = Probe::say(&handle, "slow 400 a slow note").await;
    let answered = asked.elapsed();
    assert_eq!(note_id, NoteId(0));
    assert!(
        answered < Duration::from_millis(100),
        "Said came after {answered:?}, the emit takes 400 ms"
    );
    assert_eq!(Probe::show(&handle, 0).await.state, State::Flying);
    assert_eq!(probe.trace.count(Probe::event(Step::Carried)), 0);
    assert_eq!(Probe::landed(&handle, 0).await, State::Posted);
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 2. The outcome enters by the receptor and changes the memory: Show
/// answers the note Posted, or Refused.
#[tokio::test]
async fn the_outcome_enters_by_the_receptor() {
    let probe = Probe::new();
    let (handle, life) = note::organism::Organism::start(probe.seed(64, 4));
    Probe::say(&handle, "hello").await;
    Probe::say(&handle, "refuse this one").await;
    assert_eq!(Probe::landed(&handle, 0).await, State::Posted);
    assert_eq!(Probe::landed(&handle, 1).await, State::Refused);
    // Each outcome was taken out of the receptor as a signal of its own:
    // two Says, two returns, and the Shows.
    let received = probe.trace.count(Probe::event(Step::Received));
    let answered = probe.trace.count(Probe::event(Step::Answered));
    assert_eq!(received - answered, 2, "two returns, answered to nobody");
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 3. Three Says at once: one emission in flight at a time, in order, all
/// three Posted.
#[tokio::test]
async fn one_emission_in_flight_at_a_time() {
    let probe = Probe::new();
    let (handle, life) = note::organism::Organism::start(probe.seed(64, 4));
    let (first, second, third) = tokio::join!(
        Probe::say(&handle, "slow 60 first"),
        Probe::say(&handle, "slow 60 second"),
        Probe::say(&handle, "slow 60 third"),
    );
    assert_eq!((first, second, third), (NoteId(0), NoteId(1), NoteId(2)));
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut seen = Vec::new();
    loop {
        // Read last to first: a note read later can only have gone further,
        // so a later note seen Flying or Posted before an earlier one is
        // seen behind it can only mean two in flight, or out of order.
        let third = Probe::show(&handle, 2).await.state;
        let second = Probe::show(&handle, 1).await.state;
        let first = Probe::show(&handle, 0).await.state;
        let states = vec![first, second, third];
        let flying = states
            .iter()
            .filter(|state| **state == State::Flying)
            .count();
        assert!(flying <= 1, "two in flight: {states:?}");
        let posted = states
            .iter()
            .take_while(|state| **state == State::Posted)
            .count();
        assert!(
            states[posted..].iter().all(|state| *state != State::Posted),
            "posted out of order: {states:?}"
        );
        if !seen.contains(&states) {
            seen.push(states.clone());
        }
        if posted == 3 {
            break;
        }
        assert!(Instant::now() < deadline, "never all posted: {states:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        probe.carrying(),
        vec![
            Step::Carrying,
            Step::Carried,
            Step::Carrying,
            Step::Carried,
            Step::Carrying,
            Step::Carried,
        ],
        "the carrier never carries two at once"
    );
    println!("the states seen, in order: {seen:?}");
    assert_eq!(life.stop().await, Death::Stopped);
}

/// An emission of the test's own, to saturate an end directly: the note
/// organism never can, since its bodies send only when none is in flight.
#[derive(Debug, PartialEq, Eq)]
struct Slow(i64);

impl Emittable for Slow {
    type Outcome = i64;
    fn emit(&self) -> i64 {
        std::thread::sleep(Duration::from_millis(150));
        self.0
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Returned {
    Observed(i64),
    Unobserved(i64, Unobserved),
}

impl Deliverable<Slow> for Returned {
    fn observed(outcome: i64) -> Self {
        Returned::Observed(outcome)
    }
    fn unobserved(sent: Slow, unobserved: Unobserved) -> Self {
        Returned::Unobserved(sent.0, unobserved)
    }
}

/// 4. The end saturated: send yields the emission back at once, nothing
/// waits and nothing is lost.
#[tokio::test]
async fn a_saturated_end_yields_the_emission_back() {
    let probe = Probe::new();
    let trace = probe.trace.clone();
    let (receptor_sender, mut receptor) = tokio::sync::mpsc::channel::<Returned>(8);
    let (end, carrier) = Carrier::start::<Slow, Returned>(
        Bound::new(1).expect("a bound the queue takes"),
        receptor_sender.downgrade(),
        trace.clone(),
        Organ::Note,
        #[cfg(feature = "introspective")]
        std::sync::Arc::new(organic_runtime::introspective::Gauge::new(
            Organ::Note,
            Probe::watch(),
            probe.observer.clone(),
        )),
    );
    assert_eq!(end.send(Slow(1)), Ok(()));
    trace.reached(Probe::event(Step::Carrying)).await;
    assert_eq!(end.send(Slow(2)), Ok(()), "queued behind the one in flight");
    let sent = Instant::now();
    assert_eq!(end.send(Slow(3)), Err(Unsent::Saturated(Slow(3))));
    assert!(
        sent.elapsed() < Duration::from_millis(10),
        "the send waited"
    );
    // What was given back is sent again once there is room.
    let mut unsent = Slow(3);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match end.send(unsent) {
            Ok(()) => break,
            Err(Unsent::Saturated(back)) => unsent = back,
            Err(Unsent::Dead(back)) => panic!("the end died holding {back:?}"),
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut returned = Vec::new();
    for _ in 0..3 {
        returned.push(receptor.recv().await.expect("each outcome returns"));
    }
    assert_eq!(
        returned,
        vec![
            Returned::Observed(1),
            Returned::Observed(2),
            Returned::Observed(3)
        ]
    );
    carrier.close().await;
    assert_eq!(end.send(Slow(4)), Err(Unsent::Dead(Slow(4))));
    drop(receptor_sender);
}

/// The note organism with an end of room one is never saturated: its body
/// sends only when no Post is in flight, and the carrier takes that one out
/// of the end. Say is answered at once all the same.
#[tokio::test]
async fn the_note_organism_never_saturates_its_end() {
    let probe = Probe::new();
    let (handle, life) = note::organism::Organism::start(probe.seed(64, 1));
    for index in 0..4 {
        let asked = Instant::now();
        Probe::say(&handle, "slow 40 one of four").await;
        assert!(
            asked.elapsed() < Duration::from_millis(30),
            "Say {index} was held"
        );
    }
    for note_id in 0..4 {
        assert_eq!(Probe::landed(&handle, note_id).await, State::Posted);
    }
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 5. Unobserved returns with its Post, and the note says so; the carrier
/// goes on.
#[tokio::test]
async fn unobserved_returns_with_its_post() {
    let probe = Probe::new();
    let (handle, life) = note::organism::Organism::start(probe.seed(64, 4));
    Probe::say(&handle, "lose this one").await;
    Probe::say(&handle, "and post this one").await;
    assert_eq!(
        Probe::landed(&handle, 0).await,
        State::Unobserved(Unobserved::Unanswered)
    );
    assert_eq!(Probe::landed(&handle, 1).await, State::Posted);
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 6. Dying with a Post in flight and others queued: the receptor closes,
/// the end closes and what is in flight is awaited, the memory is dropped,
/// and only then the death is yielded. Every handle dropped still ends the
/// organism: the carrier holds none that counts.
#[tokio::test]
async fn dying_with_a_post_in_flight() {
    // Stopped.
    let probe = Probe::new();
    let (handle, life) = note::organism::Organism::start(probe.seed(64, 4));
    Probe::say(&handle, "slow 200 in flight").await;
    Probe::say(&handle, "waiting").await;
    Probe::say(&handle, "also waiting").await;
    probe.trace.reached(Probe::event(Step::Carrying)).await;
    assert_eq!(life.stop().await, Death::Stopped);
    assert_eq!(
        probe.dying(),
        vec![
            Step::ReceptorClosed,
            Step::Drained(0),
            Step::Carried,
            Step::EndsClosed,
            Step::MemoryDropped,
            Step::DeathYielded(Death::Stopped),
            Step::DeathObserved(Death::Stopped),
        ]
    );
    assert_eq!(
        probe.trace.count(Probe::event(Step::Carrying)),
        1,
        "the waiting were never sent"
    );

    // Every handle dropped, a Post in flight.
    let probe = Probe::new();
    let (handle, mut life) = note::organism::Organism::start(probe.seed(64, 4));
    Probe::say(&handle, "slow 200 in flight").await;
    Probe::say(&handle, "waiting").await;
    probe.trace.reached(Probe::event(Step::Carrying)).await;
    drop(handle);
    tokio::time::timeout(Duration::from_secs(5), life.dead())
        .await
        .expect("the organism died though its carrier was carrying");
    assert_eq!(life.stop().await, Death::Stopped);
    assert_eq!(
        probe.dying(),
        vec![
            Step::ReceptorClosed,
            Step::Drained(0),
            Step::Carried,
            Step::EndsClosed,
            Step::MemoryDropped,
            Step::DeathYielded(Death::Stopped),
            Step::DeathObserved(Death::Stopped),
        ]
    );
}
