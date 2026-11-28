//! The emitter in the runtime, shown by the note organism: what the brief
//! of the emitter wave asks, each a test that runs. The translator of the
//! note organism's end is the test's own, given at start beside the seed:
//! `Rehearsing` reads its rehearsal from the first word of a note
//! (`slow <milliseconds>`, `refuse`, `reject`, `garble`, `unanswer`,
//! `lose`); `Recording` keeps every Post it is given in its own store;
//! `Foreign` answers with an id of the outside's own.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use note::organism::Organ;
use organic_runtime::trace::{Event, Record, Step};
use organic_runtime::{
    Bound, Carrier, Death, Deliverable, Rejection, Translated, Translating, Unobserved, Unsent,
};
use tokio::time::Instant;

use note::emission::{self, Post_Data, Posting_Data};
use note::organism::{Organism, Translators};
use note::signal::{Input, Note, NoteId, Output, State, Text};

/// The test's translator of the note organism's end. It posts nowhere, and
/// reads its rehearsal from the first word of the text, as a translator
/// reads words: `slow <milliseconds>` posts after that long; `refuse` is
/// refused by the outside; `reject` is rejected Unadmitted and `garble`
/// Undecodable, before any call; `unanswer` is yielded Unanswered, as a
/// translator yields an outcome it knows never came back; `lose` never
/// comes back (the translation panics, the outcome is lost); anything else
/// is posted at once.
struct Rehearsing;

impl Rehearsing {
    fn translators() -> Translators<Self> {
        Translators { emission: Self }
    }
}

impl Translating<emission::Input> for Rehearsing {
    type Outcome = emission::Output;

    fn translate(&self, sent: &emission::Input) -> Translated<emission::Output> {
        let emission::Input::Post(post) = sent;
        let mut words = post.text.0.split_whitespace();
        let posting = match words.next() {
            Some("slow") => {
                let milliseconds = words.next().and_then(|word| word.parse().ok()).unwrap_or(0);
                std::thread::sleep(Duration::from_millis(milliseconds));
                Posting_Data::Posted(post.note_id.clone())
            }
            Some("refuse") => Posting_Data::Refused(post.note_id.clone()),
            Some("reject") => return Translated::Rejected(Rejection::Unadmitted),
            Some("garble") => return Translated::Rejected(Rejection::Undecodable),
            Some("unanswer") => return Translated::Unanswered,
            Some("lose") => panic!("the rehearsing translator loses the outcome, as asked"),
            _ => Posting_Data::Posted(post.note_id.clone()),
        };
        Translated::Observed(emission::Output::Posting(posting))
    }
}

/// Builds the seed of a note organism and reads it, recording into one trace.
struct Probe {
    record: Record<Organ>,
    /// Under the introspective build, an observer whose receiver is gone:
    /// every report is dropped and counted.
    #[cfg(feature = "introspective")]
    observer: std::sync::Arc<organic_runtime::introspective::Observer<Organ>>,
}

impl Probe {
    fn new() -> Self {
        Self {
            record: Record::default(),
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
            #[cfg(feature = "introspective")]
            watch: Self::watch(),
        }
    }

    /// The live things given at start beside the seed and the translators.
    fn probes(&self) -> note::organism::Probes {
        note::organism::Probes {
            trace: self.record.trace(),
            #[cfg(feature = "introspective")]
            observer: self.observer.clone(),
        }
    }

    /// Under the introspective build, a watch that reports nothing these
    /// tests read.
    #[cfg(feature = "introspective")]
    fn watch() -> organic_runtime::introspective::Watch {
        use organic_runtime::introspective::{Milliseconds, Rise, Share, Surge, Watch};
        Watch {
            level_vector: Vec::new(),
            surge: Surge {
                // The whole bound more within no time: no surge.
                rise: Rise(Share::new(1, 1).expect("a share")),
                milliseconds: Milliseconds::new(0).expect("a count of milliseconds"),
            },
            milliseconds: Milliseconds::new(i64::MAX).expect("a count of milliseconds"),
        }
    }

    fn event(step: Step) -> Event<Organ> {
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
        self.record
            .events()
            .into_iter()
            .filter(|event| matches!(event.step, Step::Carrying | Step::Carried))
            .map(|event| event.step)
            .collect()
    }

    /// The steps of dying, in order, the carrier's among them.
    fn dying(&self) -> Vec<Step> {
        self.record
            .events()
            .into_iter()
            .filter(|event| !matches!(event.step, Step::Received | Step::Answered | Step::Carrying))
            .map(|event| event.step)
            .collect()
    }
}

/// 1. Say is answered Said before the emission's outcome exists, the
/// translation made slow.
#[tokio::test]
async fn say_is_answered_before_the_outcome_exists() {
    let probe = Probe::new();
    let (handle, life) =
        Organism::start(probe.seed(64, 4), Rehearsing::translators(), probe.probes());
    let asked = Instant::now();
    let note_id = Probe::say(&handle, "slow 400 a slow note").await;
    let answered = asked.elapsed();
    assert_eq!(note_id, NoteId(0));
    assert!(
        answered < Duration::from_millis(100),
        "Said came after {answered:?}, the translation takes 400 ms"
    );
    assert_eq!(Probe::show(&handle, 0).await.state, State::Flying);
    assert_eq!(probe.record.count(Probe::event(Step::Carried)), 0);
    assert_eq!(Probe::landed(&handle, 0).await, State::Posted);
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 2. The outcome enters by the receptor and changes the memory: Show
/// answers the note Posted, or Refused.
#[tokio::test]
async fn the_outcome_enters_by_the_receptor() {
    let probe = Probe::new();
    let (handle, life) =
        Organism::start(probe.seed(64, 4), Rehearsing::translators(), probe.probes());
    Probe::say(&handle, "hello").await;
    Probe::say(&handle, "refuse this one").await;
    assert_eq!(Probe::landed(&handle, 0).await, State::Posted);
    assert_eq!(Probe::landed(&handle, 1).await, State::Refused);
    // Each outcome was taken out of the receptor as a signal of its own:
    // two Says, two returns, and the Shows.
    let received = probe.record.count(Probe::event(Step::Received));
    let answered = probe.record.count(Probe::event(Step::Answered));
    assert_eq!(received - answered, 2, "two returns, answered to nobody");
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 3. Three Says at once: one emission in flight at a time, in order, all
/// three Posted.
#[tokio::test]
async fn one_emission_in_flight_at_a_time() {
    let probe = Probe::new();
    let (handle, life) =
        Organism::start(probe.seed(64, 4), Rehearsing::translators(), probe.probes());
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

/// Its translator: it sleeps its duration, then answers the emission's own
/// integer, negated.
struct Sleeping {
    duration: Duration,
}

impl Translating<Slow> for Sleeping {
    type Outcome = i64;
    fn translate(&self, sent: &Slow) -> Translated<i64> {
        std::thread::sleep(self.duration);
        Translated::Observed(-sent.0)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Returned {
    /// The emission's integer, then its outcome.
    Observed(i64, i64),
    Unobserved(i64, Unobserved),
}

impl Deliverable<Slow, i64> for Returned {
    /// The carrier records as the note organism.
    type Organ = Organ;

    fn observed(sent: Slow, outcome: i64) -> Self {
        Returned::Observed(sent.0, outcome)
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
    let record = probe.record.clone();
    let (receptor_sender, mut receptor) = tokio::sync::mpsc::channel::<Returned>(8);
    let (end, carrier) = Carrier::start::<Slow, Sleeping, Returned>(
        Bound::new(1).expect("a bound the queue takes"),
        Sleeping {
            duration: Duration::from_millis(150),
        },
        receptor_sender.downgrade(),
        record.trace(),
        Organ::Note,
        #[cfg(feature = "introspective")]
        std::sync::Arc::new(organic_runtime::introspective::Gauge::new(
            Organ::Note,
            Probe::watch(),
            Bound::new(8).expect("a bound the queue takes"),
            probe.observer.clone(),
        )),
    );
    assert_eq!(end.send(Slow(1)), Ok(()));
    record.reached(Probe::event(Step::Carrying)).await;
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
            Returned::Observed(1, -1),
            Returned::Observed(2, -2),
            Returned::Observed(3, -3)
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
    let (handle, life) =
        Organism::start(probe.seed(64, 1), Rehearsing::translators(), probe.probes());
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
    let (handle, life) =
        Organism::start(probe.seed(64, 4), Rehearsing::translators(), probe.probes());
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
    let (handle, life) =
        Organism::start(probe.seed(64, 4), Rehearsing::translators(), probe.probes());
    Probe::say(&handle, "slow 200 in flight").await;
    Probe::say(&handle, "waiting").await;
    Probe::say(&handle, "also waiting").await;
    probe.record.reached(Probe::event(Step::Carrying)).await;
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
        probe.record.count(Probe::event(Step::Carrying)),
        1,
        "the waiting were never sent"
    );

    // Every handle dropped, a Post in flight.
    let probe = Probe::new();
    let (handle, mut life) =
        Organism::start(probe.seed(64, 4), Rehearsing::translators(), probe.probes());
    Probe::say(&handle, "slow 200 in flight").await;
    Probe::say(&handle, "waiting").await;
    probe.record.reached(Probe::event(Step::Carrying)).await;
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

/// What a recording translator answers every Post.
#[derive(Debug, Clone, Copy)]
enum Answer {
    Posted,
    Refused,
}

/// The Posts a recording translator was given, in order.
#[derive(Clone, Default)]
struct Store(Arc<Mutex<Vec<Post_Data>>>);

impl Store {
    fn posts(&self) -> Vec<Post_Data> {
        self.0.lock().expect("the store is never poisoned").clone()
    }
}

/// A translator that keeps every Post it is given in its own store, and
/// answers each with its own answer.
struct Recording {
    store: Store,
    answer: Answer,
}

impl Translating<emission::Input> for Recording {
    type Outcome = emission::Output;

    fn translate(&self, sent: &emission::Input) -> Translated<emission::Output> {
        let emission::Input::Post(post) = sent;
        self.store
            .0
            .lock()
            .expect("the store is never poisoned")
            .push(post.clone());
        let note_id = post.note_id.clone();
        Translated::Observed(emission::Output::Posting(match self.answer {
            Answer::Posted => Posting_Data::Posted(note_id),
            Answer::Refused => Posting_Data::Refused(note_id),
        }))
    }
}

/// 7. Two note organisms in one process, each with its own translator:
/// each translator is given only its organism's Posts, and each organism
/// takes only its own translator's outcomes. Their note ids are the same,
/// so only the carrier each holds can tell them apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_organisms_each_with_its_own_translator() {
    let (posting_probe, refusing_probe) = (Probe::new(), Probe::new());
    let (posting_store, refusing_store) = (Store::default(), Store::default());
    let (posting, posting_life) = Organism::start(
        posting_probe.seed(64, 4),
        Translators {
            emission: Recording {
                store: posting_store.clone(),
                answer: Answer::Posted,
            },
        },
        posting_probe.probes(),
    );
    let (refusing, refusing_life) = Organism::start(
        refusing_probe.seed(64, 4),
        Translators {
            emission: Recording {
                store: refusing_store.clone(),
                answer: Answer::Refused,
            },
        },
        refusing_probe.probes(),
    );
    tokio::join!(
        async {
            Probe::say(&posting, "posting first").await;
            Probe::say(&posting, "posting second").await;
        },
        async {
            Probe::say(&refusing, "refusing first").await;
            Probe::say(&refusing, "refusing second").await;
            Probe::say(&refusing, "refusing third").await;
        },
    );
    for note_id in 0..2 {
        assert_eq!(Probe::landed(&posting, note_id).await, State::Posted);
    }
    for note_id in 0..3 {
        assert_eq!(Probe::landed(&refusing, note_id).await, State::Refused);
    }
    let post = |note_id: i64, text: &str| Post_Data {
        note_id: NoteId(note_id),
        text: Probe::text(text),
    };
    assert_eq!(
        posting_store.posts(),
        vec![post(0, "posting first"), post(1, "posting second")]
    );
    assert_eq!(
        refusing_store.posts(),
        vec![
            post(0, "refusing first"),
            post(1, "refusing second"),
            post(2, "refusing third"),
        ]
    );
    assert_eq!(posting_probe.record.count(Probe::event(Step::Carried)), 2);
    assert_eq!(refusing_probe.record.count(Probe::event(Step::Carried)), 3);
    assert_eq!(posting_life.stop().await, Death::Stopped);
    assert_eq!(refusing_life.stop().await, Death::Stopped);
}

/// 8. A translator yields Rejected or Unanswered where it foresees no
/// outcome, and panics for nothing: the carrier delivers each with its
/// emission, unobserved, and the note organism lands each so; the carrier
/// goes on.
#[tokio::test]
async fn rejected_and_unanswered_land_unobserved() {
    let probe = Probe::new();
    let (handle, life) =
        Organism::start(probe.seed(64, 4), Rehearsing::translators(), probe.probes());
    Probe::say(&handle, "reject this one").await;
    Probe::say(&handle, "garble this one").await;
    Probe::say(&handle, "unanswer this one").await;
    Probe::say(&handle, "and post this one").await;
    assert_eq!(
        Probe::landed(&handle, 0).await,
        State::Unobserved(Unobserved::Rejected(Rejection::Unadmitted))
    );
    assert_eq!(
        Probe::landed(&handle, 1).await,
        State::Unobserved(Unobserved::Rejected(Rejection::Undecodable))
    );
    assert_eq!(
        Probe::landed(&handle, 2).await,
        State::Unobserved(Unobserved::Unanswered)
    );
    assert_eq!(Probe::landed(&handle, 3).await, State::Posted);
    assert_eq!(probe.record.count(Probe::event(Step::Carried)), 4);
    assert_eq!(life.stop().await, Death::Stopped);
}

/// A translator whose outcome carries no id of ours: it answers every Post
/// with the outside's own id, as a dialed connection to another Nexus
/// would.
struct Foreign;

impl Translating<emission::Input> for Foreign {
    type Outcome = emission::Output;

    fn translate(&self, _sent: &emission::Input) -> Translated<emission::Output> {
        Translated::Observed(emission::Output::Posting(Posting_Data::Posted(NoteId(-7))))
    }
}

/// 9. An outcome is matched by the emission it returns with, not by
/// anything in it: every note lands Posted though no outcome names its id.
#[tokio::test]
async fn an_outcome_is_matched_by_its_emission() {
    let probe = Probe::new();
    let (handle, life) = Organism::start(
        probe.seed(64, 4),
        Translators { emission: Foreign },
        probe.probes(),
    );
    for text in ["first", "second", "third"] {
        Probe::say(&handle, text).await;
    }
    for note_id in 0..3 {
        assert_eq!(Probe::landed(&handle, note_id).await, State::Posted);
    }
    assert_eq!(life.stop().await, Death::Stopped);
}

/// 10. The note ids exhausted, its next id at the largest Integer: the
/// `say` body dies, the same in every build, and the organism dies Failed;
/// no note is kept and nothing is sent.
#[tokio::test]
async fn exhausted_note_ids_die_failed() {
    let probe = Probe::new();
    let mut seed = probe.seed(64, 4);
    seed.memory.notes.note_id = NoteId(i64::MAX);
    let (handle, mut life) = Organism::start(seed, Rehearsing::translators(), probe.probes());
    assert_eq!(
        handle.ask(Input::Say(Probe::text("one too many"))).await,
        Err(note::organism::Dead)
    );
    life.dead().await;
    assert_eq!(life.stop().await, Death::Failed);
    assert_eq!(probe.record.count(Probe::event(Step::Carrying)), 0);
}
