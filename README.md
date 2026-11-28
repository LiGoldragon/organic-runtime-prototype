# The organic runtime, by hand

A prototype outside production: the Rust an organism file would generate,
written by hand while ethos-zero has no Organism root. Tokio only: a task
and a bounded mpsc queue for each organism.

| crate | is |
|---|---|
| `organic-runtime` | what every organism shares: `Bound`, `Refusal`, `Death`, `Body`; the emitter's `End`, `Unsent` and `Carrier`, with `Translating`, `Translated`, `Deliverable`, `Unobserved` and `Rejection` standing in for the translator and nexus libraries; the `trace` probe; the `datom` feature, which gives `Rejection` its datom form; the `introspective` build (`Observer`, `Gauge`, `Watch`, `Share`, `Observation`) |
| `lock` | the lock organism |
| `flow` | the flow organism, which holds the lock organism as its organ |
| `note` | the note organism, the Communication Nexus in small: an emitter with one end, whose translator is given at start (`Translators`) |
| `fault` | a test fixture: an organism holding the lock organism, whose `fail` body panics, whose `crowd` body asks its organ many times at once, and whose `stall` body keeps it from taking a signal out |
| `organism-tests` | the tests, in `tests/tests/` |

In each organism `src/lib.rs` is what would be generated, one module for
each file (`signal`, `matrix`, `organism`), and `src/bodies.rs` is the
hand-written part: `impl Receptive for Memory`, and nothing else.

An organism is a crate, and an organ is a dependency of its holder's crate:
the lock crate names no holder, so no type of it can, and a ring of
organisms is a ring of crates, which Cargo refuses.

The `trace` feature, enabled only by the tests, records each step of
receiving, answering and dying, so the tests can read an order. An ordinary
build holds none of it.

## What is given at start

The `Seed` is data, read from a datom: the memory, the bound, the seeds of
the organs, and under `introspective` the `Watch`. What is live is given at
start beside it: the translators of the ends (`Translators`, for an
organism with an emitter) and `Probes`, the trace it records into (feature
`trace`) and the observer it reports to (feature `introspective`). A
holder gives each organ a trace and an observer within its own (see
below, `Organ`). In an ordinary build
`Probes` holds nothing. For the flow organism:

```rust
pub struct Probes {
    #[cfg(feature = "trace")]
    pub trace: Trace<Organ>,
    #[cfg(feature = "introspective")]
    pub observer: Arc<Observer<Organ>>,
}

pub fn start(seed: Seed, probes: Probes) -> (Handle, Life)
```

and for the note organism
`start(seed: Seed, translators: Translators<Emission>, probes: Probes)`.

```sh
cargo test -p organism-tests -- --nocapture
cargo test -p organism-tests --features introspective -- --nocapture
```

## The emitter and its translators

A body sends an emission into an end of the `Emitter`, the generated
struct of ends it is handed; the send never waits, and what the end does
not take is given back as `Unsent`. Behind each end a `Carrier` holds the
translator of that end, carries one emission at a time through it on a
blocking thread, and delivers what came of it into the receptor, always
with the emission: its outcome, or `Unobserved`.

The trait is on the thing held, not on the emission. The emission stays
plain data; the translator takes it as input, and yields what came of it:

```rust
pub enum Translated<Outcome> {
    Observed(Outcome),
    Rejected(Rejection),
    Unanswered,
}

pub trait Translating<Sent> {
    type Outcome;
    fn translate(&self, sent: &Sent) -> Translated<Self::Outcome>;
}
```

A translator panics for nothing it can foresee: what it refuses before the
call it yields `Rejected`, and an outcome it knows never came back
`Unanswered`. A translation that panics all the same is caught on the
blocking thread, and is `Unanswered`. `Unsubmitted` is the carrier's own,
for an emission no translator took, and no translator yields it.

The emission goes into the blocking thread and comes back out of it beside
what was translated, so it returns in every case, with no copy of it held.
The carrier delivers `Observed` by `observed`, and `Rejected` and
`Unanswered` by `unobserved`, as `Unobserved::Rejected(rejection)` and
`Unobserved::Unanswered`:

```rust
pub trait Deliverable<Sent, Outcome> {
    fn observed(sent: Sent, outcome: Outcome) -> Self;
    fn unobserved(sent: Sent, unobserved: Unobserved) -> Self;
}
```

A body for a return is given back the emission, and matches what returned
by it: the note organism's bodies take the note's id from the returned
`Post`, never from the outcome, so no translator is relied on to copy an id
of ours into it. An end is general, and a translator is one kind behind it:
a dialed Signal connection to another Nexus, whose Output carries no id of
ours, would be another. The blocking thread gives nothing back only where
it never ran, the runtime shutting down; then the carrier ends, the
emission lost with it, and its organism dies `Failed`.

A translator is live, not data, so it is no part of the `Seed`, which is
read from a datom. It is given at start beside the seed, one for each end,
in a generated struct named for the ends as `Emitter` and `Carriers` are.
Whoever starts the organism has already made it, so `start` still cannot
fail. For the note organism, its one end:

```rust
pub struct Translators<Emission> {
    pub emission: Emission,
}

pub fn start<Emission>(seed: Seed, translators: Translators<Emission>) -> (Handle, Life)
where
    Emission: Translating<emission::Input, Outcome = emission::Output> + Send + Sync + 'static,
```

Where the translator stands is open; moving it changes only what
implements `Translating`. In this prototype it is the test's own:
`tests/tests/emitter.rs` gives `Rehearsing`, which reads its rehearsal from
the first word of a note (`slow <milliseconds>`, `refuse`, `reject`,
`garble`, `unanswer`, `lose`), `Recording`, which keeps every Post in its
own store, and `Foreign`, whose every outcome carries an id of the
outside's own; two note organisms in one process, each with its own, see
neither the other's emissions nor its outcomes.

## The introspective build

The `introspective` feature of each organism crate (and of
`organism-tests`, which turns it on in all of them) generates, at every
receptor and every send into it, the code that reports what happens there:
`Saturated`, `Filling`, `Surging`, `Held`, `HeldLong`, an `Observation`
each, sent to one `Observer`. A report never waits: where the receiver, a
plain bounded queue, has no room, the report is dropped and counted.

What is watched is each organism's `Watch`, in its `Seed`, read with the
rest of the startup configuration; the `Observer` it reports to is given at
start in `Probes`:

```datom
{ [ { 1 2 } { 3 4 } ] { { 1 4 } 100 } 500 }
```

Filling at half and at three quarters of the bound; Surging at a quarter of
it more within 100 milliseconds; HeldLong at 500 milliseconds. A level and
the rise are each a `Share`, part then whole, refused where the seed is
read (`ShareRefusal`) if the whole is below one or the part is not between
one and the whole. A time, the surge's and the hold's, is a
`Milliseconds`, refused where the seed is read (`MillisecondsRefusal`) if
it is negative. The `Signals` each stands for are worked out once at
start, by the `Gauge`, from that organism's bound, rounded up; so one
`Watch` serves organisms of any bound. `Filled` stays a count.

The generated part, in each organism's `src/lib.rs` under
`#[cfg(feature = "introspective")]`: the `Gauge` of its receptor, made at
start; the send of `Handle::ask` through the gauge in place of the plain
send; `gauge.taken()` where a signal is taken out; the handle's `Asker`
stamp (`Outside` as started, restamped `Holder` by a holder with
`held_by`, since an organism cannot name its holder). The note organism's carrier delivers into its receptor through
the same gauge. The emitter's `End` is not watched: its send never waits,
and its saturation is already given back to the body as `Unsent`.

`Organ` is generated in each organism, under either `trace` or
`introspective`: itself, or one of its organs by that organ's own `Organ`,
a path downward. The runtime does not know its organisms; it is generic
over the path (`Gauge`, `Asker`, `Wait`, `Observation`, `Observer`,
`Trace`, `Event`), bound only by `Path`. For the flow organism:

```rust
pub enum Organ {
    Flow,
    Lock(lock::organism::Organ),
}
```

A holder hands each organ a trace and an observer within its own
(`trace.within(Organ::Lock)`, `observer.within(Organ::Flow, Organ::Lock)`),
which carry the organ's paths into the holder's, and its `Holder` into
the holder itself: the lock organism held by the flow organism reports
`Held(Wait { asker: Holder, organ: Lock })`, which reaches the receiver as
`Held(Wait { asker: Organ(Flow), organ: Lock(Lock) })`. The tests read
one `Record` in the paths of the organism they start; see
`organic-runtime/src/organ.rs`.

An ordinary build holds none of it: `tests/tests/ordinary.rs`, compiled
only without the feature, glob-imports the runtime beside a module of its
own named `introspective` and names it, which is refused as ambiguous
(E0659) wherever the runtime holds one; it writes out each `Seed` with
exactly its ordinary fields, refused (E0063) where a seed holds a `Watch`;
it writes out each `Probes` with the trace alone, which the tests turn on,
refused (E0063) where it holds an `Observer`, and checks it is the size of
a `Trace`; and it checks that each `Handle` is the size of its sender.

Commit 1b95581 is the design as written; the commit after it takes the
three changes ruled by { Psyche organism Fable }: a biased select, every
body caught by `Body`, the trait of the bodies stating `Send`; then the
checked `Bound` and the namespaces one per file.
