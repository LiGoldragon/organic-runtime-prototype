# The organic runtime, by hand

A prototype outside production: the Rust an organism file would generate,
written by hand while ethos-zero has no Organism root. Tokio only: a task
and a bounded mpsc queue for each organism.

| crate | is |
|---|---|
| `organic-runtime` | what every organism shares: `Bound`, `Refusal`, `Death`, `Body`; the emitter's `End`, `Unsent` and `Carrier`, with `Emittable`, `Deliverable`, `Unobserved` and `Rejection` standing in for the translator and nexus libraries; the `trace` probe |
| `lock` | the lock organism |
| `flow` | the flow organism, which holds the lock organism as its organ |
| `note` | the note organism, the Communication Nexus in small: an emitter with one end, toward a stand-in translator (`src/translator.rs`) |
| `fault` | a test fixture: an organism holding the lock organism, whose `fail` body panics |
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

```sh
cargo test -p organism-tests -- --nocapture
```

Commit 1b95581 is the design as written; the commit after it takes the
three changes ruled by { Psyche organism Fable }: a biased select, every
body caught by `Body`, the trait of the bodies stating `Send`; then the
checked `Bound` and the namespaces one per file.
