//! Written by hand: the bodies of the note organism, and nothing else. The
//! queue of notes is kept in the memory, with one Post in flight at a time.

use organic_runtime::{Unobserved, Unsent};

use crate::emission::{Input as Emission, Post_Data, Posting_Data};
use crate::matrix::{Memory, Notes};
use crate::organism::{Emitter, Receptive};
use crate::signal::{Note, NoteId, Output, State, Text};

impl Receptive for Memory {
    /// The ids exhausted, no Integer follows the next: the body dies, a
    /// deliberate death the same in every build, and the organism dies
    /// Failed. No id is given out twice.
    async fn say(&mut self, emitter: &Emitter, text: Text) -> Output {
        let note_id = NoteId(self.notes.note_id.0);
        let Some(next) = note_id.0.checked_add(1) else {
            panic!(
                "the note ids are exhausted: no Integer follows {}",
                note_id.0
            );
        };
        self.notes.note_id.0 = next;
        self.notes.note_vector.push(Note {
            note_id: note_id.clone(),
            text,
            state: State::Waiting,
        });
        self.notes.fly_next(emitter);
        Output::Said(note_id)
    }

    async fn show(&mut self, _emitter: &Emitter, note_id: NoteId) -> Output {
        match self.notes.find(&note_id) {
            Some(note) => Output::Shown(note.clone()),
            None => Output::Unknown(note_id),
        }
    }

    async fn emission_posting(&mut self, emitter: &Emitter, post: Emission, posting: Posting_Data) {
        let Emission::Post(post) = post;
        let state = match posting {
            Posting_Data::Posted(_) => State::Posted,
            Posting_Data::Refused(_) => State::Refused,
        };
        self.notes.land(&post.note_id, state);
        self.notes.fly_next(emitter);
    }

    async fn emission_unobserved(
        &mut self,
        emitter: &Emitter,
        post: Emission,
        unobserved: Unobserved,
    ) {
        let Emission::Post(post) = post;
        self.notes
            .land(&post.note_id, State::Unobserved(unobserved));
        self.notes.fly_next(emitter);
    }
}

impl Notes {
    fn find(&self, note_id: &NoteId) -> Option<&Note> {
        self.note_vector
            .iter()
            .find(|note| note.note_id == *note_id)
    }

    fn land(&mut self, note_id: &NoteId, state: State) {
        if let Some(note) = self
            .note_vector
            .iter_mut()
            .find(|note| note.note_id == *note_id && note.state == State::Flying)
        {
            note.state = state;
        }
    }

    /// Sends the first Waiting note, if none is Flying. What the end does not
    /// take stays Waiting, so nothing is lost.
    fn fly_next(&mut self, emitter: &Emitter) {
        if self
            .note_vector
            .iter()
            .any(|note| note.state == State::Flying)
        {
            return;
        }
        let Some(note) = self
            .note_vector
            .iter_mut()
            .find(|note| note.state == State::Waiting)
        else {
            return;
        };
        let post = Emission::Post(Post_Data {
            note_id: note.note_id.clone(),
            text: note.text.clone(),
        });
        match emitter.emission.send(post) {
            Ok(()) => note.state = State::Flying,
            Err(Unsent::Saturated(_) | Unsent::Dead(_)) => {}
        }
    }
}
