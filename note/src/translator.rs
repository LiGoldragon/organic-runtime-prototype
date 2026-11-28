//! Written by hand: the emit of each emission, the translator's part. In
//! this prototype it stands in for the translator program and the call it
//! makes: it posts nowhere, and it reads its rehearsal from the first word
//! of the text, as a translator reads words. `slow <milliseconds>` posts
//! after that long; `refuse` is refused; `lose` never comes back (the emit
//! panics, the outcome is lost); anything else is posted at once.

use organic_runtime::Emittable;

use crate::emission::{Post_Data, Posting_Data};

impl Emittable for Post_Data {
    type Outcome = Posting_Data;

    fn emit(&self) -> Posting_Data {
        let mut words = self.text.0.split_whitespace();
        match words.next() {
            Some("slow") => {
                let milliseconds = words.next().and_then(|word| word.parse().ok()).unwrap_or(0);
                std::thread::sleep(std::time::Duration::from_millis(milliseconds));
                Posting_Data::Posted(self.note_id.clone())
            }
            Some("refuse") => Posting_Data::Refused(self.note_id.clone()),
            Some("lose") => panic!("the stand-in translator loses the outcome, as asked"),
            _ => Posting_Data::Posted(self.note_id.clone()),
        }
    }
}
