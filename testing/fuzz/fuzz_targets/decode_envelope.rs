//! Envelope, MakerBook and Cancel decoding must never panic on arbitrary bytes.
#![no_main]

use libfuzzer_sys::fuzz_target;
use offer_node::offer::model::{Cancel, Envelope, MakerBook, envelope};
use offer_node::offer::validate::peek_market;
use prost::Message;

fuzz_target!(|data: &[u8]| {
    let _ = peek_market(data);
    let _ = MakerBook::decode(data);
    let _ = Cancel::decode(data);
    if let Ok(env) = Envelope::decode(data) {
        match env.kind {
            Some(envelope::Kind::Book(s)) => {
                let _ = MakerBook::decode(s.body.as_slice());
            }
            Some(envelope::Kind::Cancel(s)) => {
                let _ = Cancel::decode(s.body.as_slice());
            }
            None => {}
        }
    }
});
