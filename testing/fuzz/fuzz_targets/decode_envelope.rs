//! Envelope, MakerOnline and MakerOffline decoding must never panic on arbitrary bytes.
#![no_main]

use libfuzzer_sys::fuzz_target;
use discovery_node::maker::model::{Envelope, MakerOffline, MakerOnline, envelope};
use prost::Message;

fuzz_target!(|data: &[u8]| {
    let _ = MakerOnline::decode(data);
    let _ = MakerOffline::decode(data);
    if let Ok(env) = Envelope::decode(data) {
        match env.kind {
            Some(envelope::Kind::Online(s)) => {
                let _ = MakerOnline::decode(s.body.as_slice());
            }
            Some(envelope::Kind::Offline(s)) => {
                let _ = MakerOffline::decode(s.body.as_slice());
            }
            None => {}
        }
    }
});
