//! The full validation pipeline must never panic, and an accepted message must always apply to
//! the list of online makers without panicking, whatever the input.
#![no_main]

use std::sync::{Arc, LazyLock, Mutex};

use libfuzzer_sys::fuzz_target;
use discovery_node::config::MakersConfig;
use discovery_node::maker::store::MakerStore;
use discovery_node::maker::validate::{Validator, ValidatorConfig};
use discovery_node::{NetworkMode, NoSpamGuard};

const NOW: u64 = 1_800_000_000_000;

static STATE: LazyLock<Mutex<(Validator, MakerStore)>> = LazyLock::new(|| {
    let cfg = ValidatorConfig::from_makers(NetworkMode::Clearnet, &MakersConfig::default());
    Mutex::new((Validator::new(cfg, Arc::new(NoSpamGuard)), MakerStore::new(1000, 180_000)))
});

fuzz_target!(|data: &[u8]| {
    let mut guard = STATE.lock().unwrap();
    let (validator, store) = &mut *guard;
    if let Ok(valid) = validator.validate(data, store, NOW) {
        store.apply(valid, NOW);
    }
    store.expire(NOW + (data.len() as u64) * 1000);
});
