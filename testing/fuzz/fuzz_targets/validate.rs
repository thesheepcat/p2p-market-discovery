//! The full validation pipeline must never panic, and an accepted message must always apply to
//! the book without panicking, whatever the input.
#![no_main]

use std::sync::{Arc, LazyLock, Mutex};

use libfuzzer_sys::fuzz_target;
use offer_node::config::OffersConfig;
use offer_node::offer::book::OfferBook;
use offer_node::offer::validate::{Validator, ValidatorConfig};
use offer_node::{NetworkMode, NoSpamGuard};

const NOW: u64 = 1_800_000_000_000;

static STATE: LazyLock<Mutex<(Validator, OfferBook)>> = LazyLock::new(|| {
    let cfg = ValidatorConfig::from_offers(NetworkMode::Clearnet, &OffersConfig::default());
    Mutex::new((Validator::new(cfg, Arc::new(NoSpamGuard)), OfferBook::new(1000, 180_000)))
});

fuzz_target!(|data: &[u8]| {
    let mut guard = STATE.lock().unwrap();
    let (validator, book) = &mut *guard;
    for market in ["KAS-BTC", "APPLE-USD"] {
        if let Ok(valid) = validator.validate(market, data, book, NOW) {
            book.apply(valid, NOW);
        }
    }
    book.expire(NOW + (data.len() as u64) * 1000);
});
