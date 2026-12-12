//! Offer types: generated protobuf messages plus the identifiers and stored form the node uses.

use std::fmt;

use thiserror::Error;

pub use crate::proto::{Cancel, Envelope, Feature, KeyType, MakerBook, PriceLevel, SideBook, Signed, envelope};

/// Prefix of every market topic.
pub const TOPIC_PREFIX: &str = "offers/v1/";

/// Envelope size limit. Larger than the spec's 2048 bytes because one message carries a whole
/// maker ladder (several sides and levels) instead of a single offer; see DECISIONS.md.
pub const MAX_ENVELOPE_BYTES: usize = 4096;

/// Maximum number of `contact` multiaddrs in a book.
pub const MAX_CONTACTS: usize = 4;
/// Maximum number of `features` entries in a book.
pub const MAX_FEATURES: usize = 8;
pub const MAX_FEATURE_KEY_LEN: usize = 32;
pub const MAX_FEATURE_VALUE_LEN: usize = 128;
pub const MAX_SWAP_TYPE_LEN: usize = 16;

#[derive(Debug, Error, PartialEq, Eq)]
#[error("`{market}`: {reason}")]
pub struct MarketError {
    pub market: String,
    pub reason: &'static str,
}

/// Checks a market code: `<BASE>-<QUOTE>`, each 2–16 upper-case ASCII letters or digits.
pub fn validate_market(market: &str) -> Result<(), MarketError> {
    let err = |reason| Err(MarketError { market: market.to_string(), reason });
    let Some((base, quote)) = market.split_once('-') else {
        return err("expected <BASE>-<QUOTE>");
    };
    for code in [base, quote] {
        if !(2..=16).contains(&code.len()) {
            return err("each code must be 2-16 characters");
        }
        if !code.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()) {
            return err("codes must be upper-case ASCII letters or digits");
        }
    }
    Ok(())
}

/// Topic name of a market, e.g. `offers/v1/KAS-BTC`.
pub fn topic_for_market(market: &str) -> String {
    format!("{TOPIC_PREFIX}{market}")
}

/// Market of a topic name, if it is a well-formed offer topic.
pub fn market_of_topic(topic: &str) -> Option<&str> {
    let market = topic.strip_prefix(TOPIC_PREFIX)?;
    validate_market(market).ok().map(|_| market)
}

/// Checks a swap type name (satkas side): 1–16 lower-case ASCII letters, digits or `_`.
pub fn validate_swap_type(swap_type: &str) -> bool {
    !swap_type.is_empty()
        && swap_type.len() <= MAX_SWAP_TYPE_LEN
        && swap_type.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// A maker identity: signature scheme plus 32-byte public key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MakerId {
    pub key_type: KeyType,
    pub pubkey: [u8; 32],
}

impl MakerId {
    /// Lower-case hex of the public key (the satkas `pubkey` field).
    pub fn pubkey_hex(&self) -> String {
        hex::encode(self.pubkey)
    }
}

impl fmt::Display for MakerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let t = match self.key_type {
            KeyType::Ed25519 => "ed25519",
            KeyType::Secp256k1Schnorr => "secp256k1",
            KeyType::Unspecified => "unspecified",
        };
        write!(f, "{t}:{}", self.pubkey_hex())
    }
}

/// Key of one entry of the offer book: a maker's book for one market.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BookKey {
    pub maker: MakerId,
    pub market: String,
}

impl fmt::Display for BookKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.maker, self.market)
    }
}

/// An accepted maker book as stored in the offer book.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredBook {
    pub key: BookKey,
    pub book: MakerBook,
    /// The signed envelope exactly as received; can be re-verified or forwarded by the client.
    pub envelope: Vec<u8>,
    pub received_at_ms: u64,
}

impl StoredBook {
    /// The levels of one swap type, if the maker quotes it.
    pub fn side(&self, swap_type: &str) -> Option<&SideBook> {
        self.book.sides.iter().find(|s| s.swap_type == swap_type)
    }

    /// Renders the book as the satkas `server_ping` payload, so a satkas taker can feed it to
    /// `Orderbook.replace_maker(pubkey, swap_endpoint, payload)` unchanged.
    pub fn to_satkas_payload(&self) -> serde_json::Value {
        crate::offer::satkas::to_payload(&self.book)
    }
}

/// A validated cancellation.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredCancel {
    pub key: BookKey,
    pub cancel: Cancel,
}

/// A message that passed validation.
#[derive(Debug, Clone, PartialEq)]
pub enum ValidMessage {
    Book(StoredBook),
    Cancel(StoredCancel),
}

impl ValidMessage {
    pub fn key(&self) -> &BookKey {
        match self {
            ValidMessage::Book(b) => &b.key,
            ValidMessage::Cancel(c) => &c.key,
        }
    }

    pub fn sequence(&self) -> u64 {
        match self {
            ValidMessage::Book(b) => b.book.sequence,
            ValidMessage::Cancel(c) => c.cancel.sequence,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markets() {
        for ok in ["KAS-BTC", "APPLE-USD", "KAS-BTCLN", "AB-CD", "USDT0-X1"] {
            assert!(validate_market(ok).is_ok(), "{ok}");
        }
        for bad in ["KASBTC", "kas-btc", "K-BTC", "KAS-", "KAS-BTC-X", "AAAAAAAAAAAAAAAAA-BTC", "KA S-BTC"] {
            assert!(validate_market(bad).is_err(), "{bad}");
        }
        assert_eq!(topic_for_market("KAS-BTC"), "offers/v1/KAS-BTC");
        assert_eq!(market_of_topic("offers/v1/KAS-BTC"), Some("KAS-BTC"));
        assert_eq!(market_of_topic("offers/v2/KAS-BTC"), None);
    }

    #[test]
    fn swap_types() {
        for ok in ["sat2kas", "kas2btc", "buy", "x_1"] {
            assert!(validate_swap_type(ok));
        }
        for bad in ["", "SAT2KAS", "sat-kas", "a_very_long_swap_type"] {
            assert!(!validate_swap_type(bad));
        }
    }
}
