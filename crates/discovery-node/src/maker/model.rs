//! Maker announcement types: generated protobuf messages plus the identifiers and stored form the
//! node uses.

use std::fmt;

pub use crate::proto::{Envelope, Feature, KeyType, MakerOffline, MakerOnline, Signed, SwapDirection, TrustProof, envelope};

/// The single GossipSub topic every maker announcement travels on.
pub const TOPIC: &str = "makers-online/v1";

/// Envelope size limit: the fixed fields, directions, contacts and features fit in about 2 KiB;
/// the rest leaves room for [`MAX_TRUST_PROOFS`] proofs of [`MAX_TRUST_PROOF_DATA`] bytes each.
pub const MAX_ENVELOPE_BYTES: usize = 8192;

/// Swap directions per announcement.
pub const MAX_DIRECTIONS: usize = 16;
/// Maximum number of `contact` multiaddrs.
pub const MAX_CONTACTS: usize = 4;
/// Maximum number of `features` entries.
pub const MAX_FEATURES: usize = 8;
pub const MAX_FEATURE_KEY_LEN: usize = 32;
pub const MAX_FEATURE_VALUE_LEN: usize = 128;
/// Maximum number of `trust_proofs` entries.
pub const MAX_TRUST_PROOFS: usize = 4;
pub const MAX_TRUST_SCHEME_LEN: usize = 32;
pub const MAX_TRUST_PROOF_DATA: usize = 1024;

/// Checks an asset code: 2-10 upper-case ASCII letters or digits (`KAS`, `BTC`, `LN`, `USDT0`).
pub fn validate_asset(code: &str) -> bool {
    (2..=10).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

impl SwapDirection {
    pub fn new(from_asset: &str, to_asset: &str) -> Self {
        Self { from_asset: from_asset.to_string(), to_asset: to_asset.to_string() }
    }
}

impl fmt::Display for SwapDirection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}->{}", self.from_asset, self.to_asset)
    }
}

/// A maker identity: signature scheme plus 32-byte public key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MakerId {
    pub key_type: KeyType,
    pub pubkey: [u8; 32],
}

impl MakerId {
    /// Lower-case hex of the public key.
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

/// An accepted `MakerOnline` as held in the local list of online makers.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredMaker {
    pub maker: MakerId,
    pub online: MakerOnline,
    /// The signed envelope exactly as received; can be re-verified or forwarded by the client.
    pub envelope: Vec<u8>,
    pub received_at_ms: u64,
}

impl StoredMaker {
    /// Whether the maker serves `from -> to` (taker's side).
    pub fn serves(&self, from_asset: &str, to_asset: &str) -> bool {
        self.online.directions.iter().any(|d| d.from_asset == from_asset && d.to_asset == to_asset)
    }

    /// Whether the maker matches an optional direction filter: an empty `from_asset` or `to_asset`
    /// matches any asset.
    pub fn matches(&self, from_asset: &str, to_asset: &str) -> bool {
        directions_match(&self.online.directions, from_asset, to_asset)
    }
}

/// Whether any of `directions` matches an optional direction filter: an empty `from_asset` or
/// `to_asset` matches any asset.
pub fn directions_match(directions: &[SwapDirection], from_asset: &str, to_asset: &str) -> bool {
    directions
        .iter()
        .any(|d| (from_asset.is_empty() || d.from_asset == from_asset) && (to_asset.is_empty() || d.to_asset == to_asset))
}

/// A validated `MakerOffline`.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredOffline {
    pub maker: MakerId,
    pub offline: MakerOffline,
}

/// A message that passed validation.
#[derive(Debug, Clone, PartialEq)]
pub enum ValidMessage {
    Online(StoredMaker),
    Offline(StoredOffline),
}

impl ValidMessage {
    pub fn maker(&self) -> &MakerId {
        match self {
            ValidMessage::Online(m) => &m.maker,
            ValidMessage::Offline(o) => &o.maker,
        }
    }

    pub fn sequence(&self) -> u64 {
        match self {
            ValidMessage::Online(m) => m.online.sequence,
            ValidMessage::Offline(o) => o.offline.sequence,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assets() {
        for ok in ["KAS", "BTC", "LN", "USDT0", "ABCDEFGHIJ"] {
            assert!(validate_asset(ok), "{ok}");
        }
        for bad in ["", "K", "kas", "KA S", "KAS-BTC", "ABCDEFGHIJK", "BTC⚡"] {
            assert!(!validate_asset(bad), "{bad}");
        }
    }

    #[test]
    fn direction_filters() {
        let m = StoredMaker {
            maker: MakerId { key_type: KeyType::Ed25519, pubkey: [1; 32] },
            online: MakerOnline {
                directions: vec![SwapDirection::new("KAS", "BTC"), SwapDirection::new("LN", "KAS")],
                ..Default::default()
            },
            envelope: vec![],
            received_at_ms: 0,
        };
        assert!(m.serves("KAS", "BTC"));
        assert!(!m.serves("BTC", "KAS"));
        assert!(m.matches("", ""));
        assert!(m.matches("LN", ""));
        assert!(m.matches("", "BTC"));
        assert!(!m.matches("BTC", ""));
        assert_eq!(SwapDirection::new("KAS", "LN").to_string(), "KAS->LN");
    }
}
