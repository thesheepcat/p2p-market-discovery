//! Maker signatures over domain-separated envelope bodies.
//!
//! - `ED25519`: Ed25519 signature (verified with `verify_strict`) over `domain || body`.
//! - `SECP256K1_SCHNORR`: BIP340 Schnorr signature over `SHA-256(domain || body)`. A satkas client
//!   produces it with coincurve: `PrivateKey(sk).sign_schnorr(sha256(domain + body).digest())`.

use ed25519_dalek::Signer as _;
use k256::schnorr::signature::Verifier as _;
use prost::Message as _;
use sha2::{Digest, Sha256};
use thiserror::Error;

use super::model::{Envelope, KeyType, MakerId, MakerOffline, MakerOnline, Signed, envelope};

/// Domain prefix of a signed `MakerOnline` body.
pub const ONLINE_DOMAIN: &[u8] = b"makers-online/v1/online\0";
/// Domain prefix of a signed `MakerOffline` body.
pub const OFFLINE_DOMAIN: &[u8] = b"makers-online/v1/offline\0";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SignatureError {
    #[error("unsupported key type")]
    UnsupportedKeyType,
    #[error("malformed public key")]
    BadPublicKey,
    #[error("malformed signature")]
    BadSignature,
    #[error("signature does not verify")]
    Invalid,
}

/// Which kind of body is signed; selects the domain prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyKind {
    Online,
    Offline,
}

impl BodyKind {
    pub fn domain(self) -> &'static [u8] {
        match self {
            BodyKind::Online => ONLINE_DOMAIN,
            BodyKind::Offline => OFFLINE_DOMAIN,
        }
    }
}

fn signed_message(kind: BodyKind, body: &[u8]) -> Vec<u8> {
    let domain = kind.domain();
    let mut msg = Vec::with_capacity(domain.len() + body.len());
    msg.extend_from_slice(domain);
    msg.extend_from_slice(body);
    msg
}

/// The 32-byte digest a secp256k1 maker signs with BIP340: `SHA-256(domain || body)`.
pub fn secp256k1_digest(kind: BodyKind, body: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(kind.domain());
    h.update(body);
    h.finalize().into()
}

/// Verifies `signature` by `maker` over `body`.
pub fn verify(maker: &MakerId, kind: BodyKind, body: &[u8], signature: &[u8]) -> Result<(), SignatureError> {
    match maker.key_type {
        KeyType::Ed25519 => {
            let key = ed25519_dalek::VerifyingKey::from_bytes(&maker.pubkey).map_err(|_| SignatureError::BadPublicKey)?;
            let sig_bytes: [u8; 64] = signature.try_into().map_err(|_| SignatureError::BadSignature)?;
            let sig = ed25519_dalek::Signature::from_bytes(&sig_bytes);
            key.verify_strict(&signed_message(kind, body), &sig).map_err(|_| SignatureError::Invalid)
        }
        KeyType::Secp256k1Schnorr => {
            let key = k256::schnorr::VerifyingKey::from_slice(&maker.pubkey).map_err(|_| SignatureError::BadPublicKey)?;
            let sig = k256::schnorr::Signature::from_slice(signature).map_err(|_| SignatureError::BadSignature)?;
            // `Verifier::verify` hashes the message with SHA-256, then checks BIP340.
            key.verify(&signed_message(kind, body), &sig).map_err(|_| SignatureError::Invalid)
        }
        KeyType::Unspecified => Err(SignatureError::UnsupportedKeyType),
    }
}

/// A maker signing key. Supplied by the client and never stored by the node.
pub enum MakerSigningKey {
    Ed25519(ed25519_dalek::SigningKey),
    Secp256k1(k256::schnorr::SigningKey),
}

impl MakerSigningKey {
    /// Ed25519 key from 32 secret bytes.
    pub fn ed25519_from_bytes(secret: &[u8; 32]) -> Self {
        Self::Ed25519(ed25519_dalek::SigningKey::from_bytes(secret))
    }

    /// secp256k1 Schnorr key from 32 secret bytes (e.g. the satkas node key).
    pub fn secp256k1_from_bytes(secret: &[u8; 32]) -> Result<Self, SignatureError> {
        k256::schnorr::SigningKey::from_slice(secret).map(Self::Secp256k1).map_err(|_| SignatureError::BadPublicKey)
    }

    /// A fresh random key of the given type (tests and tools).
    pub fn generate(key_type: KeyType) -> Self {
        loop {
            let secret: [u8; 32] = rand::random();
            match key_type {
                KeyType::Secp256k1Schnorr => {
                    if let Ok(k) = Self::secp256k1_from_bytes(&secret) {
                        return k;
                    }
                }
                _ => return Self::ed25519_from_bytes(&secret),
            }
        }
    }

    pub fn maker_id(&self) -> MakerId {
        match self {
            MakerSigningKey::Ed25519(k) => MakerId { key_type: KeyType::Ed25519, pubkey: k.verifying_key().to_bytes() },
            MakerSigningKey::Secp256k1(k) => {
                let mut pubkey = [0u8; 32];
                pubkey.copy_from_slice(&k.verifying_key().to_bytes());
                MakerId { key_type: KeyType::Secp256k1Schnorr, pubkey }
            }
        }
    }

    /// Signs a body of the given kind.
    pub fn sign(&self, kind: BodyKind, body: &[u8]) -> Vec<u8> {
        let msg = signed_message(kind, body);
        match self {
            MakerSigningKey::Ed25519(k) => k.sign(&msg).to_bytes().to_vec(),
            MakerSigningKey::Secp256k1(k) => k.sign(&msg).to_bytes().to_vec(),
        }
    }

    /// Fills the maker fields of `online` from this key, signs it and returns the encoded envelope.
    pub fn sign_online(&self, mut online: MakerOnline) -> Vec<u8> {
        let id = self.maker_id();
        online.key_type = id.key_type as i32;
        online.maker_pubkey = id.pubkey.to_vec();
        let body = online.encode_to_vec();
        let signature = self.sign(BodyKind::Online, &body);
        Envelope { kind: Some(envelope::Kind::Online(Signed { body, signature })) }.encode_to_vec()
    }

    /// Fills the maker fields of `offline` from this key, signs it and returns the encoded envelope.
    pub fn sign_offline(&self, mut offline: MakerOffline) -> Vec<u8> {
        let id = self.maker_id();
        offline.key_type = id.key_type as i32;
        offline.maker_pubkey = id.pubkey.to_vec();
        let body = offline.encode_to_vec();
        let signature = self.sign(BodyKind::Offline, &body);
        Envelope { kind: Some(envelope::Kind::Offline(Signed { body, signature })) }.encode_to_vec()
    }
}

impl std::fmt::Debug for MakerSigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MakerSigningKey({})", self.maker_id())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_and_verify_both_key_types() {
        for kt in [KeyType::Ed25519, KeyType::Secp256k1Schnorr] {
            let key = MakerSigningKey::generate(kt);
            let id = key.maker_id();
            let sig = key.sign(BodyKind::Online, b"hello");
            assert_eq!(verify(&id, BodyKind::Online, b"hello", &sig), Ok(()));
            // Wrong domain, wrong body, wrong key.
            assert_eq!(verify(&id, BodyKind::Offline, b"hello", &sig), Err(SignatureError::Invalid));
            assert_eq!(verify(&id, BodyKind::Online, b"hellO", &sig), Err(SignatureError::Invalid));
            let other = MakerSigningKey::generate(kt).maker_id();
            assert_eq!(verify(&other, BodyKind::Online, b"hello", &sig), Err(SignatureError::Invalid));
            assert_eq!(verify(&id, BodyKind::Online, b"hello", &sig[..10]), Err(SignatureError::BadSignature));
        }
    }

    /// The secp256k1 path must accept a BIP340 signature made over the explicit SHA-256 digest,
    /// which is how the Python client (coincurve `sign_schnorr`) signs.
    #[test]
    fn secp256k1_matches_prehashed_bip340() {
        use k256::schnorr::signature::hazmat::PrehashSigner;
        let secret: [u8; 32] = [0x42; 32];
        let sk = k256::schnorr::SigningKey::from_slice(&secret).unwrap();
        let body = b"body bytes";
        let digest = secp256k1_digest(BodyKind::Online, body);
        let sig: k256::schnorr::Signature = sk.sign_prehash(&digest).unwrap();
        let id = MakerSigningKey::secp256k1_from_bytes(&secret).unwrap().maker_id();
        assert_eq!(verify(&id, BodyKind::Online, body, &sig.to_bytes()), Ok(()));
    }
}
