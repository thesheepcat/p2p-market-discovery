//! Helpers shared by the integration tests in `tests/`.

use std::net::TcpListener;

use discovery_node::maker::model::{Envelope, Signed, envelope};
use discovery_node::maker::sign::{BodyKind, secp256k1_digest};
use discovery_node::{KeyType, MakerOnline, SwapDirection};
use k256::schnorr::signature::hazmat::PrehashSigner;
use prost::Message as _;

pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// What a Python (coincurve) client does: build the MakerOnline, sign SHA-256(domain || body)
/// with BIP340 using its x-only secp256k1 key, wrap it in an Envelope.
pub fn sign_like_python(secret: &[u8; 32], now_ms: u64) -> (Vec<u8>, String) {
    let sk = k256::schnorr::SigningKey::from_slice(secret).unwrap();
    let pubkey = sk.verifying_key().to_bytes().to_vec();
    let online = MakerOnline {
        version: 1,
        key_type: KeyType::Secp256k1Schnorr as i32,
        maker_pubkey: pubkey.clone(),
        created_at_ms: now_ms,
        expires_at_ms: now_ms + 180_000,
        sequence: now_ms,
        directions: vec![SwapDirection::new("KAS", "BTC"), SwapDirection::new("LN", "KAS")],
        swap_endpoint: "swap.example.com".into(),
        ..Default::default()
    };
    let body = online.encode_to_vec();
    let digest = secp256k1_digest(BodyKind::Online, &body);
    let sig: k256::schnorr::Signature = sk.sign_prehash(&digest).unwrap();
    let env = Envelope { kind: Some(envelope::Kind::Online(Signed { body, signature: sig.to_bytes().to_vec() })) };
    (env.encode_to_vec(), hex::encode(pubkey))
}
