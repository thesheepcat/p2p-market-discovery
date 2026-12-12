//! Helpers shared by the integration tests in `tests/`.

use std::net::TcpListener;

use k256::schnorr::signature::hazmat::PrehashSigner;
use offer_node::offer::model::{Envelope, Signed, envelope};
use offer_node::offer::sign::{BodyKind, secp256k1_digest};
use offer_node::{KeyType, MakerBook, PriceLevel, SideBook};
use prost::Message as _;

pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// What a satkas client will do: build the MakerBook, sign SHA-256(domain || body) with BIP340
/// using its x-only secp256k1 node key, wrap it in an Envelope.
pub fn sign_like_python(secret: &[u8; 32], now_ms: u64) -> (Vec<u8>, String) {
    let sk = k256::schnorr::SigningKey::from_slice(secret).unwrap();
    let pubkey = sk.verifying_key().to_bytes().to_vec();
    let book = MakerBook {
        version: 1,
        key_type: KeyType::Secp256k1Schnorr as i32,
        maker_pubkey: pubkey.clone(),
        market: "KAS-BTC".into(),
        created_at_ms: now_ms,
        expires_at_ms: now_ms + 180_000,
        sequence: now_ms,
        sides: vec![SideBook {
            swap_type: "sat2kas".into(),
            levels: vec![PriceLevel { price: 101, min_amount: 10, max_amount: 500 }],
        }],
        swap_endpoint: "swap.example.com".into(),
        ..Default::default()
    };
    let body = book.encode_to_vec();
    let digest = secp256k1_digest(BodyKind::Book, &body);
    let sig: k256::schnorr::Signature = sk.sign_prehash(&digest).unwrap();
    let env = Envelope { kind: Some(envelope::Kind::Book(Signed { body, signature: sig.to_bytes().to_vec() })) };
    (env.encode_to_vec(), hex::encode(pubkey))
}
