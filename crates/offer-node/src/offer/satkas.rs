//! Conversion between `MakerBook` and the satkas maker payload (the `payload` of a satkas
//! `server_ping` message), so satkas makers and takers keep their current data model.
//!
//! ```text
//! {
//!   "swap_endpoint": "<56>.onion",          // MakerBook.swap_endpoint
//!   "onion": "<56>.onion",                  // same, when it is an onion name
//!   "ts": 1765540000.123,                   // MakerBook.created_at_ms / 1000
//!   "features": {"k": "v"},                 // MakerBook.features
//!   "sat2kas": [{"price": 101, "min_amount": 10, "max_amount": 500}, ...],
//!   "kas2sat": [...], "btc2kas": [...], "kas2btc": [...]
//! }
//! ```

use serde_json::{Map, Value, json};
use thiserror::Error;

use super::model::{Feature, MakerBook, PriceLevel, SideBook};

/// The swap types satkas uses today, in its canonical order.
pub const SATKAS_SWAP_TYPES: [&str; 4] = ["sat2kas", "kas2sat", "btc2kas", "kas2btc"];

/// The market satkas books are published on.
pub const SATKAS_MARKET: &str = "KAS-BTC";

/// Renders a book as a satkas payload.
pub fn to_payload(book: &MakerBook) -> Value {
    let mut out = Map::new();
    out.insert("swap_endpoint".into(), Value::String(book.swap_endpoint.clone()));
    let host = book.swap_endpoint.trim_start_matches("http://").split(['/', ':']).next().unwrap_or_default();
    if host.ends_with(".onion") {
        out.insert("onion".into(), Value::String(book.swap_endpoint.clone()));
    }
    out.insert("ts".into(), json!(book.created_at_ms as f64 / 1000.0));
    out.insert("expires_at".into(), json!(book.expires_at_ms as f64 / 1000.0));
    let features: Map<String, Value> = book.features.iter().map(|f| (f.key.clone(), Value::String(f.value.clone()))).collect();
    out.insert("features".into(), Value::Object(features));
    for side in &book.sides {
        let levels: Vec<Value> = side
            .levels
            .iter()
            .map(|l| json!({"price": l.price, "min_amount": l.min_amount, "max_amount": l.max_amount}))
            .collect();
        out.insert(side.swap_type.clone(), Value::Array(levels));
    }
    Value::Object(out)
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SatkasPayloadError {
    #[error("payload is not a JSON object")]
    NotAnObject,
    #[error("side `{0}` is not a list of levels")]
    BadSide(String),
    #[error("level in side `{0}` has a missing or non-integer field")]
    BadLevel(String),
}

/// Builds an unsigned `MakerBook` from a satkas payload. Sides are taken from
/// [`SATKAS_SWAP_TYPES`]; `ts` is ignored in favour of `created_at_ms`.
pub fn from_payload(
    payload: &Value,
    market: &str,
    created_at_ms: u64,
    ttl_ms: u64,
    sequence: u64,
) -> Result<MakerBook, SatkasPayloadError> {
    let obj = payload.as_object().ok_or(SatkasPayloadError::NotAnObject)?;
    let mut sides = Vec::new();
    for swap_type in SATKAS_SWAP_TYPES {
        let Some(raw) = obj.get(swap_type) else { continue };
        let list = raw.as_array().ok_or_else(|| SatkasPayloadError::BadSide(swap_type.into()))?;
        let mut levels = Vec::with_capacity(list.len());
        for level in list {
            let field = |name: &str| {
                level.get(name).and_then(Value::as_u64).ok_or_else(|| SatkasPayloadError::BadLevel(swap_type.into()))
            };
            levels.push(PriceLevel {
                price: field("price")?,
                min_amount: field("min_amount")?,
                max_amount: field("max_amount")?,
            });
        }
        sides.push(SideBook { swap_type: swap_type.to_string(), levels });
    }
    let swap_endpoint = obj
        .get("swap_endpoint")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| obj.get("onion").and_then(Value::as_str))
        .unwrap_or_default()
        .to_string();
    let features = obj
        .get("features")
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| Feature { key: k.clone(), value: v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string()) })
                .collect()
        })
        .unwrap_or_default();
    Ok(MakerBook {
        version: 1,
        market: market.to_string(),
        created_at_ms,
        expires_at_ms: created_at_ms + ttl_ms,
        sequence,
        sides,
        swap_endpoint,
        features,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_satkas_payload() {
        let payload = json!({
            "p2p_endpoint": "ignored.onion:48888",
            "swap_endpoint": "swap.example.com",
            "ts": 1.0,
            "features": {"rbf": "1"},
            "sat2kas": [{"price": 101, "min_amount": 10, "max_amount": 500}],
            "kas2btc": [{"price": 99, "min_amount": 1, "max_amount": 2}, {"price": 98, "min_amount": 1, "max_amount": 9}],
        });
        let book = from_payload(&payload, SATKAS_MARKET, 5_000, 180_000, 7).unwrap();
        assert_eq!(book.sides.len(), 2);
        assert_eq!(book.sides[1].levels[1].price, 98);
        assert_eq!(book.expires_at_ms, 185_000);
        let back = to_payload(&book);
        assert_eq!(back["sat2kas"], payload["sat2kas"]);
        assert_eq!(back["kas2btc"], payload["kas2btc"]);
        assert_eq!(back["swap_endpoint"], "swap.example.com");
        assert_eq!(back["features"]["rbf"], "1");
        assert_eq!(back["ts"], 5.0);
        assert!(back.get("onion").is_none());
    }

    #[test]
    fn rejects_bad_levels() {
        let bad = json!({"sat2kas": [{"price": "x", "min_amount": 1, "max_amount": 2}]});
        assert_eq!(from_payload(&bad, "KAS-BTC", 0, 1, 1), Err(SatkasPayloadError::BadLevel("sat2kas".into())));
        assert_eq!(from_payload(&json!([]), "KAS-BTC", 0, 1, 1), Err(SatkasPayloadError::NotAnObject));
    }
}
