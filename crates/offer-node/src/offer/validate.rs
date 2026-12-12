//! The validation pipeline. Checks run cheapest first; the first failure decides the result that
//! is reported to GossipSub (`Reject` penalizes the forwarding peer, `Ignore` does not).

use std::collections::HashSet;
use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use governor::{DefaultKeyedRateLimiter, Quota, RateLimiter};
use libp2p::Multiaddr;
use prost::Message as _;
use thiserror::Error;

use super::book::{FullBookPolicy, OfferBook};
use super::model::*;
use super::sign::{BodyKind, verify};
use super::spam::SpamGuard;
use crate::config::OffersConfig;
use crate::mode::{NetworkMode, address_allowed, peer_id_of, swap_endpoint_allowed};

/// Result reported to GossipSub for a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Accept,
    Reject,
    Ignore,
}

/// Pipeline step that failed. Numbers follow the specification's validation table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Step {
    /// 1: size and decoding.
    Decode,
    /// 2: version, key type, key length.
    Header,
    /// 3: market format and topic match.
    Market,
    /// 4: maker signature.
    Signature,
    /// 5: book fields.
    Fields,
    /// 6: timestamps.
    Time,
    /// 7: sequence.
    Sequence,
    /// 8: per-maker rate limit and live-book quota.
    RateLimit,
    /// 8: the local book is full (not malice).
    Capacity,
    /// 9: optional anti-spam proof.
    AntiSpam,
}

impl Step {
    pub fn number(self) -> u8 {
        match self {
            Step::Decode => 1,
            Step::Header => 2,
            Step::Market => 3,
            Step::Signature => 4,
            Step::Fields => 5,
            Step::Time => 6,
            Step::Sequence => 7,
            Step::RateLimit | Step::Capacity => 8,
            Step::AntiSpam => 9,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Step::Decode => "decode",
            Step::Header => "header",
            Step::Market => "market",
            Step::Signature => "signature",
            Step::Fields => "fields",
            Step::Time => "time",
            Step::Sequence => "sequence",
            Step::RateLimit => "rate_limit",
            Step::Capacity => "capacity",
            Step::AntiSpam => "anti_spam",
        }
    }

    /// Clock skew, stale duplicates and a full local book are not malice.
    pub fn outcome(self) -> Outcome {
        match self {
            Step::Time | Step::Sequence | Step::Capacity => Outcome::Ignore,
            _ => Outcome::Reject,
        }
    }
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.number(), self.name())
    }
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
#[error("step {step}: {reason}")]
pub struct ValidationError {
    pub step: Step,
    pub reason: String,
}

impl ValidationError {
    fn new(step: Step, reason: impl Into<String>) -> Self {
        Self { step, reason: reason.into() }
    }

    pub fn outcome(&self) -> Outcome {
        self.step.outcome()
    }
}

fn fail<T>(step: Step, reason: impl Into<String>) -> Result<T, ValidationError> {
    Err(ValidationError::new(step, reason))
}

/// Limits used by the validator.
#[derive(Debug, Clone)]
pub struct ValidatorConfig {
    pub mode: NetworkMode,
    pub max_future_skew_ms: u64,
    pub max_ttl_ms: u64,
    pub max_books_per_maker: usize,
    pub max_sides: usize,
    pub max_levels_per_side: usize,
    pub rate_limit_burst: u32,
    pub rate_limit_period: Duration,
}

impl ValidatorConfig {
    pub fn from_offers(mode: NetworkMode, o: &OffersConfig) -> Self {
        Self {
            mode,
            max_future_skew_ms: o.max_future_skew_secs * 1000,
            max_ttl_ms: o.max_ttl_secs * 1000,
            max_books_per_maker: o.max_books_per_maker,
            max_sides: o.max_sides,
            max_levels_per_side: o.max_levels_per_side,
            rate_limit_burst: o.rate_limit_burst,
            rate_limit_period: Duration::from_secs(o.rate_limit_period_secs),
        }
    }
}

pub struct Validator {
    cfg: ValidatorConfig,
    limiter: DefaultKeyedRateLimiter<BookKey>,
    spam_guard: Arc<dyn SpamGuard>,
}

impl Validator {
    pub fn new(cfg: ValidatorConfig, spam_guard: Arc<dyn SpamGuard>) -> Self {
        let burst = NonZeroU32::new(cfg.rate_limit_burst.max(1)).expect("non-zero");
        let quota = Quota::with_period(cfg.rate_limit_period).expect("non-zero period").allow_burst(burst);
        Self { cfg, limiter: RateLimiter::keyed(quota), spam_guard }
    }

    pub fn config(&self) -> &ValidatorConfig {
        &self.cfg
    }

    /// Drops rate-limiter state of keys that are back to a full bucket, so memory stays bounded.
    pub fn housekeeping(&self) {
        self.limiter.retain_recent();
        self.limiter.shrink_to_fit();
    }

    pub fn rate_limiter_len(&self) -> usize {
        self.limiter.len()
    }

    /// Runs the full pipeline on a message received on (or published to) `market`'s topic.
    /// A message that passes consumes one rate-limit token.
    pub fn validate(&self, market: &str, data: &[u8], book: &OfferBook, now_ms: u64) -> Result<ValidMessage, ValidationError> {
        // Step 1: size and decoding.
        if data.len() > MAX_ENVELOPE_BYTES {
            return fail(Step::Decode, format!("envelope is {} bytes, limit {MAX_ENVELOPE_BYTES}", data.len()));
        }
        let envelope = Envelope::decode(data).map_err(|e| ValidationError::new(Step::Decode, format!("envelope: {e}")))?;
        match envelope.kind {
            Some(envelope::Kind::Book(signed)) => {
                let body = MakerBook::decode(signed.body.as_slice())
                    .map_err(|e| ValidationError::new(Step::Decode, format!("book body: {e}")))?;
                self.validate_book(market, data, signed, body, book, now_ms).map(ValidMessage::Book)
            }
            Some(envelope::Kind::Cancel(signed)) => {
                let body = Cancel::decode(signed.body.as_slice())
                    .map_err(|e| ValidationError::new(Step::Decode, format!("cancel body: {e}")))?;
                self.validate_cancel(market, signed, body, book, now_ms).map(ValidMessage::Cancel)
            }
            None => fail(Step::Decode, "empty envelope"),
        }
    }

    fn validate_book(
        &self,
        market: &str,
        raw: &[u8],
        signed: Signed,
        body: MakerBook,
        book: &OfferBook,
        now_ms: u64,
    ) -> Result<StoredBook, ValidationError> {
        let maker = header(body.version, body.key_type, &body.maker_pubkey)?;
        check_market(&body.market, market)?;
        verify(&maker, BodyKind::Book, &signed.body, &signed.signature)
            .map_err(|e| ValidationError::new(Step::Signature, e.to_string()))?;
        self.check_book_fields(&body)?;
        self.check_time(body.created_at_ms, now_ms)?;
        if body.expires_at_ms <= now_ms {
            return fail(Step::Time, "already expired");
        }
        if body.expires_at_ms > body.created_at_ms.saturating_add(self.cfg.max_ttl_ms) {
            return fail(Step::Time, format!("expires more than {} s after creation", self.cfg.max_ttl_ms / 1000));
        }
        let key = BookKey { maker, market: market.to_string() };
        check_sequence(book, &key, body.sequence)?;
        if !book.contains(&key) {
            if book.live_books_of(&maker) >= self.cfg.max_books_per_maker {
                return fail(Step::RateLimit, format!("maker already has {} live books", self.cfg.max_books_per_maker));
            }
            if !book.admits_new(body.created_at_ms) {
                return fail(
                    Step::Capacity,
                    match book.policy() {
                        FullBookPolicy::NewestFirst => "local offer book is full of newer books",
                        FullBookPolicy::FirstCome => "local offer book is full",
                    },
                );
            }
        }
        self.check_rate(&key)?;
        self.spam_guard.check(&body, &signed.body).map_err(|e| ValidationError::new(Step::AntiSpam, e.to_string()))?;
        Ok(StoredBook { key, book: body, envelope: raw.to_vec(), received_at_ms: now_ms })
    }

    fn validate_cancel(
        &self,
        market: &str,
        signed: Signed,
        body: Cancel,
        book: &OfferBook,
        now_ms: u64,
    ) -> Result<StoredCancel, ValidationError> {
        let maker = header(body.version, body.key_type, &body.maker_pubkey)?;
        check_market(&body.market, market)?;
        verify(&maker, BodyKind::Cancel, &signed.body, &signed.signature)
            .map_err(|e| ValidationError::new(Step::Signature, e.to_string()))?;
        self.check_time(body.created_at_ms, now_ms)?;
        let key = BookKey { maker, market: market.to_string() };
        check_sequence(book, &key, body.sequence)?;
        self.check_rate(&key)?;
        Ok(StoredCancel { key, cancel: body })
    }

    fn check_book_fields(&self, b: &MakerBook) -> Result<(), ValidationError> {
        let f = |reason: String| ValidationError::new(Step::Fields, reason);
        if b.sides.len() > self.cfg.max_sides {
            return Err(f(format!("{} sides, limit {}", b.sides.len(), self.cfg.max_sides)));
        }
        let mut seen_types = HashSet::new();
        for side in &b.sides {
            if !validate_swap_type(&side.swap_type) {
                return Err(f(format!("invalid swap_type `{}`", side.swap_type)));
            }
            if !seen_types.insert(side.swap_type.as_str()) {
                return Err(f(format!("duplicate swap_type `{}`", side.swap_type)));
            }
            if side.levels.len() > self.cfg.max_levels_per_side {
                return Err(f(format!(
                    "{} levels in `{}`, limit {}",
                    side.levels.len(),
                    side.swap_type,
                    self.cfg.max_levels_per_side
                )));
            }
            let mut prices = HashSet::new();
            for l in &side.levels {
                if l.price == 0 || l.max_amount == 0 || l.min_amount > l.max_amount {
                    return Err(f(format!("invalid level in `{}`: price>0, max_amount>0, min<=max required", side.swap_type)));
                }
                if !prices.insert(l.price) {
                    return Err(f(format!("duplicate price {} in `{}`", l.price, side.swap_type)));
                }
            }
        }
        if b.swap_endpoint.is_empty() && b.contact.is_empty() {
            return Err(f("a swap_endpoint or at least one contact address is required".into()));
        }
        if !b.swap_endpoint.is_empty() && !swap_endpoint_allowed(self.cfg.mode, &b.swap_endpoint) {
            return Err(f(format!("swap_endpoint `{}` not allowed in {} mode", b.swap_endpoint, self.cfg.mode)));
        }
        if b.contact.len() > MAX_CONTACTS {
            return Err(f(format!("{} contact addresses, limit {MAX_CONTACTS}", b.contact.len())));
        }
        for c in &b.contact {
            let addr: Multiaddr = c.parse().map_err(|_| f(format!("contact `{c}` is not a multiaddr")))?;
            if peer_id_of(&addr).is_none() || !address_allowed(self.cfg.mode, &addr) {
                return Err(f(format!("contact `{c}` must be an allowed address ending with /p2p/<peer id>")));
            }
        }
        if b.features.len() > MAX_FEATURES {
            return Err(f(format!("{} features, limit {MAX_FEATURES}", b.features.len())));
        }
        for feat in &b.features {
            let key_ok =
                !feat.key.is_empty() && feat.key.len() <= MAX_FEATURE_KEY_LEN && feat.key.bytes().all(|c| c.is_ascii_graphic());
            let value_ok =
                feat.value.len() <= MAX_FEATURE_VALUE_LEN && feat.value.bytes().all(|c| c == b' ' || c.is_ascii_graphic());
            if !key_ok || !value_ok {
                return Err(f(format!("invalid feature `{}`", feat.key)));
            }
        }
        Ok(())
    }

    fn check_time(&self, created_at_ms: u64, now_ms: u64) -> Result<(), ValidationError> {
        if created_at_ms > now_ms.saturating_add(self.cfg.max_future_skew_ms) {
            return fail(Step::Time, format!("created {} ms in the future", created_at_ms - now_ms));
        }
        if created_at_ms.saturating_add(self.cfg.max_ttl_ms) < now_ms {
            return fail(Step::Time, format!("created {} ms ago", now_ms - created_at_ms));
        }
        Ok(())
    }

    fn check_rate(&self, key: &BookKey) -> Result<(), ValidationError> {
        self.limiter.check_key(key).map_err(|_| {
            ValidationError::new(
                Step::RateLimit,
                format!(
                    "more than {} messages per {} s for this maker and market",
                    self.cfg.rate_limit_burst,
                    self.cfg.rate_limit_period.as_secs() * self.cfg.rate_limit_burst as u64
                ),
            )
        })
    }
}

/// Reads the market of an envelope without validating it (used to pick the topic of a local
/// publish; the full pipeline runs afterwards).
pub fn peek_market(data: &[u8]) -> Result<String, ValidationError> {
    if data.len() > MAX_ENVELOPE_BYTES {
        return fail(Step::Decode, format!("envelope is {} bytes, limit {MAX_ENVELOPE_BYTES}", data.len()));
    }
    let envelope = Envelope::decode(data).map_err(|e| ValidationError::new(Step::Decode, format!("envelope: {e}")))?;
    let market = match envelope.kind {
        Some(envelope::Kind::Book(s)) => MakerBook::decode(s.body.as_slice()).map(|b| b.market),
        Some(envelope::Kind::Cancel(s)) => Cancel::decode(s.body.as_slice()).map(|c| c.market),
        None => return fail(Step::Decode, "empty envelope"),
    }
    .map_err(|e| ValidationError::new(Step::Decode, format!("body: {e}")))?;
    validate_market(&market).map_err(|e| ValidationError::new(Step::Market, e.to_string()))?;
    Ok(market)
}

fn header(version: u32, key_type: i32, pubkey: &[u8]) -> Result<MakerId, ValidationError> {
    if version != 1 {
        return fail(Step::Header, format!("unsupported version {version}"));
    }
    let key_type = match KeyType::try_from(key_type) {
        Ok(KeyType::Unspecified) | Err(_) => return fail(Step::Header, format!("unsupported key type {key_type}")),
        Ok(t) => t,
    };
    let pubkey: [u8; 32] = pubkey.try_into().map_err(|_| ValidationError::new(Step::Header, "maker_pubkey must be 32 bytes"))?;
    Ok(MakerId { key_type, pubkey })
}

fn check_market(body_market: &str, topic_market: &str) -> Result<(), ValidationError> {
    validate_market(body_market).map_err(|e| ValidationError::new(Step::Market, e.to_string()))?;
    if body_market != topic_market {
        return fail(Step::Market, format!("market `{body_market}` does not match topic market `{topic_market}`"));
    }
    Ok(())
}

fn check_sequence(book: &OfferBook, key: &BookKey, sequence: u64) -> Result<(), ValidationError> {
    match book.last_sequence(key) {
        Some(last) if sequence <= last => fail(Step::Sequence, format!("sequence {sequence} is not above {last}")),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offer::book::{OfferEvent, RemovalReason};
    use crate::offer::sign::MakerSigningKey;
    use crate::offer::spam::NoSpamGuard;

    const NOW: u64 = 1_800_000_000_000;
    const MARKET: &str = "KAS-BTC";

    fn validator() -> Validator {
        let cfg = ValidatorConfig::from_offers(NetworkMode::Clearnet, &OffersConfig::default());
        Validator::new(cfg, Arc::new(NoSpamGuard))
    }

    fn sample_book() -> MakerBook {
        MakerBook {
            version: 1,
            market: MARKET.into(),
            created_at_ms: NOW,
            expires_at_ms: NOW + 180_000,
            sequence: 1,
            sides: vec![SideBook {
                swap_type: "sat2kas".into(),
                levels: vec![PriceLevel { price: 100, min_amount: 1, max_amount: 10 }],
            }],
            swap_endpoint: "swap.example.com".into(),
            ..Default::default()
        }
    }

    fn check(v: &Validator, b: &OfferBook, env: &[u8]) -> Result<ValidMessage, ValidationError> {
        v.validate(MARKET, env, b, NOW)
    }

    fn step_of(r: Result<ValidMessage, ValidationError>) -> Step {
        r.unwrap_err().step
    }

    #[test]
    fn accepts_valid_book_and_cancel() {
        let v = validator();
        let mut b = OfferBook::new(100, 180_000);
        for kt in [KeyType::Ed25519, KeyType::Secp256k1Schnorr] {
            let key = MakerSigningKey::generate(kt);
            let msg = check(&v, &b, &key.sign_book(sample_book())).unwrap();
            b.apply(msg, NOW);
            let cancel = Cancel { version: 1, market: MARKET.into(), created_at_ms: NOW, sequence: 2, ..Default::default() };
            assert!(matches!(check(&v, &b, &key.sign_cancel(cancel)), Ok(ValidMessage::Cancel(_))));
        }
    }

    #[test]
    fn step1_decode() {
        let v = validator();
        let b = OfferBook::new(100, 180_000);
        assert_eq!(step_of(check(&v, &b, &[0xff; 10])), Step::Decode);
        assert_eq!(step_of(check(&v, &b, &vec![0u8; MAX_ENVELOPE_BYTES + 1])), Step::Decode);
        assert_eq!(step_of(check(&v, &b, &[])), Step::Decode); // empty envelope
        let env = Envelope { kind: Some(envelope::Kind::Book(Signed { body: vec![0xff, 0xff], signature: vec![] })) };
        assert_eq!(step_of(check(&v, &b, &env.encode_to_vec())), Step::Decode);
    }

    #[test]
    fn step2_header() {
        let v = validator();
        let b = OfferBook::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        let mut book = sample_book();
        book.version = 2;
        assert_eq!(step_of(check(&v, &b, &key.sign_book(book))), Step::Header);
        // Manually built envelope with a short key.
        let body = MakerBook { maker_pubkey: vec![1; 31], key_type: 1, ..sample_book() }.encode_to_vec();
        let env = Envelope { kind: Some(envelope::Kind::Book(Signed { body, signature: vec![0; 64] })) };
        assert_eq!(step_of(check(&v, &b, &env.encode_to_vec())), Step::Header);
    }

    #[test]
    fn step3_market() {
        let v = validator();
        let b = OfferBook::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        let env = key.sign_book(sample_book());
        assert_eq!(step_of(v.validate("APPLE-USD", &env, &b, NOW)), Step::Market);
        let mut book = sample_book();
        book.market = "kas-btc".into();
        assert_eq!(step_of(check(&v, &b, &key.sign_book(book))), Step::Market);
    }

    #[test]
    fn step4_signature() {
        let v = validator();
        let b = OfferBook::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Secp256k1Schnorr);
        let env = key.sign_book(sample_book());
        let mut decoded = Envelope::decode(env.as_slice()).unwrap();
        if let Some(envelope::Kind::Book(s)) = &mut decoded.kind {
            s.signature[5] ^= 1;
        }
        assert_eq!(step_of(check(&v, &b, &decoded.encode_to_vec())), Step::Signature);
    }

    #[test]
    fn step5_fields() {
        let v = validator();
        let b = OfferBook::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        type Mutation = Box<dyn Fn(&mut MakerBook)>;
        let mutations: Vec<Mutation> = vec![
            Box::new(|b| b.sides[0].swap_type = "SAT".into()),
            Box::new(|b| {
                let s = b.sides[0].clone();
                b.sides.push(s)
            }),
            Box::new(|b| b.sides[0].levels[0].price = 0),
            Box::new(|b| b.sides[0].levels[0].min_amount = 11),
            Box::new(|b| {
                let l = b.sides[0].levels[0];
                b.sides[0].levels.push(l)
            }),
            Box::new(|b| b.swap_endpoint = String::new()),
            Box::new(|b| b.swap_endpoint = format!("{}.onion", crate::mode::onion3_label_for_pubkey(&[1; 32]))),
            Box::new(|b| b.contact = vec!["/ip4/1.2.3.4/tcp/1".into()]),
            Box::new(|b| b.contact = vec!["not an addr".into()]),
            Box::new(|b| b.features = vec![Feature { key: "".into(), value: "x".into() }]),
            Box::new(|b| b.sides = (0..9).map(|i| SideBook { swap_type: format!("t{i}"), levels: vec![] }).collect()),
        ];
        for (i, m) in mutations.iter().enumerate() {
            let mut book = sample_book();
            m(&mut book);
            assert_eq!(step_of(check(&v, &b, &key.sign_book(book))), Step::Fields, "mutation {i}");
        }
        // An empty book with a contact address only is fine.
        let mut ok = sample_book();
        ok.sides.clear();
        ok.swap_endpoint.clear();
        ok.contact = vec![format!("/ip4/1.2.3.4/tcp/1/p2p/{}", libp2p::PeerId::random())];
        assert!(check(&v, &b, &key.sign_book(ok)).is_ok());
    }

    #[test]
    fn step6_time_is_ignored() {
        let v = validator();
        let b = OfferBook::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        let cases: Vec<(u64, u64)> = vec![
            (NOW + 31_000, NOW + 100_000), // too far in the future
            (NOW - 181_000, NOW + 10_000), // too old
            (NOW - 10_000, NOW),           // expired
            (NOW, NOW + 181_000),          // TTL too long
        ];
        for (created, expires) in cases {
            let mut book = sample_book();
            book.created_at_ms = created;
            book.expires_at_ms = expires;
            let err = check(&v, &b, &key.sign_book(book)).unwrap_err();
            assert_eq!((err.step, err.outcome()), (Step::Time, Outcome::Ignore));
        }
    }

    #[test]
    fn step7_sequence_is_ignored() {
        let v = validator();
        let mut b = OfferBook::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        let mut book = sample_book();
        book.sequence = 5;
        b.apply(check(&v, &b, &key.sign_book(book.clone())).unwrap(), NOW);
        let err = check(&v, &b, &key.sign_book(book)).unwrap_err();
        assert_eq!((err.step, err.outcome()), (Step::Sequence, Outcome::Ignore));
    }

    #[test]
    fn step8_rate_limit_and_quota() {
        let v = validator();
        let mut b = OfferBook::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        for seq in 1..=3 {
            let mut book = sample_book();
            book.sequence = seq;
            b.apply(check(&v, &b, &key.sign_book(book)).unwrap(), NOW);
        }
        let mut book = sample_book();
        book.sequence = 4;
        let err = check(&v, &b, &key.sign_book(book)).unwrap_err();
        assert_eq!((err.step, err.outcome()), (Step::RateLimit, Outcome::Reject));

        // Another maker is unaffected.
        let other = MakerSigningKey::generate(KeyType::Ed25519);
        assert!(check(&v, &b, &other.sign_book(sample_book())).is_ok());

        // Live-book quota per maker across markets.
        let mut cfg = ValidatorConfig::from_offers(NetworkMode::Clearnet, &OffersConfig::default());
        cfg.max_books_per_maker = 1;
        let v = Validator::new(cfg, Arc::new(NoSpamGuard));
        let mut b = OfferBook::new(100, 180_000);
        b.apply(v.validate(MARKET, &key.sign_book(sample_book()), &b, NOW).unwrap(), NOW);
        let mut second = sample_book();
        second.market = "APPLE-USD".into();
        let err = v.validate("APPLE-USD", &key.sign_book(second), &b, NOW).unwrap_err();
        assert_eq!(err.step, Step::RateLimit);
    }

    #[test]
    fn step8_full_book_is_ignored() {
        let v = validator();
        let mut b = OfferBook::new(1, 180_000).with_policy(FullBookPolicy::FirstCome);
        let k1 = MakerSigningKey::generate(KeyType::Ed25519);
        b.apply(check(&v, &b, &k1.sign_book(sample_book())).unwrap(), NOW);
        let k2 = MakerSigningKey::generate(KeyType::Ed25519);
        let mut newer = sample_book();
        newer.created_at_ms += 1;
        let err = check(&v, &b, &k2.sign_book(newer)).unwrap_err();
        assert_eq!((err.step, err.outcome()), (Step::Capacity, Outcome::Ignore));
    }

    #[test]
    fn step8_full_book_admits_newer() {
        let v = validator();
        let mut b = OfferBook::new(1, 180_000);
        let k1 = MakerSigningKey::generate(KeyType::Ed25519);
        b.apply(check(&v, &b, &k1.sign_book(sample_book())).unwrap(), NOW);
        // Same creation time as the stored book: not newer, ignored.
        let k2 = MakerSigningKey::generate(KeyType::Ed25519);
        let err = check(&v, &b, &k2.sign_book(sample_book())).unwrap_err();
        assert_eq!((err.step, err.outcome()), (Step::Capacity, Outcome::Ignore));
        // Newer: accepted, and applying it evicts k1's book.
        let mut newer = sample_book();
        newer.created_at_ms += 1;
        let events = b.apply(check(&v, &b, &k2.sign_book(newer)).unwrap(), NOW);
        assert!(matches!(events[0], OfferEvent::Removed { reason: RemovalReason::Evicted, .. }));
        assert_eq!(b.len(), 1);
    }

    #[test]
    fn step9_spam_guard() {
        struct Deny;
        impl SpamGuard for Deny {
            fn check(&self, _: &MakerBook, _: &[u8]) -> Result<(), crate::offer::spam::SpamError> {
                Err(crate::offer::spam::SpamError("no proof".into()))
            }
        }
        let cfg = ValidatorConfig::from_offers(NetworkMode::Clearnet, &OffersConfig::default());
        let v = Validator::new(cfg, Arc::new(Deny));
        let b = OfferBook::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        assert_eq!(step_of(check(&v, &b, &key.sign_book(sample_book()))), Step::AntiSpam);
    }
}
