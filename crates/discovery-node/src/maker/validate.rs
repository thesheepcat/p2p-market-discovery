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

use super::model::*;
use super::sign::{BodyKind, verify};
use super::spam::SpamGuard;
use super::store::{FullStorePolicy, MakerStore};
use crate::config::MakersConfig;
use crate::mode::{NetworkMode, address_allowed, peer_id_of, swap_endpoint_allowed};

/// Result reported to GossipSub for a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Accept,
    Reject,
    Ignore,
}

/// Pipeline step that failed, in the order the steps run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Step {
    /// 1: topic, size and decoding.
    Decode,
    /// 2: version, key type, key length.
    Header,
    /// 3: maker signature.
    Signature,
    /// 4: announcement fields (directions, endpoint, contacts, features, trust proofs).
    Fields,
    /// 5: timestamps.
    Time,
    /// 6: sequence.
    Sequence,
    /// 7: per-maker rate limit.
    RateLimit,
    /// 7: the local list is full (not malice).
    Capacity,
    /// 8: optional anti-spam / trust policy.
    AntiSpam,
}

impl Step {
    pub fn number(self) -> u8 {
        match self {
            Step::Decode => 1,
            Step::Header => 2,
            Step::Signature => 3,
            Step::Fields => 4,
            Step::Time => 5,
            Step::Sequence => 6,
            Step::RateLimit | Step::Capacity => 7,
            Step::AntiSpam => 8,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Step::Decode => "decode",
            Step::Header => "header",
            Step::Signature => "signature",
            Step::Fields => "fields",
            Step::Time => "time",
            Step::Sequence => "sequence",
            Step::RateLimit => "rate_limit",
            Step::Capacity => "capacity",
            Step::AntiSpam => "anti_spam",
        }
    }

    /// Clock skew, stale duplicates and a full local list are not malice. Neither is a rate-limited
    /// message: every node keeps its own token buckets, so a relay cannot know that this node has
    /// already spent the maker's burst on copies that came another way. Rejecting it would let a
    /// maker with a free key feed different nodes different messages and make honest relays
    /// penalize, and graylist, each other.
    pub fn outcome(self) -> Outcome {
        match self {
            Step::Time | Step::Sequence | Step::RateLimit | Step::Capacity => Outcome::Ignore,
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
    pub fn new(step: Step, reason: impl Into<String>) -> Self {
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
    pub rate_limit_burst: u32,
    pub rate_limit_period: Duration,
}

impl ValidatorConfig {
    pub fn from_makers(mode: NetworkMode, m: &MakersConfig) -> Self {
        Self {
            mode,
            max_future_skew_ms: m.max_future_skew_secs * 1000,
            max_ttl_ms: m.max_ttl_secs * 1000,
            rate_limit_burst: m.rate_limit_burst,
            rate_limit_period: Duration::from_secs(m.rate_limit_period_secs),
        }
    }
}

pub struct Validator {
    cfg: ValidatorConfig,
    limiter: DefaultKeyedRateLimiter<MakerId>,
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

    /// Drops rate-limiter state of makers that are back to a full bucket, so memory stays bounded.
    pub fn housekeeping(&self) {
        self.limiter.retain_recent();
        self.limiter.shrink_to_fit();
    }

    pub fn rate_limiter_len(&self) -> usize {
        self.limiter.len()
    }

    /// Runs the full pipeline on a message. A message that passes consumes one rate-limit token.
    pub fn validate(&self, data: &[u8], store: &MakerStore, now_ms: u64) -> Result<ValidMessage, ValidationError> {
        // Step 1: size and decoding.
        if data.len() > MAX_ENVELOPE_BYTES {
            return fail(Step::Decode, format!("envelope is {} bytes, limit {MAX_ENVELOPE_BYTES}", data.len()));
        }
        let envelope = Envelope::decode(data).map_err(|e| ValidationError::new(Step::Decode, format!("envelope: {e}")))?;
        match envelope.kind {
            Some(envelope::Kind::Online(signed)) => {
                let body = MakerOnline::decode(signed.body.as_slice())
                    .map_err(|e| ValidationError::new(Step::Decode, format!("online body: {e}")))?;
                self.validate_online(data, signed, body, store, now_ms).map(ValidMessage::Online)
            }
            Some(envelope::Kind::Offline(signed)) => {
                let body = MakerOffline::decode(signed.body.as_slice())
                    .map_err(|e| ValidationError::new(Step::Decode, format!("offline body: {e}")))?;
                self.validate_offline(signed, body, store, now_ms).map(ValidMessage::Offline)
            }
            None => fail(Step::Decode, "empty envelope"),
        }
    }

    /// Whether `data` is a message this node has already accepted and still holds: the stored
    /// `MakerOnline` of its maker, byte for byte, or a signed `MakerOffline` with the sequence of
    /// the offline announcement that took its maker off the list. Publishing such a message again
    /// is a retry (e.g. after [`NodeError::InsufficientPeers`](crate::NodeError::InsufficientPeers)),
    /// not a replay. Consumes no rate-limit token.
    pub fn already_applied(&self, data: &[u8], store: &MakerStore, now_ms: u64) -> bool {
        let Ok(envelope) = Envelope::decode(data) else { return false };
        match envelope.kind {
            Some(envelope::Kind::Online(signed)) => {
                let Ok(body) = MakerOnline::decode(signed.body.as_slice()) else { return false };
                let Ok(maker) = header(body.version, body.key_type, &body.maker_pubkey) else { return false };
                body.expires_at_ms > now_ms && store.get(&maker).is_some_and(|s| s.envelope == data)
            }
            Some(envelope::Kind::Offline(signed)) => {
                let Ok(body) = MakerOffline::decode(signed.body.as_slice()) else { return false };
                let Ok(maker) = header(body.version, body.key_type, &body.maker_pubkey) else { return false };
                store.offline_sequence(&maker) == Some(body.sequence)
                    && self.check_time(body.created_at_ms, now_ms).is_ok()
                    && verify(&maker, BodyKind::Offline, &signed.body, &signed.signature).is_ok()
            }
            None => false,
        }
    }

    fn validate_online(
        &self,
        raw: &[u8],
        signed: Signed,
        body: MakerOnline,
        store: &MakerStore,
        now_ms: u64,
    ) -> Result<StoredMaker, ValidationError> {
        let maker = header(body.version, body.key_type, &body.maker_pubkey)?;
        verify(&maker, BodyKind::Online, &signed.body, &signed.signature)
            .map_err(|e| ValidationError::new(Step::Signature, e.to_string()))?;
        self.check_online_fields(&body)?;
        self.check_time(body.created_at_ms, now_ms)?;
        if body.expires_at_ms <= now_ms {
            return fail(Step::Time, "already expired");
        }
        if body.expires_at_ms > body.created_at_ms.saturating_add(self.cfg.max_ttl_ms) {
            return fail(Step::Time, format!("expires more than {} s after creation", self.cfg.max_ttl_ms / 1000));
        }
        check_sequence(store, &maker, body.sequence)?;
        if !store.contains(&maker) && !store.admits_new(body.created_at_ms) {
            return fail(
                Step::Capacity,
                match store.policy() {
                    FullStorePolicy::NewestFirst => "local maker list is full of newer announcements",
                    FullStorePolicy::FirstCome => "local maker list is full",
                },
            );
        }
        self.check_rate(&maker)?;
        self.spam_guard.check(&body, &signed.body).map_err(|e| ValidationError::new(Step::AntiSpam, e.to_string()))?;
        Ok(StoredMaker { maker, online: body, envelope: raw.to_vec(), received_at_ms: now_ms })
    }

    fn validate_offline(
        &self,
        signed: Signed,
        body: MakerOffline,
        store: &MakerStore,
        now_ms: u64,
    ) -> Result<StoredOffline, ValidationError> {
        let maker = header(body.version, body.key_type, &body.maker_pubkey)?;
        verify(&maker, BodyKind::Offline, &signed.body, &signed.signature)
            .map_err(|e| ValidationError::new(Step::Signature, e.to_string()))?;
        self.check_time(body.created_at_ms, now_ms)?;
        check_sequence(store, &maker, body.sequence)?;
        self.check_rate(&maker)?;
        Ok(StoredOffline { maker, offline: body })
    }

    fn check_online_fields(&self, m: &MakerOnline) -> Result<(), ValidationError> {
        let f = |reason: String| ValidationError::new(Step::Fields, reason);
        if m.directions.is_empty() || m.directions.len() > MAX_DIRECTIONS {
            return Err(f(format!("{} swap directions, 1 to {MAX_DIRECTIONS} required", m.directions.len())));
        }
        let mut seen = HashSet::new();
        for d in &m.directions {
            if !validate_asset(&d.from_asset) || !validate_asset(&d.to_asset) {
                return Err(f(format!("invalid direction `{d}`: asset codes are 2-10 upper-case letters or digits")));
            }
            if d.from_asset == d.to_asset {
                return Err(f(format!("invalid direction `{d}`: assets must differ")));
            }
            if !seen.insert((d.from_asset.as_str(), d.to_asset.as_str())) {
                return Err(f(format!("duplicate direction `{d}`")));
            }
        }
        if m.swap_endpoint.is_empty() && m.contact.is_empty() {
            return Err(f("a swap_endpoint or at least one contact address is required".into()));
        }
        if !m.swap_endpoint.is_empty() && !swap_endpoint_allowed(self.cfg.mode, &m.swap_endpoint) {
            return Err(f(format!("swap_endpoint `{}` not allowed in {} mode", m.swap_endpoint, self.cfg.mode)));
        }
        if m.contact.len() > MAX_CONTACTS {
            return Err(f(format!("{} contact addresses, limit {MAX_CONTACTS}", m.contact.len())));
        }
        for c in &m.contact {
            let addr: Multiaddr = c.parse().map_err(|_| f(format!("contact `{c}` is not a multiaddr")))?;
            if peer_id_of(&addr).is_none() || !address_allowed(self.cfg.mode, &addr) {
                return Err(f(format!("contact `{c}` must be an allowed address ending with /p2p/<peer id>")));
            }
        }
        if m.features.len() > MAX_FEATURES {
            return Err(f(format!("{} features, limit {MAX_FEATURES}", m.features.len())));
        }
        for feat in &m.features {
            let key_ok =
                !feat.key.is_empty() && feat.key.len() <= MAX_FEATURE_KEY_LEN && feat.key.bytes().all(|c| c.is_ascii_graphic());
            let value_ok =
                feat.value.len() <= MAX_FEATURE_VALUE_LEN && feat.value.bytes().all(|c| c == b' ' || c.is_ascii_graphic());
            if !key_ok || !value_ok {
                return Err(f(format!("invalid feature `{}`", feat.key)));
            }
        }
        if m.trust_proofs.len() > MAX_TRUST_PROOFS {
            return Err(f(format!("{} trust proofs, limit {MAX_TRUST_PROOFS}", m.trust_proofs.len())));
        }
        for p in &m.trust_proofs {
            let scheme_ok =
                !p.scheme.is_empty() && p.scheme.len() <= MAX_TRUST_SCHEME_LEN && p.scheme.bytes().all(|c| c.is_ascii_graphic());
            if !scheme_ok || p.data.len() > MAX_TRUST_PROOF_DATA {
                return Err(f(format!(
                    "invalid trust proof `{}`: scheme 1-{MAX_TRUST_SCHEME_LEN} printable characters, data at most {MAX_TRUST_PROOF_DATA} bytes",
                    p.scheme
                )));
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

    fn check_rate(&self, maker: &MakerId) -> Result<(), ValidationError> {
        self.limiter.check_key(maker).map_err(|_| {
            ValidationError::new(
                Step::RateLimit,
                format!(
                    "more than {} messages per {} s from this maker",
                    self.cfg.rate_limit_burst,
                    self.cfg.rate_limit_period.as_secs() * self.cfg.rate_limit_burst as u64
                ),
            )
        })
    }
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

fn check_sequence(store: &MakerStore, maker: &MakerId, sequence: u64) -> Result<(), ValidationError> {
    match store.last_sequence(maker) {
        Some(last) if sequence <= last => fail(Step::Sequence, format!("sequence {sequence} is not above {last}")),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maker::sign::MakerSigningKey;
    use crate::maker::spam::NoSpamGuard;
    use crate::maker::store::{MakerEvent, RemovalReason};

    const NOW: u64 = 1_800_000_000_000;

    fn validator() -> Validator {
        let cfg = ValidatorConfig::from_makers(NetworkMode::Clearnet, &MakersConfig::default());
        Validator::new(cfg, Arc::new(NoSpamGuard))
    }

    fn sample() -> MakerOnline {
        MakerOnline {
            version: 1,
            created_at_ms: NOW,
            expires_at_ms: NOW + 180_000,
            sequence: 1,
            directions: vec![SwapDirection::new("KAS", "BTC"), SwapDirection::new("BTC", "KAS")],
            swap_endpoint: "swap.example.com".into(),
            ..Default::default()
        }
    }

    fn check(v: &Validator, s: &MakerStore, env: &[u8]) -> Result<ValidMessage, ValidationError> {
        v.validate(env, s, NOW)
    }

    fn step_of(r: Result<ValidMessage, ValidationError>) -> Step {
        r.unwrap_err().step
    }

    #[test]
    fn accepts_online_and_offline() {
        let v = validator();
        let mut s = MakerStore::new(100, 180_000);
        for kt in [KeyType::Ed25519, KeyType::Secp256k1Schnorr] {
            let key = MakerSigningKey::generate(kt);
            let msg = check(&v, &s, &key.sign_online(sample())).unwrap();
            s.apply(msg, NOW);
            let off = MakerOffline { version: 1, created_at_ms: NOW, sequence: 2, ..Default::default() };
            assert!(matches!(check(&v, &s, &key.sign_offline(off)), Ok(ValidMessage::Offline(_))));
        }
    }

    #[test]
    fn step1_decode() {
        let v = validator();
        let s = MakerStore::new(100, 180_000);
        assert_eq!(step_of(check(&v, &s, &[0xff; 10])), Step::Decode);
        assert_eq!(step_of(check(&v, &s, &vec![0u8; MAX_ENVELOPE_BYTES + 1])), Step::Decode);
        assert_eq!(step_of(check(&v, &s, &[])), Step::Decode); // empty envelope
        let env = Envelope { kind: Some(envelope::Kind::Online(Signed { body: vec![0xff, 0xff], signature: vec![] })) };
        assert_eq!(step_of(check(&v, &s, &env.encode_to_vec())), Step::Decode);
    }

    #[test]
    fn step2_header() {
        let v = validator();
        let s = MakerStore::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        let mut m = sample();
        m.version = 2;
        assert_eq!(step_of(check(&v, &s, &key.sign_online(m))), Step::Header);
        // Manually built envelope with a short key.
        let body = MakerOnline { maker_pubkey: vec![1; 31], key_type: 1, ..sample() }.encode_to_vec();
        let env = Envelope { kind: Some(envelope::Kind::Online(Signed { body, signature: vec![0; 64] })) };
        assert_eq!(step_of(check(&v, &s, &env.encode_to_vec())), Step::Header);
    }

    #[test]
    fn step3_signature() {
        let v = validator();
        let s = MakerStore::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Secp256k1Schnorr);
        let env = key.sign_online(sample());
        let mut decoded = Envelope::decode(env.as_slice()).unwrap();
        if let Some(envelope::Kind::Online(sig)) = &mut decoded.kind {
            sig.signature[5] ^= 1;
        }
        assert_eq!(step_of(check(&v, &s, &decoded.encode_to_vec())), Step::Signature);
        // An online body signed under the offline domain does not verify.
        let mut decoded = Envelope::decode(env.as_slice()).unwrap();
        if let Some(envelope::Kind::Online(sig)) = decoded.kind.take() {
            decoded.kind =
                Some(envelope::Kind::Online(Signed { signature: key.sign(BodyKind::Offline, &sig.body), body: sig.body }));
        }
        assert_eq!(step_of(check(&v, &s, &decoded.encode_to_vec())), Step::Signature);
    }

    #[test]
    fn step4_fields() {
        let v = validator();
        let s = MakerStore::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        type Mutation = Box<dyn Fn(&mut MakerOnline)>;
        let mutations: Vec<Mutation> = vec![
            Box::new(|m| m.directions.clear()),
            Box::new(|m| m.directions = (0..17).map(|i| SwapDirection::new("KAS", &format!("A{i:02}"))).collect()),
            Box::new(|m| m.directions[0].from_asset = "kas".into()),
            Box::new(|m| m.directions[0].to_asset = "B".into()),
            Box::new(|m| m.directions[0].to_asset = "KAS".into()),
            Box::new(|m| {
                let d = m.directions[0].clone();
                m.directions.push(d)
            }),
            Box::new(|m| m.swap_endpoint = String::new()),
            Box::new(|m| m.swap_endpoint = format!("{}.onion", crate::mode::onion3_label_for_pubkey(&[1; 32]))),
            Box::new(|m| m.contact = vec!["/ip4/1.2.3.4/tcp/1".into()]),
            Box::new(|m| m.contact = vec!["not an addr".into()]),
            Box::new(|m| m.features = vec![Feature { key: "".into(), value: "x".into() }]),
            Box::new(|m| m.trust_proofs = vec![TrustProof { scheme: "".into(), data: vec![] }]),
            Box::new(|m| m.trust_proofs = vec![TrustProof { scheme: "pow".into(), data: vec![0; MAX_TRUST_PROOF_DATA + 1] }]),
            Box::new(|m| m.trust_proofs = vec![TrustProof { scheme: "x".into(), data: vec![] }; MAX_TRUST_PROOFS + 1]),
        ];
        for (i, mutate) in mutations.iter().enumerate() {
            let mut m = sample();
            mutate(&mut m);
            assert_eq!(step_of(check(&v, &s, &key.sign_online(m))), Step::Fields, "mutation {i}");
        }
        // A contact address instead of an endpoint is fine, and unknown trust schemes are relayed.
        let mut ok = sample();
        ok.swap_endpoint.clear();
        ok.contact = vec![format!("/ip4/1.2.3.4/tcp/1/p2p/{}", libp2p::PeerId::random())];
        ok.trust_proofs =
            vec![TrustProof { scheme: "future/scheme".into(), data: vec![7; MAX_TRUST_PROOF_DATA] }; MAX_TRUST_PROOFS];
        ok.directions = (0..MAX_DIRECTIONS).map(|i| SwapDirection::new("KAS", &format!("A{i:02}"))).collect();
        let env = key.sign_online(ok);
        assert!(env.len() <= MAX_ENVELOPE_BYTES);
        assert!(check(&v, &s, &env).is_ok());
    }

    #[test]
    fn step5_time_is_ignored() {
        let v = validator();
        let s = MakerStore::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        let cases: Vec<(u64, u64)> = vec![
            (NOW + 31_000, NOW + 100_000), // too far in the future
            (NOW - 181_000, NOW + 10_000), // too old
            (NOW - 10_000, NOW),           // expired
            (NOW, NOW + 181_000),          // TTL too long
        ];
        for (created, expires) in cases {
            let mut m = sample();
            m.created_at_ms = created;
            m.expires_at_ms = expires;
            let err = check(&v, &s, &key.sign_online(m)).unwrap_err();
            assert_eq!((err.step, err.outcome()), (Step::Time, Outcome::Ignore));
        }
    }

    #[test]
    fn step6_sequence_is_ignored() {
        let v = validator();
        let mut s = MakerStore::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        let mut m = sample();
        m.sequence = 5;
        s.apply(check(&v, &s, &key.sign_online(m.clone())).unwrap(), NOW);
        let err = check(&v, &s, &key.sign_online(m)).unwrap_err();
        assert_eq!((err.step, err.outcome()), (Step::Sequence, Outcome::Ignore));
    }

    #[test]
    fn step7_rate_limit() {
        let v = validator();
        let mut s = MakerStore::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        for seq in 1..=3 {
            let mut m = sample();
            m.sequence = seq;
            s.apply(check(&v, &s, &key.sign_online(m)).unwrap(), NOW);
        }
        let mut m = sample();
        m.sequence = 4;
        let err = check(&v, &s, &key.sign_online(m)).unwrap_err();
        assert_eq!((err.step, err.outcome()), (Step::RateLimit, Outcome::Ignore));
        // Another maker is unaffected.
        let other = MakerSigningKey::generate(KeyType::Ed25519);
        assert!(check(&v, &s, &other.sign_online(sample())).is_ok());
    }

    #[test]
    fn step7_full_list_is_ignored() {
        let v = validator();
        let mut s = MakerStore::new(1, 180_000).with_policy(FullStorePolicy::FirstCome);
        let k1 = MakerSigningKey::generate(KeyType::Ed25519);
        s.apply(check(&v, &s, &k1.sign_online(sample())).unwrap(), NOW);
        let k2 = MakerSigningKey::generate(KeyType::Ed25519);
        let mut newer = sample();
        newer.created_at_ms += 1;
        let err = check(&v, &s, &k2.sign_online(newer)).unwrap_err();
        assert_eq!((err.step, err.outcome()), (Step::Capacity, Outcome::Ignore));
    }

    #[test]
    fn step7_full_list_admits_newer() {
        let v = validator();
        let mut s = MakerStore::new(1, 180_000);
        let k1 = MakerSigningKey::generate(KeyType::Ed25519);
        s.apply(check(&v, &s, &k1.sign_online(sample())).unwrap(), NOW);
        // Same creation time as the stored announcement: not newer, ignored.
        let k2 = MakerSigningKey::generate(KeyType::Ed25519);
        let err = check(&v, &s, &k2.sign_online(sample())).unwrap_err();
        assert_eq!((err.step, err.outcome()), (Step::Capacity, Outcome::Ignore));
        // Newer: accepted, and applying it evicts k1.
        let mut newer = sample();
        newer.created_at_ms += 1;
        let events = s.apply(check(&v, &s, &k2.sign_online(newer)).unwrap(), NOW);
        assert!(matches!(events[0], MakerEvent::Offline { reason: RemovalReason::Evicted, .. }));
        assert_eq!(s.len(), 1);
    }

    #[test]
    fn already_applied_recognizes_retries_only() {
        let v = validator();
        let mut s = MakerStore::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        let env = key.sign_online(sample());
        assert!(!v.already_applied(&env, &s, NOW));
        s.apply(check(&v, &s, &env).unwrap(), NOW);
        // The held announcement: a retry. A different one with the same sequence: not.
        assert!(v.already_applied(&env, &s, NOW));
        assert_eq!(step_of(check(&v, &s, &env)), Step::Sequence);
        let mut other = sample();
        other.swap_endpoint = "other.example.com".into();
        assert!(!v.already_applied(&key.sign_online(other), &s, NOW));
        // Once expired it is no retry.
        assert!(!v.already_applied(&env, &s, NOW + 180_000));

        let off = key.sign_offline(MakerOffline { version: 1, created_at_ms: NOW, sequence: 2, ..Default::default() });
        assert!(!v.already_applied(&off, &s, NOW));
        s.apply(check(&v, &s, &off).unwrap(), NOW);
        assert!(v.already_applied(&off, &s, NOW));
        // The withdrawn announcement is not held any more.
        assert!(!v.already_applied(&env, &s, NOW));
        // A forged offline with the right sequence does not pass.
        let forger = MakerSigningKey::generate(KeyType::Ed25519);
        let mut forged = Envelope::decode(off.as_slice()).unwrap();
        if let Some(envelope::Kind::Offline(sig)) = &mut forged.kind {
            sig.signature = forger.sign(BodyKind::Offline, &sig.body);
        }
        assert!(!v.already_applied(&forged.encode_to_vec(), &s, NOW));
    }

    #[test]
    fn step8_spam_guard() {
        struct Deny;
        impl SpamGuard for Deny {
            fn check(&self, _: &MakerOnline, _: &[u8]) -> Result<(), crate::maker::spam::SpamError> {
                Err(crate::maker::spam::SpamError("no proof".into()))
            }
        }
        let cfg = ValidatorConfig::from_makers(NetworkMode::Clearnet, &MakersConfig::default());
        let v = Validator::new(cfg, Arc::new(Deny));
        let s = MakerStore::new(100, 180_000);
        let key = MakerSigningKey::generate(KeyType::Ed25519);
        assert_eq!(step_of(check(&v, &s, &key.sign_online(sample()))), Step::AntiSpam);
    }
}
