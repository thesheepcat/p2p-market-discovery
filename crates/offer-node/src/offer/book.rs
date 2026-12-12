//! The local offer book: the latest accepted book per (maker, market), with expiry and
//! cancellation tombstones. Pure data structure; the caller supplies the current time.

use std::collections::{BTreeSet, HashMap};

use serde::{Deserialize, Serialize};

use super::model::{BookKey, MakerId, StoredBook, ValidMessage};

/// Why a book left the offer book.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovalReason {
    Expired,
    Cancelled,
    /// Pushed out of a full book by a newer one (`FullBookPolicy::NewestFirst`).
    Evicted,
}

/// What a full book does with a book from a maker and market it does not hold yet.
/// Updates of books already held are always accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FullBookPolicy {
    /// Accept it if it was created after the oldest stored book, and evict that one.
    /// "Oldest" is the signed `created_at`, so every node evicts the same book.
    #[default]
    NewestFirst,
    /// Ignore it until a slot frees up (cancel or expiry).
    FirstCome,
}

/// A change to the offer book.
#[derive(Debug, Clone, PartialEq)]
pub enum OfferEvent {
    Added(StoredBook),
    Updated(StoredBook),
    Removed { key: BookKey, reason: RemovalReason },
}

/// Highest sequence seen for a key that currently has no live book (expired or cancelled).
/// Kept until no older copy could still pass the time checks.
#[derive(Debug, Clone, Copy)]
struct Floor {
    sequence: u64,
    until_ms: u64,
}

#[derive(Debug)]
pub struct OfferBook {
    max_entries: usize,
    max_ttl_ms: u64,
    policy: FullBookPolicy,
    entries: HashMap<BookKey, StoredBook>,
    by_market: HashMap<String, BTreeSet<BookKey>>,
    expiry: BTreeSet<(u64, BookKey)>,
    /// Live books by signed creation time, oldest first.
    by_created: BTreeSet<(u64, BookKey)>,
    floors: HashMap<BookKey, Floor>,
    floor_expiry: BTreeSet<(u64, BookKey)>,
    per_maker: HashMap<MakerId, usize>,
}

impl OfferBook {
    pub fn new(max_entries: usize, max_ttl_ms: u64) -> Self {
        Self {
            max_entries,
            max_ttl_ms,
            policy: FullBookPolicy::default(),
            entries: HashMap::new(),
            by_market: HashMap::new(),
            expiry: BTreeSet::new(),
            by_created: BTreeSet::new(),
            floors: HashMap::new(),
            floor_expiry: BTreeSet::new(),
            per_maker: HashMap::new(),
        }
    }

    pub fn with_policy(mut self, policy: FullBookPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn policy(&self) -> FullBookPolicy {
        self.policy
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.entries.len() >= self.max_entries
    }

    /// Whether a book for a key not held yet, created at `created_at_ms`, would be stored.
    pub fn admits_new(&self, created_at_ms: u64) -> bool {
        !self.is_full() || self.eviction_victim(created_at_ms).is_some()
    }

    /// The book a new one created at `created_at_ms` would push out of a full book.
    fn eviction_victim(&self, created_at_ms: u64) -> Option<BookKey> {
        match self.policy {
            FullBookPolicy::FirstCome => None,
            FullBookPolicy::NewestFirst => {
                self.by_created.first().filter(|(created, _)| *created < created_at_ms).map(|(_, k)| k.clone())
            }
        }
    }

    pub fn contains(&self, key: &BookKey) -> bool {
        self.entries.contains_key(key)
    }

    pub fn get(&self, key: &BookKey) -> Option<&StoredBook> {
        self.entries.get(key)
    }

    /// Last accepted sequence for `key`, including expired and cancelled books still remembered.
    pub fn last_sequence(&self, key: &BookKey) -> Option<u64> {
        self.entries.get(key).map(|e| e.book.sequence).or_else(|| self.floors.get(key).map(|f| f.sequence))
    }

    /// Number of live books of `maker` across all markets.
    pub fn live_books_of(&self, maker: &MakerId) -> usize {
        self.per_maker.get(maker).copied().unwrap_or(0)
    }

    /// Books of one market, ordered by maker.
    pub fn market(&self, market: &str) -> Vec<StoredBook> {
        self.by_market
            .get(market)
            .map(|keys| keys.iter().filter_map(|k| self.entries.get(k).cloned()).collect())
            .unwrap_or_default()
    }

    /// Number of live books per market.
    pub fn market_sizes(&self) -> Vec<(String, usize)> {
        let mut v: Vec<_> = self.by_market.iter().map(|(m, k)| (m.clone(), k.len())).collect();
        v.sort();
        v
    }

    /// Applies a validated message. Returns the resulting changes: none, one, or an eviction
    /// followed by the book that caused it.
    pub fn apply(&mut self, msg: ValidMessage, now_ms: u64) -> Vec<OfferEvent> {
        if self.last_sequence(msg.key()).is_some_and(|last| msg.sequence() <= last) {
            return Vec::new();
        }
        let mut events = Vec::new();
        match msg {
            ValidMessage::Book(stored) => {
                let key = stored.key.clone();
                let previous = self.entries.get(&key).map(|e| (e.book.expires_at_ms, e.book.created_at_ms));
                if previous.is_none() && self.is_full() {
                    let Some(victim) = self.eviction_victim(stored.book.created_at_ms) else {
                        return events;
                    };
                    if let Some(removed) = self.remove_entry(&victim) {
                        let until = removed.book.expires_at_ms.max(now_ms + self.max_ttl_ms);
                        self.set_floor(victim.clone(), removed.book.sequence, until);
                        events.push(OfferEvent::Removed { key: victim, reason: RemovalReason::Evicted });
                    }
                }
                if let Some((old_exp, old_created)) = previous {
                    self.expiry.remove(&(old_exp, key.clone()));
                    self.by_created.remove(&(old_created, key.clone()));
                } else {
                    *self.per_maker.entry(key.maker).or_default() += 1;
                    self.by_market.entry(key.market.clone()).or_default().insert(key.clone());
                }
                self.drop_floor(&key);
                self.expiry.insert((stored.book.expires_at_ms, key.clone()));
                self.by_created.insert((stored.book.created_at_ms, key.clone()));
                self.entries.insert(key, stored.clone());
                events.push(if previous.is_some() { OfferEvent::Updated(stored) } else { OfferEvent::Added(stored) });
            }
            ValidMessage::Cancel(cancel) => {
                let key = cancel.key;
                let removed = self.remove_entry(&key);
                let until = removed.as_ref().map(|r| r.book.expires_at_ms).unwrap_or(0).max(now_ms + self.max_ttl_ms);
                self.set_floor(key.clone(), cancel.cancel.sequence, until);
                if removed.is_some() {
                    events.push(OfferEvent::Removed { key, reason: RemovalReason::Cancelled });
                }
            }
        }
        events
    }

    /// Removes every book whose `expires_at_ms` is at or before `now_ms` and forgets old floors.
    pub fn expire(&mut self, now_ms: u64) -> Vec<OfferEvent> {
        let mut events = Vec::new();
        while let Some((exp, key)) = self.expiry.first().cloned() {
            if exp > now_ms {
                break;
            }
            if let Some(removed) = self.remove_entry(&key) {
                self.set_floor(key.clone(), removed.book.sequence, now_ms + self.max_ttl_ms);
                events.push(OfferEvent::Removed { key, reason: RemovalReason::Expired });
            }
        }
        while let Some((until, key)) = self.floor_expiry.first().cloned() {
            if until > now_ms {
                break;
            }
            self.floor_expiry.remove(&(until, key.clone()));
            if self.floors.get(&key).is_some_and(|f| f.until_ms == until) {
                self.floors.remove(&key);
            }
        }
        events
    }

    fn remove_entry(&mut self, key: &BookKey) -> Option<StoredBook> {
        let removed = self.entries.remove(key)?;
        self.expiry.remove(&(removed.book.expires_at_ms, key.clone()));
        self.by_created.remove(&(removed.book.created_at_ms, key.clone()));
        if let Some(keys) = self.by_market.get_mut(&key.market) {
            keys.remove(key);
            if keys.is_empty() {
                self.by_market.remove(&key.market);
            }
        }
        if let Some(n) = self.per_maker.get_mut(&key.maker) {
            *n -= 1;
            if *n == 0 {
                self.per_maker.remove(&key.maker);
            }
        }
        Some(removed)
    }

    fn set_floor(&mut self, key: BookKey, sequence: u64, until_ms: u64) {
        self.drop_floor(&key);
        self.floor_expiry.insert((until_ms, key.clone()));
        self.floors.insert(key, Floor { sequence, until_ms });
    }

    fn drop_floor(&mut self, key: &BookKey) {
        if let Some(f) = self.floors.remove(key) {
            self.floor_expiry.remove(&(f.until_ms, key.clone()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offer::model::{Cancel, KeyType, MakerBook, StoredCancel};

    fn key(n: u8, market: &str) -> BookKey {
        BookKey { maker: MakerId { key_type: KeyType::Ed25519, pubkey: [n; 32] }, market: market.into() }
    }

    fn book(k: &BookKey, seq: u64, expires: u64) -> ValidMessage {
        created_book(k, seq, 0, expires)
    }

    fn created_book(k: &BookKey, seq: u64, created: u64, expires: u64) -> ValidMessage {
        ValidMessage::Book(StoredBook {
            key: k.clone(),
            book: MakerBook {
                sequence: seq,
                created_at_ms: created,
                expires_at_ms: expires,
                market: k.market.clone(),
                ..Default::default()
            },
            envelope: vec![],
            received_at_ms: 0,
        })
    }

    fn cancel(k: &BookKey, seq: u64) -> ValidMessage {
        ValidMessage::Cancel(StoredCancel { key: k.clone(), cancel: Cancel { sequence: seq, ..Default::default() } })
    }

    #[test]
    fn insert_replace_and_stale() {
        let mut b = OfferBook::new(10, 180_000);
        let k = key(1, "KAS-BTC");
        assert!(matches!(b.apply(book(&k, 1, 100), 0)[..], [OfferEvent::Added(_)]));
        assert!(matches!(b.apply(book(&k, 2, 200), 0)[..], [OfferEvent::Updated(_)]));
        assert!(b.apply(book(&k, 2, 300), 0).is_empty());
        assert!(b.apply(book(&k, 1, 300), 0).is_empty());
        assert_eq!(b.len(), 1);
        assert_eq!(b.market("KAS-BTC")[0].book.sequence, 2);
        assert_eq!(b.live_books_of(&k.maker), 1);
    }

    #[test]
    fn expiry_and_floor() {
        let mut b = OfferBook::new(10, 1_000);
        let k = key(1, "KAS-BTC");
        b.apply(book(&k, 5, 100), 0);
        assert!(b.expire(99).is_empty());
        assert_eq!(b.expire(100), vec![OfferEvent::Removed { key: k.clone(), reason: RemovalReason::Expired }]);
        assert!(b.is_empty());
        assert_eq!(b.live_books_of(&k.maker), 0);
        // A delayed older copy cannot come back while the floor is remembered.
        assert!(b.apply(book(&k, 4, 5_000), 200).is_empty());
        assert_eq!(b.last_sequence(&k), Some(5));
        b.expire(1_100);
        assert_eq!(b.last_sequence(&k), None);
    }

    #[test]
    fn cancel_and_tombstone() {
        let mut b = OfferBook::new(10, 1_000);
        let k = key(1, "KAS-BTC");
        b.apply(book(&k, 5, 10_000), 0);
        assert_eq!(b.apply(cancel(&k, 6), 0), vec![OfferEvent::Removed { key: k.clone(), reason: RemovalReason::Cancelled }]);
        // Replay of the cancelled book is not re-added.
        assert!(b.apply(book(&k, 5, 10_000), 1).is_empty());
        // The tombstone lasts until the cancelled book's own expiry.
        b.expire(9_000);
        assert_eq!(b.last_sequence(&k), Some(6));
        // A newer book from the maker is accepted.
        assert!(matches!(b.apply(book(&k, 7, 20_000), 2)[..], [OfferEvent::Added(_)]));
    }

    #[test]
    fn full_book_evicts_the_oldest() {
        let mut b = OfferBook::new(2, 10_000);
        let (k1, k2, k3) = (key(1, "KAS-BTC"), key(2, "KAS-BTC"), key(3, "KAS-BTC"));
        b.apply(created_book(&k1, 1, 100, 5_000), 0);
        b.apply(created_book(&k2, 1, 200, 5_000), 0);
        // k1 refreshes: it is now the newest, so k2 becomes the oldest.
        b.apply(created_book(&k1, 2, 300, 5_000), 0);
        assert!(!b.admits_new(200));
        assert!(b.admits_new(400));
        // Not newer than the oldest stored book: ignored.
        assert!(b.apply(created_book(&k3, 1, 150, 5_000), 0).is_empty());
        // Newer: k2 is evicted, then k3 added.
        let events = b.apply(created_book(&k3, 1, 400, 5_000), 0);
        assert_eq!(events[0], OfferEvent::Removed { key: k2.clone(), reason: RemovalReason::Evicted });
        assert!(matches!(events[1], OfferEvent::Added(_)));
        assert_eq!(b.len(), 2);
        assert!(!b.contains(&k2));
        assert_eq!(b.live_books_of(&k2.maker), 0);
        // A replay of the evicted copy stays out; k2's next refresh competes again.
        assert!(b.apply(created_book(&k2, 1, 200, 5_000), 1).is_empty());
        let events = b.apply(created_book(&k2, 2, 500, 5_000), 1);
        assert_eq!(events[0], OfferEvent::Removed { key: k1.clone(), reason: RemovalReason::Evicted });
        // Expiry keeps the creation index in step.
        b.expire(5_000);
        assert!(b.is_empty());
        assert!(b.admits_new(0));
    }

    #[test]
    fn first_come_refuses_new_makers() {
        let mut b = OfferBook::new(2, 1_000).with_policy(FullBookPolicy::FirstCome);
        b.apply(book(&key(1, "KAS-BTC"), 1, 100), 0);
        b.apply(book(&key(2, "KAS-BTC"), 1, 100), 0);
        assert!(b.apply(book(&key(3, "KAS-BTC"), 1, 100), 0).is_empty());
        // Existing makers can still update.
        assert!(matches!(b.apply(book(&key(1, "KAS-BTC"), 2, 100), 0)[..], [OfferEvent::Updated(_)]));
    }

    #[test]
    fn per_market_index() {
        let mut b = OfferBook::new(10, 1_000);
        b.apply(book(&key(1, "KAS-BTC"), 1, 100), 0);
        b.apply(book(&key(1, "APPLE-USD"), 1, 100), 0);
        b.apply(book(&key(2, "KAS-BTC"), 1, 100), 0);
        assert_eq!(b.market("KAS-BTC").len(), 2);
        assert_eq!(b.market("APPLE-USD").len(), 1);
        assert_eq!(b.live_books_of(&key(1, "X").maker), 2);
        assert_eq!(b.market_sizes(), vec![("APPLE-USD".into(), 1), ("KAS-BTC".into(), 2)]);
    }
}
