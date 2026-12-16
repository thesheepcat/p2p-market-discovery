//! The local list of online makers: the latest accepted `MakerOnline` per maker, with expiry and
//! `MakerOffline` tombstones. Pure data structure; the caller supplies the current time.

use std::collections::{BTreeSet, HashMap};

use serde::{Deserialize, Serialize};

use super::model::{MakerId, StoredMaker, SwapDirection, ValidMessage};

/// Why a maker left the list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovalReason {
    /// The maker announced `MakerOffline`.
    Announced,
    /// The announcement reached `expires_at_ms` without a refresh.
    Expired,
    /// Pushed out of a full list by a newer announcement (`FullStorePolicy::NewestFirst`).
    Evicted,
}

/// What a full list does with an announcement from a maker it does not hold yet.
/// Refreshes of makers already held are always accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FullStorePolicy {
    /// Accept it if it was created after the oldest stored announcement, and evict that one.
    /// "Oldest" is the signed `created_at`, so every node evicts the same maker.
    #[default]
    NewestFirst,
    /// Ignore it until a slot frees up (offline or expiry).
    FirstCome,
}

/// A change to the list of online makers.
#[derive(Debug, Clone, PartialEq)]
pub enum MakerEvent {
    /// A maker not in the list came online.
    Online(StoredMaker),
    /// A listed maker refreshed its announcement (directions, endpoint, ... may have changed).
    Updated {
        current: StoredMaker,
        /// The directions of the replaced announcement, so a subscriber filtering on a direction
        /// can tell that the maker no longer serves it.
        previous_directions: Vec<SwapDirection>,
    },
    /// A maker left the list.
    Offline { maker: MakerId, reason: RemovalReason },
}

/// Highest sequence seen for a maker that is currently not listed (expired or offline).
/// Kept until no older copy could still pass the time checks.
#[derive(Debug, Clone, Copy)]
struct Floor {
    sequence: u64,
    until_ms: u64,
    /// Set by a `MakerOffline` (rather than an expiry or eviction).
    offline: bool,
}

#[derive(Debug)]
pub struct MakerStore {
    max_entries: usize,
    max_ttl_ms: u64,
    policy: FullStorePolicy,
    entries: HashMap<MakerId, StoredMaker>,
    expiry: BTreeSet<(u64, MakerId)>,
    /// Listed makers by signed creation time, oldest first.
    by_created: BTreeSet<(u64, MakerId)>,
    floors: HashMap<MakerId, Floor>,
    floor_expiry: BTreeSet<(u64, MakerId)>,
}

impl MakerStore {
    pub fn new(max_entries: usize, max_ttl_ms: u64) -> Self {
        Self {
            max_entries,
            max_ttl_ms,
            policy: FullStorePolicy::default(),
            entries: HashMap::new(),
            expiry: BTreeSet::new(),
            by_created: BTreeSet::new(),
            floors: HashMap::new(),
            floor_expiry: BTreeSet::new(),
        }
    }

    pub fn with_policy(mut self, policy: FullStorePolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn policy(&self) -> FullStorePolicy {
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

    /// Whether an announcement from a maker not listed yet, created at `created_at_ms`, would be
    /// stored.
    pub fn admits_new(&self, created_at_ms: u64) -> bool {
        !self.is_full() || self.eviction_victim(created_at_ms).is_some()
    }

    /// The maker a new announcement created at `created_at_ms` would push out of a full list.
    fn eviction_victim(&self, created_at_ms: u64) -> Option<MakerId> {
        match self.policy {
            FullStorePolicy::FirstCome => None,
            FullStorePolicy::NewestFirst => {
                self.by_created.first().filter(|(created, _)| *created < created_at_ms).map(|(_, m)| *m)
            }
        }
    }

    pub fn contains(&self, maker: &MakerId) -> bool {
        self.entries.contains_key(maker)
    }

    pub fn get(&self, maker: &MakerId) -> Option<&StoredMaker> {
        self.entries.get(maker)
    }

    /// Last accepted sequence of `maker`, including expired and offline makers still remembered.
    pub fn last_sequence(&self, maker: &MakerId) -> Option<u64> {
        self.entries.get(maker).map(|e| e.online.sequence).or_else(|| self.floors.get(maker).map(|f| f.sequence))
    }

    /// The sequence of the `MakerOffline` that took `maker` off the list, while it is remembered.
    pub fn offline_sequence(&self, maker: &MakerId) -> Option<u64> {
        if self.entries.contains_key(maker) {
            return None;
        }
        self.floors.get(maker).filter(|f| f.offline).map(|f| f.sequence)
    }

    /// Every listed maker, ordered by maker id.
    pub fn all(&self) -> Vec<StoredMaker> {
        let mut v: Vec<_> = self.entries.values().cloned().collect();
        v.sort_by_key(|m| m.maker);
        v
    }

    /// Applies a validated message. Returns the resulting changes: none, one, or an eviction
    /// followed by the announcement that caused it.
    pub fn apply(&mut self, msg: ValidMessage, now_ms: u64) -> Vec<MakerEvent> {
        if self.last_sequence(msg.maker()).is_some_and(|last| msg.sequence() <= last) {
            return Vec::new();
        }
        let mut events = Vec::new();
        match msg {
            ValidMessage::Online(stored) => {
                let maker = stored.maker;
                let previous = self
                    .entries
                    .get(&maker)
                    .map(|e| (e.online.expires_at_ms, e.online.created_at_ms, e.online.directions.clone()));
                if previous.is_none() && self.is_full() {
                    let Some(victim) = self.eviction_victim(stored.online.created_at_ms) else {
                        return events;
                    };
                    if let Some(removed) = self.remove_entry(&victim) {
                        let until = removed.online.expires_at_ms.max(now_ms + self.max_ttl_ms);
                        self.set_floor(victim, removed.online.sequence, until, false);
                        events.push(MakerEvent::Offline { maker: victim, reason: RemovalReason::Evicted });
                    }
                }
                if let Some((old_exp, old_created, _)) = &previous {
                    self.expiry.remove(&(*old_exp, maker));
                    self.by_created.remove(&(*old_created, maker));
                }
                self.drop_floor(&maker);
                self.expiry.insert((stored.online.expires_at_ms, maker));
                self.by_created.insert((stored.online.created_at_ms, maker));
                self.entries.insert(maker, stored.clone());
                events.push(match previous {
                    Some((_, _, previous_directions)) => MakerEvent::Updated { current: stored, previous_directions },
                    None => MakerEvent::Online(stored),
                });
            }
            ValidMessage::Offline(offline) => {
                let maker = offline.maker;
                let removed = self.remove_entry(&maker);
                let until = removed.as_ref().map(|r| r.online.expires_at_ms).unwrap_or(0).max(now_ms + self.max_ttl_ms);
                self.set_floor(maker, offline.offline.sequence, until, true);
                if removed.is_some() {
                    events.push(MakerEvent::Offline { maker, reason: RemovalReason::Announced });
                }
            }
        }
        events
    }

    /// Removes every maker whose `expires_at_ms` is at or before `now_ms` and forgets old floors.
    pub fn expire(&mut self, now_ms: u64) -> Vec<MakerEvent> {
        let mut events = Vec::new();
        while let Some((exp, maker)) = self.expiry.first().copied() {
            if exp > now_ms {
                break;
            }
            if let Some(removed) = self.remove_entry(&maker) {
                self.set_floor(maker, removed.online.sequence, now_ms + self.max_ttl_ms, false);
                events.push(MakerEvent::Offline { maker, reason: RemovalReason::Expired });
            }
        }
        while let Some((until, maker)) = self.floor_expiry.first().copied() {
            if until > now_ms {
                break;
            }
            self.floor_expiry.remove(&(until, maker));
            if self.floors.get(&maker).is_some_and(|f| f.until_ms == until) {
                self.floors.remove(&maker);
            }
        }
        events
    }

    fn remove_entry(&mut self, maker: &MakerId) -> Option<StoredMaker> {
        let removed = self.entries.remove(maker)?;
        self.expiry.remove(&(removed.online.expires_at_ms, *maker));
        self.by_created.remove(&(removed.online.created_at_ms, *maker));
        Some(removed)
    }

    fn set_floor(&mut self, maker: MakerId, sequence: u64, until_ms: u64, offline: bool) {
        self.drop_floor(&maker);
        self.floor_expiry.insert((until_ms, maker));
        self.floors.insert(maker, Floor { sequence, until_ms, offline });
    }

    fn drop_floor(&mut self, maker: &MakerId) {
        if let Some(f) = self.floors.remove(maker) {
            self.floor_expiry.remove(&(f.until_ms, *maker));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maker::model::{KeyType, MakerOffline, MakerOnline, StoredOffline};

    fn id(n: u8) -> MakerId {
        MakerId { key_type: KeyType::Ed25519, pubkey: [n; 32] }
    }

    fn online(m: MakerId, seq: u64, expires: u64) -> ValidMessage {
        created_online(m, seq, 0, expires)
    }

    fn created_online(m: MakerId, seq: u64, created: u64, expires: u64) -> ValidMessage {
        ValidMessage::Online(StoredMaker {
            maker: m,
            online: MakerOnline { sequence: seq, created_at_ms: created, expires_at_ms: expires, ..Default::default() },
            envelope: vec![],
            received_at_ms: 0,
        })
    }

    fn offline(m: MakerId, seq: u64) -> ValidMessage {
        ValidMessage::Offline(StoredOffline { maker: m, offline: MakerOffline { sequence: seq, ..Default::default() } })
    }

    #[test]
    fn insert_replace_and_stale() {
        let mut s = MakerStore::new(10, 180_000);
        let m = id(1);
        assert!(matches!(s.apply(online(m, 1, 100), 0)[..], [MakerEvent::Online(_)]));
        assert!(matches!(s.apply(online(m, 2, 200), 0)[..], [MakerEvent::Updated { .. }]));
        assert!(s.apply(online(m, 2, 300), 0).is_empty());
        assert!(s.apply(online(m, 1, 300), 0).is_empty());
        assert_eq!(s.len(), 1);
        assert_eq!(s.all()[0].online.sequence, 2);
    }

    #[test]
    fn update_carries_previous_directions() {
        use crate::maker::model::SwapDirection;
        let mut s = MakerStore::new(10, 180_000);
        let m = id(1);
        let with = |seq: u64, d: SwapDirection| {
            let ValidMessage::Online(mut stored) = online(m, seq, 100) else { unreachable!() };
            stored.online.directions = vec![d];
            ValidMessage::Online(stored)
        };
        s.apply(with(1, SwapDirection::new("KAS", "BTC")), 0);
        let events = s.apply(with(2, SwapDirection::new("BTC", "KAS")), 0);
        let [MakerEvent::Updated { current, previous_directions }] = &events[..] else { panic!("{events:?}") };
        assert_eq!(previous_directions, &vec![SwapDirection::new("KAS", "BTC")]);
        assert!(current.serves("BTC", "KAS"));
    }

    #[test]
    fn expiry_and_floor() {
        let mut s = MakerStore::new(10, 1_000);
        let m = id(1);
        s.apply(online(m, 5, 100), 0);
        assert!(s.expire(99).is_empty());
        assert_eq!(s.expire(100), vec![MakerEvent::Offline { maker: m, reason: RemovalReason::Expired }]);
        // An expiry is not an offline announcement.
        assert_eq!(s.offline_sequence(&m), None);
        assert!(s.is_empty());
        // A delayed older copy cannot come back while the floor is remembered.
        assert!(s.apply(online(m, 4, 5_000), 200).is_empty());
        assert_eq!(s.last_sequence(&m), Some(5));
        s.expire(1_100);
        assert_eq!(s.last_sequence(&m), None);
    }

    #[test]
    fn offline_and_tombstone() {
        let mut s = MakerStore::new(10, 1_000);
        let m = id(1);
        s.apply(online(m, 5, 10_000), 0);
        assert_eq!(s.offline_sequence(&m), None);
        assert_eq!(s.apply(offline(m, 6), 0), vec![MakerEvent::Offline { maker: m, reason: RemovalReason::Announced }]);
        assert_eq!(s.offline_sequence(&m), Some(6));
        // Replay of the earlier announcement is not re-added.
        assert!(s.apply(online(m, 5, 10_000), 1).is_empty());
        // The tombstone lasts until the withdrawn announcement's own expiry.
        s.expire(9_000);
        assert_eq!(s.last_sequence(&m), Some(6));
        // A newer announcement from the maker is accepted.
        assert!(matches!(s.apply(online(m, 7, 20_000), 2)[..], [MakerEvent::Online(_)]));
    }

    #[test]
    fn full_store_evicts_the_oldest() {
        let mut s = MakerStore::new(2, 10_000);
        let (m1, m2, m3) = (id(1), id(2), id(3));
        s.apply(created_online(m1, 1, 100, 5_000), 0);
        s.apply(created_online(m2, 1, 200, 5_000), 0);
        // m1 refreshes: it is now the newest, so m2 becomes the oldest.
        s.apply(created_online(m1, 2, 300, 5_000), 0);
        assert!(!s.admits_new(200));
        assert!(s.admits_new(400));
        // Not newer than the oldest stored announcement: ignored.
        assert!(s.apply(created_online(m3, 1, 150, 5_000), 0).is_empty());
        // Newer: m2 is evicted, then m3 added.
        let events = s.apply(created_online(m3, 1, 400, 5_000), 0);
        assert_eq!(events[0], MakerEvent::Offline { maker: m2, reason: RemovalReason::Evicted });
        assert!(matches!(events[1], MakerEvent::Online(_)));
        assert_eq!(s.len(), 2);
        assert!(!s.contains(&m2));
        // A replay of the evicted copy stays out; m2's next refresh competes again.
        assert!(s.apply(created_online(m2, 1, 200, 5_000), 1).is_empty());
        let events = s.apply(created_online(m2, 2, 500, 5_000), 1);
        assert_eq!(events[0], MakerEvent::Offline { maker: m1, reason: RemovalReason::Evicted });
        // Expiry keeps the creation index in step.
        s.expire(5_000);
        assert!(s.is_empty());
        assert!(s.admits_new(0));
    }

    #[test]
    fn first_come_refuses_new_makers() {
        let mut s = MakerStore::new(2, 1_000).with_policy(FullStorePolicy::FirstCome);
        s.apply(online(id(1), 1, 100), 0);
        s.apply(online(id(2), 1, 100), 0);
        assert!(s.apply(online(id(3), 1, 100), 0).is_empty());
        // Listed makers can still refresh.
        assert!(matches!(s.apply(online(id(1), 2, 100), 0)[..], [MakerEvent::Updated { .. }]));
    }
}
