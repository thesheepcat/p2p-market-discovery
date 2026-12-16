//! Events and status reported to the client.

use libp2p::{Multiaddr, PeerId};

use crate::maker::model::{MakerId, StoredMaker, directions_match};
pub use crate::maker::store::{MakerEvent, RemovalReason};

/// A maker event as seen by a subscriber that follows only makers serving a direction (empty
/// `from_asset` / `to_asset` match any asset).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FilteredMakerEvent<'a> {
    /// The maker entered the subscriber's view: it came online, or a refresh added a matching
    /// direction.
    Online(&'a StoredMaker),
    /// A maker in the view refreshed and still matches.
    Updated(&'a StoredMaker),
    /// The maker left the list.
    Offline { maker: MakerId, reason: RemovalReason },
    /// The maker is still online, but a refresh dropped every matching direction.
    NoLongerMatches { maker: MakerId },
}

impl MakerEvent {
    /// This event as a subscriber with the given direction filter sees it; `None` when it does
    /// not concern that subscriber. Without a filter every event passes unchanged.
    pub fn filtered(&self, from_asset: &str, to_asset: &str) -> Option<FilteredMakerEvent<'_>> {
        match self {
            MakerEvent::Online(m) => m.matches(from_asset, to_asset).then_some(FilteredMakerEvent::Online(m)),
            MakerEvent::Updated { current, previous_directions } => {
                let was = directions_match(previous_directions, from_asset, to_asset);
                match (was, current.matches(from_asset, to_asset)) {
                    (true, true) => Some(FilteredMakerEvent::Updated(current)),
                    (false, true) => Some(FilteredMakerEvent::Online(current)),
                    (true, false) => Some(FilteredMakerEvent::NoLongerMatches { maker: current.maker }),
                    (false, false) => None,
                }
            }
            MakerEvent::Offline { maker, reason } => Some(FilteredMakerEvent::Offline { maker: *maker, reason: *reason }),
        }
    }
}

/// Everything the node reports on its event channel.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)] // maker events dominate; boxing would only add allocations
pub enum NodeEvent {
    /// The list of online makers changed.
    Maker(MakerEvent),
    PeerConnected {
        peer: PeerId,
        outbound: bool,
    },
    PeerDisconnected {
        peer: PeerId,
    },
    /// The node has fewer connections than `min_peers`.
    BelowMinPeers {
        connected: usize,
        min_peers: usize,
    },
    /// A local publish did not reach the network.
    PublishFailed {
        reason: String,
    },
}

/// The GossipSub mesh of the makers topic.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MeshInfo {
    pub mesh_peers: usize,
    /// Connected peers subscribed to the topic (mesh or not).
    pub topic_peers: usize,
}

/// A connected peer as seen by the node.
#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub peer: PeerId,
    pub outbound: bool,
    pub address: Multiaddr,
    pub score: f64,
}

/// Snapshot of the node state.
#[derive(Debug, Clone)]
pub struct NodeStatus {
    pub peer_id: PeerId,
    pub mode: crate::mode::NetworkMode,
    /// Running as a dedicated bootstrap node.
    pub bootstrap_node: bool,
    pub connected_peers: usize,
    pub outbound_peers: usize,
    pub listen_addresses: Vec<Multiaddr>,
    pub external_addresses: Vec<Multiaddr>,
    /// Mesh of the makers topic (all zero on a bootstrap node, which joins no topic).
    pub mesh: MeshInfo,
    /// Makers currently in the local list.
    pub online_makers: usize,
    pub known_peers: usize,
    pub routing_table_peers: usize,
    pub peers: Vec<PeerInfo>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maker::model::{KeyType, MakerOnline, SwapDirection};

    fn maker(directions: &[(&str, &str)]) -> StoredMaker {
        StoredMaker {
            maker: MakerId { key_type: KeyType::Ed25519, pubkey: [1; 32] },
            online: MakerOnline {
                directions: directions.iter().map(|(f, t)| SwapDirection::new(f, t)).collect(),
                ..Default::default()
            },
            envelope: vec![],
            received_at_ms: 0,
        }
    }

    fn updated(before: &[(&str, &str)], after: &[(&str, &str)]) -> MakerEvent {
        MakerEvent::Updated { current: maker(after), previous_directions: maker(before).online.directions }
    }

    #[test]
    fn filtered_updates_follow_the_view() {
        let kas_btc = [("KAS", "BTC")];
        let btc_kas = [("BTC", "KAS")];
        let id = maker(&kas_btc).maker;
        // Still matching, newly matching, no longer matching, never matching.
        assert!(matches!(updated(&kas_btc, &kas_btc).filtered("KAS", "BTC"), Some(FilteredMakerEvent::Updated(_))));
        assert!(matches!(updated(&btc_kas, &kas_btc).filtered("KAS", "BTC"), Some(FilteredMakerEvent::Online(_))));
        assert_eq!(updated(&kas_btc, &btc_kas).filtered("KAS", "BTC"), Some(FilteredMakerEvent::NoLongerMatches { maker: id }));
        assert_eq!(updated(&btc_kas, &btc_kas).filtered("KAS", "BTC"), None);
        // Without a filter an update stays an update.
        assert!(matches!(updated(&kas_btc, &btc_kas).filtered("", ""), Some(FilteredMakerEvent::Updated(_))));
        assert!(MakerEvent::Online(maker(&btc_kas)).filtered("KAS", "").is_none());
        let off = MakerEvent::Offline { maker: id, reason: RemovalReason::Expired };
        assert_eq!(off.filtered("LN", "LN"), Some(FilteredMakerEvent::Offline { maker: id, reason: RemovalReason::Expired }));
    }
}
