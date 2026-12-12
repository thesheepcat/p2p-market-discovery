//! GossipSub configuration: anonymous messages, manual validation, content-hash message ids and
//! peer scoring profiles per network mode.

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use libp2p::gossipsub::{
    self, ConfigBuilder, IdentTopic, MessageAuthenticity, MessageId, PeerScoreParams, PeerScoreThresholds, TopicScoreParams,
    ValidationMode,
};
use sha2::{Digest, Sha256};

use crate::mode::NetworkMode;
use crate::offer::model::{MAX_ENVELOPE_BYTES, topic_for_market};

/// GossipSub frame limit: one envelope plus RPC framing and control messages.
pub const MAX_TRANSMIT_SIZE: usize = 2 * MAX_ENVELOPE_BYTES;

pub const GOSSIP_THRESHOLD: f64 = -10.0;
pub const PUBLISH_THRESHOLD: f64 = -50.0;
pub const GRAYLIST_THRESHOLD: f64 = -80.0;
pub const ACCEPT_PX_THRESHOLD: f64 = 10.0;
pub const OPPORTUNISTIC_GRAFT_THRESHOLD: f64 = 5.0;

/// Message id: first 20 bytes of SHA-256 of the raw message data. Copies arriving by different
/// paths share an id; every refresh has a new timestamp and signature, hence a new id.
pub fn message_id(data: &[u8]) -> MessageId {
    MessageId::from(&Sha256::digest(data)[..20])
}

pub fn topic(market: &str) -> IdentTopic {
    IdentTopic::new(topic_for_market(market))
}

/// Builds the GossipSub behaviour with scoring for `mode`.
pub fn build(mode: NetworkMode) -> Result<gossipsub::Behaviour, String> {
    let config = ConfigBuilder::default()
        .validation_mode(ValidationMode::Anonymous)
        .message_id_fn(|m: &gossipsub::Message| message_id(&m.data))
        .validate_messages()
        .mesh_n(6)
        .mesh_n_low(4)
        .mesh_n_high(12)
        .mesh_outbound_min(2)
        .gossip_lazy(6)
        .heartbeat_interval(Duration::from_secs(1))
        .history_length(5)
        .history_gossip(3)
        .duplicate_cache_time(Duration::from_secs(120))
        .max_transmit_size(MAX_TRANSMIT_SIZE)
        .do_px()
        .prune_peers(16)
        .prune_backoff(Duration::from_secs(60))
        .build()
        .map_err(|e| e.to_string())?;
    let mut behaviour = gossipsub::Behaviour::new(MessageAuthenticity::Anonymous, config)?;
    behaviour.with_peer_score(peer_score_params(mode), thresholds())?;
    Ok(behaviour)
}

pub fn thresholds() -> PeerScoreThresholds {
    PeerScoreThresholds {
        gossip_threshold: GOSSIP_THRESHOLD,
        publish_threshold: PUBLISH_THRESHOLD,
        graylist_threshold: GRAYLIST_THRESHOLD,
        accept_px_threshold: ACCEPT_PX_THRESHOLD,
        opportunistic_graft_threshold: OPPORTUNISTIC_GRAFT_THRESHOLD,
    }
}

/// Global scoring parameters. In `tor` mode every inbound peer appears as 127.0.0.1, so IP
/// colocation scoring is off; in `clearnet` mode it stays on with loopback whitelisted.
pub fn peer_score_params(mode: NetworkMode) -> PeerScoreParams {
    let mut p = PeerScoreParams::default();
    match mode {
        NetworkMode::Tor => p.ip_colocation_factor_weight = 0.0,
        NetworkMode::Clearnet => {
            p.ip_colocation_factor_whitelist = HashSet::from([IpAddr::V4(Ipv4Addr::LOCALHOST), IpAddr::V6(Ipv6Addr::LOCALHOST)]);
        }
    }
    p
}

/// Per-topic parameters (applied to every market topic the node joins).
///
/// - P1 time in mesh, P2 first deliveries: small positive weights.
/// - P3/P3b mesh delivery penalties: off until real (Tor) delivery timings are measured.
/// - P4 invalid messages: strong negative weight; three rejected messages graylist a peer.
pub fn topic_score_params() -> TopicScoreParams {
    TopicScoreParams {
        topic_weight: 1.0,
        time_in_mesh_weight: 0.01,
        time_in_mesh_quantum: Duration::from_secs(1),
        time_in_mesh_cap: 3600.0,
        first_message_deliveries_weight: 0.5,
        first_message_deliveries_decay: 0.9,
        first_message_deliveries_cap: 100.0,
        mesh_message_deliveries_weight: 0.0,
        mesh_failure_penalty_weight: 0.0,
        invalid_message_deliveries_weight: -10.0,
        invalid_message_deliveries_decay: 0.99,
        ..TopicScoreParams::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_in_both_modes() {
        for mode in [NetworkMode::Tor, NetworkMode::Clearnet] {
            let mut b = build(mode).unwrap();
            b.set_topic_params(topic("KAS-BTC"), topic_score_params()).unwrap();
        }
        assert!(topic_score_params().validate().is_ok());
    }

    #[test]
    fn message_id_is_content_hash() {
        assert_eq!(message_id(b"a"), message_id(b"a"));
        assert_ne!(message_id(b"a"), message_id(b"b"));
        assert_eq!(message_id(b"a").0.len(), 20);
    }
}
