//! Network modes and the single address filter used by every component that stores, advertises
//! or dials an address.

use std::borrow::Cow;
use std::fmt;
use std::net::IpAddr;

use libp2p::multiaddr::{Onion3Addr, Protocol};
use libp2p::{Multiaddr, PeerId};
use serde::{Deserialize, Serialize};
use sha3::{Digest, Sha3_256};

/// The single network mode a node runs in. A node never mixes the two.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkMode {
    /// Tor onion services only: dials through SOCKS5, listens on loopback behind an onion service.
    Tor,
    /// Plain TCP over IPv4/IPv6/DNS.
    Clearnet,
}

impl fmt::Display for NetworkMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NetworkMode::Tor => f.write_str("tor"),
            NetworkMode::Clearnet => f.write_str("clearnet"),
        }
    }
}

/// Returns whether `addr` may be stored, advertised or dialed in `mode`.
///
/// Accepted shapes (an optional trailing `/p2p/<peer id>` is allowed in both modes):
/// - `tor`: `/onion3/<56 chars>:<port>`
/// - `clearnet`: `/ip4/<ip>/tcp/<port>`, `/ip6/<ip>/tcp/<port>`, `/dns{,4,6}/<name>/tcp/<port>`,
///   with a non-zero port and an IP that is neither unspecified nor multicast.
pub fn address_allowed(mode: NetworkMode, addr: &Multiaddr) -> bool {
    let mut iter = addr.iter();
    let transport_ok = match (mode, iter.next()) {
        (NetworkMode::Tor, Some(Protocol::Onion3(onion))) => onion.port() != 0 && onion3_checksum_ok(onion.hash()),
        (NetworkMode::Clearnet, Some(Protocol::Ip4(ip))) => ip_ok(IpAddr::V4(ip)) && tcp_port_ok(iter.next()),
        (NetworkMode::Clearnet, Some(Protocol::Ip6(ip))) => ip_ok(IpAddr::V6(ip)) && tcp_port_ok(iter.next()),
        (NetworkMode::Clearnet, Some(Protocol::Dns(name) | Protocol::Dns4(name) | Protocol::Dns6(name))) => {
            !name.is_empty() && !name.ends_with(".onion") && tcp_port_ok(iter.next())
        }
        _ => false,
    };
    if !transport_ok {
        return false;
    }
    match iter.next() {
        None => true,
        Some(Protocol::P2p(_)) => iter.next().is_none(),
        Some(_) => false,
    }
}

fn ip_ok(ip: IpAddr) -> bool {
    !ip.is_unspecified() && !ip.is_multicast()
}

fn tcp_port_ok(p: Option<Protocol<'_>>) -> bool {
    matches!(p, Some(Protocol::Tcp(port)) if port != 0)
}

/// Returns the peer id of a trailing `/p2p/<peer id>` component, if any.
pub fn peer_id_of(addr: &Multiaddr) -> Option<PeerId> {
    addr.iter().find_map(|p| match p {
        Protocol::P2p(id) => Some(id),
        _ => None,
    })
}

/// Removes a trailing `/p2p/<peer id>` component.
pub fn without_peer_id(addr: &Multiaddr) -> Multiaddr {
    addr.iter().filter(|p| !matches!(p, Protocol::P2p(_))).collect()
}

/// Appends `/p2p/<peer>` unless the address already ends with one.
pub fn with_peer_id(addr: &Multiaddr, peer: PeerId) -> Multiaddr {
    let base = without_peer_id(addr);
    base.with(Protocol::P2p(peer))
}

const ONION3_VERSION: u8 = 0x03;

fn onion3_checksum_ok(raw: &[u8; 35]) -> bool {
    let (pubkey, rest) = raw.split_at(32);
    let (checksum, version) = rest.split_at(2);
    if version[0] != ONION3_VERSION {
        return false;
    }
    let mut hasher = Sha3_256::new();
    hasher.update(b".onion checksum");
    hasher.update(pubkey);
    hasher.update([ONION3_VERSION]);
    let digest = hasher.finalize();
    digest[..2] == *checksum
}

/// Decodes the 56-character base32 label of a v3 onion address (without `.onion`) and checks its
/// version byte and checksum.
pub fn decode_onion3_label(label: &str) -> Option<[u8; 35]> {
    if label.len() != 56 {
        return None;
    }
    let upper = label.to_ascii_uppercase();
    let bytes = data_encoding::BASE32_NOPAD.decode(upper.as_bytes()).ok()?;
    let raw: [u8; 35] = bytes.try_into().ok()?;
    onion3_checksum_ok(&raw).then_some(raw)
}

/// Encodes the 35 raw bytes of a v3 onion address as its lower-case base32 label.
pub fn encode_onion3_label(raw: &[u8; 35]) -> String {
    data_encoding::BASE32_NOPAD.encode(raw).to_ascii_lowercase()
}

/// Builds the onion label for an Ed25519 public key (used by tests and tools).
pub fn onion3_label_for_pubkey(pubkey: &[u8; 32]) -> String {
    let mut hasher = Sha3_256::new();
    hasher.update(b".onion checksum");
    hasher.update(pubkey);
    hasher.update([ONION3_VERSION]);
    let digest = hasher.finalize();
    let mut raw = [0u8; 35];
    raw[..32].copy_from_slice(pubkey);
    raw[32..34].copy_from_slice(&digest[..2]);
    raw[34] = ONION3_VERSION;
    encode_onion3_label(&raw)
}

/// Parses `<56 chars>.onion:<port>` into an `/onion3/<label>:<port>` multiaddr.
pub fn parse_onion_host_port(s: &str) -> Option<Multiaddr> {
    let (host, port) = s.rsplit_once(':')?;
    let port: u16 = port.parse().ok().filter(|p| *p != 0)?;
    let label = host.strip_suffix(".onion")?;
    let raw = decode_onion3_label(label)?;
    Some(Multiaddr::empty().with(Protocol::Onion3(Onion3Addr::from((raw, port)))))
}

/// Returns `<label>.onion` and the port of an `/onion3` component.
pub fn onion3_host_port(onion: &Onion3Addr<'_>) -> (String, u16) {
    (format!("{}.onion", encode_onion3_label(onion.hash())), onion.port())
}

/// Validates the maker's swap endpoint (where takers reach the maker, satkas `swap_endpoint`).
///
/// Accepted: an optional `http://` or `https://` scheme, then a host, an optional `:port` and an
/// optional path; printable ASCII, no whitespace, at most 256 bytes. In `tor` mode the host MUST
/// be a valid v3 onion name; in `clearnet` mode it MUST NOT be an onion name.
pub fn swap_endpoint_allowed(mode: NetworkMode, endpoint: &str) -> bool {
    if endpoint.is_empty() || endpoint.len() > 256 || !endpoint.bytes().all(|b| b.is_ascii_graphic()) {
        return false;
    }
    let rest = endpoint.strip_prefix("http://").or_else(|| endpoint.strip_prefix("https://")).unwrap_or(endpoint);
    let authority = rest.split('/').next().unwrap_or_default();
    let host: Cow<'_, str> = match authority.rsplit_once(':') {
        Some((h, port)) if !h.contains(']') || h.ends_with(']') => {
            if port.parse::<u16>().map(|p| p == 0).unwrap_or(true) {
                return false;
            }
            Cow::Borrowed(h)
        }
        _ => Cow::Borrowed(authority),
    };
    if host.is_empty() {
        return false;
    }
    let host = host.to_ascii_lowercase();
    match host.strip_suffix(".onion") {
        Some(label) => mode == NetworkMode::Tor && decode_onion3_label(label).is_some(),
        None => mode == NetworkMode::Clearnet,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn onion_label() -> String {
        onion3_label_for_pubkey(&[7u8; 32])
    }

    #[test]
    fn onion_label_roundtrip() {
        let label = onion_label();
        assert_eq!(label.len(), 56);
        let raw = decode_onion3_label(&label).unwrap();
        assert_eq!(encode_onion3_label(&raw), label);
        // A flipped character breaks the checksum.
        let mut bad = label.clone().into_bytes();
        bad[0] = if bad[0] == b'a' { b'b' } else { b'a' };
        assert!(decode_onion3_label(std::str::from_utf8(&bad).unwrap()).is_none());
    }

    #[test]
    fn tor_mode_accepts_only_onion() {
        let onion = parse_onion_host_port(&format!("{}.onion:4001", onion_label())).unwrap();
        assert!(address_allowed(NetworkMode::Tor, &onion));
        assert!(!address_allowed(NetworkMode::Clearnet, &onion));
        let with_peer = with_peer_id(&onion, PeerId::random());
        assert!(address_allowed(NetworkMode::Tor, &with_peer));
        for a in ["/ip4/1.2.3.4/tcp/4001", "/ip6/::1/tcp/1", "/dns/example.com/tcp/1"] {
            assert!(!address_allowed(NetworkMode::Tor, &a.parse().unwrap()), "{a}");
        }
    }

    #[test]
    fn clearnet_mode_rules() {
        for a in ["/ip4/1.2.3.4/tcp/4001", "/ip4/127.0.0.1/tcp/4001", "/ip6/::1/tcp/1", "/dns4/example.com/tcp/1"] {
            assert!(address_allowed(NetworkMode::Clearnet, &a.parse().unwrap()), "{a}");
        }
        for a in [
            "/ip4/0.0.0.0/tcp/4001",
            "/ip4/1.2.3.4/tcp/0",
            "/ip4/1.2.3.4/udp/4001/quic-v1",
            "/ip4/1.2.3.4",
            "/ip4/224.0.0.1/tcp/1",
            "/dns/foo.onion/tcp/1",
            "/ip4/1.2.3.4/tcp/1/tcp/2",
        ] {
            assert!(!address_allowed(NetworkMode::Clearnet, &a.parse().unwrap()), "{a}");
        }
    }

    #[test]
    fn swap_endpoints() {
        let onion = format!("{}.onion", onion_label());
        assert!(swap_endpoint_allowed(NetworkMode::Tor, &onion));
        assert!(swap_endpoint_allowed(NetworkMode::Tor, &format!("http://{onion}:8080/swap")));
        assert!(!swap_endpoint_allowed(NetworkMode::Clearnet, &onion));
        assert!(swap_endpoint_allowed(NetworkMode::Clearnet, "swap.example.com"));
        assert!(swap_endpoint_allowed(NetworkMode::Clearnet, "https://swap.example.com:8443/api"));
        assert!(!swap_endpoint_allowed(NetworkMode::Tor, "swap.example.com"));
        assert!(!swap_endpoint_allowed(NetworkMode::Clearnet, ""));
        assert!(!swap_endpoint_allowed(NetworkMode::Clearnet, "has space.com"));
        assert!(!swap_endpoint_allowed(NetworkMode::Clearnet, "host:0"));
        assert!(!swap_endpoint_allowed(NetworkMode::Tor, "bad.onion"));
    }
}
