//! Latency emulation profiles, applied with `tc qdisc ... netem` on each container's `eth0`
//! (egress), so a connection between two nodes sees the sum of both nodes' delays.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum NetemProfile {
    /// No shaping: the Docker bridge (sub-millisecond).
    Off,
    /// A continental internet path: 20–60 ms one way per node, 0.1 % loss.
    Wan,
    /// Tor-like: 150–450 ms one way per node (RTT 0.3–0.9 s between two nodes, plus the
    /// handshakes), 0.5 % loss, 2 Mbit/s per node. Mimics an onion-service circuit.
    Tor,
}

impl NetemProfile {
    /// `netem` arguments for node `index`, or `None` for no shaping.
    ///
    /// Each node gets a fixed delay drawn deterministically from the profile's range instead of
    /// per-packet jitter: jitter reorders TCP segments, which a Tor circuit never does, while a
    /// per-node delay still gives every pair of nodes a different round-trip time.
    pub fn netem_args(self, index: usize) -> Option<String> {
        let spread = |lo: u64, hi: u64| lo + (splitmix(index as u64) % (hi - lo + 1));
        match self {
            NetemProfile::Off => None,
            NetemProfile::Wan => Some(format!("delay {}ms 2ms loss 0.1%", spread(20, 60))),
            NetemProfile::Tor => Some(format!("delay {}ms 5ms loss 0.5% rate 2mbit", spread(150, 450))),
        }
    }

    pub fn is_tor_like(self) -> bool {
        self == NetemProfile::Tor
    }
}

impl std::fmt::Display for NetemProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            NetemProfile::Off => "off",
            NetemProfile::Wan => "wan",
            NetemProfile::Tor => "tor",
        })
    }
}

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_stay_in_range_and_vary() {
        let delays: Vec<u64> = (0..100)
            .map(|i| {
                let a = NetemProfile::Tor.netem_args(i).unwrap();
                a.split_whitespace().nth(1).unwrap().trim_end_matches("ms").parse().unwrap()
            })
            .collect();
        assert!(delays.iter().all(|d| (150..=450).contains(d)));
        assert!(delays.iter().collect::<std::collections::HashSet<_>>().len() > 50);
        assert_eq!(NetemProfile::Off.netem_args(3), None);
    }
}
