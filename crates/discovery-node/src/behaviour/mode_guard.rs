//! `ModeGuard`: denies outbound connections to addresses that are not allowed in the node's
//! network mode, whatever behaviour asked for the dial. Together with the transport-level
//! [`DialGuard`](crate::transport::DialGuard) this guarantees a disallowed address is never dialed.
//!
//! It also enforces the dial budget: once the node holds `dial_limit` connections, further
//! outbound dials (from Kademlia queries or GossipSub peer exchange) are refused, so outbound
//! connections cannot crowd out the room kept for joining nodes. The node's own maintenance
//! dials only happen below `min_peers`, well under the limit.

use std::convert::Infallible;
use std::fmt;
use std::task::{Context, Poll};

use libp2p::core::Endpoint;
use libp2p::core::transport::PortUse;
use libp2p::swarm::{
    ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour, THandler, THandlerInEvent, THandlerOutEvent, ToSwarm, dummy,
};
use libp2p::{Multiaddr, PeerId};

use crate::mode::{NetworkMode, address_allowed};

#[derive(Debug)]
pub struct ModeGuard {
    mode: NetworkMode,
    dial_limit: Option<usize>,
    established: usize,
}

impl ModeGuard {
    pub fn new(mode: NetworkMode) -> Self {
        Self { mode, dial_limit: None, established: 0 }
    }

    /// Refuses outbound dials while `limit` or more connections are established.
    pub fn with_dial_limit(mut self, limit: usize) -> Self {
        self.dial_limit = Some(limit);
        self
    }
}

/// Reason an outbound dial was refused: the node already has enough connections.
#[derive(Debug)]
pub struct DialBudgetExhausted {
    pub established: usize,
}

impl fmt::Display for DialBudgetExhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} connections established: not dialing more", self.established)
    }
}

impl std::error::Error for DialBudgetExhausted {}

/// Reason a connection was denied by [`ModeGuard`].
#[derive(Debug)]
pub struct DisallowedAddress {
    pub mode: NetworkMode,
    pub addr: Multiaddr,
}

impl fmt::Display for DisallowedAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "address {} is not allowed in {} mode", self.addr, self.mode)
    }
}

impl std::error::Error for DisallowedAddress {}

impl NetworkBehaviour for ModeGuard {
    type ConnectionHandler = dummy::ConnectionHandler;
    type ToSwarm = Infallible;

    fn handle_established_inbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        _peer: PeerId,
        _local_addr: &Multiaddr,
        _remote_addr: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(dummy::ConnectionHandler)
    }

    fn handle_pending_outbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        _maybe_peer: Option<PeerId>,
        addresses: &[Multiaddr],
        _effective_role: Endpoint,
    ) -> Result<Vec<Multiaddr>, ConnectionDenied> {
        if let Some(bad) = addresses.iter().find(|a| !address_allowed(self.mode, a)) {
            return Err(ConnectionDenied::new(DisallowedAddress { mode: self.mode, addr: bad.clone() }));
        }
        if self.dial_limit.is_some_and(|limit| self.established >= limit) {
            return Err(ConnectionDenied::new(DialBudgetExhausted { established: self.established }));
        }
        Ok(vec![])
    }

    fn handle_established_outbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        _peer: PeerId,
        addr: &Multiaddr,
        _role_override: Endpoint,
        _port_use: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        if !address_allowed(self.mode, addr) {
            return Err(ConnectionDenied::new(DisallowedAddress { mode: self.mode, addr: addr.clone() }));
        }
        Ok(dummy::ConnectionHandler)
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        match event {
            FromSwarm::ConnectionEstablished(_) => self.established += 1,
            FromSwarm::ConnectionClosed(_) => self.established = self.established.saturating_sub(1),
            _ => {}
        }
    }

    fn on_connection_handler_event(&mut self, _peer_id: PeerId, _connection_id: ConnectionId, event: THandlerOutEvent<Self>) {
        match event {}
    }

    fn poll(&mut self, _cx: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn denies_disallowed_addresses() {
        let mut g = ModeGuard::new(NetworkMode::Tor);
        let ip: Multiaddr = "/ip4/1.2.3.4/tcp/1".parse().unwrap();
        let id = ConnectionId::new_unchecked(1);
        assert!(g.handle_pending_outbound_connection(id, None, std::slice::from_ref(&ip), Endpoint::Dialer).is_err());
        assert!(g.handle_established_outbound_connection(id, PeerId::random(), &ip, Endpoint::Dialer, PortUse::New).is_err());
        let mut c = ModeGuard::new(NetworkMode::Clearnet);
        assert!(c.handle_pending_outbound_connection(id, None, std::slice::from_ref(&ip), Endpoint::Dialer).is_ok());
        assert!(c.handle_established_outbound_connection(id, PeerId::random(), &ip, Endpoint::Dialer, PortUse::New).is_ok());
    }

    #[test]
    fn dial_budget() {
        let mut g = ModeGuard::new(NetworkMode::Clearnet).with_dial_limit(2);
        let ip: Multiaddr = "/ip4/1.2.3.4/tcp/1".parse().unwrap();
        let id = ConnectionId::new_unchecked(1);
        g.established = 1;
        assert!(g.handle_pending_outbound_connection(id, None, std::slice::from_ref(&ip), Endpoint::Dialer).is_ok());
        g.established = 2;
        assert!(g.handle_pending_outbound_connection(id, None, std::slice::from_ref(&ip), Endpoint::Dialer).is_err());
        // Inbound connections are not affected.
        assert!(g.handle_established_inbound_connection(id, PeerId::random(), &ip, &ip).is_ok());
    }
}
