//! Dial-only libp2p transport that reaches `/onion3` addresses through an external SOCKS5 proxy
//! (C Tor or Arti). Names are resolved inside Tor; this transport never resolves anything locally.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::future::{BoxFuture, FutureExt, Pending};
use libp2p::core::transport::{DialOpts, ListenerId, TransportError, TransportEvent};
use libp2p::core::{Multiaddr, Transport};
use libp2p::multiaddr::Protocol;
use tokio::net::TcpStream;
use tokio_socks::tcp::Socks5Stream;
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt};

use crate::mode::onion3_host_port;

/// Password sent with stream-isolation usernames. Tor isolates on username+password.
const ISOLATION_PASSWORD: &str = "p2p-market-discovery";

#[derive(Debug, Clone)]
pub struct Socks5Transport {
    proxy: SocketAddr,
    stream_isolation: bool,
}

impl Socks5Transport {
    pub fn new(proxy: SocketAddr, stream_isolation: bool) -> Self {
        Self { proxy, stream_isolation }
    }
}

/// The SOCKS target and isolation username for an `/onion3/<addr>:<port>[/p2p/<id>]` address.
pub(crate) fn socks_target(addr: &Multiaddr) -> Option<((String, u16), Option<String>)> {
    let mut iter = addr.iter();
    let target = match iter.next()? {
        Protocol::Onion3(onion) => onion3_host_port(&onion),
        _ => return None,
    };
    let peer = match iter.next() {
        None => None,
        Some(Protocol::P2p(peer)) => Some(peer.to_string()),
        Some(_) => return None,
    };
    if iter.next().is_some() {
        return None;
    }
    Some((target, peer))
}

impl Transport for Socks5Transport {
    type Output = Compat<Socks5Stream<TcpStream>>;
    type Error = io::Error;
    type ListenerUpgrade = Pending<Result<Self::Output, Self::Error>>;
    type Dial = BoxFuture<'static, Result<Self::Output, Self::Error>>;

    fn listen_on(&mut self, _id: ListenerId, addr: Multiaddr) -> Result<(), TransportError<Self::Error>> {
        Err(TransportError::MultiaddrNotSupported(addr))
    }

    fn remove_listener(&mut self, _id: ListenerId) -> bool {
        false
    }

    fn dial(&mut self, addr: Multiaddr, _opts: DialOpts) -> Result<Self::Dial, TransportError<Self::Error>> {
        let Some((target, peer)) = socks_target(&addr) else {
            return Err(TransportError::MultiaddrNotSupported(addr));
        };
        let proxy = self.proxy;
        // A distinct username per remote peer makes Tor build a separate circuit for it.
        let username = self.stream_isolation.then(|| peer.unwrap_or_else(|| hex::encode(rand::random::<[u8; 8]>())));
        Ok(async move {
            let stream = match username {
                Some(user) => Socks5Stream::connect_with_password(proxy, target, &user, ISOLATION_PASSWORD).await,
                None => Socks5Stream::connect(proxy, target).await,
            }
            .map_err(io::Error::other)?;
            Ok(stream.compat())
        }
        .boxed())
    }

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<TransportEvent<Self::ListenerUpgrade, Self::Error>> {
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mode::{onion3_label_for_pubkey, parse_onion_host_port, with_peer_id};

    #[test]
    fn maps_onion3_to_socks_target() {
        let label = onion3_label_for_pubkey(&[3; 32]);
        let addr = parse_onion_host_port(&format!("{label}.onion:4001")).unwrap();
        let ((host, port), peer) = socks_target(&addr).unwrap();
        assert_eq!(host, format!("{label}.onion"));
        assert_eq!(port, 4001);
        assert!(peer.is_none());
        let pid = libp2p::PeerId::random();
        let (_, peer) = socks_target(&with_peer_id(&addr, pid)).unwrap();
        assert_eq!(peer, Some(pid.to_string()));
        assert!(socks_target(&"/ip4/1.2.3.4/tcp/1".parse().unwrap()).is_none());
        assert!(socks_target(&"/dns/x.onion/tcp/1".parse().unwrap()).is_none());
    }

    #[test]
    fn refuses_to_listen_and_non_onion_dials() {
        let mut t = Socks5Transport::new("127.0.0.1:9050".parse().unwrap(), true);
        let addr: Multiaddr = "/ip4/127.0.0.1/tcp/1".parse().unwrap();
        assert!(matches!(t.listen_on(ListenerId::next(), addr.clone()), Err(TransportError::MultiaddrNotSupported(_))));
        let opts = DialOpts { role: libp2p::core::Endpoint::Dialer, port_use: libp2p::core::transport::PortUse::New };
        assert!(matches!(t.dial(addr, opts), Err(TransportError::MultiaddrNotSupported(_))));
    }
}
