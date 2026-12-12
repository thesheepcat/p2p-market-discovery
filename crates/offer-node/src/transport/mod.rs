//! Transport assembly per network mode.
//!
//! - `clearnet`: TCP + DNS, every dial checked by [`address_allowed`].
//! - `tor`: a TCP listener on loopback that can never dial, plus the SOCKS5 transport for
//!   `/onion3` dials. No other path can open an outbound connection.
//!
//! Every stream is upgraded with Noise and Yamux.

pub mod socks5;

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::{AsyncRead, AsyncWrite};
use libp2p::core::muxing::StreamMuxerBox;
use libp2p::core::transport::{Boxed, DialOpts, ListenerId, TransportError, TransportEvent};
use libp2p::core::upgrade::Version;
use libp2p::core::{Multiaddr, Transport};
use libp2p::{PeerId, dns, identity::Keypair, noise, tcp, yamux};

use crate::config::Resolved;
use crate::error::NodeError;
use crate::mode::{NetworkMode, address_allowed};

pub use socks5::Socks5Transport;

/// The node's full transport.
pub type NodeTransport = Boxed<(PeerId, StreamMuxerBox)>;

/// Wraps a transport and refuses every dial to an address that is not allowed in `mode`
/// (or every dial at all, for a listen-only transport).
#[derive(Debug)]
pub struct DialGuard<T> {
    inner: T,
    mode: NetworkMode,
    can_dial: bool,
}

impl<T> DialGuard<T> {
    pub fn new(mode: NetworkMode, inner: T) -> Self {
        Self { inner, mode, can_dial: true }
    }

    pub fn listen_only(mode: NetworkMode, inner: T) -> Self {
        Self { inner, mode, can_dial: false }
    }
}

impl<T: Transport + Unpin> Transport for DialGuard<T> {
    type Output = T::Output;
    type Error = T::Error;
    type ListenerUpgrade = T::ListenerUpgrade;
    type Dial = T::Dial;

    fn listen_on(&mut self, id: ListenerId, addr: Multiaddr) -> Result<(), TransportError<Self::Error>> {
        self.inner.listen_on(id, addr)
    }

    fn remove_listener(&mut self, id: ListenerId) -> bool {
        self.inner.remove_listener(id)
    }

    fn dial(&mut self, addr: Multiaddr, opts: DialOpts) -> Result<Self::Dial, TransportError<Self::Error>> {
        if !self.can_dial || !address_allowed(self.mode, &addr) {
            tracing::debug!(%addr, mode = %self.mode, "transport guard refused dial");
            return Err(TransportError::MultiaddrNotSupported(addr));
        }
        self.inner.dial(addr, opts)
    }

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<TransportEvent<Self::ListenerUpgrade, Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll(cx)
    }
}

fn secure<T>(transport: T, key: &Keypair, timeout: Duration) -> Result<NodeTransport, NodeError>
where
    T: Transport + Send + Unpin + 'static,
    T::Output: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    T::Error: Send + Sync + 'static,
    T::Dial: Send + 'static,
    T::ListenerUpgrade: Send + 'static,
{
    let noise = noise::Config::new(key).map_err(|e| NodeError::Transport(e.to_string()))?;
    Ok(transport
        .upgrade(Version::V1Lazy)
        .authenticate(noise)
        .multiplex(yamux::Config::default())
        .timeout(timeout)
        .map(|(peer, muxer), _| (peer, StreamMuxerBox::new(muxer)))
        .boxed())
}

/// Builds the transport for the configured mode.
pub fn build(key: &Keypair, cfg: &Resolved) -> Result<NodeTransport, NodeError> {
    let tcp_config = tcp::Config::default().nodelay(true);
    match cfg.mode {
        NetworkMode::Clearnet => {
            let tcp = tcp::tokio::Transport::new(tcp_config);
            let dns = dns::tokio::Transport::system(tcp).map_err(|e| NodeError::Transport(format!("DNS resolver: {e}")))?;
            secure(DialGuard::new(NetworkMode::Clearnet, dns), key, Duration::from_secs(20))
        }
        NetworkMode::Tor => {
            let proxy = cfg.socks_proxy.ok_or_else(|| NodeError::Transport("tor mode without SOCKS proxy".into()))?;
            let listener = secure(
                DialGuard::listen_only(NetworkMode::Tor, tcp::tokio::Transport::new(tcp_config)),
                key,
                Duration::from_secs(60),
            )?;
            let socks = secure(Socks5Transport::new(proxy, cfg.stream_isolation), key, Duration::from_secs(60))?;
            Ok(listener.or_transport(socks).map(|either, _| either.into_inner()).boxed())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::core::transport::PortUse;

    fn opts() -> DialOpts {
        DialOpts { role: libp2p::core::Endpoint::Dialer, port_use: PortUse::New }
    }

    #[test]
    fn listen_only_guard_never_dials() {
        let mut t = DialGuard::listen_only(NetworkMode::Tor, tcp::tokio::Transport::new(tcp::Config::default()));
        let addr: Multiaddr = "/ip4/127.0.0.1/tcp/1".parse().unwrap();
        assert!(matches!(t.dial(addr, opts()), Err(TransportError::MultiaddrNotSupported(_))));
    }

    #[tokio::test]
    async fn clearnet_guard_refuses_disallowed() {
        let mut t = DialGuard::new(NetworkMode::Clearnet, tcp::tokio::Transport::new(tcp::Config::default()));
        let bad: Multiaddr = "/ip4/0.0.0.0/tcp/1".parse().unwrap();
        assert!(matches!(t.dial(bad, opts()), Err(TransportError::MultiaddrNotSupported(_))));
        let ok: Multiaddr = "/ip4/127.0.0.1/tcp/1".parse().unwrap();
        assert!(t.dial(ok, opts()).is_ok());
    }
}
