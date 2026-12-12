//! Tor mode end to end against a local SOCKS5 test server that maps fake onion names to the
//! nodes' loopback listeners (standing in for the Tor daemon and its onion services).

mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use offer_node::mode::onion3_label_for_pubkey;
use offer_node::{Config, KeyType, MakerSigningKey, Node, NodeError, NodeHandle};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Clone)]
struct SocksRequest {
    target: String,
    username: Option<String>,
}

#[derive(Clone, Default)]
struct FakeTor {
    routes: Arc<Mutex<HashMap<String, SocketAddr>>>,
    log: Arc<Mutex<Vec<SocksRequest>>>,
}

impl FakeTor {
    async fn start() -> (Self, SocketAddr) {
        let fake = FakeTor::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let f = fake.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { continue };
                let f = f.clone();
                tokio::spawn(async move {
                    let _ = f.handle(stream).await;
                });
            }
        });
        (fake, addr)
    }

    fn route(&self, onion_host_port: &str, to: SocketAddr) {
        self.routes.lock().unwrap().insert(onion_host_port.to_string(), to);
    }

    /// Minimal RFC 1928 server: no-auth or username/password (RFC 1929), CONNECT with a domain.
    async fn handle(&self, mut s: TcpStream) -> std::io::Result<()> {
        let mut head = [0u8; 2];
        s.read_exact(&mut head).await?;
        let mut methods = vec![0u8; head[1] as usize];
        s.read_exact(&mut methods).await?;
        let username = if methods.contains(&2) {
            s.write_all(&[5, 2]).await?;
            let mut v = [0u8; 2];
            s.read_exact(&mut v).await?;
            let mut user = vec![0u8; v[1] as usize];
            s.read_exact(&mut user).await?;
            let mut plen = [0u8; 1];
            s.read_exact(&mut plen).await?;
            let mut pass = vec![0u8; plen[0] as usize];
            s.read_exact(&mut pass).await?;
            s.write_all(&[1, 0]).await?;
            Some(String::from_utf8_lossy(&user).into_owned())
        } else {
            s.write_all(&[5, 0]).await?;
            None
        };
        let mut req = [0u8; 4];
        s.read_exact(&mut req).await?;
        let target = match req[3] {
            3 => {
                let mut len = [0u8; 1];
                s.read_exact(&mut len).await?;
                let mut name = vec![0u8; len[0] as usize];
                s.read_exact(&mut name).await?;
                let mut port = [0u8; 2];
                s.read_exact(&mut port).await?;
                format!("{}:{}", String::from_utf8_lossy(&name), u16::from_be_bytes(port))
            }
            other => format!("<address type {other}>"),
        };
        self.log.lock().unwrap().push(SocksRequest { target: target.clone(), username });
        let route = self.routes.lock().unwrap().get(&target).copied();
        let Some(to) = route else {
            s.write_all(&[5, 4, 0, 1, 0, 0, 0, 0, 0, 0]).await?; // host unreachable
            return Ok(());
        };
        let mut upstream = TcpStream::connect(to).await?;
        s.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).await?;
        tokio::io::copy_bidirectional(&mut s, &mut upstream).await?;
        Ok(())
    }
}

struct TorNode {
    node: Node,
    handle: NodeHandle,
    onion_host: String,
    _dir: tempfile::TempDir,
}

async fn start_tor_node(fake: &FakeTor, socks: SocketAddr, bootstrap: &[String]) -> Result<TorNode, NodeError> {
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let label = onion3_label_for_pubkey(&rand::random::<[u8; 32]>());
    let onion_host = format!("{label}.onion");
    fake.route(&format!("{onion_host}:4001"), format!("127.0.0.1:{port}").parse().unwrap());
    let toml = format!(
        r#"
network_mode = "tor"
data_dir = "{}"
[tor]
socks_proxy = "{socks}"
onion_address = "{onion_host}:4001"
onion_listen = "127.0.0.1:{port}"
[bootstrap]
peers = {bootstrap:?}
[connections]
min_peers = 2
min_outbound = 1
[markets]
subscribe = ["{MARKET}"]
"#,
        dir.path().display()
    );
    let config = Config::from_toml_str(&toml)?;
    let (node, handle) = Node::start(config).await?;
    Ok(TorNode { node, handle, onion_host, _dir: dir })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tor_mode_propagates_through_socks5_only() {
    init_tracing();
    let (fake, socks) = FakeTor::start().await;
    let a = start_tor_node(&fake, socks, &[]).await.unwrap();
    let a_addr = format!("/onion3/{}:4001/p2p/{}", a.onion_host.trim_end_matches(".onion"), a.handle.peer_id());
    let b = start_tor_node(&fake, socks, &[a_addr]).await.unwrap();

    // Contact addresses are the onion address only.
    let contact = b.handle.contact_addresses();
    assert_eq!(contact.len(), 1);
    assert!(contact[0].to_string().starts_with("/onion3/"), "{}", contact[0]);

    let mesh_ok = wait_for(Duration::from_secs(20), || async {
        let sa = a.handle.status().await.unwrap();
        let sb = b.handle.status().await.unwrap();
        [sa, sb].iter().all(|s| s.mesh.iter().any(|m| m.mesh_peers >= 1))
    })
    .await;
    assert!(mesh_ok, "tor nodes did not form a mesh");

    let key = MakerSigningKey::generate(KeyType::Secp256k1Schnorr);
    let mut book = sample_book(MARKET, b.handle.now_ms(), 1, 180_000);
    book.swap_endpoint = b.onion_host.clone();
    book.contact = contact.iter().map(|c| c.to_string()).collect();
    b.handle.publish_book(book, &key).await.unwrap();
    let got = wait_for(Duration::from_secs(5), || async { a.handle.offers(MARKET).await.unwrap().len() == 1 }).await;
    assert!(got, "offer did not cross the tor link");
    let payload = a.handle.offers(MARKET).await.unwrap()[0].to_satkas_payload();
    assert_eq!(payload["onion"], b.onion_host);

    // A clearnet swap endpoint is refused in tor mode.
    let mut clear = sample_book(MARKET, b.handle.now_ms(), 2, 180_000);
    clear.swap_endpoint = "swap.example.com".into();
    assert!(matches!(b.handle.publish_book(clear, &key).await, Err(NodeError::Validation(_))));

    // Every outbound connection went through SOCKS to an onion name, with a per-peer username
    // (stream isolation).
    let log = fake.log.lock().unwrap().clone();
    assert!(!log.is_empty());
    for r in &log {
        assert!(r.target.contains(".onion:"), "non-onion SOCKS target {r:?}");
    }
    let a_id = a.handle.peer_id().to_string();
    assert!(log.iter().any(|r| r.username.as_deref() == Some(a_id.as_str())), "no isolated stream to A: {log:?}");

    // Manual dials to clearnet addresses are refused in tor mode.
    assert!(b.handle.dial("/ip4/127.0.0.1/tcp/1".parse().unwrap()).await.is_err());

    a.node.shutdown().await.unwrap();
    b.node.shutdown().await.unwrap();
}

#[tokio::test]
async fn tor_mode_refuses_to_start_without_socks_proxy() {
    let fake = FakeTor::default();
    let closed: SocketAddr = format!("127.0.0.1:{}", free_port()).parse().unwrap();
    match start_tor_node(&fake, closed, &[]).await {
        Err(NodeError::SocksUnreachable { .. }) => {}
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("node started without a SOCKS proxy"),
    }
}
