//! The testbed description (`testbed.json`) and its generation: node keys, node configs and,
//! for the Docker backend, the Compose file and the monitoring stack.

use std::fmt::Write as _;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use libp2p::identity::Keypair;
use serde::{Deserialize, Serialize};

use crate::netem::NetemProfile;

pub const DESCRIPTION_FILE: &str = "testbed.json";
pub const P2P_PORT: u16 = 4001;
/// Unix socket paths are limited to 108 bytes on Linux.
const MAX_SOCKET_PATH: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum BackendKind {
    /// One container per node on a Docker bridge network (Docker Compose).
    Docker,
    /// One `p2p-offers` process per node, each on its own 127.0.x.y address.
    Native,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSpec {
    pub name: String,
    pub index: usize,
    pub ip: Ipv4Addr,
    pub peer_id: String,
    /// Bootstrap node: every other node lists the core nodes as bootstrap peers.
    pub core: bool,
    /// Not started by `up`: used by the fresh-taker scenario.
    pub late: bool,
}

impl NodeSpec {
    pub fn multiaddr(&self) -> String {
        format!("/ip4/{}/tcp/{P2P_PORT}/p2p/{}", self.ip, self.peer_id)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Testbed {
    pub name: String,
    pub backend: BackendKind,
    /// Compose project name (Docker backend).
    pub project: String,
    pub image: String,
    pub market: String,
    pub netem: NetemProfile,
    pub min_peers: usize,
    pub min_outbound: usize,
    /// Outbound peer rotation period written to every node config (0 = off).
    #[serde(default = "default_rotation")]
    pub rotation_interval_secs: u64,
    /// The core nodes run as dedicated bootstrap nodes (`bootstrap_node = true`).
    #[serde(default)]
    pub bootstrap_mode: bool,
    pub nodes: Vec<NodeSpec>,
    /// Absolute path of the testbed directory (set when loading).
    #[serde(skip)]
    pub dir: PathBuf,
}

impl Testbed {
    pub fn load(dir: &Path) -> Result<Self> {
        let path = dir.join(DESCRIPTION_FILE);
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("reading {} (run `offer-testbed generate` first)", path.display()))?;
        let mut tb: Testbed = serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        tb.dir = std::fs::canonicalize(dir)?;
        Ok(tb)
    }

    pub fn node_dir(&self, node: &NodeSpec) -> PathBuf {
        self.dir.join("nodes").join(&node.name)
    }

    pub fn socket(&self, node: &NodeSpec) -> PathBuf {
        self.node_dir(node).join("node.sock")
    }

    pub fn cookie(&self, node: &NodeSpec) -> PathBuf {
        self.node_dir(node).join(".cookie")
    }

    pub fn node(&self, name: &str) -> Result<&NodeSpec> {
        self.nodes.iter().find(|n| n.name == name).with_context(|| format!("no node named {name}"))
    }

    /// Nodes `up` starts: everything except the late nodes.
    pub fn regular(&self) -> impl Iterator<Item = &NodeSpec> {
        self.nodes.iter().filter(|n| !n.late)
    }

    /// Whether `node` runs as a dedicated bootstrap node (joins no market).
    pub fn is_seed(&self, node: &NodeSpec) -> bool {
        self.bootstrap_mode && node.core
    }

    /// Regular nodes that join the market: the ones scenarios measure.
    pub fn members(&self) -> impl Iterator<Item = &NodeSpec> {
        self.regular().filter(|n| !self.is_seed(n))
    }

    pub fn results_dir(&self) -> PathBuf {
        self.dir.join("results")
    }

    pub fn container(&self, node_name: &str) -> String {
        format!("{}-{node_name}", self.project)
    }
}

fn default_rotation() -> u64 {
    2700
}

pub struct GenerateOptions {
    pub out: PathBuf,
    pub backend: BackendKind,
    pub nodes: usize,
    pub core: usize,
    pub late: usize,
    pub market: String,
    pub netem: NetemProfile,
    pub min_peers: usize,
    pub min_outbound: usize,
    pub rotation_interval_secs: u64,
    pub bootstrap_mode: bool,
    pub image: String,
    pub log_level: String,
    pub force: bool,
}

/// Address of node `i` (0-based): 10.77.x.y on the Docker network, 127.0.x.y natively.
fn node_ip(backend: BackendKind, i: usize) -> Ipv4Addr {
    let (a, b) = (1 + i / 250, 1 + i % 250);
    match backend {
        BackendKind::Docker => Ipv4Addr::new(10, 77, a as u8, b as u8),
        BackendKind::Native => Ipv4Addr::new(127, 0, a as u8, b as u8),
    }
}

pub const DOCKER_SUBNET: &str = "10.77.0.0/16";
pub const EXPORTER_IP: &str = "10.77.0.250";
pub const PROMETHEUS_IP: &str = "10.77.0.251";
pub const GRAFANA_IP: &str = "10.77.0.252";
pub const EXPORTER_PORT: u16 = 9500;

pub fn generate(o: &GenerateOptions) -> Result<Testbed> {
    let total = o.nodes + o.late;
    if o.nodes < 2 {
        bail!("at least 2 nodes are needed");
    }
    if total > 1000 {
        bail!("at most 1000 nodes (regular + late) are supported");
    }
    if o.core == 0 || o.core > o.nodes {
        bail!("--core must be between 1 and --nodes");
    }
    if o.rotation_interval_secs != 0 && o.rotation_interval_secs < 60 {
        bail!("--rotation-interval-secs must be 0 (off) or at least 60");
    }
    if o.min_outbound > o.min_peers {
        bail!("--min-outbound must not exceed --min-peers");
    }
    offer_node::offer::model::validate_market(&o.market).map_err(|e| anyhow::anyhow!("{e}"))?;
    if o.backend == BackendKind::Native && o.netem != NetemProfile::Off {
        bail!("latency emulation (--netem) needs the docker backend: it shapes each container's interface");
    }

    if o.out.join(DESCRIPTION_FILE).exists() {
        if !o.force {
            bail!("{} already holds a testbed: pass --force to replace it (stop it first with `down`)", o.out.display());
        }
        std::fs::remove_dir_all(o.out.join("nodes")).ok();
    }
    std::fs::create_dir_all(o.out.join("nodes"))?;
    let dir = std::fs::canonicalize(&o.out)?;
    let name = dir.file_name().and_then(|n| n.to_str()).unwrap_or("testbed").to_string();
    let project = format!(
        "p2p-{}",
        name.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '-' }).collect::<String>()
    );

    // Keys first: the core nodes' peer ids go into every config.
    let mut nodes = Vec::with_capacity(total);
    let mut keys = Vec::with_capacity(total);
    for i in 0..total {
        let key = Keypair::generate_ed25519();
        nodes.push(NodeSpec {
            name: format!("node-{i:03}"),
            index: i,
            ip: node_ip(o.backend, i),
            peer_id: key.public().to_peer_id().to_string(),
            core: i < o.core,
            late: i >= o.nodes,
        });
        keys.push(key);
    }

    let tb = Testbed {
        name,
        backend: o.backend,
        project,
        image: o.image.clone(),
        market: o.market.clone(),
        netem: o.netem,
        min_peers: o.min_peers,
        min_outbound: o.min_outbound,
        rotation_interval_secs: o.rotation_interval_secs,
        bootstrap_mode: o.bootstrap_mode,
        nodes,
        dir: dir.clone(),
    };

    for (node, key) in tb.nodes.iter().zip(&keys) {
        let ndir = tb.node_dir(node);
        std::fs::create_dir_all(&ndir)?;
        set_mode(&ndir, 0o700)?;
        write_private(&ndir.join("node.key"), &key.to_protobuf_encoding()?)?;
        std::fs::write(ndir.join("node.toml"), node_config(&tb, node, &o.log_level))?;
        let sock = tb.socket(node);
        if sock.as_os_str().len() > MAX_SOCKET_PATH {
            bail!(
                "socket path {} is longer than {MAX_SOCKET_PATH} bytes (Unix socket limit): choose a shorter --out",
                sock.display()
            );
        }
    }

    if o.backend == BackendKind::Docker {
        let (uid, gid) = owner_of(&dir)?;
        std::fs::write(dir.join("docker-compose.yml"), compose_file(&tb, uid, gid))?;
        std::fs::create_dir_all(dir.join("adversary"))?;
        write_monitoring(&dir)?;
    }
    std::fs::create_dir_all(tb.results_dir())?;
    std::fs::write(dir.join(DESCRIPTION_FILE), serde_json::to_string_pretty(&tb)?)?;
    Ok(tb)
}

fn node_config(tb: &Testbed, node: &NodeSpec, log_level: &str) -> String {
    let data_dir = match tb.backend {
        BackendKind::Docker => "/data".to_string(),
        BackendKind::Native => tb.node_dir(node).display().to_string(),
    };
    let bootstrap: Vec<String> =
        tb.nodes.iter().filter(|n| n.core && n.index != node.index).map(|n| format!("  \"{}\",", n.multiaddr())).collect();
    let mut s = String::new();
    let role = if tb.is_seed(node) {
        "dedicated bootstrap node"
    } else if node.core {
        "core"
    } else {
        "regular"
    };
    let _ = writeln!(s, "# Generated by offer-testbed for {} ({role}).", node.name);
    let seed = tb.is_seed(node);
    let _ = writeln!(s, "network_mode = \"clearnet\"");
    if seed {
        let _ = writeln!(s, "bootstrap_node = true");
    }
    let _ = writeln!(s, "data_dir = \"{data_dir}\"\n");
    let _ = writeln!(s, "[clearnet]");
    let _ = writeln!(s, "listen = [\"{}:{P2P_PORT}\"]", node.ip);
    let _ = writeln!(s, "public_address = \"/ip4/{}/tcp/{P2P_PORT}\"\n", node.ip);
    let _ = writeln!(s, "[bootstrap]\npeers = [\n{}\n]\n", bootstrap.join("\n"));
    let _ = writeln!(
        s,
        "[connections]\nmin_peers = {}\nmin_outbound = {}\nrotation_interval_secs = {}\n",
        tb.min_peers, tb.min_outbound, tb.rotation_interval_secs
    );
    if seed {
        let _ = writeln!(s, "[markets]\nsubscribe = []\n");
    } else {
        let _ = writeln!(s, "[markets]\nsubscribe = [\"{}\"]\n", tb.market);
    }
    // Metrics are read through the API (Metrics RPC); the HTTP endpoint stays off.
    let _ = writeln!(s, "[metrics]\nenabled = false\n");
    let _ = writeln!(s, "[log]\nlevel = \"{log_level}\"");
    s
}

fn compose_file(tb: &Testbed, uid: u32, gid: u32) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "# Generated by offer-testbed. Use `offer-testbed up|down|status|run` rather than editing.");
    let _ = writeln!(s, "name: {}\n", tb.project);
    let _ = writeln!(
        s,
        "x-node: &node\n  image: {image}\n  restart: \"no\"\n  cap_add: [NET_ADMIN]\n  stop_grace_period: 10s\n  \
         init: true\n  ulimits:\n    nofile: 4096\n  logging:\n    driver: json-file\n    options:\n      max-size: \"10m\"\n      max-file: \"2\"\n",
        image = tb.image
    );
    let _ = writeln!(s, "services:");
    for n in &tb.nodes {
        let netem = tb.netem.netem_args(n.index);
        let _ = writeln!(s, "  {}:", n.name);
        let _ = writeln!(s, "    <<: *node");
        let _ = writeln!(s, "    container_name: {}", tb.container(&n.name));
        let _ = writeln!(s, "    hostname: {}", n.name);
        if n.late {
            let _ = writeln!(s, "    profiles: [late]");
        }
        let _ = writeln!(s, "    command: [\"p2p-offers\", \"--config\", \"/data/node.toml\"]");
        let _ = writeln!(s, "    environment:");
        let _ = writeln!(s, "      PUID: \"{uid}\"\n      PGID: \"{gid}\"");
        let _ = writeln!(s, "      NETEM_ARGS: \"{}\"", netem.unwrap_or_default());
        let _ = writeln!(s, "    volumes:\n      - ./nodes/{0}:/data", n.name);
        let _ = writeln!(s, "    networks:\n      testbed:\n        ipv4_address: {}", n.ip);
    }
    let _ = writeln!(
        s,
        "  adversary:
    image: {image}
    profiles: [adversary]
    cap_add: [NET_ADMIN]
    command: [\"offer-testbed\", \"attack\", \"--help\"]
    environment:
      PUID: \"{uid}\"
      PGID: \"{gid}\"
    volumes:
      - ./adversary:/report
    networks:
      - testbed

  exporter:
    image: {image}
    container_name: {project}-exporter
    profiles: [monitoring]
    command: [\"offer-testbed\", \"exporter\", \"--nodes-dir\", \"/testbed/nodes\", \"--listen\", \"0.0.0.0:{EXPORTER_PORT}\"]
    environment:
      PUID: \"{uid}\"
      PGID: \"{gid}\"
    volumes:
      - ./nodes:/testbed/nodes
    networks:
      testbed:
        ipv4_address: {EXPORTER_IP}

  prometheus:
    image: prom/prometheus:v3.5.0
    container_name: {project}-prometheus
    profiles: [monitoring]
    command: [\"--config.file=/etc/prometheus/prometheus.yml\", \"--storage.tsdb.retention.time=2d\"]
    volumes:
      - ./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml:ro
    ports:
      - \"127.0.0.1:9090:9090\"
    networks:
      testbed:
        ipv4_address: {PROMETHEUS_IP}

  grafana:
    image: grafana/grafana:12.1.0
    container_name: {project}-grafana
    profiles: [monitoring]
    environment:
      GF_AUTH_ANONYMOUS_ENABLED: \"true\"
      GF_AUTH_ANONYMOUS_ORG_ROLE: Admin
      GF_AUTH_DISABLE_LOGIN_FORM: \"true\"
      GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH: /var/lib/grafana/dashboards/offer-testbed.json
    volumes:
      - ./monitoring/grafana/provisioning:/etc/grafana/provisioning:ro
      - ./monitoring/grafana/dashboards:/var/lib/grafana/dashboards:ro
    ports:
      - \"127.0.0.1:3000:3000\"
    networks:
      testbed:
        ipv4_address: {GRAFANA_IP}

networks:
  testbed:
    driver: bridge
    ipam:
      config:
        - subnet: {DOCKER_SUBNET}
",
        image = tb.image,
        project = tb.project,
    );
    s
}

fn write_monitoring(dir: &Path) -> Result<()> {
    let m = dir.join("monitoring");
    std::fs::create_dir_all(m.join("grafana/provisioning/datasources"))?;
    std::fs::create_dir_all(m.join("grafana/provisioning/dashboards"))?;
    std::fs::create_dir_all(m.join("grafana/dashboards"))?;
    std::fs::write(
        m.join("prometheus.yml"),
        format!(
            "global:\n  scrape_interval: 5s\n  scrape_timeout: 4s\nscrape_configs:\n  - job_name: offer-testbed\n    \
             static_configs:\n      - targets: [\"{EXPORTER_IP}:{EXPORTER_PORT}\"]\n"
        ),
    )?;
    std::fs::write(m.join("grafana/provisioning/datasources/prometheus.yml"), include_str!("../assets/grafana/datasource.yml"))?;
    std::fs::write(m.join("grafana/provisioning/dashboards/dashboards.yml"), include_str!("../assets/grafana/dashboards.yml"))?;
    std::fs::write(m.join("grafana/dashboards/offer-testbed.json"), include_str!("../assets/grafana/offer-testbed.json"))?;
    Ok(())
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    std::fs::write(path, bytes)?;
    set_mode(path, 0o600)
}

fn set_mode(path: &Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
    Ok(())
}

/// Owner of `dir`, i.e. the user running the tool: the containers run as this user so that the
/// API sockets and cookies in the mounted node directories are reachable from the host.
fn owner_of(dir: &Path) -> Result<(u32, u32)> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(dir)?;
    Ok((m.uid(), m.gid()))
}
