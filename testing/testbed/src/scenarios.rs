//! Test scenarios. Each one measures against the running testbed through the node APIs and
//! returns a [`Report`] with pass/fail checks against the specification's targets.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Args;
use p2p_market_discovery::pb;
use rand::Rng;
use rand::seq::SliceRandom;
use serde::Serialize;
use serde_json::json;

use crate::backend::Backend;
use crate::cluster::{Arrival, Cluster, Tracker};
use crate::layout::Testbed;
use crate::makers::{Fleet, FleetConfig, Origins, SimMaker, now_ms};
use crate::report::{Report, Summary, summary_json};

const READY_TIMEOUT: Duration = Duration::from_secs(240);
const ANNOUNCEMENT_TTL: Duration = Duration::from_secs(180);

pub struct Ctx {
    pub tb: Testbed,
    pub backend: Arc<Backend>,
    pub cluster: Arc<Cluster>,
}

/// Targets from the specification's acceptance criteria; the Tor-like profile uses the Tor ones.
struct Targets {
    propagation_p95_ms: f64,
    offline_p95_ms: f64,
    expiry_max_ms: f64,
    fresh_taker_ms: f64,
    rss_bytes: f64,
    bandwidth_bps: f64,
}

impl Ctx {
    fn targets(&self) -> Targets {
        let tor = self.tb.netem.is_tor_like();
        Targets {
            propagation_p95_ms: if tor { 15_000.0 } else { 3_000.0 },
            offline_p95_ms: if tor { 15_000.0 } else { 3_000.0 },
            expiry_max_ms: 5_000.0,
            fresh_taker_ms: 90_000.0,
            rss_bytes: 200.0 * 1024.0 * 1024.0,
            bandwidth_bps: 150.0 * 1024.0,
        }
    }

    /// Indices of the running regular nodes that join the makers topic (dedicated bootstrap nodes
    /// excluded).
    pub async fn running(&self) -> Vec<usize> {
        let names = self.backend.running_names().await;
        self.tb.members().filter(|n| names.contains(&n.name)).map(|n| n.index).collect()
    }

    async fn ready_nodes(&self) -> Result<Vec<usize>> {
        let nodes = self.running().await;
        if nodes.len() < 2 {
            bail!("{} regular nodes running: start the testbed with `discovery-testbed up`", nodes.len());
        }
        eprintln!("waiting for {} nodes to be connected and meshed...", nodes.len());
        self.cluster.wait_ready(&nodes, READY_TIMEOUT).await?;
        Ok(nodes)
    }

    fn names(&self, indices: &[usize]) -> Vec<String> {
        indices.iter().map(|&i| self.tb.nodes[i].name.clone()).collect()
    }
}

// ---- probes ------------------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
struct ProbeResult {
    origin: String,
    expected: usize,
    reached: usize,
    /// Per receiving node (origin excluded), ms from the publish call.
    #[serde(skip)]
    latencies_ms: Vec<f64>,
    /// Time until the last expected node had it, if all did.
    full_ms: Option<f64>,
    error: Option<String>,
    #[serde(skip)]
    phase: &'static str,
}

/// Publishes one MakerOnline from a fresh maker through `origin` and waits until every node in
/// `expected` reports it (or `timeout`).
async fn probe(
    cluster: &Arc<Cluster>,
    tracker: &Arc<Tracker>,
    origin: usize,
    expected: Vec<usize>,
    timeout: Duration,
) -> ProbeResult {
    let mut maker = SimMaker::new(rand::thread_rng().r#gen::<u32>() as usize);
    tracker.watch(&maker.hex);
    let envelope = maker.signed_online(ANNOUNCEMENT_TTL.as_millis() as u64);
    let t0 = Instant::now();
    let origin_name = cluster.node(origin).name.clone();
    if let Err(e) = cluster.publish(origin, envelope).await {
        tracker.unwatch(&maker.hex);
        return ProbeResult {
            origin: origin_name,
            expected: expected.len(),
            reached: 0,
            latencies_ms: vec![],
            full_ms: None,
            error: Some(e.to_string()),
            phase: "",
        };
    }
    let all = tracker.wait_coverage(&maker.hex, Arrival::Online(1), &expected, t0 + timeout).await;
    let got = tracker.arrivals(&maker.hex, Arrival::Online(1));
    tracker.unwatch(&maker.hex);
    let latencies_ms: Vec<f64> = expected
        .iter()
        .filter(|&&i| i != origin)
        .filter_map(|i| got.get(i))
        .map(|t| t.saturating_duration_since(t0).as_secs_f64() * 1000.0)
        .collect();
    let reached = expected.iter().filter(|i| got.contains_key(i)).count();
    let full_ms = all.then(|| latencies_ms.iter().copied().fold(0.0, f64::max));
    ProbeResult { origin: origin_name, expected: expected.len(), reached, latencies_ms, full_ms, error: None, phase: "" }
}

fn probe_summary(probes: &[ProbeResult]) -> serde_json::Value {
    let lat: Vec<f64> = probes.iter().flat_map(|p| p.latencies_ms.iter().copied()).collect();
    let full: Vec<f64> = probes.iter().filter_map(|p| p.full_ms).collect();
    let expected: usize = probes.iter().map(|p| p.expected).sum();
    let reached: usize = probes.iter().map(|p| p.reached).sum();
    json!({
        "probes": probes.len(),
        "publish_errors": probes.iter().filter(|p| p.error.is_some()).count(),
        "complete": full.len(),
        "coverage": if expected == 0 { 0.0 } else { reached as f64 / expected as f64 },
        "per_node_latency_ms": summary_json(&lat),
        "full_coverage_ms": summary_json(&full),
    })
}

fn coverage_of(probes: &[ProbeResult]) -> f64 {
    let expected: usize = probes.iter().map(|p| p.expected).sum();
    let reached: usize = probes.iter().map(|p| p.reached).sum();
    if expected == 0 { 0.0 } else { reached as f64 / expected as f64 }
}

fn p95_of(probes: &[ProbeResult]) -> Option<f64> {
    let lat: Vec<f64> = probes.iter().flat_map(|p| p.latencies_ms.iter().copied()).collect();
    Summary::of(&lat).map(|s| s.p95)
}

/// Runs probes every `interval` until `stop` is set, each expecting the current `alive` set.
fn probe_loop(
    cluster: &Arc<Cluster>,
    tracker: &Arc<Tracker>,
    alive: &Origins,
    phase: &Arc<Mutex<&'static str>>,
    interval: Duration,
    timeout: Duration,
) -> (Arc<std::sync::atomic::AtomicBool>, tokio::task::JoinHandle<Vec<ProbeResult>>) {
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (cluster, tracker, alive, phase, stop2) = (cluster.clone(), tracker.clone(), alive.clone(), phase.clone(), stop.clone());
    let handle = tokio::spawn(async move {
        let mut tasks = Vec::new();
        while !stop2.load(Ordering::Relaxed) {
            let expected = alive.read().unwrap().clone();
            if let Some(origin) = expected.choose(&mut rand::thread_rng()).copied() {
                let ph = *phase.lock().unwrap();
                let (cluster, tracker) = (cluster.clone(), tracker.clone());
                tasks.push(tokio::spawn(async move {
                    let mut r = probe(&cluster, &tracker, origin, expected, timeout).await;
                    r.phase = ph;
                    r
                }));
            }
            tokio::time::sleep(interval).await;
        }
        let mut out = Vec::new();
        for t in tasks {
            if let Ok(r) = t.await {
                out.push(r);
            }
        }
        out
    });
    (stop, handle)
}

/// For each node, how many of `makers` it lists online (via the OnlineMakers call); `None` if
/// unreachable.
async fn fleet_holdings(cluster: &Arc<Cluster>, nodes: &[usize], makers: &HashSet<String>) -> Vec<Option<usize>> {
    futures::future::join_all(nodes.iter().map(|&i| async move {
        let mut c = cluster.client(i).await.ok()?;
        let req = pb::OnlineMakersRequest { filter: None };
        let r = tokio::time::timeout(Duration::from_secs(10), c.online_makers(req)).await.ok()?.ok()?;
        Some(r.into_inner().makers.iter().filter(|m| makers.contains(&m.maker_pubkey_hex)).count())
    }))
    .await
}

/// Waits until every node lists every fleet maker online.
async fn wait_fleet_everywhere(
    cluster: &Arc<Cluster>,
    nodes: &[usize],
    makers: &HashSet<String>,
    timeout: Duration,
) -> Result<f64> {
    let start = Instant::now();
    loop {
        let h = fleet_holdings(cluster, nodes, makers).await;
        let full = h.iter().filter(|c| **c == Some(makers.len())).count();
        if full == nodes.len() {
            return Ok(start.elapsed().as_secs_f64());
        }
        if start.elapsed() > timeout {
            let min = h.iter().map(|c| c.unwrap_or(0)).min().unwrap_or(0);
            bail!(
                "fleet not everywhere after {timeout:?}: {full}/{} nodes complete, worst holds {min}/{}",
                nodes.len(),
                makers.len()
            );
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

// ---- propagation -------------------------------------------------------------------------------

#[derive(Debug, Clone, Args, Serialize)]
pub struct PropagationParams {
    /// Number of probe announcements, each from a fresh maker through a random node.
    #[arg(long, default_value_t = 30)]
    pub samples: usize,
    /// Time between probes.
    #[arg(long, default_value_t = 1000)]
    pub interval_ms: u64,
    /// How long a probe may take to reach every node.
    #[arg(long, default_value_t = 30)]
    pub timeout_s: u64,
    /// Background makers refreshing every 60 s while probing (0 = idle network).
    #[arg(long, default_value_t = 0)]
    pub background_makers: usize,
}

pub async fn propagation(ctx: &Ctx, p: PropagationParams) -> Result<Report> {
    let mut report = Report::new("propagation", &ctx.tb, serde_json::to_value(&p)?);
    let started = Instant::now();
    let nodes = ctx.ready_nodes().await?;
    let tracker = Tracker::start(&ctx.cluster, &nodes);
    tracker.wait_streaming(&nodes, Duration::from_secs(30)).await?;
    let origins: Origins = Arc::new(RwLock::new(nodes.clone()));
    let fleet = (p.background_makers > 0).then(|| {
        Fleet::start(
            &ctx.cluster,
            &origins,
            FleetConfig {
                count: p.background_makers,
                refresh: Duration::from_secs(60),
                ttl: ANNOUNCEMENT_TTL,
                initial_spread: Duration::from_secs(60),
            },
        )
    });

    eprintln!("sending {} probes, one every {} ms...", p.samples, p.interval_ms);
    let mut tasks = Vec::new();
    for _ in 0..p.samples {
        let origin = *nodes.choose(&mut rand::thread_rng()).unwrap();
        let (cluster, tracker, expected) = (ctx.cluster.clone(), tracker.clone(), nodes.clone());
        let timeout = Duration::from_secs(p.timeout_s);
        tasks.push(tokio::spawn(async move { probe(&cluster, &tracker, origin, expected, timeout).await }));
        tokio::time::sleep(Duration::from_millis(p.interval_ms)).await;
    }
    let mut probes = Vec::new();
    for t in tasks {
        probes.push(t.await?);
    }
    if let Some(f) = fleet {
        report.notes.push(format!(
            "background fleet: {} published, {} failed",
            f.stats.published.load(Ordering::Relaxed),
            f.stats.failed.load(Ordering::Relaxed)
        ));
        f.stop();
    }
    tracker.stop();

    let t = ctx.targets();
    let coverage = coverage_of(&probes);
    let p95 = p95_of(&probes);
    report.results = json!({ "summary": probe_summary(&probes), "probes": probes });
    report.check("coverage", "100 %", format!("{:.2} %", coverage * 100.0), coverage >= 1.0);
    report.check(
        "per-node latency p95",
        format!("<= {:.0} ms", t.propagation_p95_ms),
        p95.map(|v| format!("{v:.0} ms")).unwrap_or("n/a".into()),
        p95.is_some_and(|v| v <= t.propagation_p95_ms),
    );
    let full: Vec<f64> = probes.iter().filter_map(|p| p.full_ms).collect();
    if let Some(s) = Summary::of(&full) {
        report.notes.push(format!("time to reach every node: {}", s.line(" ms")));
    }
    report.duration_s = started.elapsed().as_secs_f64();
    Ok(report)
}

// ---- fresh taker -------------------------------------------------------------------------------

#[derive(Debug, Clone, Args, Serialize)]
pub struct FreshTakerParams {
    /// Live makers in the network while the taker joins.
    #[arg(long, default_value_t = 200)]
    pub makers: usize,
    /// Maker refresh period (the spec's 60 s).
    #[arg(long, default_value_t = 60)]
    pub refresh_s: u64,
    /// Late node to start (default: the first one).
    #[arg(long)]
    pub node: Option<String>,
    #[arg(long, default_value_t = 180)]
    pub timeout_s: u64,
    /// Keep the late node's peers.json (a restart rather than a first start).
    #[arg(long)]
    pub keep_data: bool,
}

pub async fn fresh_taker(ctx: &Ctx, p: FreshTakerParams) -> Result<Report> {
    let mut report = Report::new("fresh-taker", &ctx.tb, serde_json::to_value(&p)?);
    let started = Instant::now();
    let late = match &p.node {
        Some(n) => ctx.tb.node(n)?.clone(),
        None => {
            ctx.tb.nodes.iter().find(|n| n.late).cloned().context("no late node: generate the testbed with --late 1 or more")?
        }
    };
    ctx.backend.stop(std::slice::from_ref(&late.name), false).await?;
    if !p.keep_data {
        let dir = ctx.tb.node_dir(&late);
        for f in ["peers.json", ".cookie", "pid"] {
            let _ = std::fs::remove_file(dir.join(f));
        }
    }
    let nodes = ctx.ready_nodes().await?;
    let origins: Origins = Arc::new(RwLock::new(nodes.clone()));
    let fleet = Fleet::start(
        &ctx.cluster,
        &origins,
        FleetConfig {
            count: p.makers,
            refresh: Duration::from_secs(p.refresh_s),
            ttl: ANNOUNCEMENT_TTL,
            initial_spread: Duration::from_secs(10),
        },
    );
    let makers: HashSet<String> = fleet.makers.iter().cloned().collect();
    eprintln!("publishing {} makers and waiting until every node holds them...", p.makers);
    let fill = wait_fleet_everywhere(&ctx.cluster, &nodes, &makers, Duration::from_secs(p.refresh_s + 60)).await;
    let fill = match fill {
        Ok(v) => v,
        Err(e) => {
            fleet.stop();
            return Err(e);
        }
    };
    eprintln!("every node lists every maker ({fill:.1} s); starting {}...", late.name);

    let t0 = Instant::now();
    ctx.backend.start(std::slice::from_ref(&late.name)).await?;
    let (mut t_api, mut t_peer, mut t_mesh, mut t_half, mut t_full) = (None, None, None, None, None);
    let mut timeline = Vec::new();
    let mut last_sample = Instant::now() - Duration::from_secs(10);
    let deadline = t0 + Duration::from_secs(p.timeout_s);
    while Instant::now() < deadline && t_full.is_none() {
        let el = t0.elapsed().as_secs_f64();
        if let Ok(s) = ctx.cluster.status(late.index).await {
            t_api.get_or_insert(el);
            if s.connected_peers > 0 {
                t_peer.get_or_insert(el);
            }
            if ctx.cluster.mesh_peers(&s) > 0 {
                t_mesh.get_or_insert(el);
            }
            let held = fleet_holdings(&ctx.cluster, &[late.index], &makers).await[0].unwrap_or(0);
            if held * 2 >= makers.len() {
                t_half.get_or_insert(el);
            }
            if held == makers.len() {
                t_full = Some(el);
            }
            if last_sample.elapsed() >= Duration::from_secs(5) || t_full.is_some() {
                timeline.push(json!({"t_s": (el * 10.0).round() / 10.0, "makers": held, "peers": s.connected_peers}));
                last_sample = Instant::now();
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let stats = (fleet.stats.published.load(Ordering::Relaxed), fleet.stats.failed.load(Ordering::Relaxed));
    fleet.stop();
    ctx.backend.stop(std::slice::from_ref(&late.name), false).await?;

    let t = ctx.targets();
    report.results = json!({
        "node": late.name,
        "network_fill_s": fill,
        "api_up_s": t_api, "first_peer_s": t_peer, "mesh_s": t_mesh,
        "half_makers_s": t_half, "all_makers_s": t_full,
        "fleet_published": stats.0, "fleet_failed": stats.1,
        "timeline": timeline,
    });
    report.check(
        "every maker listed after start",
        format!("<= {:.0} s (no snapshot)", t.fresh_taker_ms / 1000.0),
        t_full.map(|v| format!("{v:.1} s")).unwrap_or_else(|| format!("not reached in {} s", p.timeout_s)),
        t_full.is_some_and(|v| v * 1000.0 <= t.fresh_taker_ms),
    );
    let secs = |v: Option<f64>| v.map(|v| format!("{v:.1} s")).unwrap_or_else(|| "never".into());
    report.notes.push(format!(
        "api up {}, first peer {}, mesh {}, half the makers {}",
        secs(t_api),
        secs(t_peer),
        secs(t_mesh),
        secs(t_half)
    ));
    report
        .notes
        .push(format!("without the snapshot protocol a joining node waits for each maker's next refresh ({} s)", p.refresh_s));
    report.duration_s = started.elapsed().as_secs_f64();
    Ok(report)
}

// ---- expiry ------------------------------------------------------------------------------------

#[derive(Debug, Clone, Args, Serialize)]
pub struct ExpiryParams {
    /// Makers announcing once with a short lifetime and never refreshing.
    #[arg(long, default_value_t = 10)]
    pub makers: usize,
    /// Their lifetime.
    #[arg(long, default_value_t = 20)]
    pub ttl_s: u64,
    /// How long after expiry to wait for removal.
    #[arg(long, default_value_t = 30)]
    pub timeout_s: u64,
}

pub async fn expiry(ctx: &Ctx, p: ExpiryParams) -> Result<Report> {
    let mut report = Report::new("expiry", &ctx.tb, serde_json::to_value(&p)?);
    let started = Instant::now();
    let nodes = ctx.ready_nodes().await?;
    let tracker = Tracker::start(&ctx.cluster, &nodes);
    tracker.wait_streaming(&nodes, Duration::from_secs(30)).await?;
    // Wall clock <-> Instant anchor: expiry is defined in wall-clock milliseconds.
    let (anchor_i, anchor_ms) = (Instant::now(), now_ms());

    let mut makers = Vec::new();
    for i in 0..p.makers {
        let mut m = SimMaker::new(i);
        tracker.watch(&m.hex);
        let online = m.next_online(p.ttl_s * 1000);
        let expires = online.expires_at_ms;
        let origin = *nodes.choose(&mut rand::thread_rng()).unwrap();
        ctx.cluster.publish(origin, m.key.sign_online(online)).await?;
        makers.push((m, expires));
    }
    let delivered_by = Instant::now() + Duration::from_secs(p.ttl_s.saturating_sub(2).max(1));
    let mut delivered = 0;
    for (m, _) in &makers {
        if tracker.wait_coverage(&m.hex, Arrival::Online(1), &nodes, delivered_by).await {
            delivered += 1;
        }
    }
    eprintln!("{delivered}/{} makers listed on every node; waiting for expiry...", makers.len());
    let last_expiry = makers.iter().map(|(_, e)| *e).max().unwrap_or(0);
    let deadline = anchor_i + Duration::from_millis(last_expiry.saturating_sub(anchor_ms) + p.timeout_s * 1000);
    let mut lat = Vec::new();
    let (mut removed, mut expected) = (0, 0);
    for (m, expires) in &makers {
        tracker.wait_coverage(&m.hex, Arrival::Expired, &nodes, deadline).await;
        let got = tracker.arrivals(&m.hex, Arrival::Expired);
        let holders = tracker.arrivals(&m.hex, Arrival::Online(1));
        for i in &nodes {
            if !holders.contains_key(i) {
                continue; // never had it
            }
            expected += 1;
            if let Some(t) = got.get(i) {
                removed += 1;
                let wall = anchor_ms as f64 + t.saturating_duration_since(anchor_i).as_secs_f64() * 1000.0;
                lat.push(wall - *expires as f64);
            }
        }
    }
    tracker.stop();
    let t = ctx.targets();
    let s = Summary::of(&lat);
    report.results = json!({
        "makers": makers.len(), "delivered_everywhere": delivered,
        "removals_expected": expected, "removals_seen": removed,
        "removal_after_expiry_ms": summary_json(&lat),
    });
    report.check("removed everywhere", "100 %", format!("{removed}/{expected}"), expected > 0 && removed == expected);
    report.check(
        "removal after expires_at (max)",
        format!("<= {:.0} ms", t.expiry_max_ms),
        s.as_ref().map(|s| format!("{:.0} ms (p95 {:.0} ms)", s.max, s.p95)).unwrap_or("n/a".into()),
        s.is_some_and(|s| s.max <= t.expiry_max_ms),
    );
    report.duration_s = started.elapsed().as_secs_f64();
    Ok(report)
}

// ---- offline -----------------------------------------------------------------------------------

#[derive(Debug, Clone, Args, Serialize)]
pub struct OfflineParams {
    /// Makers that come online, then announce MakerOffline.
    #[arg(long, default_value_t = 10)]
    pub makers: usize,
    #[arg(long, default_value_t = 30)]
    pub timeout_s: u64,
}

pub async fn offline(ctx: &Ctx, p: OfflineParams) -> Result<Report> {
    let mut report = Report::new("offline", &ctx.tb, serde_json::to_value(&p)?);
    let started = Instant::now();
    let nodes = ctx.ready_nodes().await?;
    let tracker = Tracker::start(&ctx.cluster, &nodes);
    tracker.wait_streaming(&nodes, Duration::from_secs(30)).await?;

    let mut makers = Vec::new();
    for i in 0..p.makers {
        let mut m = SimMaker::new(i);
        tracker.watch(&m.hex);
        let envelope = m.signed_online(ANNOUNCEMENT_TTL.as_millis() as u64);
        let origin = *nodes.choose(&mut rand::thread_rng()).unwrap();
        ctx.cluster.publish(origin, envelope.clone()).await?;
        makers.push((m, envelope));
    }
    let by = Instant::now() + Duration::from_secs(p.timeout_s);
    for (m, _) in &makers {
        tracker.wait_coverage(&m.hex, Arrival::Online(1), &nodes, by).await;
    }

    eprintln!("{} makers announce MakerOffline...", makers.len());
    let mut lat = Vec::new();
    let (mut expected, mut removed) = (0, 0);
    for (m, _) in makers.iter_mut() {
        let origin = *nodes.choose(&mut rand::thread_rng()).unwrap();
        let t0 = Instant::now();
        ctx.cluster.publish(origin, m.signed_offline()).await?;
        tracker.wait_coverage(&m.hex, Arrival::Offline, &nodes, t0 + Duration::from_secs(p.timeout_s)).await;
        let holders = tracker.arrivals(&m.hex, Arrival::Online(1));
        let got = tracker.arrivals(&m.hex, Arrival::Offline);
        for i in nodes.iter().filter(|i| holders.contains_key(i)) {
            expected += 1;
            if let Some(t) = got.get(i) {
                removed += 1;
                if *i != origin {
                    lat.push(t.saturating_duration_since(t0).as_secs_f64() * 1000.0);
                }
            }
        }
    }

    // Replay: the old MakerOnline, sent again after MakerOffline, must be refused and not re-added.
    let mut refused = 0;
    for (_, envelope) in &makers {
        let origin = *nodes.choose(&mut rand::thread_rng()).unwrap();
        if ctx.cluster.publish(origin, envelope.clone()).await.is_err() {
            refused += 1;
        }
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let hexes: HashSet<String> = makers.iter().map(|(m, _)| m.hex.clone()).collect();
    let readded: usize = fleet_holdings(&ctx.cluster, &nodes, &hexes).await.iter().map(|c| c.unwrap_or(0)).sum();
    tracker.stop();

    let t = ctx.targets();
    let s = Summary::of(&lat);
    report.results = json!({
        "makers": makers.len(), "removals_expected": expected, "removals_seen": removed,
        "offline_latency_ms": summary_json(&lat), "replays_refused": refused, "replayed_makers_listed": readded,
    });
    report.check("removed everywhere", "100 %", format!("{removed}/{expected}"), expected > 0 && removed == expected);
    report.check(
        "offline latency p95",
        format!("<= {:.0} ms", t.offline_p95_ms),
        s.as_ref().map(|s| format!("{:.0} ms", s.p95)).unwrap_or("n/a".into()),
        s.is_some_and(|s| s.p95 <= t.offline_p95_ms),
    );
    report.check("replay refused", format!("{} of {}", makers.len(), makers.len()), refused.to_string(), refused == makers.len());
    report.check("replay not re-added", "0 makers", readded.to_string(), readded == 0);
    report.duration_s = started.elapsed().as_secs_f64();
    Ok(report)
}

// ---- load --------------------------------------------------------------------------------------

#[derive(Debug, Clone, Args, Serialize)]
pub struct LoadParams {
    #[arg(long, default_value_t = 1000)]
    pub makers: usize,
    #[arg(long, default_value_t = 60)]
    pub refresh_s: u64,
    /// Total run time; averages use the part after the first full refresh round.
    #[arg(long, default_value_t = 300)]
    pub duration_s: u64,
    /// Metrics sampling period.
    #[arg(long, default_value_t = 10)]
    pub sample_s: u64,
    /// Propagation probe period (0 = none).
    #[arg(long, default_value_t = 10)]
    pub probe_interval_s: u64,
}

pub async fn load(ctx: &Ctx, p: LoadParams) -> Result<Report> {
    let mut report = Report::new("load", &ctx.tb, serde_json::to_value(&p)?);
    let started = Instant::now();
    if p.duration_s < p.refresh_s * 3 / 2 {
        report.notes.push("duration shorter than 1.5 refresh periods: averages include the ramp-up".into());
    }
    let nodes = ctx.ready_nodes().await?;
    let tracker = Tracker::start(&ctx.cluster, &nodes);
    tracker.wait_streaming(&nodes, Duration::from_secs(30)).await?;
    let origins: Origins = Arc::new(RwLock::new(nodes.clone()));
    let phase = Arc::new(Mutex::new("load"));

    let base = ctx.cluster.all_metrics(&nodes).await;
    let t0 = Instant::now();
    let fleet = Fleet::start(
        &ctx.cluster,
        &origins,
        FleetConfig {
            count: p.makers,
            refresh: Duration::from_secs(p.refresh_s),
            ttl: ANNOUNCEMENT_TTL,
            initial_spread: Duration::from_secs(p.refresh_s),
        },
    );
    let probes = (p.probe_interval_s > 0).then(|| {
        probe_loop(&ctx.cluster, &tracker, &origins, &phase, Duration::from_secs(p.probe_interval_s), Duration::from_secs(30))
    });

    // samples[k] = (elapsed s, per-node metrics)
    let mut samples: Vec<(f64, Vec<Option<crate::cluster::Metrics>>)> = vec![(0.0, base)];
    let end = t0 + Duration::from_secs(p.duration_s);
    while Instant::now() < end {
        tokio::time::sleep(Duration::from_secs(p.sample_s).min(end.saturating_duration_since(Instant::now()))).await;
        let m = ctx.cluster.all_metrics(&nodes).await;
        let el = t0.elapsed().as_secs_f64();
        let rss_max = m.iter().flatten().map(|m| m.rss()).fold(0.0, f64::max);
        let listed: Vec<u64> =
            ctx.cluster.statuses(&nodes).await.iter().flatten().map(|s| ctx.cluster.online_makers(s)).collect();
        eprintln!(
            "  t={el:>5.0}s  published={} failed={}  max RSS {:.1} MB  makers listed min/max {}/{}",
            fleet.stats.published.load(Ordering::Relaxed),
            fleet.stats.failed.load(Ordering::Relaxed),
            rss_max / 1048576.0,
            listed.iter().min().unwrap_or(&0),
            listed.iter().max().unwrap_or(&0)
        );
        samples.push((el, m));
    }
    let makers: HashSet<String> = fleet.makers.iter().cloned().collect();
    let holdings = fleet_holdings(&ctx.cluster, &nodes, &makers).await;
    let stats = (fleet.stats.published.load(Ordering::Relaxed), fleet.stats.failed.load(Ordering::Relaxed));
    fleet.stop();
    let probe_results = match probes {
        Some((stop, h)) => {
            stop.store(true, Ordering::Relaxed);
            h.await?
        }
        None => vec![],
    };
    tracker.stop();

    // Steady window: from the first sample after one refresh period to the end.
    let steady_from = samples.iter().position(|(t, _)| *t >= p.refresh_s as f64).filter(|&i| i + 1 < samples.len()).unwrap_or(0);
    let (t_a, ref ms_a) = samples[steady_from];
    let (t_b, ref ms_b) = samples[samples.len() - 1];
    let mut per_node = Vec::new();
    let (mut bw, mut rss_peaks) = (Vec::new(), Vec::new());
    for (k, &i) in nodes.iter().enumerate() {
        let rss_peak = samples.iter().filter_map(|(_, m)| m[k].as_ref().map(|m| m.rss())).fold(0.0, f64::max);
        let rate = match (&ms_a[k], &ms_b[k]) {
            (Some(a), Some(b)) if t_b > t_a => {
                let rin = (b.bytes_in() - a.bytes_in()) / (t_b - t_a);
                let rout = (b.bytes_out() - a.bytes_out()) / (t_b - t_a);
                Some((rin, rout))
            }
            _ => None,
        };
        if let Some((rin, rout)) = rate {
            bw.push(rin + rout);
        }
        rss_peaks.push(rss_peak);
        per_node.push(json!({
            "node": ctx.tb.nodes[i].name,
            "rss_peak_mb": rss_peak / 1048576.0,
            "in_kbps": rate.map(|r| r.0 / 1024.0), "out_kbps": rate.map(|r| r.1 / 1024.0),
            "fleet_makers_at_end": holdings[k],
        }));
    }
    let held_min = holdings.iter().map(|h| h.unwrap_or(0)).min().unwrap_or(0);
    let t = ctx.targets();
    let bw_kb: Vec<f64> = bw.iter().map(|b| b / 1024.0).collect();
    let rss_mb: Vec<f64> = rss_peaks.iter().map(|b| b / 1048576.0).collect();
    report.results = json!({
        "steady_window_s": [t_a, t_b],
        "fleet_published": stats.0, "fleet_failed": stats.1,
        "bandwidth_kbps_per_node": summary_json(&bw_kb),
        "rss_peak_mb_per_node": summary_json(&rss_mb),
        "fleet_makers_min_at_end": held_min,
        "probes": probe_summary(&probe_results),
        "events_lagged": tracker.lagged.load(Ordering::Relaxed),
        "nodes": per_node,
    });
    let rss_max = rss_peaks.iter().copied().fold(0.0, f64::max);
    let bw_max = bw.iter().copied().fold(0.0, f64::max);
    report.check(
        "peak RSS (worst node)",
        format!("< {:.0} MB", t.rss_bytes / 1048576.0),
        format!("{:.1} MB", rss_max / 1048576.0),
        rss_max > 0.0 && rss_max < t.rss_bytes,
    );
    report.check(
        "avg bandwidth in+out (worst node)",
        format!("< {:.0} KB/s", t.bandwidth_bps / 1024.0),
        format!("{:.1} KB/s", bw_max / 1024.0),
        !bw.is_empty() && bw_max < t.bandwidth_bps,
    );
    report.check(
        "every node holds every maker",
        format!("{} makers", makers.len()),
        format!("worst node {held_min}"),
        held_min == makers.len(),
    );
    if !probe_results.is_empty() {
        let p95 = p95_of(&probe_results);
        report.check(
            "probe latency p95 under load",
            format!("<= {:.0} ms", t.propagation_p95_ms),
            p95.map(|v| format!("{v:.0} ms")).unwrap_or("n/a".into()),
            p95.is_some_and(|v| v <= t.propagation_p95_ms),
        );
        let cov = coverage_of(&probe_results);
        report.check("probe coverage under load", "100 %", format!("{:.2} %", cov * 100.0), cov >= 1.0);
    }
    if stats.1 > 0 {
        report.notes.push(format!("{} of {} publishes failed", stats.1, stats.0 + stats.1));
    }
    report.notes.push("bandwidth is libp2p transport traffic (all protocols), measured per node".into());
    report.duration_s = started.elapsed().as_secs_f64();
    Ok(report)
}

// ---- churn -------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum StopMode {
    /// SIGKILL / docker kill: a crash.
    Kill,
    /// SIGTERM / docker stop: a clean shutdown.
    Stop,
}

#[derive(Debug, Clone, Args, Serialize)]
pub struct ChurnParams {
    /// Fraction of the regular nodes taken down.
    #[arg(long, default_value_t = 0.2)]
    pub fraction: f64,
    #[arg(long, value_enum, default_value_t = StopMode::Kill)]
    pub mode: StopMode,
    /// Also take down bootstrap (core) nodes.
    #[arg(long)]
    pub include_core: bool,
    #[arg(long, default_value_t = 30)]
    pub baseline_s: u64,
    #[arg(long, default_value_t = 60)]
    pub down_s: u64,
    #[arg(long, default_value_t = 200)]
    pub makers: usize,
    #[arg(long, default_value_t = 30)]
    pub refresh_s: u64,
    #[arg(long, default_value_t = 2000)]
    pub probe_interval_ms: u64,
    #[arg(long, default_value_t = 180)]
    pub recovery_timeout_s: u64,
}

pub async fn churn(ctx: &Ctx, p: ChurnParams) -> Result<Report> {
    let mut report = Report::new("churn", &ctx.tb, serde_json::to_value(&p)?);
    let started = Instant::now();
    let nodes = ctx.ready_nodes().await?;
    let tracker = Tracker::start(&ctx.cluster, &nodes);
    tracker.wait_streaming(&nodes, Duration::from_secs(30)).await?;
    let alive: Origins = Arc::new(RwLock::new(nodes.clone()));
    let fleet = Fleet::start(
        &ctx.cluster,
        &alive,
        FleetConfig {
            count: p.makers,
            refresh: Duration::from_secs(p.refresh_s),
            ttl: ANNOUNCEMENT_TTL,
            initial_spread: Duration::from_secs(10),
        },
    );
    let makers: HashSet<String> = fleet.makers.iter().cloned().collect();
    if let Err(e) = wait_fleet_everywhere(&ctx.cluster, &nodes, &makers, Duration::from_secs(p.refresh_s + 60)).await {
        fleet.stop();
        tracker.stop();
        return Err(e);
    }

    let phase = Arc::new(Mutex::new("baseline"));
    let probe_timeout = Duration::from_secs(10);
    let (stop_probes, probes) =
        probe_loop(&ctx.cluster, &tracker, &alive, &phase, Duration::from_millis(p.probe_interval_ms), probe_timeout);
    eprintln!("baseline for {} s...", p.baseline_s);
    tokio::time::sleep(Duration::from_secs(p.baseline_s)).await;

    let mut candidates: Vec<usize> = nodes.iter().copied().filter(|&i| p.include_core || !ctx.tb.nodes[i].core).collect();
    candidates.shuffle(&mut rand::thread_rng());
    let count = ((nodes.len() as f64 * p.fraction).ceil() as usize).clamp(1, candidates.len().max(1));
    let victims: Vec<usize> = candidates.into_iter().take(count).collect();
    let victim_names = ctx.names(&victims);
    eprintln!("taking down {} nodes ({:?}): {}", victims.len(), p.mode, victim_names.join(", "));
    *phase.lock().unwrap() = "down";
    alive.write().unwrap().retain(|i| !victims.contains(i));
    ctx.backend.stop(&victim_names, p.mode == StopMode::Kill).await?;
    tokio::time::sleep(Duration::from_secs(p.down_s)).await;

    eprintln!("restarting them...");
    *phase.lock().unwrap() = "recovery";
    let t_restart = Instant::now();
    ctx.backend.start(&victim_names).await?;
    let mut ready_s: HashMap<usize, f64> = HashMap::new();
    let mut full_s: HashMap<usize, f64> = HashMap::new();
    let deadline = t_restart + Duration::from_secs(p.recovery_timeout_s);
    while full_s.len() < victims.len() && Instant::now() < deadline {
        let pending: Vec<usize> = victims.iter().copied().filter(|v| !full_s.contains_key(v)).collect();
        let statuses = ctx.cluster.statuses(&pending).await;
        let running = alive.read().unwrap().len() + victims.len();
        for (&v, s) in pending.iter().zip(&statuses) {
            if let Some(s) = s
                && ctx.cluster.is_ready(s, running)
            {
                ready_s.entry(v).or_insert(t_restart.elapsed().as_secs_f64());
            }
        }
        let ready_pending: Vec<usize> = pending.iter().copied().filter(|v| ready_s.contains_key(v)).collect();
        let held = fleet_holdings(&ctx.cluster, &ready_pending, &makers).await;
        for (&v, h) in ready_pending.iter().zip(&held) {
            if *h == Some(makers.len()) {
                full_s.insert(v, t_restart.elapsed().as_secs_f64());
                alive.write().unwrap().push(v);
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    *phase.lock().unwrap() = "after";
    tokio::time::sleep(Duration::from_secs((p.baseline_s / 2).max(5))).await;
    stop_probes.store(true, Ordering::Relaxed);
    let probes = probes.await?;
    fleet.stop();
    tracker.stop();

    let by_phase = |ph: &str| probes.iter().filter(|r| r.phase == ph).cloned().collect::<Vec<_>>();
    let phases: serde_json::Map<String, serde_json::Value> =
        ["baseline", "down", "recovery", "after"].iter().map(|ph| (ph.to_string(), probe_summary(&by_phase(ph)))).collect();
    let ready: Vec<f64> = ready_s.values().copied().collect();
    let full: Vec<f64> = full_s.values().copied().collect();
    report.results = json!({
        "victims": victim_names,
        "phases": phases,
        "recovery_ready_s": summary_json(&ready),
        "recovery_all_makers_s": summary_json(&full),
        "recovered": full_s.len(),
        "event_stream_reconnects": tracker.reconnects.load(Ordering::Relaxed),
    });
    let t = ctx.targets();
    for ph in ["baseline", "down", "after"] {
        let r = by_phase(ph);
        let cov = coverage_of(&r);
        report.check(&format!("{ph}: probe coverage of live nodes"), ">= 99 %", format!("{:.2} %", cov * 100.0), cov >= 0.99);
        let p95 = p95_of(&r);
        report.check(
            &format!("{ph}: probe latency p95"),
            format!("<= {:.0} ms", t.propagation_p95_ms),
            p95.map(|v| format!("{v:.0} ms")).unwrap_or("n/a".into()),
            p95.is_some_and(|v| v <= t.propagation_p95_ms),
        );
    }
    let full_max = full.iter().copied().fold(0.0, f64::max);
    let target_s = (p.refresh_s + 30) as f64;
    report.check(
        "restarted nodes list every maker again",
        format!("all {} within {target_s:.0} s", victims.len()),
        format!("{}/{} (slowest {:.1} s)", full_s.len(), victims.len(), full_max),
        full_s.len() == victims.len() && full_max <= target_s,
    );
    report.duration_s = started.elapsed().as_secs_f64();
    Ok(report)
}

// ---- adversary ---------------------------------------------------------------------------------

#[derive(Debug, Clone, Args, Serialize)]
pub struct AdversaryParams {
    /// Honest nodes the attacker connects to.
    #[arg(long, default_value_t = 3)]
    pub targets: usize,
    #[arg(long, default_value_t = 60)]
    pub duration_s: u64,
    /// Invalid messages per second.
    #[arg(long, default_value_t = 5.0)]
    pub rate: f64,
    #[arg(long, default_value_t = 2000)]
    pub probe_interval_ms: u64,
}

pub async fn adversary(ctx: &Ctx, p: AdversaryParams) -> Result<Report> {
    let mut report = Report::new("adversary", &ctx.tb, serde_json::to_value(&p)?);
    let started = Instant::now();
    let nodes = ctx.ready_nodes().await?;
    let mut shuffled = nodes.clone();
    shuffled.shuffle(&mut rand::thread_rng());
    let targets: Vec<usize> = shuffled.into_iter().take(p.targets.clamp(1, nodes.len())).collect();
    let tracker = Tracker::start(&ctx.cluster, &nodes);
    tracker.wait_streaming(&nodes, Duration::from_secs(30)).await?;
    let before = ctx.cluster.all_metrics(&nodes).await;

    let alive: Origins = Arc::new(RwLock::new(nodes.clone()));
    let phase = Arc::new(Mutex::new("attack"));
    let (stop_probes, probes) =
        probe_loop(&ctx.cluster, &tracker, &alive, &phase, Duration::from_millis(p.probe_interval_ms), Duration::from_secs(15));

    let mut args = vec!["--duration-s".to_string(), p.duration_s.to_string(), "--rate".into(), p.rate.to_string()];
    for &t in &targets {
        args.push("--target".into());
        args.push(ctx.tb.nodes[t].multiaddr());
    }
    eprintln!("attacking {} for {} s...", ctx.names(&targets).join(", "), p.duration_s);
    let attack = ctx.backend.attack(&args).await;
    stop_probes.store(true, Ordering::Relaxed);
    let probes = probes.await?;
    let report_path = attack?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = ctx.cluster.all_metrics(&nodes).await;
    let attacker: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(&report_path).with_context(|| format!("reading attacker report {}", report_path.display()))?,
    )?;
    let attacker_peer = attacker["peer_id"].as_str().unwrap_or_default().to_string();
    let attacker_maker = attacker["maker_pubkey_hex"].as_str().unwrap_or_default().to_string();

    let mut per_node = Vec::new();
    let (mut targets_rejecting, mut leaked) = (0, 0);
    for (k, &i) in nodes.iter().enumerate() {
        let delta = |f: &dyn Fn(&crate::cluster::Metrics) -> f64| match (&before[k], &after[k]) {
            (Some(a), Some(b)) => f(b) - f(a),
            _ => 0.0,
        };
        let rejected = delta(&|m| m.validation("reject"));
        let ignored = delta(&|m| m.validation("ignore"));
        let is_target = targets.contains(&i);
        if is_target && rejected >= 1.0 {
            targets_rejecting += 1;
        }
        if !is_target && rejected > 0.0 {
            leaked += 1;
        }
        per_node.push(json!({"node": ctx.tb.nodes[i].name, "target": is_target, "rejected": rejected, "ignored": ignored}));
    }
    let statuses = ctx.cluster.statuses(&targets).await;
    let still_connected = statuses.iter().flatten().filter(|s| s.peers.iter().any(|p| p.peer_id == attacker_peer)).count();
    let stored: usize =
        fleet_holdings(&ctx.cluster, &nodes, &HashSet::from([attacker_maker.clone()])).await.iter().map(|c| c.unwrap_or(0)).sum();
    tracker.stop();

    let t = ctx.targets();
    report.results = json!({
        "targets": ctx.names(&targets),
        "attacker": attacker,
        "nodes": per_node,
        "probes": probe_summary(&probes),
    });
    report.check(
        "targets reject the attacker's messages",
        format!("{} of {}", targets.len(), targets.len()),
        targets_rejecting.to_string(),
        targets_rejecting == targets.len(),
    );
    report.check("invalid messages not forwarded", "0 non-target nodes saw one", leaked.to_string(), leaked == 0);
    report.check("attacker disconnected at the end", "0 targets", still_connected.to_string(), still_connected == 0);
    report.check("attacker content stored", "0", stored.to_string(), stored == 0);
    let cov = coverage_of(&probes);
    report.check("honest coverage during attack", "100 %", format!("{:.2} %", cov * 100.0), cov >= 1.0);
    let p95 = p95_of(&probes);
    report.check(
        "honest latency p95 during attack",
        format!("<= {:.0} ms", t.propagation_p95_ms),
        p95.map(|v| format!("{v:.0} ms")).unwrap_or("n/a".into()),
        p95.is_some_and(|v| v <= t.propagation_p95_ms),
    );
    report.duration_s = started.elapsed().as_secs_f64();
    Ok(report)
}

// ---- rotation ----------------------------------------------------------------------------------

#[derive(Debug, Clone, Args, Serialize)]
pub struct RotationParams {
    /// Observation time (default: 3 rotation intervals, at least 300 s).
    #[arg(long)]
    pub duration_s: Option<u64>,
    /// Status sampling period.
    #[arg(long, default_value_t = 5)]
    pub sample_s: u64,
    #[arg(long, default_value_t = 2000)]
    pub probe_interval_ms: u64,
}

pub async fn rotation(ctx: &Ctx, p: RotationParams) -> Result<Report> {
    let interval = ctx.tb.rotation_interval_secs;
    if interval == 0 {
        bail!("rotation is off in this testbed: generate it with --rotation-interval-secs 60 (or more)");
    }
    let duration = p.duration_s.unwrap_or((interval * 3).max(300));
    let mut report = Report::new(
        "rotation",
        &ctx.tb,
        json!({"duration_s": duration, "sample_s": p.sample_s, "probe_interval_ms": p.probe_interval_ms, "rotation_interval_s": interval}),
    );
    let started = Instant::now();
    let nodes = ctx.ready_nodes().await?;
    let tracker = Tracker::start(&ctx.cluster, &nodes);
    tracker.wait_streaming(&nodes, Duration::from_secs(30)).await?;
    let before = ctx.cluster.all_metrics(&nodes).await;
    let alive: Origins = Arc::new(RwLock::new(nodes.clone()));
    let phase = Arc::new(Mutex::new("rotation"));
    let (stop_probes, probes) =
        probe_loop(&ctx.cluster, &tracker, &alive, &phase, Duration::from_millis(p.probe_interval_ms), Duration::from_secs(15));

    let outbound_set =
        |s: &pb::NodeStatus| -> HashSet<String> { s.peers.iter().filter(|p| p.outbound).map(|p| p.peer_id.clone()).collect() };
    let first: Vec<Option<HashSet<String>>> =
        ctx.cluster.statuses(&nodes).await.iter().map(|s| s.as_ref().map(outbound_set)).collect();
    let mut last = first.clone();
    let mut departures = vec![0usize; nodes.len()];
    let (mut samples, mut below_min) = (0usize, 0usize);
    let mut min_outbound = usize::MAX;
    eprintln!("observing {} nodes for {duration} s (rotation every ~{interval} s)...", nodes.len());
    let end = Instant::now() + Duration::from_secs(duration);
    while Instant::now() < end {
        tokio::time::sleep(Duration::from_secs(p.sample_s)).await;
        let statuses = ctx.cluster.statuses(&nodes).await;
        for (k, s) in statuses.iter().enumerate() {
            let Some(s) = s else { continue };
            let now_set = outbound_set(s);
            if let Some(prev) = &last[k] {
                departures[k] += prev.difference(&now_set).count();
            }
            samples += 1;
            min_outbound = min_outbound.min(now_set.len());
            if now_set.len() < ctx.tb.min_outbound {
                below_min += 1;
            }
            last[k] = Some(now_set);
        }
    }
    stop_probes.store(true, Ordering::Relaxed);
    let probes = probes.await?;
    tracker.stop();
    let after = ctx.cluster.all_metrics(&nodes).await;

    let results_of = ["ok", "dial_failed", "timeout", "inbound", "skipped"];
    let mut totals: serde_json::Map<String, serde_json::Value> = serde_json::Map::new();
    let mut ok_per_node = Vec::new();
    for r in results_of {
        let mut total = 0.0;
        for k in 0..nodes.len() {
            let d = match (&before[k], &after[k]) {
                (Some(a), Some(b)) => {
                    b.sum("market_discovery_rotations_total", &[("result", r)])
                        - a.sum("market_discovery_rotations_total", &[("result", r)])
                }
                _ => 0.0,
            };
            total += d;
            if r == "ok" {
                ok_per_node.push(d);
            }
        }
        totals.insert(r.into(), json!(total));
    }
    // Share of each node's initial outbound peers that are no longer outbound peers at the end.
    let replaced: Vec<f64> = first
        .iter()
        .zip(&last)
        .filter_map(|(a, b)| {
            let (a, b) = (a.as_ref()?, b.as_ref()?);
            (!a.is_empty()).then(|| a.difference(b).count() as f64 / a.len() as f64)
        })
        .collect();
    let rotated_nodes = ok_per_node.iter().filter(|&&v| v >= 1.0).count();
    let below_share = if samples == 0 { 0.0 } else { below_min as f64 / samples as f64 };

    report.results = json!({
        "rotations": totals,
        "rotations_ok_per_node": summary_json(&ok_per_node),
        "expected_per_node": duration as f64 / interval as f64,
        "initial_outbound_replaced_share": summary_json(&replaced),
        "outbound_departures_per_node": summary_json(&departures.iter().map(|&d| d as f64).collect::<Vec<_>>()),
        "min_outbound_seen": if min_outbound == usize::MAX { None } else { Some(min_outbound) },
        "samples_below_min_outbound": below_min, "samples": samples,
        "probes": probe_summary(&probes),
    });
    let need_all = duration as f64 >= 2.5 * interval as f64;
    report.check(
        "nodes that completed a rotation",
        if need_all { format!("{} of {}", nodes.len(), nodes.len()) } else { "(report only: run >= 2.5 intervals)".into() },
        format!("{rotated_nodes}"),
        !need_all || rotated_nodes == nodes.len(),
    );
    report.check(
        "status samples below min_outbound",
        "<= 1 %",
        format!("{:.2} % ({below_min}/{samples})", below_share * 100.0),
        below_share <= 0.01,
    );
    let t = ctx.targets();
    let cov = coverage_of(&probes);
    report.check("probe coverage during rotation", "100 %", format!("{:.2} %", cov * 100.0), cov >= 1.0);
    let p95 = p95_of(&probes);
    report.check(
        "probe latency p95 during rotation",
        format!("<= {:.0} ms", t.propagation_p95_ms),
        p95.map(|v| format!("{v:.0} ms")).unwrap_or("n/a".into()),
        p95.is_some_and(|v| v <= t.propagation_p95_ms),
    );
    if let Some(s) = Summary::of(&replaced) {
        report.notes.push(format!("share of initial outbound peers replaced by the end: mean {:.0} %", s.mean * 100.0));
    }
    report.duration_s = started.elapsed().as_secs_f64();
    Ok(report)
}

// ---- join --------------------------------------------------------------------------------------

#[derive(Debug, Clone, Args, Serialize)]
pub struct JoinParams {
    /// Nodes that rejoin at once with no saved peers (default: 20 % of the members, at least 3).
    #[arg(long)]
    pub joiners: Option<usize>,
    #[arg(long, default_value_t = 120)]
    pub timeout_s: u64,
}

pub async fn join(ctx: &Ctx, p: JoinParams) -> Result<Report> {
    let mut report = Report::new("join", &ctx.tb, serde_json::to_value(&p)?);
    let started = Instant::now();
    let nodes = ctx.ready_nodes().await?;
    let cores: Vec<usize> = ctx.tb.regular().filter(|n| n.core).map(|n| n.index).collect();
    let mut candidates: Vec<usize> = nodes.iter().copied().filter(|&i| !ctx.tb.nodes[i].core).collect();
    candidates.shuffle(&mut rand::thread_rng());
    let count = p.joiners.unwrap_or((nodes.len() / 5).max(3)).clamp(1, candidates.len().max(1));
    let joiners: Vec<usize> = candidates.into_iter().take(count).collect();
    let names = ctx.names(&joiners);

    eprintln!("stopping {} nodes and wiping their saved peers...", joiners.len());
    ctx.backend.stop(&names, false).await?;
    for &j in &joiners {
        let _ = std::fs::remove_file(ctx.tb.node_dir(&ctx.tb.nodes[j]).join("peers.json"));
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let before = ctx.cluster.all_metrics(&cores).await;

    eprintln!("starting them all at once; they know only the bootstrap list...");
    let t0 = Instant::now();
    ctx.backend.start(&names).await?;
    let mut ready_s: HashMap<usize, f64> = HashMap::new();
    let mut core_peak = vec![0u32; cores.len()];
    let deadline = t0 + Duration::from_secs(p.timeout_s);
    while ready_s.len() < joiners.len() && Instant::now() < deadline {
        let pending: Vec<usize> = joiners.iter().copied().filter(|j| !ready_s.contains_key(j)).collect();
        let (js, cs) = futures::join!(ctx.cluster.statuses(&pending), ctx.cluster.statuses(&cores));
        for (&j, s) in pending.iter().zip(&js) {
            if let Some(s) = s
                && ctx.cluster.is_ready(s, nodes.len())
            {
                ready_s.insert(j, t0.elapsed().as_secs_f64());
            }
        }
        for (k, s) in cs.iter().enumerate() {
            if let Some(s) = s {
                core_peak[k] = core_peak[k].max(inbound_of(s));
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // Let the bootstrap nodes' sessions run out, then see how much room they have left.
    tokio::time::sleep(Duration::from_secs(15)).await;
    let settled: Vec<u32> = ctx.cluster.statuses(&cores).await.iter().map(|s| s.as_ref().map_or(0, inbound_of)).collect();
    let after = ctx.cluster.all_metrics(&cores).await;

    let mut core_rows = Vec::new();
    let mut denied_total = 0.0;
    for (k, &c) in cores.iter().enumerate() {
        let delta = |name: &str, filter: &[(&str, &str)]| match (&before[k], &after[k]) {
            (Some(a), Some(b)) => b.sum(name, filter) - a.sum(name, filter),
            _ => 0.0,
        };
        let denied = delta("market_discovery_connections_denied_total", &[]);
        denied_total += denied;
        core_rows.push(json!({
            "node": ctx.tb.nodes[c].name,
            "bootstrap_node": ctx.tb.is_seed(&ctx.tb.nodes[c]),
            "peak_inbound": core_peak[k],
            "inbound_15s_after": settled[k],
            "denied": denied,
            "sessions_expired": delta("market_discovery_bootstrap_sessions_total", &[("end", "expired")]),
            "sessions_evicted": delta("market_discovery_bootstrap_sessions_total", &[("end", "evicted")]),
            "bytes": delta("libp2p_bandwidth_bytes_total", &[]),
        }));
    }
    let times: Vec<f64> = ready_s.values().copied().collect();
    let target_s = if ctx.tb.netem.is_tor_like() { 120.0 } else { 30.0 };
    let slowest = times.iter().copied().fold(0.0, f64::max);
    report.results = json!({
        "joiners": names,
        "ready_s": summary_json(&times),
        "ready": ready_s.len(),
        "bootstrap_list": cores.iter().map(|&c| ctx.tb.nodes[c].name.clone()).collect::<Vec<_>>(),
        "core_nodes": core_rows,
    });
    report.check(
        "joiners connected and meshed",
        format!("all {} within {target_s:.0} s", joiners.len()),
        format!("{}/{} (slowest {slowest:.1} s)", ready_s.len(), joiners.len()),
        ready_s.len() == joiners.len() && slowest <= target_s,
    );
    report.check("connections refused by the bootstrap-list nodes", "0", format!("{denied_total:.0}"), denied_total == 0.0);
    report.notes.push(format!(
        "bootstrap-list nodes, inbound connections: peak {:?}, 15 s after the join {:?} ({})",
        core_peak,
        settled,
        if ctx.tb.bootstrap_mode { "dedicated bootstrap nodes" } else { "ordinary nodes" }
    ));
    report.duration_s = started.elapsed().as_secs_f64();
    Ok(report)
}

/// Inbound connections in a status: the slots joining nodes compete for.
fn inbound_of(s: &pb::NodeStatus) -> u32 {
    s.peers.iter().filter(|p| !p.outbound).count() as u32
}
