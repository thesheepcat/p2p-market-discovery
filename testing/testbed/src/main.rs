//! `discovery-testbed`: a local test network of maker-announcement nodes (Docker Compose or native
//! processes), with scenarios that measure propagation, expiry, offline announcements, fresh-taker
//! sync, load, churn
//! and resistance to an invalid-message attacker.

#![forbid(unsafe_code)]

mod attack;
mod backend;
mod cluster;
mod exporter;
mod layout;
mod makers;
mod netem;
mod report;
mod scenarios;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use clap::{Parser, Subcommand};

use backend::Backend;
use cluster::Cluster;
use layout::{BackendKind, GenerateOptions, Testbed};
use netem::NetemProfile;
use report::Report;
use scenarios::Ctx;

#[derive(Parser)]
#[command(version, about = "Local test network for p2p-market-discovery")]
struct Cli {
    /// Testbed directory (created by `generate`).
    #[arg(short, long, global = true, default_value = "testing/testbed/runs/current")]
    dir: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create a testbed: node keys and configs, and for Docker the Compose file and monitoring.
    Generate {
        /// Output directory (default testbed/runs/<backend>-<nodes>). `testing/testbed/runs/current`
        /// is pointed at it.
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long, value_enum, default_value_t = BackendKind::Docker)]
        backend: BackendKind,
        /// Regular nodes, started by `up`.
        #[arg(long, default_value_t = 10)]
        nodes: usize,
        /// Bootstrap nodes (the first N), listed in every node's config.
        #[arg(long, default_value_t = 3)]
        core: usize,
        /// Extra nodes not started by `up`, for the fresh-taker scenario.
        #[arg(long, default_value_t = 2)]
        late: usize,
        /// Latency emulation (Docker only).
        #[arg(long, value_enum, default_value_t = NetemProfile::Off)]
        netem: NetemProfile,
        #[arg(long, default_value_t = 8)]
        min_peers: usize,
        #[arg(long, default_value_t = 4)]
        min_outbound: usize,
        /// Outbound peer rotation period of every node (0 = off). Use 60–120 to watch rotation in
        /// a short run; the node default is 2700.
        #[arg(long, default_value_t = 2700)]
        rotation_interval_secs: u64,
        /// Run the core nodes as dedicated bootstrap nodes (no topic, short sessions).
        #[arg(long)]
        bootstrap_mode: bool,
        #[arg(long, default_value = "p2p-market-discovery-testbed:latest")]
        image: String,
        #[arg(long, default_value = "info")]
        log_level: String,
        /// Replace an existing testbed in --out.
        #[arg(long)]
        force: bool,
    },
    /// Build the Docker image (p2p-market-discovery + discovery-testbed) from the repository.
    Build {
        #[arg(long, default_value = ".")]
        repo: PathBuf,
        #[arg(long, default_value = "p2p-market-discovery-testbed:latest")]
        image: String,
    },
    /// Start the regular nodes and wait until they are connected.
    Up {
        /// Also start the exporter, Prometheus (127.0.0.1:9090) and Grafana (127.0.0.1:3000).
        #[arg(long)]
        monitoring: bool,
        /// Return without waiting for the nodes to connect.
        #[arg(long)]
        no_wait: bool,
        /// Nodes started together after the core nodes.
        #[arg(long, default_value_t = 10)]
        batch: usize,
        /// Pause between batches.
        #[arg(long, default_value_t = 2000)]
        batch_interval_ms: u64,
    },
    /// Stop and remove every node (and the monitoring stack).
    Down,
    /// One line per node: running, peers, mesh, online makers, memory, traffic.
    Status,
    /// Start nodes (e.g. after `stop`).
    Start { nodes: Vec<String> },
    /// Stop nodes gracefully.
    Stop { nodes: Vec<String> },
    /// Kill nodes (crash).
    Kill { nodes: Vec<String> },
    /// Change latency emulation on running nodes (Docker only).
    Netem {
        #[arg(long, value_enum)]
        profile: NetemProfile,
        /// Nodes to change (default: all running).
        nodes: Vec<String>,
    },
    /// Run one scenario against the running testbed.
    Run {
        #[command(subcommand)]
        scenario: Scenario,
    },
    /// Run every scenario in turn and summarize.
    Suite {
        /// Shorter durations (about 10 minutes in all instead of about 25).
        #[arg(long)]
        quick: bool,
    },
    /// Serve every node's metrics, labelled by node, for Prometheus.
    Exporter {
        #[arg(long, default_value = "testing/testbed/runs/current/nodes")]
        nodes_dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:9500")]
        listen: SocketAddr,
    },
    /// Act as the adversary (used by the adversary scenario).
    Attack(attack::AttackArgs),
}

#[derive(Subcommand)]
enum Scenario {
    /// Time for a MakerOnline announcement to reach every node (p50/p95/p99), and coverage.
    Propagation(scenarios::PropagationParams),
    /// Time for a freshly started node to list every online maker.
    FreshTaker(scenarios::FreshTakerParams),
    /// Makers that do not re-announce disappear everywhere after expires_at.
    Expiry(scenarios::ExpiryParams),
    /// Makers announcing MakerOffline disappear everywhere; replays are refused.
    Offline(scenarios::OfflineParams),
    /// Many makers refreshing: memory, bandwidth, convergence, latency under load.
    Load(scenarios::LoadParams),
    /// Take a share of the nodes down and back: coverage meanwhile and recovery.
    Churn(scenarios::ChurnParams),
    /// A peer sending invalid messages: rejected, not forwarded, disconnected.
    Adversary(scenarios::AdversaryParams),
    /// Outbound peer rotation: how often outbound peers change, and propagation meanwhile.
    Rotation(scenarios::RotationParams),
    /// Nodes with no saved peers join at once: join time and load on the bootstrap nodes.
    Join(scenarios::JoinParams),
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Generate {
            out,
            backend,
            nodes,
            core,
            late,
            netem,
            min_peers,
            min_outbound,
            rotation_interval_secs,
            bootstrap_mode,
            image,
            log_level,
            force,
        } => {
            let default_out = out.is_none();
            let out = out.unwrap_or_else(|| {
                PathBuf::from("testing/testbed/runs").join(format!(
                    "{}-{nodes}{}",
                    match backend {
                        BackendKind::Docker => "docker",
                        BackendKind::Native => "native",
                    },
                    if netem == NetemProfile::Off { String::new() } else { format!("-{netem}") }
                ))
            });
            let tb = layout::generate(&GenerateOptions {
                out: out.clone(),
                backend,
                nodes,
                core,
                late,
                netem,
                min_peers,
                min_outbound,
                rotation_interval_secs,
                bootstrap_mode,
                image,
                log_level,
                force,
            })?;
            if default_out || out.parent() == Some(Path::new("testing/testbed/runs")) {
                point_current(&tb.dir)?;
            }
            println!(
                "generated {} ({:?}, {} regular + {} late nodes, {} core, netem {}) in {}",
                tb.name,
                tb.backend,
                tb.regular().count(),
                tb.nodes.len() - tb.regular().count(),
                tb.nodes.iter().filter(|n| n.core).count(),
                tb.netem,
                tb.dir.display()
            );
            if tb.backend == BackendKind::Docker {
                println!("next: discovery-testbed build   (once)   then   discovery-testbed up [--monitoring]");
            } else {
                println!("next: discovery-testbed up");
            }
            Ok(())
        }
        Cmd::Build { repo, image } => backend::build_image(&repo, &image).await,
        Cmd::Exporter { nodes_dir, listen } => exporter::serve(nodes_dir, listen).await,
        Cmd::Attack(a) => attack::run(a).await,
        cmd => {
            let tb = Testbed::load(&cli.dir)?;
            let ctx = Ctx { backend: Arc::new(Backend::new(&tb)), cluster: Cluster::new(&tb), tb };
            with_testbed(ctx, cmd).await
        }
    }
}

async fn with_testbed(ctx: Ctx, cmd: Cmd) -> Result<()> {
    match cmd {
        Cmd::Up { monitoring, no_wait, batch, batch_interval_ms } => {
            ctx.backend.up(monitoring, batch, Duration::from_millis(batch_interval_ms)).await?;
            if ctx.backend.kind() == BackendKind::Docker && monitoring {
                println!("Grafana: http://127.0.0.1:3000   Prometheus: http://127.0.0.1:9090");
            }
            if !no_wait {
                let nodes: Vec<usize> = ctx.tb.members().map(|n| n.index).collect();
                eprintln!("waiting for {} nodes...", nodes.len());
                ctx.cluster.wait_ready(&nodes, Duration::from_secs(300)).await?;
            }
            Ok(())
        }
        Cmd::Down => ctx.backend.down().await,
        Cmd::Status => status(&ctx).await,
        Cmd::Start { nodes } => ctx.backend.start(&nodes).await,
        Cmd::Stop { nodes } => ctx.backend.stop(&nodes, false).await,
        Cmd::Kill { nodes } => ctx.backend.stop(&nodes, true).await,
        Cmd::Netem { profile, nodes } => {
            let nodes = if nodes.is_empty() { ctx.backend.running_names().await.into_iter().collect() } else { nodes };
            ctx.backend.netem(&nodes, profile).await?;
            println!(
                "netem {profile} applied to {} nodes (not saved: a restarted container gets its generated profile back)",
                nodes.len()
            );
            Ok(())
        }
        Cmd::Run { scenario } => {
            let report = run_scenario(&ctx, scenario).await?;
            report.finish(&ctx.tb)?;
            if !report.passed() {
                std::process::exit(2);
            }
            Ok(())
        }
        Cmd::Suite { quick } => suite(&ctx, quick).await,
        Cmd::Generate { .. } | Cmd::Build { .. } | Cmd::Exporter { .. } | Cmd::Attack(_) => unreachable!(),
    }
}

async fn run_scenario(ctx: &Ctx, s: Scenario) -> Result<Report> {
    match s {
        Scenario::Propagation(p) => scenarios::propagation(ctx, p).await,
        Scenario::FreshTaker(p) => scenarios::fresh_taker(ctx, p).await,
        Scenario::Expiry(p) => scenarios::expiry(ctx, p).await,
        Scenario::Offline(p) => scenarios::offline(ctx, p).await,
        Scenario::Load(p) => scenarios::load(ctx, p).await,
        Scenario::Churn(p) => scenarios::churn(ctx, p).await,
        Scenario::Adversary(p) => scenarios::adversary(ctx, p).await,
        Scenario::Rotation(p) => scenarios::rotation(ctx, p).await,
        Scenario::Join(p) => scenarios::join(ctx, p).await,
    }
}

async fn suite(ctx: &Ctx, quick: bool) -> Result<()> {
    use scenarios::*;
    let mut plan: Vec<Scenario> = vec![
        Scenario::Propagation(PropagationParams {
            samples: if quick { 20 } else { 50 },
            interval_ms: 500,
            timeout_s: 30,
            background_makers: 0,
        }),
        Scenario::Expiry(ExpiryParams { makers: 10, ttl_s: 20, timeout_s: 30 }),
        Scenario::Offline(OfflineParams { makers: 10, timeout_s: 30 }),
    ];
    if ctx.tb.nodes.iter().any(|n| n.late) {
        plan.push(Scenario::FreshTaker(FreshTakerParams {
            makers: 200,
            refresh_s: 60,
            node: None,
            timeout_s: 180,
            keep_data: false,
        }));
    }
    plan.push(Scenario::Adversary(AdversaryParams {
        targets: 3,
        duration_s: if quick { 30 } else { 60 },
        rate: 5.0,
        probe_interval_ms: 2000,
    }));
    plan.push(Scenario::Churn(ChurnParams {
        fraction: 0.2,
        mode: StopMode::Kill,
        include_core: false,
        baseline_s: if quick { 15 } else { 30 },
        down_s: if quick { 30 } else { 60 },
        makers: 200,
        refresh_s: 30,
        probe_interval_ms: 2000,
        recovery_timeout_s: 180,
    }));
    plan.push(Scenario::Join(JoinParams { joiners: None, timeout_s: 120 }));
    if (60..=120).contains(&ctx.tb.rotation_interval_secs) {
        plan.push(Scenario::Rotation(RotationParams {
            duration_s: Some(ctx.tb.rotation_interval_secs * 3),
            sample_s: 5,
            probe_interval_ms: 2000,
        }));
    }
    plan.push(Scenario::Load(LoadParams {
        makers: 1000,
        refresh_s: 60,
        duration_s: if quick { 120 } else { 300 },
        sample_s: 10,
        probe_interval_s: 10,
    }));

    let mut rows = Vec::new();
    for s in plan {
        match run_scenario(ctx, s).await {
            Ok(report) => {
                let path = report.finish(&ctx.tb)?;
                let passed = report.checks.iter().filter(|c| c.pass).count();
                rows.push((
                    report.scenario.clone(),
                    format!("{passed}/{} checks passed", report.checks.len()),
                    path.display().to_string(),
                ));
            }
            Err(e) => rows.push(("(scenario)".into(), format!("ERROR: {e:#}"), String::new())),
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    println!("\n== suite summary ({}) ==", ctx.tb.name);
    for (s, r, p) in &rows {
        println!("  {s:<12} {r:<24} {p}");
    }
    let summary = serde_json::json!({
        "testbed": ctx.tb.name,
        "rows": rows.iter().map(|(s, r, p)| serde_json::json!({"scenario": s, "result": r, "report": p})).collect::<Vec<_>>(),
    });
    let path = ctx.tb.results_dir().join(format!("{}-suite.json", report::timestamp()));
    std::fs::write(&path, serde_json::to_string_pretty(&summary)?)?;
    println!("  summary: {}", path.display());
    Ok(())
}

async fn status(ctx: &Ctx) -> Result<()> {
    let running = ctx.backend.running_names().await;
    let indices: Vec<usize> = ctx.tb.nodes.iter().map(|n| n.index).collect();
    let statuses = ctx.cluster.statuses(&indices).await;
    let metrics = ctx.cluster.all_metrics(&indices).await;
    println!(
        "{:<9} {:<5} {:<8} {:>5} {:>4} {:>5} {:>5} {:>5} {:>6} {:>8} {:>9} {:>9}",
        "node", "role", "state", "peers", "out", "mesh", "kad", "known", "makers", "rss MB", "in MB", "out MB"
    );
    for (k, n) in ctx.tb.nodes.iter().enumerate() {
        let role = if ctx.tb.is_seed(n) {
            "boot"
        } else if n.core {
            "core"
        } else if n.late {
            "late"
        } else {
            ""
        };
        let state = if running.contains(&n.name) { "running" } else { "stopped" };
        match (&statuses[k], &metrics[k]) {
            (Some(s), m) => {
                let m = m.clone().unwrap_or_default();
                println!(
                    "{:<9} {:<5} {:<8} {:>5} {:>4} {:>5} {:>5} {:>5} {:>6} {:>8.1} {:>9.2} {:>9.2}",
                    n.name,
                    role,
                    state,
                    s.connected_peers,
                    s.outbound_peers,
                    ctx.cluster.mesh_peers(s),
                    s.routing_table_peers,
                    s.known_peers,
                    ctx.cluster.online_makers(s),
                    m.rss() / 1048576.0,
                    m.bytes_in() / 1048576.0,
                    m.bytes_out() / 1048576.0
                );
            }
            (None, _) => println!("{:<9} {:<5} {:<8} {:>5}", n.name, role, state, "-"),
        }
    }
    Ok(())
}

/// Points `testing/testbed/runs/current` at `dir`.
fn point_current(dir: &Path) -> Result<()> {
    let link = Path::new("testing/testbed/runs/current");
    if let Ok(meta) = std::fs::symlink_metadata(link) {
        if !meta.file_type().is_symlink() {
            bail!("{} exists and is not a symlink", link.display());
        }
        std::fs::remove_file(link)?;
    }
    std::os::unix::fs::symlink(dir, link)?;
    Ok(())
}
