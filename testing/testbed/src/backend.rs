//! Node lifecycle for both backends: Docker Compose (one container per node) and native
//! processes (one `p2p-market-discovery` per node on its own 127.0.x.y address).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::process::Command;

use crate::layout::{BackendKind, Testbed};
use crate::netem::NetemProfile;

pub struct Backend {
    tb: Testbed,
    /// Native processes started by this invocation, kept so they can be reaped.
    children: Mutex<HashMap<String, std::process::Child>>,
}

impl Backend {
    pub fn new(tb: &Testbed) -> Self {
        Self { tb: tb.clone(), children: Mutex::new(HashMap::new()) }
    }

    pub fn kind(&self) -> BackendKind {
        self.tb.backend
    }

    // ---- whole testbed ---------------------------------------------------------------------

    /// Starts every regular node (and the monitoring stack if asked): the core nodes first, then
    /// the others in batches of `batch` every `interval`, the way a real network grows rather
    /// than every node hitting the bootstrap nodes in the same second.
    pub async fn up(&self, monitoring: bool, batch: usize, interval: Duration) -> Result<()> {
        if monitoring {
            match self.tb.backend {
                BackendKind::Docker => self.compose(&["up", "-d", "--no-recreate", "exporter", "prometheus", "grafana"]).await?,
                BackendKind::Native => tracing::warn!(
                    "the monitoring stack needs the docker backend; natively, run `discovery-testbed exporter` and point a Prometheus at it"
                ),
            }
        }
        let core: Vec<String> = self.tb.regular().filter(|n| n.core).map(|n| n.name.clone()).collect();
        let rest: Vec<String> = self.tb.regular().filter(|n| !n.core).map(|n| n.name.clone()).collect();
        eprintln!("starting {} core nodes...", core.len());
        self.start(&core).await?;
        tokio::time::sleep(interval).await;
        for (k, chunk) in rest.chunks(batch.max(1)).enumerate() {
            eprintln!("starting {} nodes ({}/{})...", chunk.len(), (k * batch.max(1) + chunk.len()), rest.len());
            self.start(chunk).await?;
            tokio::time::sleep(interval).await;
        }
        Ok(())
    }

    /// Stops and removes every node, the adversary and the monitoring stack.
    pub async fn down(&self) -> Result<()> {
        match self.tb.backend {
            BackendKind::Docker => {
                self.compose(&[
                    "--profile",
                    "late",
                    "--profile",
                    "adversary",
                    "--profile",
                    "monitoring",
                    "down",
                    "--remove-orphans",
                    "-t",
                    "10",
                ])
                .await
            }
            BackendKind::Native => {
                let names: Vec<String> = self.tb.nodes.iter().map(|n| n.name.clone()).collect();
                self.stop(&names, false).await
            }
        }
    }

    // ---- single nodes ----------------------------------------------------------------------

    pub async fn start(&self, names: &[String]) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        match self.tb.backend {
            BackendKind::Docker => {
                let mut args = vec!["up".to_string(), "-d".into(), "--no-recreate".into(), "--no-deps".into()];
                args.extend(names.iter().cloned());
                self.compose(&args).await
            }
            BackendKind::Native => {
                for name in names {
                    if self.is_running(name).await {
                        continue;
                    }
                    self.spawn_native(name)?;
                }
                Ok(())
            }
        }
    }

    /// Stops nodes gracefully (SIGTERM, then SIGKILL after 10 s) or kills them at once.
    pub async fn stop(&self, names: &[String], kill: bool) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        match self.tb.backend {
            BackendKind::Docker => {
                let containers: Vec<String> = names.iter().map(|n| self.tb.container(n)).collect();
                let mut args: Vec<String> =
                    if kill { vec!["kill".into()] } else { vec!["stop".into(), "-t".into(), "10".into()] };
                args.extend(containers);
                // Stopping a container that is not running is not an error here.
                let _ = run("docker", &args).await;
                Ok(())
            }
            BackendKind::Native => {
                let futs = names.iter().map(|name| self.stop_native(name, kill));
                for r in futures::future::join_all(futs).await {
                    r?;
                }
                Ok(())
            }
        }
    }

    /// Names of the nodes that are running, in one call.
    pub async fn running_names(&self) -> std::collections::HashSet<String> {
        match self.tb.backend {
            BackendKind::Docker => {
                let filter = format!("label=com.docker.compose.project={}", self.tb.project);
                let out = run("docker", &["ps", "--filter", &filter, "--format", "{{.Names}}"]).await.unwrap_or_default();
                let prefix = format!("{}-", self.tb.project);
                out.lines()
                    .filter_map(|l| l.trim().strip_prefix(&prefix))
                    .filter(|n| n.starts_with("node-"))
                    .map(String::from)
                    .collect()
            }
            BackendKind::Native => {
                let mut set = std::collections::HashSet::new();
                for n in &self.tb.nodes {
                    if self.is_running(&n.name).await {
                        set.insert(n.name.clone());
                    }
                }
                set
            }
        }
    }

    pub async fn is_running(&self, name: &str) -> bool {
        match self.tb.backend {
            BackendKind::Docker => {
                let out = run("docker", &["inspect", "-f", "{{.State.Running}}", &self.tb.container(name)]).await;
                matches!(out, Ok(s) if s.trim() == "true")
            }
            BackendKind::Native => {
                if let Some(child) = self.children.lock().unwrap().get_mut(name) {
                    return matches!(child.try_wait(), Ok(None));
                }
                self.pid_of(name).is_some_and(pid_alive)
            }
        }
    }

    /// Changes latency emulation on running nodes (Docker only).
    pub async fn netem(&self, names: &[String], profile: NetemProfile) -> Result<()> {
        if self.tb.backend != BackendKind::Docker {
            bail!("latency emulation needs the docker backend");
        }
        for name in names {
            let node = self.tb.node(name)?;
            let container = self.tb.container(name);
            let mut args: Vec<String> = vec!["exec".into(), "-u".into(), "0".into(), container, "tc".into(), "qdisc".into()];
            match profile.netem_args(node.index) {
                Some(netem) => {
                    args.extend(["replace", "dev", "eth0", "root", "netem"].map(String::from));
                    args.extend(netem.split_whitespace().map(String::from));
                }
                None => args.extend(["del", "dev", "eth0", "root"].map(String::from)),
            }
            if let Err(e) = run("docker", &args).await {
                // Deleting a qdisc that does not exist fails harmlessly.
                if profile != NetemProfile::Off {
                    return Err(e.context(format!("netem on {name}")));
                }
            }
        }
        Ok(())
    }

    /// Runs `discovery-testbed attack <args>` as the adversary (a container on the testbed network,
    /// or a local process) and waits for it. Returns the host path of its JSON report.
    pub async fn attack(&self, args: &[String]) -> Result<PathBuf> {
        let report_host = self.tb.dir.join("adversary").join("report.json");
        std::fs::create_dir_all(report_host.parent().unwrap())?;
        let _ = std::fs::remove_file(&report_host);
        match self.tb.backend {
            BackendKind::Docker => {
                let mut cargs: Vec<String> =
                    vec!["run".into(), "--rm".into(), "-T".into(), "--no-deps".into(), "adversary".into()];
                cargs.extend(["discovery-testbed".to_string(), "attack".into(), "--report".into(), "/report/report.json".into()]);
                cargs.extend(args.iter().cloned());
                self.compose(&cargs).await?;
            }
            BackendKind::Native => {
                let exe = std::env::current_exe()?;
                let mut cmd = Command::new(exe);
                cmd.arg("attack").arg("--report").arg(&report_host).args(args);
                let status = cmd.status().await?;
                if !status.success() {
                    bail!("attacker exited with {status}");
                }
            }
        }
        Ok(report_host)
    }

    // ---- helpers ---------------------------------------------------------------------------

    async fn compose<S: AsRef<str>>(&self, args: &[S]) -> Result<()> {
        let file = self.tb.dir.join("docker-compose.yml");
        let (prog, mut full) = compose_command().await?;
        full.extend(["-f".to_string(), file.display().to_string(), "-p".into(), self.tb.project.clone()]);
        full.extend(args.iter().map(|a| a.as_ref().to_string()));
        run(&prog, &full).await.map(|_| ())
    }

    fn spawn_native(&self, name: &str) -> Result<()> {
        let node = self.tb.node(name)?;
        let dir = self.tb.node_dir(node);
        let log = std::fs::OpenOptions::new().create(true).append(true).open(dir.join("node.log"))?;
        let bin = daemon_binary()?;
        use std::os::unix::process::CommandExt;
        let child = std::process::Command::new(&bin)
            .arg("--config")
            .arg(dir.join("node.toml"))
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            // Own process group: Ctrl-C on the tool does not take the nodes down with it.
            .process_group(0)
            .spawn()
            .with_context(|| format!("starting {}", bin.display()))?;
        std::fs::write(dir.join("pid"), child.id().to_string())?;
        self.children.lock().unwrap().insert(name.to_string(), child);
        Ok(())
    }

    async fn stop_native(&self, name: &str, kill: bool) -> Result<()> {
        let Some(pid) = self.pid_of(name) else { return Ok(()) };
        if !self.is_running(name).await {
            return Ok(());
        }
        let _ = run("kill", &[if kill { "-KILL" } else { "-TERM" }, &pid.to_string()]).await;
        for _ in 0..100 {
            if !self.is_running(name).await {
                self.children.lock().unwrap().remove(name);
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = run("kill", &["-KILL", &pid.to_string()]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        if let Some(mut c) = self.children.lock().unwrap().remove(name) {
            let _ = c.wait();
        }
        Ok(())
    }

    fn pid_of(&self, name: &str) -> Option<u32> {
        let node = self.tb.node(name).ok()?;
        std::fs::read_to_string(self.tb.node_dir(node).join("pid")).ok()?.trim().parse().ok()
    }
}

impl Drop for Backend {
    fn drop(&mut self) {
        // Native nodes keep running after the tool exits (they are reparented to init); dropping
        // the handles here does not stop them.
        self.children.lock().unwrap().clear();
    }
}

fn pid_alive(pid: u32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        // Field 3 is the state; `Z` is a zombie, `X` dead.
        Ok(stat) => {
            let state = stat.rsplit(')').next().and_then(|r| r.split_whitespace().next());
            // The program itself must be `p2p-market-discovery` (argv[0]), not merely a path containing it:
            // the repository folder has the same name.
            let cmd_ok = std::fs::read(format!("/proc/{pid}/cmdline")).is_ok_and(|c| {
                let argv0 = c.split(|b| *b == 0).next().unwrap_or_default();
                Path::new(std::str::from_utf8(argv0).unwrap_or_default()).file_name() == Some(DAEMON_BIN.as_ref())
            });
            cmd_ok && !matches!(state, Some("Z") | Some("X"))
        }
        Err(_) => false,
    }
}

/// File name of the daemon binary.
pub const DAEMON_BIN: &str = "p2p-market-discovery";

/// `p2p-market-discovery` next to this executable, or `$P2P_MARKET_DISCOVERY_BIN`.
pub fn daemon_binary() -> Result<PathBuf> {
    if let Ok(p) = std::env::var("P2P_MARKET_DISCOVERY_BIN") {
        return Ok(PathBuf::from(p));
    }
    let exe = std::env::current_exe()?;
    let bin = exe.with_file_name(DAEMON_BIN);
    if !bin.exists() {
        bail!(
            "{} not found: build it with `cargo build --release -p p2p-market-discovery` or set P2P_MARKET_DISCOVERY_BIN",
            bin.display()
        );
    }
    Ok(bin)
}

/// `docker compose` (plugin) or the standalone `docker-compose`.
async fn compose_command() -> Result<(String, Vec<String>)> {
    if run("docker", &["compose", "version"]).await.is_ok() {
        return Ok(("docker".into(), vec!["compose".into()]));
    }
    if run("docker-compose", &["version"]).await.is_ok() {
        return Ok(("docker-compose".into(), vec![]));
    }
    bail!(
        "Docker Compose not found: install the compose plugin (e.g. `sudo apt install docker-compose-v2`) and make sure \
         your user can reach the Docker daemon (`sudo usermod -aG docker $USER`, then log in again)"
    )
}

/// Runs a command, returning its stdout; a non-zero exit is an error carrying stderr.
pub async fn run<S: AsRef<str>>(prog: &str, args: &[S]) -> Result<String> {
    let args: Vec<&str> = args.iter().map(|a| a.as_ref()).collect();
    let out = Command::new(prog).args(&args).stdin(Stdio::null()).output().await.with_context(|| format!("running {prog}"))?;
    if !out.status.success() {
        bail!("`{prog} {}` failed ({}): {}", args.join(" "), out.status, String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Builds the testbed image from the repository at `repo`.
pub async fn build_image(repo: &Path, image: &str) -> Result<()> {
    let dockerfile = repo.join("testing/testbed/Dockerfile");
    if !dockerfile.exists() {
        bail!("{} not found: run this from the repository root or pass --repo", dockerfile.display());
    }
    let status = Command::new("docker")
        .env("DOCKER_BUILDKIT", "1")
        .args(["build", "-t", image, "-f"])
        .arg(&dockerfile)
        .arg(repo)
        .status()
        .await
        .context("running docker build")?;
    if !status.success() {
        bail!("docker build failed ({status})");
    }
    Ok(())
}
