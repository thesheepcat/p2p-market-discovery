//! A Prometheus endpoint aggregating every node's metrics (read through the API sockets, since
//! each node's own metrics endpoint is loopback-only), with a `node` label added to each sample.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use p2p_market_discovery::pb;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct Exporter {
    nodes_dir: PathBuf,
    clients: Mutex<HashMap<String, p2p_market_discovery::Client>>,
}

impl Exporter {
    fn node_dirs(&self) -> Vec<(String, PathBuf)> {
        let mut out: Vec<(String, PathBuf)> = std::fs::read_dir(&self.nodes_dir)
            .map(|rd| {
                rd.flatten()
                    .filter(|e| e.path().is_dir())
                    .filter_map(|e| Some((e.file_name().to_str()?.to_string(), e.path())))
                    .collect()
            })
            .unwrap_or_default();
        out.sort();
        out
    }

    async fn scrape(&self, name: &str, dir: &Path) -> Option<String> {
        let cached = self.clients.lock().unwrap().get(name).cloned();
        let mut client = match cached {
            Some(c) => c,
            None => {
                if !dir.join("node.sock").exists() {
                    return None;
                }
                let cookie = std::fs::read_to_string(dir.join(".cookie")).ok()?;
                let c = tokio::time::timeout(
                    Duration::from_secs(2),
                    p2p_market_discovery::connect(&dir.join("node.sock"), cookie.trim()),
                )
                .await
                .ok()?
                .ok()?;
                self.clients.lock().unwrap().insert(name.to_string(), c.clone());
                c
            }
        };
        match tokio::time::timeout(Duration::from_secs(3), client.metrics(pb::Empty {})).await {
            Ok(Ok(r)) => Some(r.into_inner().openmetrics),
            _ => {
                self.clients.lock().unwrap().remove(name);
                None
            }
        }
    }

    async fn render(&self) -> String {
        let dirs = self.node_dirs();
        let texts = futures::future::join_all(dirs.iter().map(|(n, d)| self.scrape(n, d))).await;
        let mut merged = Merged::default();
        let up_samples: Vec<String> =
            dirs.iter().zip(&texts).map(|((n, _), t)| format!("testbed_node_up{{node=\"{n}\"}} {}", t.is_some() as u8)).collect();
        for ((name, _), text) in dirs.iter().zip(&texts) {
            if let Some(text) = text {
                merged.add(name, text);
            }
        }
        let mut out = String::new();
        out.push_str("# HELP testbed_node_up Whether the node's API answered the last scrape.\n# TYPE testbed_node_up gauge\n");
        for s in up_samples {
            out.push_str(&s);
            out.push('\n');
        }
        out.push_str(&merged.render());
        out.push_str("# EOF\n");
        out
    }
}

/// OpenMetrics families from several nodes, merged so each family's metadata appears once and
/// its samples stay together.
#[derive(Default)]
struct Merged {
    order: Vec<String>,
    families: HashMap<String, (Vec<String>, Vec<String>)>, // name -> (metadata lines, samples)
}

impl Merged {
    fn add(&mut self, node: &str, text: &str) {
        let mut current = String::new();
        for line in text.lines() {
            if line == "# EOF" || line.is_empty() {
                continue;
            }
            if let Some(rest) = line.strip_prefix("# ") {
                let mut parts = rest.splitn(3, ' ');
                let (_kind, name) = (parts.next().unwrap_or_default(), parts.next().unwrap_or_default());
                if name != current {
                    current = name.to_string();
                }
                let fam = self.family(&current);
                if !fam.0.iter().any(|l| l == line) {
                    fam.0.push(line.to_string());
                }
                continue;
            }
            let sample = with_node_label(line, node);
            self.family(&current).1.push(sample);
        }
    }

    fn family(&mut self, name: &str) -> &mut (Vec<String>, Vec<String>) {
        if !self.families.contains_key(name) {
            self.order.push(name.to_string());
        }
        self.families.entry(name.to_string()).or_default()
    }

    fn render(&self) -> String {
        let mut out = String::new();
        for name in &self.order {
            let (meta, samples) = &self.families[name];
            for l in meta.iter().chain(samples) {
                out.push_str(l);
                out.push('\n');
            }
        }
        out
    }
}

fn with_node_label(line: &str, node: &str) -> String {
    match line.find(['{', ' ']) {
        Some(i) if line.as_bytes()[i] == b'{' => {
            let (name, rest) = line.split_at(i + 1);
            if rest.starts_with('}') { format!("{name}node=\"{node}\"{rest}") } else { format!("{name}node=\"{node}\",{rest}") }
        }
        Some(i) => format!("{}{{node=\"{node}\"}}{}", &line[..i], &line[i..]),
        None => line.to_string(),
    }
}

pub async fn serve(nodes_dir: PathBuf, listen: SocketAddr) -> Result<()> {
    let exporter = Arc::new(Exporter { nodes_dir, clients: Mutex::new(HashMap::new()) });
    let listener = TcpListener::bind(listen).await?;
    eprintln!("exporter listening on http://{listen}/metrics (nodes in {})", exporter.nodes_dir.display());
    loop {
        let (mut stream, _) = listener.accept().await?;
        let exporter = exporter.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let _ = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await;
            let body = exporter.render().await;
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/openmetrics-text; version=1.0.0; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.write_all(body.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adds_node_label() {
        assert_eq!(with_node_label("a_total{x=\"1\"} 3", "n1"), "a_total{node=\"n1\",x=\"1\"} 3");
        assert_eq!(with_node_label("a 3", "n1"), "a{node=\"n1\"} 3");
        assert_eq!(with_node_label("a{} 3", "n1"), "a{node=\"n1\"} 3");
    }

    #[test]
    fn merges_families() {
        let t = "# HELP c Help.\n# TYPE c counter\nc_total{k=\"v\"} 1\n# TYPE g gauge\ng 2\n# EOF\n";
        let mut m = Merged::default();
        m.add("a", t);
        m.add("b", t);
        let out = m.render();
        assert_eq!(out.matches("# TYPE c counter").count(), 1);
        let c_pos = out.find("c_total{node=\"b\"").unwrap();
        let g_pos = out.find("# TYPE g").unwrap();
        assert!(c_pos < g_pos, "{out}");
    }
}
