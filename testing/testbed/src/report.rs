//! Summaries, pass/fail checks and the JSON + text report of a scenario run.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde::Serialize;
use serde_json::Value;

use crate::layout::Testbed;

#[derive(Debug, Clone, Serialize)]
pub struct Summary {
    pub count: usize,
    pub min: f64,
    pub mean: f64,
    pub p50: f64,
    pub p90: f64,
    pub p95: f64,
    pub p99: f64,
    pub max: f64,
}

impl Summary {
    pub fn of(values: &[f64]) -> Option<Self> {
        if values.is_empty() {
            return None;
        }
        let mut v = values.to_vec();
        v.sort_by(|a, b| a.total_cmp(b));
        // Nearest-rank percentile.
        let pct = |p: f64| v[((p / 100.0 * v.len() as f64).ceil() as usize).clamp(1, v.len()) - 1];
        Some(Self {
            count: v.len(),
            min: v[0],
            mean: v.iter().sum::<f64>() / v.len() as f64,
            p50: pct(50.0),
            p90: pct(90.0),
            p95: pct(95.0),
            p99: pct(99.0),
            max: v[v.len() - 1],
        })
    }

    pub fn line(&self, unit: &str) -> String {
        format!(
            "n={} p50={:.0}{unit} p95={:.0}{unit} p99={:.0}{unit} max={:.0}{unit}",
            self.count, self.p50, self.p95, self.p99, self.max
        )
    }
}

pub fn summary_json(values: &[f64]) -> Value {
    serde_json::to_value(Summary::of(values)).unwrap_or(Value::Null)
}

#[derive(Debug, Clone, Serialize)]
pub struct Check {
    pub name: String,
    pub target: String,
    pub value: String,
    pub pass: bool,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub scenario: String,
    pub testbed: Value,
    pub started_at: String,
    pub duration_s: f64,
    pub params: Value,
    pub results: Value,
    pub checks: Vec<Check>,
    pub notes: Vec<String>,
}

impl Report {
    pub fn new(scenario: &str, tb: &Testbed, params: Value) -> Self {
        Self {
            scenario: scenario.into(),
            testbed: serde_json::json!({
                "name": tb.name,
                "backend": tb.backend,
                "nodes": tb.regular().count(),
                "late_nodes": tb.nodes.iter().filter(|n| n.late).count(),
                "netem": tb.netem,
                "min_peers": tb.min_peers,
                "bootstrap_mode": tb.bootstrap_mode,
                "market": tb.market,
            }),
            started_at: timestamp(),
            duration_s: 0.0,
            params,
            results: Value::Null,
            checks: Vec::new(),
            notes: Vec::new(),
        }
    }

    pub fn check(&mut self, name: &str, target: impl Into<String>, value: impl Into<String>, pass: bool) {
        self.checks.push(Check { name: name.into(), target: target.into(), value: value.into(), pass });
    }

    pub fn passed(&self) -> bool {
        self.checks.iter().all(|c| c.pass)
    }

    /// Writes `<results>/<timestamp>-<scenario>.json` and prints the checks.
    pub fn finish(&self, tb: &Testbed) -> Result<std::path::PathBuf> {
        std::fs::create_dir_all(tb.results_dir())?;
        let path = tb.results_dir().join(format!("{}-{}.json", self.started_at, self.scenario));
        std::fs::write(&path, serde_json::to_string_pretty(self)?)?;
        println!();
        println!("== {} on {} ({} nodes, {:?}, netem {}) ==", self.scenario, tb.name, tb.regular().count(), tb.backend, tb.netem);
        let w = self.checks.iter().map(|c| c.name.len()).max().unwrap_or(10).max(10);
        for c in &self.checks {
            println!("  [{}] {:w$}  {}  (target {})", if c.pass { "PASS" } else { "FAIL" }, c.name, c.value, c.target);
        }
        for n in &self.notes {
            println!("  note: {n}");
        }
        println!("  report: {}", path.display());
        Ok(path)
    }
}

/// UTC `YYYYmmdd-HHMMSS`.
pub fn timestamp() -> String {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    let (days, rem) = (secs / 86_400, secs % 86_400);
    // Civil-from-days (Howard Hinnant).
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}{m:02}{d:02}-{:02}{:02}{:02}", rem / 3600, rem % 3600 / 60, rem % 60)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        let s = Summary::of(&v).unwrap();
        assert_eq!((s.p50, s.p95, s.p99, s.max, s.min), (50.0, 95.0, 99.0, 100.0, 1.0));
        assert!(Summary::of(&[]).is_none());
        assert_eq!(Summary::of(&[7.0]).unwrap().p95, 7.0);
    }

    #[test]
    fn timestamp_shape() {
        let t = timestamp();
        assert_eq!(t.len(), 15);
        assert!(t.starts_with("20"));
    }
}
