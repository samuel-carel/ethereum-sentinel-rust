//! Compares the transactions sent by `tx-testkit send` with the receptions
//! written by `sentinel --tx-log`.

use anyhow::{Context, Result};
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::Path;

#[derive(Debug, Default, PartialEq)]
pub struct Report {
    pub sent: usize,
    pub received: usize,
    pub missing: Vec<String>,
    /// Delay between sending and the sentinel's first reception, in milliseconds,
    /// sorted ascending.
    pub latencies_ms: Vec<f64>,
    /// Receptions per kind (announcement, broadcast, pooled), sent hashes only.
    pub kinds: HashMap<String, usize>,
    /// Receptions of hashes we did not send (other traffic).
    pub foreign_receptions: usize,
}

impl Report {
    fn percentile(&self, fraction: f64) -> Option<f64> {
        if self.latencies_ms.is_empty() {
            return None;
        }
        let index = ((self.latencies_ms.len() - 1) as f64 * fraction).round() as usize;
        Some(self.latencies_ms[index])
    }

    pub fn print(&self) {
        println!("Transactions sent:      {}", self.sent);
        println!(
            "Received by sentinel:   {} ({:.1} %)",
            self.received,
            if self.sent == 0 {
                0.0
            } else {
                100.0 * self.received as f64 / self.sent as f64
            }
        );
        println!("Missing:                {}", self.missing.len());
        if let (Some(min), Some(median), Some(p95), Some(max)) = (
            self.percentile(0.0),
            self.percentile(0.5),
            self.percentile(0.95),
            self.percentile(1.0),
        ) {
            println!(
                "Latency to first reception (ms): min {min:.1} | median {median:.1} | p95 {p95:.1} | max {max:.1}"
            );
        }
        let mut kinds: Vec<_> = self.kinds.iter().collect();
        kinds.sort();
        for (kind, count) in kinds {
            println!("Receptions as {kind:<13} {count}");
        }
        if self.foreign_receptions > 0 {
            println!(
                "Receptions of other transactions: {}",
                self.foreign_receptions
            );
        }
        for hash in self.missing.iter().take(10) {
            println!("  missing {hash}");
        }
    }
}

fn read_jsonl(path: &Path) -> Result<Vec<Value>> {
    let content =
        fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    content
        .lines()
        .filter(|line| !line.trim().is_empty())
        .enumerate()
        .map(|(index, line)| {
            serde_json::from_str(line)
                .with_context(|| format!("{} line {}: invalid JSON", path.display(), index + 1))
        })
        .collect()
}

fn field<'a>(record: &'a Value, name: &str) -> Result<&'a Value> {
    record
        .get(name)
        .with_context(|| format!("record without `{name}`: {record}"))
}

pub fn compare(sent: &[Value], receptions: &[Value]) -> Result<Report> {
    let mut sent_at: HashMap<String, u64> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    for record in sent {
        let hash = field(record, "hash")?
            .as_str()
            .context("hash is not a string")?
            .to_ascii_lowercase();
        let ts = field(record, "ts_us")?
            .as_u64()
            .context("ts_us is not an integer")?;
        if sent_at.insert(hash.clone(), ts).is_none() {
            order.push(hash);
        }
    }

    let mut first_reception: HashMap<String, u64> = HashMap::new();
    let mut report = Report {
        sent: order.len(),
        ..Report::default()
    };
    for record in receptions {
        let hash = field(record, "hash")?
            .as_str()
            .context("hash is not a string")?
            .to_ascii_lowercase();
        if !sent_at.contains_key(&hash) {
            report.foreign_receptions += 1;
            continue;
        }
        let ts = field(record, "ts_us")?
            .as_u64()
            .context("ts_us is not an integer")?;
        let kind = field(record, "kind")?
            .as_str()
            .unwrap_or("unknown")
            .to_string();
        *report.kinds.entry(kind).or_default() += 1;
        first_reception
            .entry(hash)
            .and_modify(|first| *first = (*first).min(ts))
            .or_insert(ts);
    }

    for hash in order {
        match first_reception.get(&hash) {
            Some(&received) => {
                report.received += 1;
                let delay_us = received as f64 - sent_at[&hash] as f64;
                report.latencies_ms.push(delay_us / 1000.0);
            }
            None => report.missing.push(hash),
        }
    }
    report.latencies_ms.sort_by(f64::total_cmp);
    Ok(report)
}

pub fn compare_files(sent: &Path, receptions: &Path) -> Result<Report> {
    compare(&read_jsonl(sent)?, &read_jsonl(receptions)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn matches_sent_hashes_with_first_reception() {
        let sent = vec![
            json!({"ts_us": 1_000_000, "hash": "0xAA"}),
            json!({"ts_us": 2_000_000, "hash": "0xbb"}),
            json!({"ts_us": 3_000_000, "hash": "0xcc"}),
        ];
        let receptions = vec![
            json!({"ts_us": 1_050_000, "hash": "0xaa", "kind": "announcement"}),
            json!({"ts_us": 1_020_000, "hash": "0xaa", "kind": "broadcast"}),
            json!({"ts_us": 2_100_000, "hash": "0xbb", "kind": "pooled"}),
            json!({"ts_us": 2_200_000, "hash": "0xdd", "kind": "announcement"}),
        ];
        let report = compare(&sent, &receptions).unwrap();
        assert_eq!(report.sent, 3);
        assert_eq!(report.received, 2);
        assert_eq!(report.missing, vec!["0xcc".to_string()]);
        assert_eq!(report.latencies_ms, vec![20.0, 100.0]);
        assert_eq!(report.kinds["announcement"], 1);
        assert_eq!(report.kinds["broadcast"], 1);
        assert_eq!(report.kinds["pooled"], 1);
        assert_eq!(report.foreign_receptions, 1);
        assert_eq!(report.percentile(0.5), Some(100.0));
    }

    #[test]
    fn rejects_records_without_hash() {
        assert!(compare(&[json!({"ts_us": 1})], &[]).is_err());
    }
}
