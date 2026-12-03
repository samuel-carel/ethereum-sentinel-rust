use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// How a transaction reached the sentinel.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReceptionKind {
    /// Hash only, via `NewPooledTransactionHashes`.
    Announcement,
    /// Full body pushed unsolicited, via `Transactions`.
    Broadcast,
    /// Full body delivered in answer to our `GetPooledTransactions`.
    Pooled,
}

impl ReceptionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ReceptionKind::Announcement => "announcement",
            ReceptionKind::Broadcast => "broadcast",
            ReceptionKind::Pooled => "pooled",
        }
    }
}

/// One observation of one transaction from one peer.
///
/// Every reception is recorded, duplicates included: `first_seen` tells
/// whether this sentinel had never heard of the hash before. Comparing
/// `timestamp_us` of first-seen records across sentinels and the shared node
/// gives propagation delays.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceptionRecord {
    /// Wall-clock time in microseconds since the Unix epoch.
    pub timestamp_us: u64,
    pub hash: [u8; 32],
    pub peer: [u8; 64],
    pub kind: ReceptionKind,
    pub tx_type: Option<u8>,
    pub size: Option<u32>,
    pub first_seen: bool,
}

/// Current wall-clock time in microseconds since the Unix epoch.
pub fn unix_time_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_micros() as u64)
        .unwrap_or(0)
}

/// Appends reception records to a JSON Lines file (one JSON object per line).
///
/// Fields: `ts_us`, `sentinel`, `region`, `peer` (node ID hex), `client`,
/// `hash`, `kind`, `tx_type`, `size`, `first_seen`. The format is stable so the
/// benchmark scripts can load it directly (e.g. `pandas.read_json(lines=True)`).
pub struct JsonlRecorder {
    writer: BufWriter<File>,
    sentinel_id: String,
    region: String,
    written: u64,
}

impl JsonlRecorder {
    pub fn create(
        path: impl AsRef<Path>,
        sentinel_id: impl Into<String>,
        region: impl Into<String>,
    ) -> io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            writer: BufWriter::new(file),
            sentinel_id: sentinel_id.into(),
            region: region.into(),
            written: 0,
        })
    }

    pub fn write(&mut self, record: &ReceptionRecord, client_id: &str) -> io::Result<()> {
        let line = serde_json::json!({
            "ts_us": record.timestamp_us,
            "sentinel": self.sentinel_id,
            "region": self.region,
            "peer": hex::encode(record.peer),
            "client": client_id,
            "hash": format!("0x{}", hex::encode(record.hash)),
            "kind": record.kind.as_str(),
            "tx_type": record.tx_type,
            "size": record.size,
            "first_seen": record.first_seen,
        });
        serde_json::to_writer(&mut self.writer, &line)?;
        self.writer.write_all(b"\n")?;
        self.written += 1;
        Ok(())
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }

    pub fn written(&self) -> u64 {
        self.written
    }
}

impl Drop for JsonlRecorder {
    fn drop(&mut self) {
        let _ = self.writer.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_one_json_object_per_line() {
        let path = std::env::temp_dir().join(format!(
            "tx-pipeline-record-test-{}.jsonl",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        {
            let mut recorder = JsonlRecorder::create(&path, "s1", "eu-west").unwrap();
            let record = ReceptionRecord {
                timestamp_us: 1_700_000_000_000_000,
                hash: [0xab; 32],
                peer: [0x01; 64],
                kind: ReceptionKind::Announcement,
                tx_type: Some(2),
                size: Some(120),
                first_seen: true,
            };
            recorder.write(&record, "Geth/v1.17.10").unwrap();
            recorder.write(&record, "Geth/v1.17.10").unwrap();
            assert_eq!(recorder.written(), 2);
        }
        let content = std::fs::read_to_string(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2);
        let value: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(value["sentinel"], "s1");
        assert_eq!(value["region"], "eu-west");
        assert_eq!(value["kind"], "announcement");
        assert_eq!(value["tx_type"], 2);
        assert_eq!(value["first_seen"], true);
        assert_eq!(value["hash"], format!("0x{}", "ab".repeat(32)));
    }
}
