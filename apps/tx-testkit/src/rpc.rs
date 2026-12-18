//! Minimal JSON-RPC client over plain HTTP/1.1, for a node on loopback.
//!
//! Avoids pulling an HTTP client dependency into the workspace: the local Geth
//! RPC is plain HTTP on 127.0.0.1, and one request per connection is enough
//! for a test tool.

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub struct RpcClient {
    address: SocketAddr,
    next_id: u64,
}

impl RpcClient {
    pub fn new(address: SocketAddr) -> Result<Self> {
        ensure!(
            address.ip().is_loopback(),
            "the RPC endpoint must be on loopback (got {address})"
        );
        Ok(Self {
            address,
            next_id: 1,
        })
    }

    pub async fn call(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id;
        self.next_id += 1;
        let body =
            json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}).to_string();
        let request = format!(
            "POST / HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{}",
            self.address,
            body.len(),
            body
        );

        let mut stream = TcpStream::connect(self.address)
            .await
            .with_context(|| format!("connecting to RPC at {}", self.address))?;
        stream.write_all(request.as_bytes()).await?;
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await?;

        let response = parse_http_body(&raw)?;
        let value: Value = serde_json::from_slice(&response)
            .with_context(|| format!("decoding {method} response"))?;
        if let Some(error) = value.get("error") {
            bail!("{method} failed: {error}");
        }
        value
            .get("result")
            .cloned()
            .with_context(|| format!("{method} response has no result"))
    }
}

/// Returns the body of an HTTP/1.1 response, decoding chunked encoding if used.
fn parse_http_body(raw: &[u8]) -> Result<Vec<u8>> {
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .context("malformed HTTP response: no header terminator")?;
    let headers = String::from_utf8_lossy(&raw[..split]).to_ascii_lowercase();
    let body = &raw[split + 4..];
    ensure!(
        headers.starts_with("http/1.1 200") || headers.starts_with("http/1.0 200"),
        "RPC returned HTTP status line: {}",
        headers.lines().next().unwrap_or_default()
    );
    if headers.contains("transfer-encoding: chunked") {
        decode_chunked(body)
    } else {
        Ok(body.to_vec())
    }
}

fn decode_chunked(mut body: &[u8]) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    loop {
        let line_end = body
            .windows(2)
            .position(|window| window == b"\r\n")
            .context("truncated chunk size")?;
        let size_text = String::from_utf8_lossy(&body[..line_end]);
        let size = usize::from_str_radix(size_text.split(';').next().unwrap_or("").trim(), 16)
            .context("invalid chunk size")?;
        body = &body[line_end + 2..];
        if size == 0 {
            return Ok(output);
        }
        ensure!(body.len() >= size, "truncated chunk");
        output.extend_from_slice(&body[..size]);
        body = body.get(size + 2..).unwrap_or_default();
    }
}

/// Parses a `0x…` JSON-RPC quantity.
pub fn parse_quantity(value: &Value) -> Result<u64> {
    let text = value.as_str().context("quantity is not a string")?;
    u64::from_str_radix(text.trim_start_matches("0x"), 16)
        .with_context(|| format!("invalid quantity {text}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_length_and_chunked_bodies() {
        let plain = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
        assert_eq!(parse_http_body(plain).unwrap(), b"{}");

        let chunked =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\n{\"a\r\n4\r\n\":1}\r\n0\r\n\r\n";
        assert_eq!(parse_http_body(chunked).unwrap(), b"{\"a\":1}");

        let error = b"HTTP/1.1 500 Internal Server Error\r\n\r\n";
        assert!(parse_http_body(error).is_err());
    }

    #[test]
    fn parses_hex_quantities() {
        assert_eq!(parse_quantity(&json!("0x0")).unwrap(), 0);
        assert_eq!(parse_quantity(&json!("0x1a")).unwrap(), 26);
        assert!(parse_quantity(&json!(5)).is_err());
    }

    #[test]
    fn refuses_non_loopback_endpoints() {
        assert!(RpcClient::new("192.0.2.1:8545".parse().unwrap()).is_err());
        assert!(RpcClient::new("127.0.0.1:8545".parse().unwrap()).is_ok());
    }
}
