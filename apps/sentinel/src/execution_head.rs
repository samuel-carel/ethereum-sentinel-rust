use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ExecutionHead {
    pub number: u64,
    pub hash: String,
    pub timestamp: u64,
    pub observed_at: u64,
}

pub fn client() -> anyhow::Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(8))
        .build()?)
}

async fn call(
    client: &reqwest::Client,
    endpoint: &str,
    method: &str,
    params: Value,
) -> anyhow::Result<Value> {
    let response: Value = client
        .post(endpoint)
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
        .send()
        .await
        .map_err(reqwest::Error::without_url)?
        .error_for_status()
        .map_err(reqwest::Error::without_url)?
        .json()
        .await
        .map_err(reqwest::Error::without_url)?;
    anyhow::ensure!(
        response["jsonrpc"] == "2.0" && response["id"] == 1,
        "invalid JSON-RPC response to {method}"
    );
    anyhow::ensure!(
        response.get("error").is_none(),
        "JSON-RPC {method} returned an error"
    );
    response
        .get("result")
        .cloned()
        .with_context(|| format!("JSON-RPC {method} returned no result"))
}

fn quantity(block: &Value, name: &str) -> anyhow::Result<u64> {
    let raw = block
        .get(name)
        .and_then(Value::as_str)
        .with_context(|| format!("block is missing {name}"))?;
    let digits = raw.strip_prefix("0x").context("quantity lacks 0x prefix")?;
    Ok(u64::from_str_radix(digits, 16)?)
}

fn hash(block: &Value) -> anyhow::Result<[u8; 32]> {
    let raw = block
        .get("hash")
        .and_then(Value::as_str)
        .context("block is missing hash")?;
    let raw = raw.strip_prefix("0x").context("hash lacks 0x prefix")?;
    hex::decode(raw)?
        .try_into()
        .map_err(|_| anyhow::anyhow!("block hash must be 32 bytes"))
}

pub async fn fetch(
    client: &reqwest::Client,
    endpoint: &str,
    network_id: u64,
    genesis_hash: [u8; 32],
) -> anyhow::Result<ExecutionHead> {
    let network = call(client, endpoint, "net_version", json!([])).await?;
    let actual_network: u64 = network
        .as_str()
        .context("net_version must be a string")?
        .parse()?;
    anyhow::ensure!(
        actual_network == network_id,
        "execution RPC network ID mismatch"
    );
    let genesis = call(
        client,
        endpoint,
        "eth_getBlockByNumber",
        json!(["0x0", false]),
    )
    .await?;
    anyhow::ensure!(
        hash(&genesis)? == genesis_hash,
        "execution RPC genesis hash mismatch"
    );
    let latest = call(
        client,
        endpoint,
        "eth_getBlockByNumber",
        json!(["latest", false]),
    )
    .await?;
    Ok(ExecutionHead {
        number: quantity(&latest, "number")?,
        hash: format!("0x{}", hex::encode(hash(&latest)?)),
        timestamp: quantity(&latest, "timestamp")?,
        observed_at: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, routing::post};

    async fn mock_rpc(Json(request): Json<Value>) -> Json<Value> {
        let result = match request["method"].as_str().unwrap() {
            "net_version" => json!("1"),
            "eth_getBlockByNumber" if request["params"][0] == "0x0" => {
                json!({"hash": format!("0x{}", "ab".repeat(32))})
            }
            "eth_getBlockByNumber" => {
                json!({"number": "0x2a", "timestamp": "0x1234", "hash": format!("0x{}", "cd".repeat(32))})
            }
            _ => panic!("unexpected RPC call"),
        };
        Json(json!({"jsonrpc": "2.0", "id": 1, "result": result}))
    }

    #[tokio::test]
    async fn validates_chain_before_reading_head() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/", post(mock_rpc)))
                .await
                .unwrap();
        });
        let endpoint = format!("http://{address}");
        let client = client().unwrap();
        let head = fetch(&client, &endpoint, 1, [0xab; 32]).await.unwrap();
        assert_eq!(head.number, 42);
        assert_eq!(head.timestamp, 0x1234);
        assert!(fetch(&client, &endpoint, 2, [0xab; 32]).await.is_err());
        assert!(fetch(&client, &endpoint, 1, [0xcd; 32]).await.is_err());
        server.abort();
    }
}
