param(
    [string]$Endpoint = "127.0.0.1:30303",
    [string]$RpcEndpoint = "http://127.0.0.1:8545",
    [uint64]$NetworkId = 1337,
    [string]$TxLog = "receptions.jsonl",
    [string]$SentinelId = "s1",
    [string]$Region = "local",
    [int]$StatsInterval = 10,
    # Optional connection diagnostics log (one JSON line per session).
    [string]$SessionLog = ""
)
$ErrorActionPreference = "Stop"

# Connects the sentinel to the local Geth and records every transaction
# reception. The node ID and genesis hash are read from the node itself, so
# this works with both the genesis-only and the funded local chains.
$rpcUri = [Uri]$RpcEndpoint
$rpcHost = if ($rpcUri.Host -eq "localhost") { "127.0.0.1" } else { $rpcUri.Host }
if ($rpcHost -ne "127.0.0.1") {
    throw "The local node RPC endpoint must use loopback"
}

function Invoke-LocalRpc([string]$Method, [string]$Params) {
    $body = "{`"jsonrpc`":`"2.0`",`"method`":`"$Method`",`"params`":$Params,`"id`":1}"
    $response = Invoke-RestMethod -Uri $RpcEndpoint -Method Post -ContentType "application/json" -Body $body
    if ($null -ne $response.error) {
        throw "$Method failed: $($response.error.message)"
    }
    return $response.result
}

$node = Invoke-LocalRpc "admin_nodeInfo" "[]"
$remoteId = ($node.enode -replace '^enode://', '').Split('@')[0]
if ($remoteId.Length -ne 128) {
    throw "Geth enode URL did not contain a 64-byte public key"
}
$genesisHash = (Invoke-LocalRpc "eth_getBlockByNumber" '["0x0", false]').hash

$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
$sentinelArgs = @(
    "--endpoint", $Endpoint, "--remote-id", $remoteId,
    "--network-id", $NetworkId, "--genesis-hash", $genesisHash,
    "--tx-log", $TxLog, "--sentinel-id", $SentinelId, "--region", $Region,
    "--stats-interval", $StatsInterval
)
if (-not [string]::IsNullOrWhiteSpace($SessionLog)) {
    $sentinelArgs += @("--session-log", $SessionLog)
}
try {
    cargo run -p sentinel -- @sentinelArgs
} finally {
    Pop-Location
}
