param(
    [string]$Endpoint = "127.0.0.1:30303",
    [string]$RpcEndpoint = "http://127.0.0.1:8545",
    [uint64]$NetworkId = 1337,
    [string]$GenesisHash = "1a33392c3b77b01d6046d9bcb42638cf69cced478254e6b80107860b6f8fe1d9",
    [int]$TimeoutSeconds = 15
)
$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $PSScriptRoot
$body = '{"jsonrpc":"2.0","method":"admin_nodeInfo","params":[],"id":1}'
$rpcUri = [Uri]$RpcEndpoint
$rpcHost = if ($rpcUri.Host -eq "localhost") { "127.0.0.1" } else { $rpcUri.Host }
if ($rpcHost -ne "127.0.0.1") {
    throw "The local client RPC endpoint must use loopback"
}
$node = Invoke-RestMethod -Uri $RpcEndpoint -Method Post -ContentType "application/json" -Body $body
$remoteId = ($node.result.enode -replace '^enode://', '').Split('@')[0]
if ($remoteId.Length -ne 128) {
    throw "Geth enode URL did not contain a 64-byte public key"
}
Push-Location $root
try {
    cargo run -p sentinel -- --endpoint $Endpoint --remote-id $remoteId `
      --network-id $NetworkId --genesis-hash $GenesisHash --timeout $TimeoutSeconds
} finally {
    Pop-Location
}
