param(
    [string]$Endpoint = "127.0.0.1:30303",
    [string]$RpcEndpoint = "http://127.0.0.1:8545"
)
$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $PSScriptRoot
$body = '{"jsonrpc":"2.0","method":"admin_nodeInfo","params":[],"id":1}'
$rpcUri = [Uri]$RpcEndpoint
if ($rpcUri.Host -eq "localhost") {
    $rpcHost = "127.0.0.1"
} else {
    $rpcHost = $rpcUri.Host
}
if ($rpcHost -ne "127.0.0.1") {
    throw "The local integration RPC endpoint must use loopback"
}
$node = Invoke-RestMethod -Uri $RpcEndpoint -Method Post -ContentType "application/json" -Body $body
$remoteId = ($node.result.enode -replace '^enode://', '').Split('@')[0]
if ($remoteId.Length -ne 128) {
    throw "Geth enode URL did not contain a 64-byte public key"
}

$previousRemoteId = $env:GETH_REMOTE_ID
$previousEndpoint = $env:GETH_ENDPOINT
$previousRpcAddress = $env:GETH_RPC_ADDR
$env:GETH_REMOTE_ID = $remoteId
$env:GETH_ENDPOINT = $Endpoint
$env:GETH_RPC_ADDR = "{0}:{1}" -f $rpcHost, $rpcUri.Port
Push-Location $root
try {
    cargo test -p ethereum-protocol --test geth_status -- --ignored --nocapture
    if ($LASTEXITCODE -ne 0) {
        throw "Local Geth eth/69 Status integration test failed"
    }
} finally {
    Pop-Location
    if ($null -eq $previousRemoteId) {
        Remove-Item Env:GETH_REMOTE_ID -ErrorAction SilentlyContinue
    } else {
        $env:GETH_REMOTE_ID = $previousRemoteId
    }
    if ($null -eq $previousEndpoint) {
        Remove-Item Env:GETH_ENDPOINT -ErrorAction SilentlyContinue
    } else {
        $env:GETH_ENDPOINT = $previousEndpoint
    }
    if ($null -eq $previousRpcAddress) {
        Remove-Item Env:GETH_RPC_ADDR -ErrorAction SilentlyContinue
    } else {
        $env:GETH_RPC_ADDR = $previousRpcAddress
    }
}
