param(
    [string]$GethPath = $env:GETH_PATH,
    [string]$DataDir = $env:GETH_DATADIR,
    [string]$GenesisPath = $env:GETH_GENESIS,
    [int]$NetworkId = 1337,
    [int]$P2pPort = 30303,
    [int]$HttpPort = 8545
)
$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($DataDir)) {
    $DataDir = Join-Path (Join-Path $root "ethereum-sentinel") ".geth-local"
}
if ([string]::IsNullOrWhiteSpace($GenesisPath)) {
    $GenesisPath = Join-Path $root "crates\ethereum-protocol\tests\fixtures\genesis.json"
}
if ([string]::IsNullOrWhiteSpace($GethPath)) {
    $GethPath = "C:\Program Files\Geth\geth.exe"
}
if (-not (Test-Path $GethPath -PathType Leaf)) {
    throw "Geth executable not found: $GethPath (set GETH_PATH or pass -GethPath)"
}
if (-not (Test-Path $GenesisPath -PathType Leaf)) {
    throw "Genesis file not found: $GenesisPath"
}

if (-not (Test-Path (Join-Path $DataDir "geth"))) {
    & $GethPath --datadir $DataDir init $GenesisPath
    if ($LASTEXITCODE -ne 0) {
        throw "Geth genesis initialization failed with exit code $LASTEXITCODE"
    }
}

& $GethPath --datadir $DataDir --networkid $NetworkId --nodiscover --port $P2pPort `
  --netrestrict 127.0.0.0/8 --nat none `
  --http --http.addr 127.0.0.1 --http.port $HttpPort --http.api eth,net,web3,admin `
  --ipcdisable
