param(
    [string]$GethPath = $env:GETH_PATH,
    [string]$DataDir = $env:GETH_FUNDED_DATADIR
)
$ErrorActionPreference = "Stop"

# Same local, loopback-only Geth as start-geth.ps1, but initialised with the
# funded genesis so tx-testkit can send real signed transactions. It uses its
# own data directory: the CI genesis-only chain is left untouched.
$root = Split-Path -Parent $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($DataDir)) {
    $DataDir = Join-Path $root "ethereum-sentinel\.geth-local\funded"
}
$genesis = Join-Path $root "apps\tx-testkit\fixtures\genesis-funded.json"

& (Join-Path $PSScriptRoot "start-geth.ps1") -GethPath $GethPath -DataDir $DataDir -GenesisPath $genesis
