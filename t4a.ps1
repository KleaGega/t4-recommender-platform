# T4-A task runner for Windows PowerShell (same targets as the Makefile).
# Usage: .\t4a.ps1 demo | up | synthetic | download | batch | stream | test | bench | validate | handover | sample | logs | down | clean
param([Parameter(Position = 0)][string]$Target = "help", [Parameter(ValueFromRemainingArguments = $true)][string[]]$Rest)

$ErrorActionPreference = "Stop"
function Invoke-Step([string]$cmd) {
    Write-Host ">> $cmd" -ForegroundColor Cyan
    Invoke-Expression $cmd
    if ($LASTEXITCODE -ne 0) { throw "failed: $cmd" }
}
function Up { Invoke-Step "docker compose up -d kafka kafka-init kafka-ui workbench" }
function T4a([string]$args_) { Invoke-Step "docker compose exec workbench python -m t4a $args_" }
$streamServices = "streaming simulator review-replay feedback"

switch ($Target) {
    "build"       { Invoke-Step "docker compose build workbench" }
    "up"          { Up }
    "synthetic"   { Up; T4a "synthetic $Rest" }
    "download"    { Up; T4a "download $Rest" }
    "batch"       { Up; T4a "batch $Rest" }
    "stream"      { Up; Invoke-Step "docker compose --profile stream up -d $streamServices" }
    "stop-stream" { Invoke-Step "docker compose --profile stream stop $streamServices" }
    "demo"        { Up; T4a "synthetic"; T4a "batch"; Invoke-Step "docker compose --profile stream up -d $streamServices" }
    "test"        { Up; Invoke-Step "docker compose exec workbench pytest -q tests $Rest" }
    "bench"       { Up; T4a "bench-layout"; T4a "bench-ingest" }
    "validate"    { Up; T4a "validate" }
    "handover"    { Up; T4a "handover $Rest" }
    "sample"      { Up; T4a "handover --sample-permille 50" }
    "t4a"         { Up; T4a "$Rest" }
    "logs"        { Invoke-Step "docker compose --profile stream logs -f --tail 50 $streamServices" }
    "down"        { Invoke-Step "docker compose --profile stream down" }
    "clean"       { Invoke-Step "docker compose --profile stream down -v" }
    default {
        Write-Host "targets: build up demo synthetic download batch stream stop-stream test bench validate handover sample logs down clean"
        Write-Host "         t4a <command>   (any python -m t4a command, e.g. .\t4a.ps1 t4a training-set)"
    }
}
