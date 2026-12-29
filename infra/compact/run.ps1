# Manual only. Keep the platform registry and all long-running services untouched.
param(
    [Parameter(Mandatory)][ValidateSet("hourly", "daily")][string]$Period,
    [Parameter(Mandatory)][ValidatePattern('^\d{4}-\d{2}-\d{2}T\d{2}:00:00Z$')][string]$AsOf,
    [switch]$Baseline
)
$ErrorActionPreference = "Stop"
$time = [DateTimeOffset]::Parse($AsOf)
if ($time -gt [DateTimeOffset]::UtcNow) { throw "Expected a closed UTC hour" }
$conf = @{cutoff_utc = $AsOf}
if ($Period -eq "daily") {
    $conf.cutoff_utc = $AsOf.Substring(0,10) + "T00:00:00Z"
    $conf.as_of_utc = $AsOf
}
$wrapper = Join-Path $PSScriptRoot "../../platform.ps1"
$running = docker ps --format '{{.Names}} {{.Image}} {{.Label "com.airflow.project"}}'
if ($LASTEXITCODE -or ($running -match 'airflow-platform-airflow-scheduler-|crypto-quant-runtime| crypto_quant$')) {
    throw "Check Docker, stop scheduling and wait for active tasks before running"
}
$metrics = Join-Path $PSScriptRoot "../../.local/compact-metrics"
New-Item -ItemType Directory -Force -Path $metrics | Out-Null
$previousCpu = $env:RESOURCE_AIRFLOW_SCHEDULER_CPUS
$previousMemory = $env:RESOURCE_AIRFLOW_SCHEDULER_MEMORY_MIB
$compact = if ($Baseline) { "0" } else { "1" }
$timer = [Diagnostics.Stopwatch]::StartNew()
$sampler = Start-ThreadJob -FilePath "$PSScriptRoot/sample.ps1" -ArgumentList $metrics
try {
    $env:RESOURCE_AIRFLOW_SCHEDULER_CPUS = "0.65"
    $env:RESOURCE_AIRFLOW_SCHEDULER_MEMORY_MIB = "1024"
    & $wrapper run --rm --no-deps -e "CRYPTO_QUANT_COMPACT=$compact" airflow-scheduler dags test -c ($conf | ConvertTo-Json -Compress) "crypto_quant_batch_$Period"
    $result = $LASTEXITCODE
    $timer.Stop()
} finally {
    $env:RESOURCE_AIRFLOW_SCHEDULER_CPUS = $previousCpu
    $env:RESOURCE_AIRFLOW_SCHEDULER_MEMORY_MIB = $previousMemory
    $sampler | Remove-Job -Force
}
$record = @{duration = $timer.Elapsed.TotalSeconds; success = [int]($result -eq 0); ended = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()}
$record | ConvertTo-Json -Compress | Set-Content -Encoding utf8NoBOM -Path "$metrics/$Period.tmp"
[IO.File]::Move("$metrics/$Period.tmp", "$metrics/$Period.json", $true)
exit $result
