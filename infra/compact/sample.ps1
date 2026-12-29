# Host only. Never expose the Docker socket to Prometheus, Grafana or the exporter.
param([string]$Directory, [switch]$Rehearsal, [switch]$Kafka, [switch]$LocalWeb)
if ($LocalWeb) {
    $Directory = (Resolve-Path "$PSScriptRoot/../../.local/monitor-metrics").Path
    $drive = [IO.DriveInfo]::new([IO.Path]::GetPathRoot($Directory))
}
while ($true) {
    if ($LocalWeb -and (docker inspect quant-monitor-exporter-1 --format '{{.State.Running}}') -ne 'true') { break }
    if ($Kafka) {
        if ((docker inspect quant-p5d-web-1 --format '{{.State.Running}}') -ne "true") { break }
        $ids = docker ps --filter ancestor=crypto-quant-runtime:p5d --format '{{.ID}}'
    } else {
        $ids = docker ps --filter label=com.airflow.project=crypto_quant --format '{{.ID}}'
    }
    $rows = docker stats --no-stream --format '{{.ID}} {{.Name}} {{.CPUPerc}} {{.MemUsage}}'
    if ($LASTEXITCODE -eq 0) {
        $cpu = 0.0
        $bytes = 0.0
        $seen = 0
        foreach ($line in $rows) {
            if ($line -notmatch '^([0-9a-f]+) (\S+) ([\d.]+)% ([\d.]+)(B|KiB|MiB|GiB) ') { continue }
            if ($Kafka) {
                if ($Matches[1] -notin $ids -and !$Matches[2].StartsWith("quant-p5d-")) { continue }
            } elseif ($LocalWeb) {
                if ($Matches[1] -notin $ids -and !$Matches[2].StartsWith("quant-monitor-") -and $Matches[2] -ne 'crypto-quant-web-web-serving-1') { continue }
            } elseif ($Rehearsal) {
                if ($Matches[1] -notin $ids -and !$Matches[2].StartsWith("quant-p4-")) { continue }
            } elseif ($Matches[1] -notin $ids -and !$Matches[2].StartsWith("quant-compact-") -and !$Matches[2].StartsWith("airflow-platform-airflow-scheduler-run-")) { continue }
            $cpu += [double]$Matches[3]
            $bytes += [double]$Matches[4] * @{B=1;KiB=1KB;MiB=1MB;GiB=1GB}[$Matches[5]]
            $seen++
        }
        if ($seen) {
            $sample = @{cores=$cpu/100; bytes=$bytes; timestamp=[DateTimeOffset]::UtcNow.ToUnixTimeSeconds()}
            if ($LocalWeb) { $sample.free_bytes = $drive.AvailableFreeSpace }
            $sample | ConvertTo-Json -Compress | Set-Content -Encoding utf8NoBOM "$Directory/resources.tmp"
            [IO.File]::Move("$Directory/resources.tmp", "$Directory/resources.json", $true)
        }
    }
    Start-Sleep -Seconds 6
}
