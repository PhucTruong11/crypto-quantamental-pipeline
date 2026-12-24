# Preview only. No registration, network request or Docker operation.
param(
    [string]$Python = '.local/ci-venv/Scripts/python.exe',
    [string]$Lake = '.local/phase1a/2026-12-05/lake'
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$exe = (Resolve-Path -LiteralPath (Join-Path $root $Python)).Path
$path = (Resolve-Path -LiteralPath (Join-Path $root $Lake)).Path
if (!(Test-Path -LiteralPath (Join-Path $path '.lake-id'))) { throw 'Expected an existing project lake' }
$arguments = '-B -m src.ingestion.defillama_snapshot capture --lake-uri "{0}"' -f $path
$action = New-ScheduledTaskAction -Execute $exe -Argument $arguments -WorkingDirectory $root
$at = [DateTime]::UtcNow.Date.AddMinutes(15).ToLocalTime()
$trigger = New-ScheduledTaskTrigger -Daily -At $at
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew `
    -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 15) -ExecutionTimeLimit (New-TimeSpan -Minutes 12) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
New-ScheduledTask -Action $action -Trigger $trigger -Settings $settings
