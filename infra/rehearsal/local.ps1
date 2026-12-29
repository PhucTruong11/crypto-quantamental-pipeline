# Operate only the existing simulation. Local keeps the main dashboard and shared services.
[CmdletBinding(SupportsShouldProcess)]
param([ValidateSet('Status','Local','Simulation')][string]$Mode = 'Status')
$ErrorActionPreference = 'Stop'
Push-Location (Resolve-Path "$PSScriptRoot/../..")
try {
    $sim = @('compose','-p','quant-p5d','--env-file','.local/p5d/compose.env',
        '-f','infra/rehearsal/compose.yaml','-f','infra/rehearsal/kafka.yaml','-f','infra/rehearsal/p6.yaml')
    if ($Mode -ne 'Status') {
        $running = docker ps --format '{{.Names}} {{.Image}}'
        if ($LASTEXITCODE -or ($running -match 'quant-p5d-(run|cli|bootstrap)|crypto-quant-(runtime|events):p5d')) {
            throw 'Cannot verify idle P5-D. Wait for all tasks and consumers to exit.'
        }
        if ($Mode -eq 'Simulation' -and ($running -match '^quant-p4-|airflow-scheduler')) {
            throw 'Check the host budget and port conflicts before starting P5-D.'
        }
        if ($PSCmdlet.ShouldProcess('quant-p5d', $Mode)) {
            if ($Mode -eq 'Local') {
                docker @sim stop -t 60
            } else {
                docker @sim start
            }
            if ($LASTEXITCODE) { throw 'Compose failed. Inspect the simulation status.' }
        }
    }
    docker @sim ps -a --format 'table {{.Service}}\t{{.Status}}\t{{.Ports}}'
    if ($LASTEXITCODE) { throw 'Unable to inspect P5-D.' }
} finally {
    Pop-Location
}
