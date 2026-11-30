# Run the existing control plane with the project DAG overlay.
$ErrorActionPreference = 'Stop'
$platform = if ($env:AIRFLOW_PLATFORM_DIR) { $env:AIRFLOW_PLATFORM_DIR } else { Join-Path (Split-Path $PSScriptRoot) 'airflow-platform' }
$repo = $PSScriptRoot.Replace('\','/')
$env:CRYPTO_QUANT_REPO = $repo
if ($repo -match '^([A-Za-z]):/(.+)$') {
    $env:CRYPTO_QUANT_HOST_ROOT = '/run/desktop/mnt/host/' + $Matches[1].ToLowerInvariant() + '/' + $Matches[2]
} else { $env:CRYPTO_QUANT_HOST_ROOT = $repo }
docker compose --project-directory $platform --env-file (Join-Path $platform '.env') -f (Join-Path $platform 'compose.yaml') -f (Join-Path $platform 'compose.laplaptech.yaml') -f (Join-Path $PSScriptRoot 'infra/platform.overlay.yaml') @args
exit $LASTEXITCODE
