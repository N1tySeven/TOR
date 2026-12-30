param([switch]$PreflightOnly, [switch]$AllowLowMemory)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
if ((Resolve-Path $root).Path -ne 'D:\Senior Project\egp_pipeline\TOR_artifact_v2_isolated') { throw 'Unexpected worktree' }
$compose = Join-Path $PSScriptRoot 'live_v2.compose.yaml'
$name = 'egp-live-e2e-20261230-runner'
$existing = docker ps -a --filter "name=^/$name`$" --format '{{.Status}}'
if ($existing) { Write-Output "EXISTING_RUN $existing - inspect instead of starting again"; exit 0 }
$fetch = docker exec egp-3dag-registry-lab-airflow-apiserver-1 airflow tasks state dbd_pipeline fetch_dbd manual__nine_dbd_resume_three_tasks_20261228_a
if ($LASTEXITCODE -ne 0 -or ($fetch | Select-Object -Last 1).Trim() -ne 'success') {
    throw 'Production fetch status not safely confirmed complete; do not overlap DBD fetch'
}
$os = Get-CimInstance Win32_OperatingSystem
$freeGB = $os.FreePhysicalMemory / 1MB
if ($freeGB -lt 4 -and -not $AllowLowMemory) { throw ('Not enough memory headroom: {0:N1} GB free, require 4 GB; production untouched' -f $freeGB) }
if ($freeGB -lt 4 -and $AllowLowMemory) { Write-Warning ('Explicit one-run low-memory override: {0:N1} GB free; OOM risk' -f $freeGB) }
$drive = Get-PSDrive -Name D
if ($drive.Free -lt 30GB) { throw 'Require at least 30 GB free on D before live test' }
docker compose -f $compose config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Compose config invalid' }
if ($PreflightOnly) { Write-Output 'PREFLIGHT_ONLY_OK - no upstream collection started'; exit 0 }
$start = [DateTimeOffset]::Parse('2026-12-30T17:38:00+07:00')
if ([DateTimeOffset]::Now -lt $start) { throw 'Live collection must not start before scheduled time' }
docker compose -f $compose up -d silo
if ($LASTEXITCODE -ne 0) { throw 'Local SILO unavailable' }
docker compose -f $compose run -d --name $name runner
if ($LASTEXITCODE -ne 0) { throw 'Could not start test runner' }
Write-Output "STARTED $name - track this exact container; do not start another runner"
