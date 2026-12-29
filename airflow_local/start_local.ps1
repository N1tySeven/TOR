$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
if ((Test-Path -LiteralPath '.env') -xor (Test-Path -LiteralPath 'minio.env')) {
    throw 'Incomplete configuration: both .env and minio.env must exist together.'
}
if (-not (Test-Path -LiteralPath '.env')) {
    py -3.11 .\portable\setup_local_env.py
    if ($LASTEXITCODE -ne 0) { throw 'Configuration setup failed' }
}
$compose = @('compose', '-f', 'docker-compose.yaml', '-f', 'portable/compose.yaml')
if (Test-Path -LiteralPath '..\.env' -PathType Leaf) {
    $compose += @('-f', 'portable/silo.yaml')
    Write-Host 'SILO settings mounted read-only for live tasks; fixture uses Docker MinIO.'
}
docker @compose build airflow-worker
if ($LASTEXITCODE -ne 0) { throw 'Worker image build failed' }
docker @compose run --rm airflow-init
if ($LASTEXITCODE -ne 0) { throw 'Airflow initialization failed' }
docker @compose up -d --wait
if ($LASTEXITCODE -ne 0) { throw 'Stack startup failed; inspect docker compose logs' }
Write-Host 'Open Airflow and MinIO on the addresses configured in .env.'
