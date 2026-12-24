$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$env:PYTHONPATH = 'src'
$env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
docker version
if ($LASTEXITCODE) {throw 'Docker engine unavailable'}
New-Item -ItemType Directory -Force results/campaigns | Out-Null
Start-Transcript -Path ("results/campaigns/session-{0}.txt" -f (Get-Date -Format yyyyMMdd-HHmmss))
try {
    .\.venv\Scripts\python.exe -m pytest -q tests --ignore=tests/test_spark.py --ignore=tests/test_golden.py
    if ($LASTEXITCODE) {throw 'Unit test failure'}
    .\.venv\Scripts\python.exe scripts/cache_spark.py
    if ($LASTEXITCODE) {throw 'Spark connector verification failed'}
    $jar = Get-Item engines/target/bd31-engines.jar -ErrorAction SilentlyContinue
    $sources = @(Get-ChildItem engines/src -Recurse -File) + @(Get-Item engines/pom.xml)
    if (!$jar -or ($sources | Where-Object LastWriteTimeUtc -gt $jar.LastWriteTimeUtc)) {
        .\scripts\05_build_engines.ps1
    } else {
        Write-Host 'Using existing Java build. No engine sources have changed.'
    }
    docker compose up -d kafka
    if ($LASTEXITCODE) {throw 'Kafka startup failed'}
    Start-Sleep -Seconds 20
    .\.venv\Scripts\python.exe -u -m bd31.campaign
    if ($LASTEXITCODE) {throw 'Campaign interrupted. Review the session log.'}
} finally {
    Stop-Transcript
}
