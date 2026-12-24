# One command that runs every check and writes everything to results\check_report.txt.
# Send that file (or paste its content) and any problems can be fixed from it.
#   .\scripts\90_check_all.ps1
# Takes roughly 15-25 minutes the first time (image downloads, Maven dependencies, Spark connector).
$ErrorActionPreference = "Continue"
$env:PYTHONPATH = "src"
New-Item -ItemType Directory -Force results | Out-Null
$report = "results\check_report.txt"
Start-Transcript -Path $report -Force | Out-Null

function Step($name, [scriptblock]$body) {
    Write-Host "`n===== $name  [$(Get-Date -Format 'HH:mm:ss')] ====="
    try { & $body } catch { Write-Host "STEP FAILED: $name -> $_" }
    if ($LASTEXITCODE -ne 0 -and $LASTEXITCODE -ne $null) { Write-Host "(exit code $LASTEXITCODE)"; $global:LASTEXITCODE = 0 }
}

Step "Versions" {
    docker version --format "docker {{.Server.Version}}"
    docker compose version
    .\.venv\Scripts\python.exe --version
    git rev-parse --short HEAD
}
Step "Unit tests (fast)" { .\.venv\Scripts\python.exe -m pytest -q tests --ignore=tests/test_spark.py --ignore=tests/test_golden.py }
Step "Start Kafka" { docker compose up -d kafka; Start-Sleep -Seconds 15; docker compose ps }
Step "Build Flink and Kafka Streams jars (with parity test)" { .\scripts\05_build_engines.ps1 }
Step "docker stats format (used by resource sampling)" { docker stats --no-stream --format "{{json .}}" bd31-kafka }
foreach ($e in "spark-microbatch", "spark-continuous", "flink", "kstreams") {
    Step "Smoke test: $e" { .\.venv\Scripts\python.exe -m bd31.sweep --smoke --engines $e --cores 2 --rate 1000 --seconds 30 --results results\raw\smoke_check.csv }
}
Step "Smoke-test results" { Get-Content results\raw\smoke_check.csv }
Step "Engine logs (last lines)" {
    Get-ChildItem results\logs\*.log | ForEach-Object { Write-Host "--- $($_.Name)"; Get-Content $_ -Tail 15 }
}
Step "Cleanup" { docker compose down }
Stop-Transcript | Out-Null
Write-Host "`nReport written to $report"
