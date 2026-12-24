# End-to-end check of one engine: resets the topics, starts the engine, sends events, checks the output
# for missing and repeated events, stops the engine. (Python does the orchestration; the earlier
# PowerShell-job version was replaced because it failed on cleanup.)
#   .\scripts\40_smoke_test.ps1 -Engine spark-microbatch -Cores 2 -Rate 1000 -Seconds 30
#   engines: spark-microbatch | spark-continuous | flink | kstreams
param([string]$Engine = "spark-microbatch", [int]$Cores = 2, [int]$Rate = 1000, [int]$Seconds = 30)
$ErrorActionPreference = "Stop"
$env:PYTHONPATH = "src"
docker compose up -d kafka
Start-Sleep -Seconds 10
.\.venv\Scripts\python.exe -m bd31.sweep --smoke --engines $Engine --cores $Cores --rate $Rate --seconds $Seconds --results results\raw\smoke.csv
Write-Host "Row appended to results\raw\smoke.csv ; engine log in results\logs\"
