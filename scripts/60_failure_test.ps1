# Crash an engine under load, restart it, and count missing / repeated events.
#   .\scripts\60_failure_test.ps1 -Engine flink -Cores 2
param([string]$Engine = "spark-microbatch", [int]$Cores = 2, [int]$Rate = 1000, [int]$Duration = 150, [int]$KillAt = 40)
$ErrorActionPreference = "Stop"
$env:PYTHONPATH = "src"
docker compose up -d kafka
Start-Sleep -Seconds 10
.\.venv\Scripts\python.exe -m bd31.failure_test --engine $Engine --cores $Cores --rate $Rate --duration $Duration --kill-at $KillAt
