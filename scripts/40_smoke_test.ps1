# First end-to-end check: generator -> Kafka -> Spark (micro-batch or continuous) -> Kafka -> loss/duplicate check.
# Prerequisites: 00_setup, 10_start_kafka, 20_preprocess (or a synthetic file, see README).
param([ValidateSet("micro-batch", "continuous")][string]$Mode = "micro-batch", [int]$Rate = 1000, [int]$Seconds = 30)
$ErrorActionPreference = "Stop"
$env:PYTHONPATH = "src"
& "$PSScriptRoot\10_start_kafka.ps1"
$job = Start-Job -ScriptBlock {
    param($root, $mode, $secs)
    Set-Location $root
    & "$root\scripts\30_run_spark.ps1" -Mode $mode -Cores 2 -Duration ($secs + 90)
} -ArgumentList (Get-Location).Path, $Mode, $Seconds
Write-Host "Spark is starting (first run downloads the Kafka connector, allow 1-2 minutes)..."
Start-Sleep -Seconds 75
.\.venv\Scripts\python.exe -m bd31.generator --rate $Rate --duration $Seconds --bootstrap localhost:9094 --stats-out results\raw\smoke_stats.json
Start-Sleep -Seconds 15
$last = (Get-Content results\raw\smoke_stats.json | ConvertFrom-Json).last_seq
.\.venv\Scripts\python.exe -m bd31.measure --bootstrap localhost:9094 --topic trips-out --first-seq 0 --last-seq $last | Tee-Object -FilePath results\raw\smoke_check.json
Stop-Job $job; Receive-Job $job | Select-Object -Last 15; Remove-Job $job -Force
docker compose exec -T spark pkill -f spark_job.py 2>$null
