# Pilot: find roughly where one engine stops keeping up (1 core, wide rate steps, 30 s per step, 1 repeat).
# Use the result to choose the rates for the real sweep.
#   .\scripts\70_pilot.ps1 -Engine spark-microbatch
param([string]$Engine = "spark-microbatch", [string]$Rates = "500,1000,2000,4000,8000,16000")
$ErrorActionPreference = "Stop"
$env:PYTHONPATH = "src"
docker compose up -d kafka
Start-Sleep -Seconds 10
.\.venv\Scripts\python.exe -m bd31.sweep --engines $Engine --cores 1 --rates $Rates --step-duration 30 --warmup 10 --repeats 1 --results results\raw\pilot.csv
