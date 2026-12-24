# The real benchmark. Takes hours: close other programs, plug in the charger, set the power mode to
# 'Best performance', and do not use the laptop meanwhile. Choose Rates from the pilot.
#   .\scripts\80_sweep.ps1 -Rates "1000,2000,4000,8000" -Repeats 3
param([string]$Engines = "spark-microbatch,spark-continuous,flink,kstreams", [string]$Cores = "1,2,4",
      [string]$Rates = "1000,2000,4000", [int]$Repeats = 1)
$ErrorActionPreference = "Stop"
$env:PYTHONPATH = "src"
docker compose up -d kafka
Start-Sleep -Seconds 10
.\.venv\Scripts\python.exe -m bd31.sweep --engines $Engines --cores $Cores --rates $Rates --repeats $Repeats --results results\raw\runs.csv
.\.venv\Scripts\python.exe -m bd31.analysis
