# Clean one TLC yellow-taxi parquet file. Example:
#   .\scripts\20_preprocess.ps1 -InputFile data\raw\yellow_tripdata_2024-01.parquet -Month 2024-01 -MaxRows 500000
param([Parameter(Mandatory=$true)][string]$InputFile, [Parameter(Mandatory=$true)][string]$Month, [int]$MaxRows = 500000)
$ErrorActionPreference = "Stop"
$env:PYTHONPATH = "src"
.\.venv\Scripts\python.exe -m bd31.preprocess --input $InputFile --month $Month --max-rows $MaxRows --output data\processed\trips_clean.parquet
