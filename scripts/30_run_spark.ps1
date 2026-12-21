# Start the Spark streaming job inside the Spark container (leave this window open while testing).
#   .\scripts\30_run_spark.ps1 -Mode micro-batch -Cores 2 -Duration 600
#   .\scripts\30_run_spark.ps1 -Mode continuous  -Cores 2 -Duration 600
# Cores = the 'number of instances' of the experiment. Keep it <= SPARK_CPUS in .env (default 4).
param(
    [ValidateSet("micro-batch", "continuous")][string]$Mode = "micro-batch",
    [int]$Cores = 1,
    [int]$Duration = 0,
    [string]$Trigger = "1 second",
    [string]$StartingOffsets = "earliest"
)
$ErrorActionPreference = "Stop"
docker compose up -d spark
$ckpt = "/tmp/ckpt/" + (Get-Date -Format "yyyyMMdd-HHmmss")     # fresh checkpoint for every run
docker compose exec -T spark /opt/spark/bin/spark-submit `
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy2 `
    /opt/bd31/src/bd31/spark_job.py --mode $Mode --source kafka --sink kafka --bootstrap kafka:9092 `
    --in-topic trips-in --out-topic trips-out --cores $Cores --trigger $Trigger `
    --starting-offsets $StartingOffsets --checkpoint $ckpt --duration $Duration `
    --progress-file /opt/bd31/results/raw/spark_progress_${Mode}_${Cores}c.jsonl
