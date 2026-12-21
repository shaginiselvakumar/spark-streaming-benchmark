# BD-31: Scalability benchmarking of Spark Structured Streaming as microservices

Big Data Analytics project, Team 31. The project measures how many events per second Spark Structured
Streaming (micro-batch and continuous mode) can sustain for a given number of instances, and compares it with
Flink and Kafka Streams, using the load-capacity / resource-demand idea of the Theodolite method.
The base paper is Tahir et al., PVLDB 18(3), 2024 (DOI 10.14778/3712221.3712227).

**Status: initial version.** The data preparation, workload generator, Spark job (both modes), measurement
tools, step-load runner, analysis code and 21 automated tests exist. Flink, Kafka Streams, resource monitoring,
the failure test and all benchmark runs are still to do. **There are no benchmark results yet.**
See [PROGRESS.md](PROGRESS.md) for exactly what is done, and [docs/DESIGN.md](docs/DESIGN.md) for the reasoning.

## What runs where (laptop set-up)

| Part | Where |
|---|---|
| Data cleaning, generator, runner, analysis | Windows host, Python 3.10-3.12 (`.venv`) |
| Kafka (1 broker, KRaft) | Docker container `bd31-kafka`, 1.5 GB limit |
| Spark 3.5.3 job | Docker container `bd31-spark`, 4 GB limit, `--cores N` = number of instances |

Target machine: HP Victus 15, Intel Core i7-13620H, 16 GB RAM, Windows 11 Home, Docker Desktop with WSL2.
Benchmarks are run one engine at a time.

## Quick start (PowerShell, in the repository folder)

```powershell
.\scripts\00_setup.ps1                                   # once: virtual environment + packages
.\.venv\Scripts\Activate.ps1
.\scripts\50_run_tests.ps1                               # unit tests (should all pass)

# Data: download one month of "Yellow Taxi Trip Records" (Parquet) from
# https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page into data\raw\ , then:
.\scripts\20_preprocess.ps1 -InputFile data\raw\yellow_tripdata_2024-01.parquet -Month 2024-01 -MaxRows 500000

# No download yet? A synthetic file lets you test the pipeline (never use it for reported results):
$env:PYTHONPATH="src"; python -m bd31.make_synthetic --output data\raw\synthetic_yellow_2024-01.parquet
.\scripts\20_preprocess.ps1 -InputFile data\raw\synthetic_yellow_2024-01.parquet -Month 2024-01

# First end-to-end check (Docker Desktop must be running):
.\scripts\40_smoke_test.ps1 -Mode micro-batch -Rate 1000 -Seconds 30
.\scripts\40_smoke_test.ps1 -Mode continuous  -Rate 1000 -Seconds 30
```

The smoke test prints how many events were expected, received, missing and repeated. Please send me that
output; it is the first real measurement on your machine.

Manual run of an experiment sweep (two PowerShell windows):

```powershell
# window 1: start Kafka topics, then the engine
.\scripts\10_start_kafka.ps1
.\scripts\30_run_spark.ps1 -Mode micro-batch -Cores 2 -Duration 900
# window 2: step-load search against the running engine
$env:PYTHONPATH="src"
python -m bd31.runner --engine spark --mode micro-batch --instances 2 --rates 500,1000,2000,4000 --config configs\benchmark.yaml
python -m bd31.analysis
```

## Repository layout

```
src/bd31/        schema, preprocess, generator, transform, spark_job, backlog, measure, runner, analysis
scripts/         PowerShell helpers for Windows
configs/         benchmark.yaml (default runner options)
docs/            DESIGN.md, architecture and methodology diagrams
tests/           pytest tests (18 fast + 3 Spark tests)
data/            raw/ and processed/ (not committed)
results/         raw/ runs.csv, processed/ tables, figures/
```

## Dataset

NYC Taxi and Limousine Commission (TLC) Trip Record Data, Yellow Taxi, Parquet files, published at
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page (data dictionary:
https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf). The TLC notes that the records
are supplied by technology providers and that it cannot guarantee their accuracy, which is why the cleaning step exists.

## Limitations to keep in mind

* Spark runs as `local[N]` inside one container, so "instances" are cores of one machine, not separate pods or nodes.
* Spark continuous mode is experimental, reads and writes only Kafka (for this project), and offers at-least-once delivery.
* The Kafka input/output code paths have not been run yet (they could not be tested in the development environment).
