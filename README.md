# BD-31: Scalability benchmarking of Spark Structured Streaming as microservices

Big Data Analytics project, Team 31. The project measures how many events per second Spark Structured
Streaming (micro-batch and continuous mode) can sustain for a given number of instances, and compares it with
Flink and Kafka Streams, using the load-capacity / resource-demand idea of the Theodolite method.
The base paper is Tahir et al., PVLDB 18(3), 2024 (DOI 10.14778/3712221.3712227).

**Status.** Spark (both modes) works end to end in a first smoke test (micro-batch: 30,000 of 30,000 events, none
missing, none repeated). Flink and Kafka Streams jobs, CPU/memory sampling, the failure test and the sweep
automation are written and unit-tested where possible, but **not yet run on the laptop**. There are **no benchmark
results yet**. See [PROGRESS.md](PROGRESS.md) and [docs/DESIGN.md](docs/DESIGN.md).

## What runs where (laptop set-up)

| Part | Where |
|---|---|
| Data cleaning, generator, runner, sweep, failure test, analysis | Windows host, Python 3.10-3.12 (`.venv`) |
| Kafka (1 broker, KRaft) | Docker container `bd31-kafka`, 1.5 GB limit |
| Spark 3.5.3 job | Docker container `bd31-spark`, 4 GB limit; `--cores N` = Spark `local[N]` |
| Flink 1.18 and Kafka Streams jobs | Docker container `bd31-java` (Java 11), 3 GB limit; parallelism / threads = N |

Target machine: HP Victus 15, Intel Core i7-13620H, 16 GB RAM, Windows 11 Home, Docker Desktop with WSL2.
One engine runs at a time. "Instances" are workers inside one process per engine, not separate pods.

## Set-up (PowerShell, in the repository folder)

```powershell
.\scripts\00_setup.ps1                  # once: virtual environment + packages
.\.venv\Scripts\Activate.ps1
.\scripts\50_run_tests.ps1              # unit tests

# Data: yellow taxi Parquet from https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page into data\raw\
.\scripts\20_preprocess.ps1 -InputFile data\raw\yellow_tripdata_2024-01.parquet -Month 2024-01 -MaxRows 500000

.\scripts\05_build_engines.ps1          # builds Flink + Kafka Streams jars with Maven inside Docker (first time: minutes)
```

The build also runs a **parity test**: the Java query must give exactly the same output as the Spark query for 17
stored test inputs (`engines/src/test/resources/transform_vectors.jsonl`). If it fails, the engines are not
computing the same thing and no comparison would be fair.

## Running experiments

| Step | Command | Purpose |
|---|---|---|
| Smoke test, one engine | `.\scripts\40_smoke_test.ps1 -Engine spark-continuous -Cores 2` | Does the pipeline deliver every event? |
| Smoke test, all engines | repeat with `spark-microbatch`, `spark-continuous`, `flink`, `kstreams` | |
| Pilot | `.\scripts\70_pilot.ps1 -Engine spark-microbatch` | Where does one engine stop keeping up? Use it to choose rates. |
| Failure test | `.\scripts\60_failure_test.ps1 -Engine flink -Cores 2` | Crash the engine under load; count missing and repeated events |
| Full sweep | `.\scripts\80_sweep.ps1 -Rates "1000,2000,4000" -Repeats 3` | Load capacity per engine and core count (hours) |
| Tables and figures | `python -m bd31.analysis` | `results/processed/*.csv`, `results/figures/*.png` |

Results go to `results/raw/*.csv` (one row per step, failed steps included). Engine logs go to `results/logs/`.

## Repository layout

```
src/bd31/    schema, preprocess, generator, transform, spark_job, backlog, measure, runner, analysis,
             engines, orchestrate, sweep, failure_test, resources, kafka_admin
engines/     Java (Maven): Flink job, Kafka Streams job, shared query, parity test
scripts/     PowerShell helpers for Windows
configs/     benchmark.yaml
docs/        DESIGN.md, architecture and methodology diagrams
tests/       pytest tests
data/        raw/ and processed/ (not committed)
results/     raw/, processed/, figures/, logs/
```

## Dataset

NYC Taxi and Limousine Commission (TLC) Trip Record Data, Yellow Taxi, Parquet, January 2024:
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page (data dictionary:
https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf). The TLC does not guarantee the
accuracy of the records, hence the cleaning step (96,856 of 2,964,624 rows removed; first 500,000 cleaned rows used).

## Limitations to keep in mind

* Instances are cores/threads of one process per engine on one laptop, not separate pods or nodes.
* Spark continuous mode is experimental, reads and writes only Kafka, and offers at-least-once delivery.
* All engines are run at-least-once so that they are comparable; repeated events after a crash are possible and are counted.
* The Java engines have not been compiled or run yet (see PROGRESS.md).
