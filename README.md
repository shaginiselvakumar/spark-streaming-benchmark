# BD-31: Scalability benchmarking of Spark Structured Streaming as microservices

Big Data Analytics · Team 31 · Shagini Selvakumar (individual project). The project measures how many events per second Spark Structured
Streaming (micro-batch and continuous mode) can sustain for a given number of instances, and compares it with
Flink and Kafka Streams, using the load-capacity / resource-demand idea of the Theodolite method.
The method follows the [2024 JSS scalability study](https://doi.org/10.1016/j.jss.2023.111879) with local workers instead of separate pods.

## Final results for Team 31

[Final project report including the dashboard](docs/BD31-Final-Project-Report.docx) · [PowerPoint](docs/BD31-Final-Presentation.pptx) · [Audited results and reproduction steps](results/final/README.md)

The laptop campaign finished on 25 December 2026. All four configurations passed the highest target of 32,000 events/s with one worker. The test did not find maximum capacity. The final analysis uses 280 passing sweep steps and records two interruption-affected attempts and six skipped steps separately. The bounded Spark window check matched all 81,808 groups.

![Median one-worker p99 by target rate](results/final/figures/latency.png)


## Stream lab web dashboard

[Dashboard source](BD31-Live/) · [Demo guide](BD31-Live/Demo-guide.txt) · [Verification report](BD31-Live/checks/20261226-195708/Check-report.txt) · [Live recovery trace](BD31-Live/live-runs/bd31-demo-465834422554.json)

![Recorded Spark recovery and dashboard test results](BD31-Live/Spark-recovery.png)

### Run on Windows

Use Python 3.11 and Docker Desktop with the Linux engine. Download [January 2024 NYC yellow taxi records](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet) into data/raw. From the repository root in PowerShell, prepare the environment once.

~~~powershell
.\scripts\00_setup.ps1
.\.venv\Scripts\Activate.ps1
.\scripts\20_preprocess.ps1 -InputFile data\raw\yellow_tripdata_2024-01.parquet -Month 2024-01 -MaxRows 500000
.\scripts\05_build_engines.ps1
python scripts/cache_spark.py
~~~

Choose one launcher at a time. Use a dedicated local broker on port 9094. Keep the terminal open and use the browser address printed at startup.

| Launcher | Purpose |
|---|---|
| [Start-Demo.cmd](BD31-Live/Start-Demo.cmd) | Select Spark micro-batch, Spark continuous, Flink or Kafka Streams. The default Python replay runs locally and has no crash control. |
| [Spark-Live.cmd](BD31-Live/Spark-Live.cmd) | Start a 150-second Spark micro-batch replay at 1,000 events/s with two workers. Crash the isolated demo engine after 40,000 sends and restart it five seconds later. |
| [Verify-Demo.cmd](BD31-Live/Verify-Demo.cmd) | Run four smoke checks followed by four restart checks. Each run gets its own topics and engine container. |

For manual recovery, choose a Docker engine and a 150-second duration. Click **Start replay**, wait for **Running** and increasing output, then click **Crash** and confirm. Once **Crashed** appears, wait five seconds and select **Restart**. Watch pending IDs drain. End the run before closing the server with Ctrl+C. Kafka remains available.

### Dashboard evidence from 26 December 2026

All eight checks passed. Each smoke trial returned 30,000 unique IDs with no duplicates. Recovery required complete ID coverage, a confirmed crash and resumed output. Extra copies are reported separately.

| Recovery check | Unique IDs | Missing | Extra copies | Restart to output |
|---|---:|---:|---:|---:|
| Spark micro-batch | 150,000 | 0 | 0 | 11.593 s |
| Spark continuous | 150,000 | 0 | 968 | 9.988 s |
| Flink | 150,000 | 0 | 812 | 10.864 s |
| Kafka Streams | 150,000 | 0 | 342 | 40.598 s |

The separate automatic Spark demonstration resumed output in **7.798 seconds** and finished with 150,000 unique IDs, zero missing and zero extra copies. These are individual observations, not an exactly-once guarantee. The [eight trial records](BD31-Live/checks/20261226-195708/) and automatic replay are separate from the December 24–25 research campaign. The report cites the earlier campaign revision for reproducibility.

## Evidence and execution

The original [smoke CSV](results/raw/smoke_check.csv) records one load point. Spark micro-batch, Flink and Kafka Streams returned every event. Spark continuous left two partitions unprocessed. The original latency values include readiness markers and must be excluded from comparisons.

Run `./scripts/95_campaign.ps1` from the project in a Windows account with Docker access. The script replaces the benchmark topics trips-in and trips-out. Use a dedicated local broker. Keep the laptop powered and awake. Results go to a fresh directory under results/campaigns. Check the session transcript, per-run commands and failed or incomplete rows before drawing conclusions.

The campaign pairs worker and partition counts. This measures their combined effect. RQ4 uses separately named trigger CSVs. The Spark file-stream window check emits a JSON record in window.log and uses complete output to retain the final open windows. The separate Kafka window mode uses append output with a watermark and requires event-time ordered input. Do not measure either with one-output-per-trip backlog.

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
