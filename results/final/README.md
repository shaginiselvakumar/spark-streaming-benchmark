# BD-31 measured results

Team 31 ran campaign 20261224-175642 on 24–25 December 2026 with source revision 15aae42. The laptop used Docker Desktop and Kafka. An engine instance here is a worker slot or thread within a single process.

## Findings

The campaign recorded 282 of 288 planned steps. The 280 passing steps delivered 133,875,000 measured events. One worker passed every target in all three repeats for every engine. The 32,000 events/s target was the upper end of the grid. All 35 observed trials there passed, with achieved rates of 31,972.2–31,998.3 events/s. We did not find a saturation point.

| Configuration | One-worker median p99 at the 32,000 target | Missing IDs after restart | Repeated records after restart |
| --- | ---: | ---: | ---: |
| Spark micro-batch | 1,274 ms | 0 | 0 |
| Spark continuous | 40 ms | 0 | 570 |
| Flink | 61 ms | 0 | 301 |
| Kafka Streams | 30 ms | 0 | 677 |

Crash trials used two workers at 1,000 events/s, one trial each. The p99 column comes from the separate load sweep. Use the raw rows to inspect variability. At 1,000 events/s the three micro-batch trigger settings produced median p99 values of 704, 1,213 and 2,208 ms at 0.5, 1 and 2 seconds respectively.

## Audit and reproduction

From this directory, use Python 3.11 to reproduce the tables, then run the optional plotting script in an environment with matplotlib.

~~~text
python audit.py raw tables
python figures.py
~~~

- raw/runs.csv is the unmodified step log. Other CSVs are separate pilots, smoke, crash and trigger tests. commands.jsonl records the commands. window.json extracts the BD31_WINDOW record from window.log. preparation.json is the cleaning report. The taxi dataset is not bundled.
- tables/coverage.csv accounts for all planned steps. The metadata timeout (6c5ea1eb) interrupted Kafka Streams with two workers in repetition two. The next step (abfaaca1) recorded a negative backlog and 6,141 duplicates consistent with overlapping sequence ranges. We excluded both steps. The runner skipped six higher targets. No interpolation was used. These exclusions are specific to this campaign.
- tables/performance.csv reports medians across passing repeats. capacity.csv preserves each repeat’s highest passing target. An empty repeat means no usable estimate. demand.csv requires at least two of three planned repeats to pass. recovery.csv and trigger_summary.csv come from independent experiments.
- The original smoke results in results/raw/smoke_check.csv predate the fixes and are excluded. Keep results from any future rerun in a separate directory.

Method reference [Journal of Systems and Software 208, 111879](https://doi.org/10.1016/j.jss.2023.111879). Source data [NYC TLC Yellow Taxi Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
