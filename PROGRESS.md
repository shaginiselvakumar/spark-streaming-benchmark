# BD-31 experimental record

## Final results for Team 31

[Final report](docs/BD31-Final-Report.docx) · [PowerPoint](docs/BD31-Final-Presentation.pptx) · [Audited results and reproduction steps](results/final/README.md)

The laptop campaign finished on 25 December 2026. All four configurations passed the highest target of 32,000 events/s with one worker. The test did not find maximum capacity. The final analysis uses 280 passing sweep steps and records two interruption-affected attempts and six skipped steps separately. The bounded Spark window check matched all 81,808 groups.

![Median one-worker p99 by target rate](results/final/figures/latency.png)


All 33 fast tests and 17 stored comparison cases passed. The corrected smoke tests, pilots, recovery tests, trigger tests and three sweep repetitions finished. See the coverage table for the incomplete Kafka Streams repeat. The earlier evidence documents describe the pre-correction run.

## Earlier planning record

The checklist below predates the first four-engine run. Its status labels are historical.

Legend: DONE = implemented and checked as described; CODE = written, not yet run on the laptop; TODO.

## A. Initial record submission
| # | Item | Status | Note |
|---|---|---|---|
| R1-R4, R6 | Problem ID, methodology, dataset, set-up, limitations, conclusion | DONE | In the Word record |
| R5 | Results and discussion | PARTIAL | Micro-batch smoke test reported; no benchmark results yet |
| R7 | GitHub link and commit | PARTIAL | Repository pushed (a2790bb); script fix not yet committed |

## B. Implementation
| # | Item | Status | Note |
|---|---|---|---|
| I-1 | Dataset preprocessing | DONE | Run on the real January 2024 file (2,964,624 -> 2,867,768 rows; 500,000 used) |
| I-2 | Workload generator | DONE | Used in the smoke test (998.6 events/s achieved for a 1,000 target) |
| I-3 | Spark job, micro-batch and continuous | DONE (micro-batch); CODE (continuous with Kafka) | Micro-batch: 30,000/30,000, no loss or repeats |
| I-4 | Docker Compose: Kafka, Spark | DONE | Used on the laptop; Java container added (CODE) |
| I-5 | Backlog sampler and sustainable test | CODE | Logic tested; first real use is the pilot |
| I-6 | Step-load runner (+ repeats, CPU/memory) | CODE | Search logic tested; Kafka part not yet run |
| I-7 | Analysis (repeats, demand, failures) | DONE | Tested on made-up CSV files only |
| I-8 | Smoke test in Python (`bd31.sweep --smoke`) | CODE | Replaces the failing PowerShell version |
| I-9 | Flink 1.18 job | CODE | Shared query verified against Spark's output; Maven build not yet run |
| I-10 | Kafka Streams job | CODE | Same |
| I-11 | CPU and memory sampling | CODE | Parser tested; `docker stats` not yet run |
| I-12 | Failure test | CODE | Orchestration and metrics tested with fakes; not yet run |
| I-13 | Sweep automation | CODE | |
| I-14 | Stateful (windowed) workload | TODO | |

## C. Final project
| # | Item | Status |
|---|---|---|
| F-1 | Build engines jar, smoke-test all four engines | TODO (next, on the laptop) |
| F-2 | Pilot runs: choose rates, check thresholds | TODO |
| F-3 | Full sweep, 1/2/4 cores, repeated | TODO |
| F-4 | Failure tests for all engines | TODO |
| F-5 | Analysis, figures, discussion | TODO |
| F-6 | Final report and viva material | TODO |

Tests: 32 pass in the Linux development environment (Python 3.12, Java 21, PySpark 3.5.3); the 18 original fast tests also pass on the laptop.
