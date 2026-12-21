# Progress tracker

Legend: DONE = implemented and checked as described; CODE = written, not yet run on the laptop; TODO.

## A. Initial record submission (two-day deadline)
| # | Item | Status | Note |
|---|---|---|---|
| R1 | Problem identification | DONE | In the Word record, based on the literature survey |
| R2 | Methodology, block diagram, description | DONE | docs/architecture.png, docs/methodology_flow.png |
| R3 | Dataset link, description, preprocessing | DONE | NYC TLC yellow taxi; preprocessing code tested on a synthetic file; real file not yet processed |
| R4 | Experimental setup | DONE | Hardware as given; software versions are pinned but not yet run on the laptop |
| R5 | Results and discussion | PENDING | No benchmark results yet; only implementation checks are reported |
| R6 | Limitations, conclusion | DONE | |
| R7 | GitHub link with committed version | NEEDS YOU | Push this repository and paste the URL and commit hash in the record |

## B. Implementation
| # | Item | Status | Note |
|---|---|---|---|
| I-1 | Dataset preprocessing (7 rules, report) | DONE | 3 unit tests + CLI test |
| I-2 | Workload generator with rate control, seq, timestamps | DONE | Pacing and flagging tested; Kafka sink not run |
| I-3 | Spark job, micro-batch and continuous | DONE | Both modes run with the built-in rate source in a Linux test environment; Kafka I/O not run |
| I-4 | Docker Compose for Kafka and Spark on Windows | CODE | Needs a first run on the laptop |
| I-5 | Backlog sampler, sustainable test, output checker | DONE (logic) | Offset reading and topic reading not run against Kafka |
| I-6 | Step-load runner | DONE (logic) | Search logic tested; pilot runs needed to pick rates and thresholds |
| I-7 | Analysis tables and figure | DONE | Tested on a made-up CSV (test data only) |
| I-8 | Smoke test script | CODE | Run it and send me the output |
| I-9 | Flink job (1.18) | TODO | |
| I-10 | Kafka Streams job | TODO | |
| I-11 | CPU and memory sampling (`docker stats`) | TODO | |
| I-12 | Failure test (kill engine, count loss and duplicates) | TODO | |
| I-13 | Stateful (windowed) workload | TODO | |

## C. Final project
| # | Item | Status |
|---|---|---|
| F-1 | Pilot runs to choose rates and thresholds | TODO |
| F-2 | Full sweep: Spark micro-batch, Spark continuous, Flink, Kafka Streams; 1, 2, 4 cores; repeated | TODO |
| F-3 | Failure and exactly-once checks | TODO |
| F-4 | Analysis, figures, discussion | TODO |
| F-5 | Final report and viva material | TODO |

Test status when this file was written: 18 fast tests and 3 Spark tests pass in a Linux development environment (Python 3.12, Java 21, PySpark 3.5.3). They have not yet been run on the Windows laptop.
