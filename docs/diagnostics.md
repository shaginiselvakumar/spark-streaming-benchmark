# BD-31 smoke test diagnostics

## Spark continuous, experiment 33b2d509

I read both Kafka topics during the run with a separate consumer and automatic offset commits disabled. I excluded negative readiness IDs and matched each input partition's unique sequence IDs to the union of output IDs across all output partitions.

| Input partition | Unique inputs | Found in output | Missing at observation |
| --- | ---: | ---: | ---: |
| 0 | 7,220 | 7,220 | 0 |
| 1 | 7,796 | 0 | 7,796 |
| 2 | 7,664 | 0 | 7,664 |
| 3 | 7,320 | 7,320 | 0 |
| Total | 30,000 | 14,540 | 15,460 |

The runner's final missing count agrees with the independent observation. This is an incomplete run. No crash was injected, so the result cannot establish permanent loss or recovery behavior.

During readiness, Kafka held 50 inputs and 26 outputs. The Spark log repeatedly named partitions 0 and 3. The counts are consistent with two long-running tasks occupying both local worker slots while the remaining partitions waited. To test that explanation, repeat with four workers and four partitions, then with two workers and two partitions. Keep partition count explicit in comparisons.

In src/bd31/orchestrate.py, wait_ready returns success after its inner loop expires even when some markers are outstanding. Require every expected marker before proceeding and report the count on timeout.

## Latency

In src/bd31/measure.py, analyze_records appends latency for every parseable record before filtering the sequence range. read_topic begins at the earliest offset. Negative startup IDs and records from prior steps can therefore enter latency percentiles. Restrict latency samples to the measured sequence range and rerun before comparing percentiles. The raw smoke-test CSV is unchanged.

The micro-batch pass is based on backlog. The measured slope was 19.56 events/s against a 20 events/s limit, with 580 events queued at the final sample against a 3,000-event limit. The later correctness check found all 30,000 events. A single rate cannot establish maximum capacity.
