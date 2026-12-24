# Design notes and decisions

## 1. What the project sheet asks, and what changed on a laptop

| Sheet | This implementation | Why |
|---|---|---|
| Kubernetes (k3s) lab cluster | Docker Desktop containers on one laptop | No lab cluster is available; k3s needs Linux and would use too much of 16 GB RAM next to Spark and Kafka. |
| Instances (pods) | `local[N]`: N cores given to one Spark process | One machine cannot run several independent pods without the engine starving. Reported as "cores", not "nodes". |
| Sinks HDFS and MongoDB | Kafka output topic | Spark continuous mode cannot write to HDFS or MongoDB (see 4). A Kafka sink also makes the same measurement possible for every engine. |
| Shared workload generator and event schema | `generator.py` replaying real TLC trips | Keeps the rule "all experiments use the shared generator" and still uses a real dataset. |
| Metrics: max sustainable load vs instances; resource demand | Both, from the backlog test and the capacity/demand tables | Same as the sheet. Loss/duplicate counts added for the fault-tolerance question. |

These changes need your supervisor's agreement if the sheet is binding.

## 2. Workload
One stateless query for every engine: parse the JSON trip, compute duration, fare per mile, tip percentage and
speed. Only map-like operations are used so that Spark micro-batch and continuous mode run the same logic.
A stateful (windowed) query is planned for micro-batch, Flink and Kafka Streams only.

## 3. Sustainable run (engine-neutral)
backlog(t) = events written to `trips-in` - events seen in `trips-out`. After a 15 s warm-up the run is
sustainable if the backlog grows by less than 2 % of the target rate per second and ends below 3 s worth of events.
Spark does not commit consumer-group offsets, so Theodolite's lag metric cannot be read the same way for all engines.
The thresholds are defaults and must be checked in pilot runs before they are reported.

## 4. Spark continuous mode facts (Spark 3.5 documentation)
Experimental; at-least-once delivery; Kafka as source and Kafka/memory/console as sinks; map-like operations only.
Therefore duplicates after a failure are expected there and are counted, not treated as a bug.

## 5. Latency
Measured outside Spark: broker append time of the output record minus `event_ts_ms` set by the generator. The output
topic uses `message.timestamp.type=LogAppendTime`. Generator, broker and the measuring process share one machine clock.
Latency here includes Kafka and client overheads and is only comparable between engines run the same way.

## 6. Validity checks built in
* The generator reports `generator_behind` if it could not keep the requested rate; such steps never count as capacity.
* A step that raises an error is stored with status `failed` and excluded from capacity, but counted in the summary.
* Every step stores missing and repeated event counts.

## 7. Known risks
* 16 GB RAM: Kafka 1.5 GB + Spark 4 GB + Windows/WSL2. WSL2 memory should be capped (about 8 GB) in `.wslconfig`.
* Python generator speed on Windows may limit the highest load; check `generator_behind`.
* Thermal throttling of a gaming laptop can change results between runs; repeat runs and keep the power plan fixed.

## 8. Flink and Kafka Streams (added)
Both run as one JVM in the `bd31-java` container (Java 11), like Spark's `local[N]`: Flink in its local mini cluster with
parallelism N, Kafka Streams with N stream threads. The query is written once for the JVM (`TripTransform.java`).
**Parity check:** `tests/make_golden.py` runs 17 inputs (normal trips, zero distance, zero fare, zero/negative duration,
rounding cases, missing fields, bad timestamps, malformed input) through the Spark query and stores the output;
the Java build must reproduce it exactly (verified for `TripTransform` outside Maven; the full Maven build is still to be run).

Delivery guarantee: all engines are run at-least-once (Spark Kafka sink, Flink sink AT_LEAST_ONCE, Kafka Streams default).
Exactly-once variants of Flink and Kafka Streams are possible but make topic offsets include transaction markers, so
the backlog and the output reader would have to change; they are left for later.

Parallelism is limited by the 4 partitions of the input topic, so cores 1, 2 and 4 are the meaningful settings.

## 9. Failure test
SIGKILL of the engine's container at a steady rate, container and job restarted with the same checkpoint / group id.
Reported: missing and repeated events, outage (last output before the crash to first output after), and time from
restart to first output. The restart time includes JVM/Spark start-up, so it measures the whole recovery, not only the engine's own logic.

## 10. Resource demand
`docker stats` of the engine container every ~2 s during each step: mean and maximum CPU (percent of one core) and memory.
Coarse by design; short spikes are not seen.

## 11. Run order and fairness
The sweep repeats the whole engine/core grid in the OUTER loop so that heat and background load affect all engines alike.
Each run uses new topics, a new checkpoint directory and a new consumer group. Readiness is tested with marker events
whose sequence numbers are negative, outside every measured range.
