"""How each engine is started and stopped. Commands are built here (and unit-tested) so that the
sweep and the failure test treat all engines the same way.

All engines run as ONE process inside a Docker container with a CPU limit; `cores` is the number
of parallel workers given to that process: Spark local[N], Flink parallelism N, Kafka Streams N
threads. Kill = SIGKILL of the whole container (like a crashed pod), then the container is started again.
"""
from dataclasses import dataclass
from pathlib import Path
import json

def partitions_for(key, cores, requested=None):
    """Match partitions to workers by default across all engines."""
    n = cores if requested is None else requested
    if min(n, cores) < 1 or (key == "spark-continuous" and n > cores):
        raise ValueError("Use positive counts and at most one partition per continuous worker")
    return n


SPARK_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
ENGINE_JAR = "/opt/bd31/engines/target/bd31-engines.jar"


@dataclass(frozen=True)
class Engine:
    key: str          # name used on the command line
    engine: str       # label stored in the results: spark | flink | kstreams
    mode: str         # micro-batch | continuous | -
    service: str      # docker compose service
    container: str    # container name, for resource sampling

    def start_cmd(self, cores: int, run_id: str, bootstrap: str = "kafka:9092", in_topic: str = "trips-in",
                  out_topic: str = "trips-out", duration_s: int = 0, trigger: str = "1 second") -> list[str]:
        base = ["docker", "compose", "exec", "-T", self.service]
        if self.engine == "spark":
            lock = Path("scripts/spark-jars.json")
            folder = Path("engines/target/spark-jars")
            names = list(json.loads(lock.read_text())) if lock.exists() else []
            if names and all((folder / n).is_file() for n in names):
                jars = ",".join("/opt/bd31/engines/target/spark-jars/" + n for n in names)
                deps = ["--jars", jars]
            else:
                deps = ["--packages", SPARK_PACKAGE, "--conf", "spark.jars.ivy=/tmp/.ivy2"]
            return base + ["/opt/spark/bin/spark-submit", *deps, "/opt/bd31/src/bd31/spark_job.py",
                           "--mode", self.mode, "--source", "kafka", "--sink", "kafka",
                           "--bootstrap", bootstrap, "--in-topic", in_topic, "--out-topic", out_topic,
                           "--cores", str(cores), "--trigger", trigger, "--starting-offsets", "earliest",
                           "--checkpoint", f"/ckpt/{run_id}", "--duration", str(duration_s)]
        if self.engine == "flink":
            return base + ["java", "-Xmx2g", "-cp", ENGINE_JAR, "bd31.FlinkTripJob",
                           "--bootstrap", bootstrap, "--in-topic", in_topic, "--out-topic", out_topic,
                           "--parallelism", str(cores), "--group-id", f"bd31-flink-{run_id}",
                           "--duration", str(duration_s)]
        if self.engine == "kstreams":
            return base + ["java", "-Xmx2g", "-cp", ENGINE_JAR, "bd31.KafkaStreamsTripJob",
                           "--bootstrap", bootstrap, "--in-topic", in_topic, "--out-topic", out_topic,
                           "--threads", str(cores), "--app-id", f"bd31-kstreams-{run_id}",
                           "--state-dir", f"/tmp/kstreams-{run_id}", "--duration", str(duration_s)]
        raise ValueError(self.engine)

    def kill_cmd(self) -> list[str]:
        return ["docker", "compose", "kill", "-s", "SIGKILL", self.service]

    def up_cmd(self) -> list[str]:
        return ["docker", "compose", "up", "-d", self.service]


ENGINES = {
    "spark-microbatch": Engine("spark-microbatch", "spark", "micro-batch", "spark", "bd31-spark"),
    "spark-continuous": Engine("spark-continuous", "spark", "continuous", "spark", "bd31-spark"),
    "flink": Engine("flink", "flink", "-", "java", "bd31-java"),
    "kstreams": Engine("kstreams", "kstreams", "-", "java", "bd31-java"),
}


def get(key: str) -> Engine:
    try:
        return ENGINES[key]
    except KeyError:
        raise SystemExit(f"unknown engine {key!r}; choose from {', '.join(ENGINES)}")
