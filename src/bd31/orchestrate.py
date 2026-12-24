"""Start, kill and wait for engines through Docker. Used by sweep.py and failure_test.py."""
import subprocess
import time
from pathlib import Path

READY_SEQ_START = -1_000_000_000     # readiness events use negative numbers, outside every measured range
READY_BODY = (b'"pickup_ts":"2024-01-01 10:00:00","dropoff_ts":"2024-01-01 10:10:00","pu_location_id":1,'
              b'"do_location_id":2,"passenger_count":1,"trip_distance":1.0,"fare_amount":5.0,'
              b'"tip_amount":1.0,"total_amount":7.0,"payment_type":1}')


def sh(cmd: list[str], check: bool = True, timeout: float = 300) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, check=check, timeout=timeout)


class EngineProcess:
    """One running engine job inside its container."""

    def __init__(self, engine, cores: int, run_id: str, log_dir="results/logs", bootstrap_internal="kafka:9092",
                 in_topic="trips-in", out_topic="trips-out", trigger="1 second"):
        self.engine, self.cores, self.run_id = engine, cores, run_id
        self.kw = dict(bootstrap=bootstrap_internal, in_topic=in_topic, out_topic=out_topic, trigger=trigger)
        self.log_path = Path(log_dir) / f"{run_id}.log"
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.proc = None

    def start(self):
        sh(self.engine.up_cmd())
        self._log = open(self.log_path, "a")
        self.proc = subprocess.Popen(self.engine.start_cmd(self.cores, self.run_id, **self.kw),
                                     stdout=self._log, stderr=subprocess.STDOUT)
        return self

    def kill(self):
        """Crash the engine: SIGKILL of the whole container."""
        sh(self.engine.kill_cmd())
        if self.proc:
            self.proc.wait(timeout=60)

    def restart_after_kill(self):
        """Start the container again and run the same job with the same run id (same checkpoint / group)."""
        return self.start()

    def stop(self):
        try:
            sh(self.engine.kill_cmd(), check=False)     # may already be down; do not fail the cleanup
            if self.proc:
                try:
                    self.proc.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
            sh(self.engine.up_cmd())          # leave a clean, idle container behind
        finally:
            if getattr(self, "_log", None):
                self._log.close()


def wait_ready(bootstrap: str, in_topic: str, out_topic: str, timeout_s: float = 300.0, log=print) -> float:
    """Send a trickle of marker events until the engine has written output. Returns seconds waited.
    The first Spark run downloads the Kafka connector, so the timeout is generous."""
    from confluent_kafka import Consumer
    from bd31 import generator
    from bd31.backlog import topic_end_offset_sum

    probe = Consumer({"bootstrap.servers": bootstrap, "group.id": "bd31-ready"})
    sink = generator.KafkaSink(bootstrap, in_topic)
    start, sent, seq = time.time(), 0, READY_SEQ_START
    try:
        while time.time() - start < timeout_s:
            now_ms = int(time.time() * 1000)
            for _ in range(10):
                sink.send(generator.make_payload(READY_BODY, seq, now_ms))
                seq += 1
                sent += 1
            sink.flush()
            time.sleep(2)
            if topic_end_offset_sum(probe, out_topic) > 0:
                while time.time() - start < timeout_s and topic_end_offset_sum(probe, out_topic) < sent:
                    time.sleep(1)           # let the engine finish the markers before measuring
                received = topic_end_offset_sum(probe, out_topic)
                if received < sent:
                    raise TimeoutError(f"Only {received}/{sent} startup records returned")
                waited = time.time() - start
                log(f"engine ready after {waited:.0f} s")
                return waited
        raise TimeoutError(f"engine produced no output within {timeout_s:.0f} s")
    finally:
        probe.close()
