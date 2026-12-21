"""Workload generator: replays cleaned taxi trips into a Kafka topic at a fixed event rate.

Every event gets a running number `seq` and a creation time `event_ts_ms`. The rest of the JSON is
built once per event ahead of time, so the sending loop only has to format two numbers.

The generator reports how close it came to the requested rate. If it falls behind, the run is
flagged (`generator_behind`), because a slow generator would make the engine look faster than
it is.

Usage:
    python -m bd31.generator --input data/processed/trips_clean.parquet --rate 2000 --duration 60 \
        --bootstrap localhost:9094 --topic trips-in
"""
import argparse
import json
import time
from dataclasses import dataclass, asdict

import pandas as pd

from bd31.schema import EVENT_FIELDS

TICK_S = 0.01  # pacing granularity: events are sent in bursts every 10 ms


class NullSink:
    """Counts events and drops them. Used for tests and for checking generator speed."""
    def __init__(self):
        self.count = 0
        self.errors = 0

    def send(self, payload: bytes):
        self.count += 1

    def flush(self):
        pass


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str):
        from confluent_kafka import Producer
        self.topic = topic
        self.errors = 0
        self.count = 0
        self._p = Producer({
            "bootstrap.servers": bootstrap,
            "linger.ms": 5,
            "batch.num.messages": 10000,
            "compression.type": "none",
            "acks": "1",
            "queue.buffering.max.messages": 500000,
        })

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.errors += 1

    def send(self, payload: bytes):
        while True:
            try:
                self._p.produce(self.topic, payload, on_delivery=self._on_delivery)
                break
            except BufferError:           # local queue full: let the client drain it
                self._p.poll(0.01)
        self.count += 1
        if self.count % 1000 == 0:
            self._p.poll(0)

    def flush(self):
        self._p.flush(30)


@dataclass
class RunStats:
    target_rate: float
    duration_s: float
    sent: int
    achieved_rate: float
    max_behind_s: float
    generator_behind: bool
    delivery_errors: int
    first_seq: int
    last_seq: int


def build_bodies(df: pd.DataFrame) -> list[bytes]:
    """Pre-serialise every event without the two generator fields (they are added at send time)."""
    fields = [f for f in EVENT_FIELDS if f not in ("event_ts_ms", "seq")]
    bodies = []
    for row in df[fields].to_dict("records"):
        text = json.dumps(row, separators=(",", ":"))   # '{"pickup_ts":...}'
        bodies.append(text[1:].encode())                # drop the opening brace
    return bodies


def make_payload(body: bytes, seq: int, ts_ms: int) -> bytes:
    return b'{"event_ts_ms":%d,"seq":%d,' % (ts_ms, seq) + body


def run(bodies: list[bytes], sink, rate: float, duration_s: float, first_seq: int = 0) -> RunStats:
    """Send events at `rate` per second for `duration_s` seconds (events repeat if the file is short)."""
    if not bodies:
        raise ValueError("no events to send")
    total = int(rate * duration_s)
    n_bodies = len(bodies)
    start = time.perf_counter()
    sent = 0
    max_behind = 0.0
    while sent < total:
        elapsed = time.perf_counter() - start
        due = min(total, int(elapsed * rate) + 1)      # number of events that should exist by now
        behind = elapsed - sent / rate                  # > 0 means the generator is late
        max_behind = max(max_behind, behind)
        if due <= sent:
            time.sleep(TICK_S / 4)
            continue
        now_ms = int(time.time() * 1000)
        while sent < due:
            sink.send(make_payload(bodies[sent % n_bodies], first_seq + sent, now_ms))
            sent += 1
    sink.flush()
    elapsed = time.perf_counter() - start
    return RunStats(
        target_rate=rate, duration_s=round(elapsed, 3), sent=sent,
        achieved_rate=round(sent / elapsed, 1), max_behind_s=round(max_behind, 3),
        generator_behind=bool(max_behind > 0.5 or sent / elapsed < 0.95 * rate),
        delivery_errors=getattr(sink, "errors", 0), first_seq=first_seq, last_seq=first_seq + sent - 1,
    )


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", default="data/processed/trips_clean.parquet")
    p.add_argument("--rate", type=float, required=True, help="events per second")
    p.add_argument("--duration", type=float, default=60, help="seconds")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--topic", default="trips-in")
    p.add_argument("--first-seq", type=int, default=0)
    p.add_argument("--null-sink", action="store_true", help="do not use Kafka (speed check only)")
    p.add_argument("--stats-out", help="write run statistics as JSON to this file")
    args = p.parse_args()

    df = pd.read_parquet(args.input)
    bodies = build_bodies(df)
    sink = NullSink() if args.null_sink else KafkaSink(args.bootstrap, args.topic)
    stats = run(bodies, sink, args.rate, args.duration, args.first_seq)
    print(json.dumps(asdict(stats), indent=2))
    if args.stats_out:
        with open(args.stats_out, "w") as f:
            json.dump(asdict(stats), f, indent=2)


if __name__ == "__main__":
    main()
