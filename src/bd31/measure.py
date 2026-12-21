"""Read the output topic and compute what the engine actually delivered.

Latency  = broker append time of the output record - event_ts_ms set by the generator.
           This needs the output topic to be created with message.timestamp.type=LogAppendTime
           (scripts/10_start_kafka.ps1 does this). Generator, broker and consumer run on the same
           laptop, so one clock is used for all three.
Loss / duplicates are found from the running number `seq` of the events.
"""
import json
import time

import numpy as np


def analyze_records(records, first_seq: int, last_seq: int) -> dict:
    """records: iterable of (append_ts_ms, value_bytes). The expected seq range is first_seq..last_seq."""
    seen = {}
    latencies = []
    bad = 0
    for append_ts, value in records:
        try:
            ev = json.loads(value)
            seq = int(ev["seq"])
            ts = int(ev["event_ts_ms"])
        except (ValueError, KeyError, TypeError):
            bad += 1
            continue
        seen[seq] = seen.get(seq, 0) + 1
        latencies.append(append_ts - ts)
    expected = last_seq - first_seq + 1
    in_range = [s for s in seen if first_seq <= s <= last_seq]
    duplicates = sum(c - 1 for s, c in seen.items() if c > 1 and first_seq <= s <= last_seq)
    lat = np.array(latencies, dtype=float) if latencies else np.array([np.nan])
    return {
        "expected": expected, "received_unique": len(in_range),
        "missing": expected - len(in_range), "duplicates": int(duplicates), "unparseable": bad,
        "latency_p50_ms": float(np.nanpercentile(lat, 50)), "latency_p95_ms": float(np.nanpercentile(lat, 95)),
        "latency_p99_ms": float(np.nanpercentile(lat, 99)), "latency_max_ms": float(np.nanmax(lat)),
    }


def read_topic(bootstrap: str, topic: str, expected: int, timeout_s: float = 60.0):
    """Read a whole topic from the beginning until `expected` records or no new data for 10 s."""
    from confluent_kafka import Consumer, KafkaError
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"bd31-measure-{int(time.time())}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    out, last_new, deadline = [], time.time(), time.time() + timeout_s
    try:
        while time.time() < deadline and time.time() - last_new < 10:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    raise RuntimeError(msg.error())
                continue
            out.append((msg.timestamp()[1], msg.value()))
            last_new = time.time()
            if len(out) >= expected * 2:      # duplicates can make the topic longer than expected
                break
    finally:
        c.close()
    return out


def main():
    import argparse
    p = argparse.ArgumentParser(description="Check an output topic against the generator's seq range")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--topic", default="trips-out")
    p.add_argument("--first-seq", type=int, default=0)
    p.add_argument("--last-seq", type=int, required=True)
    args = p.parse_args()
    recs = read_topic(args.bootstrap, args.topic, args.last_seq - args.first_seq + 1)
    print(json.dumps(analyze_records(recs, args.first_seq, args.last_seq), indent=2))


if __name__ == "__main__":
    main()
