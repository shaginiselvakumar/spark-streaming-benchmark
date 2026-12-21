"""Backlog monitoring and the 'sustainable run' test.

Engine-neutral definition used for every engine:
    backlog(t) = events written to the input topic - events seen in the output topic
The query is a 1-to-1 transform, so a healthy engine keeps the backlog small and flat. A run is
sustainable if the backlog does not keep growing after a warm-up period. This follows the idea
behind Theodolite's lag-trend check, but is computed from topic end-offsets so Spark, Flink and
Kafka Streams can all be judged the same way (Spark does not commit consumer-group offsets).
"""
from dataclasses import dataclass


@dataclass
class Sample:
    t: float          # seconds since the start of the step
    produced: int     # total events in the input topic
    consumed: int     # total events in the output topic

    @property
    def backlog(self) -> int:
        return self.produced - self.consumed


def topic_end_offset_sum(consumer, topic: str) -> int:
    """Sum of the high watermarks of all partitions (= number of records, topics are never truncated here)."""
    from confluent_kafka import TopicPartition
    md = consumer.list_topics(topic, timeout=10)
    total = 0
    for pid in md.topics[topic].partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, pid), timeout=10)
        total += high - low
    return total


def slope(points: list[tuple[float, float]]) -> float:
    """Least-squares slope of y against x. Returns 0.0 for fewer than two distinct x values."""
    n = len(points)
    if n < 2:
        return 0.0
    mx = sum(x for x, _ in points) / n
    my = sum(y for _, y in points) / n
    den = sum((x - mx) ** 2 for x, _ in points)
    if den == 0:
        return 0.0
    return sum((x - mx) * (y - my) for x, y in points) / den


def is_sustainable(samples: list[Sample], target_rate: float, warmup_s: float = 10.0,
                   max_slope_fraction: float = 0.02, max_final_backlog_s: float = 3.0):
    """Return (sustainable, details).

    sustainable if, after the warm-up,
      * the backlog grows by less than `max_slope_fraction` x target_rate events per second, and
      * the final backlog is below `max_final_backlog_s` seconds worth of events.
    """
    used = [s for s in samples if s.t >= warmup_s]
    if len(used) < 3:
        return False, {"reason": "too_few_samples", "n_used": len(used)}
    sl = slope([(s.t, s.backlog) for s in used])
    final = used[-1].backlog
    ok_slope = sl <= max_slope_fraction * target_rate
    ok_final = final <= max_final_backlog_s * target_rate
    return (ok_slope and ok_final), {
        "backlog_slope_eps": round(sl, 2), "final_backlog": int(final),
        "slope_limit_eps": round(max_slope_fraction * target_rate, 2),
        "final_limit": int(max_final_backlog_s * target_rate), "n_used": len(used),
    }
