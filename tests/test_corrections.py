import json
import pytest
from bd31.engines import partitions_for
from bd31.measure import analyze_records


def test_latency_only_measured_range():
    rows = [(t, json.dumps(dict(seq=i, event_ts_ms=0))) for i,t in
            [(-1000000000, 80000), (0, 40000), (1, 12), (2, 12), (3, 90000)]]
    m = analyze_records(rows, 1, 2)
    assert m["latency_p99_ms"] == m["latency_p50_ms"] == 12
    assert m["missing"] == m["duplicates"] == 0


def test_continuous_partition_guard():
    assert partitions_for("spark-continuous", 2) == 2
    assert partitions_for("flink", 2) == 2
    with pytest.raises(ValueError):
        partitions_for("spark-continuous", 2, 4)


def test_incomplete_ready_fails(monkeypatch):
    import confluent_kafka
    from bd31 import orchestrate, generator, backlog
    from unittest.mock import MagicMock
    monkeypatch.setattr(confluent_kafka, "Consumer", MagicMock())
    monkeypatch.setattr(generator, "KafkaSink", MagicMock())
    monkeypatch.setattr(backlog, "topic_end_offset_sum", lambda *a: 5)
    from types import SimpleNamespace
    ticks = iter(range(10))
    monkeypatch.setattr(orchestrate, "time", SimpleNamespace(time=lambda:next(ticks), sleep=lambda _:None))
    with pytest.raises(TimeoutError, match="5/10"):
        orchestrate.wait_ready("local", "in", "out", timeout_s=3)


def test_grid_does_not_use_overloaded_generator():
    from bd31.campaign import grid
    valid = dict(status="ok", generator_behind="False", sustainable="True", target_rate="2000")
    invalid = dict(valid, generator_behind="True", target_rate="16000")
    assert grid([valid, invalid]) == [250, 500, 1000, 2000, 4000]


def test_outage_excludes_inflight_output():
    from bd31.failure_test import outage_metrics
    assert outage_metrics([900, 1001, 3200], 1000, 3000)["restart_to_first_output_ms"] == 200
