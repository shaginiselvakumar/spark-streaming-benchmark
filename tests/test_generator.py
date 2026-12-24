import json
import pandas as pd
from bd31 import generator
from bd31.preprocess import clean_trips
from bd31.schema import EVENT_FIELDS
from tests.test_preprocess import _row


class ListSink:
    def __init__(self):
        self.items = []
        self.errors = 0

    def send(self, payload):
        self.items.append(payload)

    def flush(self):
        pass


def _bodies():
    clean, _ = clean_trips(pd.DataFrame([_row(), _row(trip_distance=5.0)]), "2024-01")
    return generator.build_bodies(clean)


def test_payload_is_valid_json_with_all_fields():
    sink = ListSink()
    generator.run(_bodies(), sink, rate=500, duration_s=0.4, first_seq=10)
    ev = json.loads(sink.items[0])
    assert list(ev) == EVENT_FIELDS
    assert ev["seq"] == 10


def test_sequence_numbers_are_unique_and_contiguous_even_when_events_repeat():
    sink = ListSink()
    stats = generator.run(_bodies(), sink, rate=1000, duration_s=0.5, first_seq=0)   # 500 events from 2 bodies
    seqs = [json.loads(p)["seq"] for p in sink.items]
    assert seqs == list(range(stats.sent)) and stats.sent == 500
    assert stats.last_seq == 499


def test_rate_is_kept_and_slow_sink_is_flagged():
    sink = generator.NullSink()
    st = generator.run(_bodies(), sink, rate=3000, duration_s=1.5)
    assert abs(st.achieved_rate - 3000) / 3000 < 0.1 and not st.generator_behind

    class SlowSink(generator.NullSink):
        def send(self, payload):
            import time
            time.sleep(0.001)          # at most ~1000 events/s
            super().send(payload)
    st2 = generator.run(_bodies(), SlowSink(), rate=5000, duration_s=1.0)
    assert st2.generator_behind


def test_readiness_marker_is_valid_json_and_outside_measured_range():
    from bd31.orchestrate import READY_BODY, READY_SEQ_START
    ev = json.loads(generator.make_payload(READY_BODY, READY_SEQ_START, 123))
    assert list(ev) == EVENT_FIELDS and ev["seq"] < 0
