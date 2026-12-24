import json
import time

import pytest

from bd31 import engines
from bd31.failure_test import outage_metrics, run_failure_test
from bd31.resources import Sampler, parse_size_mb, parse_stats_line, summarize


# ---------- engines ----------
def test_engine_commands_carry_cores_and_run_id():
    sp = engines.get("spark-continuous").start_cmd(4, "run1", duration_s=30)
    assert sp[:5] == ["docker", "compose", "exec", "-T", "spark"]
    assert sp[sp.index("--mode") + 1] == "continuous" and sp[sp.index("--cores") + 1] == "4"
    assert sp[sp.index("--checkpoint") + 1] == "/ckpt/run1" and ("--packages" in sp or "--jars" in sp)
    fl = engines.get("flink").start_cmd(2, "run2")
    assert "bd31.FlinkTripJob" in fl and fl[fl.index("--parallelism") + 1] == "2" and "bd31-flink-run2" in fl
    ks = engines.get("kstreams").start_cmd(3, "run3")
    assert "bd31.KafkaStreamsTripJob" in ks and ks[ks.index("--threads") + 1] == "3"


def test_each_engine_has_its_own_service_and_kill_is_sigkill():
    assert engines.get("spark-microbatch").service == "spark" and engines.get("flink").service == "java"
    assert engines.get("flink").kill_cmd() == ["docker", "compose", "kill", "-s", "SIGKILL", "java"]
    with pytest.raises(SystemExit):
        engines.get("storm")


# ---------- resources ----------
def test_size_parsing():
    assert parse_size_mb("512MiB") == pytest.approx(536.870912)
    assert parse_size_mb("1.5GiB") == pytest.approx(1610.612736)
    assert parse_size_mb("900kB") == pytest.approx(0.9)
    assert parse_size_mb("12B") == pytest.approx(0.000012)
    with pytest.raises(ValueError):
        parse_size_mb("12 parsecs")


def test_stats_line_and_summary():
    line = json.dumps({"Name": "bd31-spark", "CPUPerc": "187.50%", "MemUsage": "1.2GiB / 4GiB"})
    s = parse_stats_line(line)
    assert s["name"] == "bd31-spark" and s["cpu_pct"] == 187.5 and s["mem_mb"] == pytest.approx(1288.49, abs=0.5)
    samples = [{"cpu_pct": 0.0, "mem_mb": 1}, {"cpu_pct": 100.0, "mem_mb": 1000}, {"cpu_pct": 200.0, "mem_mb": 2000}]
    r = summarize(samples)                    # first sample skipped
    assert r == {"cpu_mean_pct": 150.0, "cpu_max_pct": 200.0, "mem_mean_mb": 1500.0, "mem_max_mb": 2000.0}
    assert summarize([])["cpu_mean_pct"] == ""


def test_sampler_survives_bad_readings():
    good = json.dumps({"Name": "c", "CPUPerc": "10%", "MemUsage": "10MiB / 1GiB"})
    calls = {"n": 0}

    def read(_):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("docker hiccup")
        return good

    s = Sampler("c", interval_s=0.02, read=read).start()
    time.sleep(0.3)
    out = s.stop()
    assert s.errors >= 1 and out["cpu_mean_pct"] == 10.0


# ---------- failure test ----------
def test_outage_metrics():
    ts = [1000, 1100, 1200, 5200, 5300]        # output stops between 1200 and 5200
    m = outage_metrics(ts, t_kill_ms=1250, t_restart_ms=3000)
    assert m == {"outage_ms": 4000, "restart_to_first_output_ms": 2200}
    assert outage_metrics([1000, 1100], 1250, 3000)["outage_ms"] is None      # never recovered
    assert outage_metrics([5000], 1250, 3000)["outage_ms"] is None            # no output before the crash


class FakeStats:
    first_seq, last_seq, sent = 0, 99, 100


def test_failure_orchestration_order_and_counts():
    events = []
    now = [0.0]

    def clock():
        return now[0]

    def sleep(s):
        now[0] += s

    def generate(rate, dur):
        events.append("generate")
        return FakeStats()

    def collect(stats):
        events.append("collect")
        recs = [(int(t * 1000), json.dumps({"seq": i, "event_ts_ms": 0}).encode())
                for i, t in zip(range(100), [i * 0.1 for i in range(100)])]
        recs.append((int(0.5 * 1000) + 10, json.dumps({"seq": 3, "event_ts_ms": 0}).encode()))   # one repeat
        del recs[50]                                                                              # one lost
        return recs

    m = run_failure_test(rate=10, duration_s=10, kill_at_s=5, down_s=2, generate=generate,
                         kill=lambda: events.append("kill"), restart=lambda: events.append("restart"),
                         collect=collect, drain_s=1, clock=clock, sleep=sleep)
    assert events.index("kill") < events.index("restart") < events.index("collect")
    assert m["missing"] == 1 and m["duplicates"] == 1 and m["sent"] == 100
    assert m["recovered"] is True


def test_generator_error_is_raised_not_swallowed():
    def boom(rate, dur):
        raise RuntimeError("kafka down")
    with pytest.raises(RuntimeError, match="kafka down"):
        run_failure_test(rate=1, duration_s=1, kill_at_s=0, down_s=0, generate=boom, kill=lambda: None,
                         restart=lambda: None, collect=lambda s: [], drain_s=0, sleep=lambda s: None)
