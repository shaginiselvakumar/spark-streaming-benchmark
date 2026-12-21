from bd31.backlog import Sample, is_sustainable, slope
from bd31.runner import find_capacity


def _samples(growth_per_s, n=40, base=0):
    return [Sample(t=i, produced=1000 * i, consumed=1000 * i - base - int(growth_per_s * i)) for i in range(n)]


def test_slope():
    assert abs(slope([(0, 0), (1, 2), (2, 4)]) - 2.0) < 1e-9
    assert slope([(1, 5)]) == 0.0 and slope([(1, 5), (1, 9)]) == 0.0


def test_flat_backlog_is_sustainable():
    ok, det = is_sustainable(_samples(0, base=300), target_rate=1000)
    assert ok, det


def test_growing_backlog_is_not_sustainable():
    ok, det = is_sustainable(_samples(400), target_rate=1000)      # grows 400 events/s = 40 % of the rate
    assert not ok and det["backlog_slope_eps"] > 300


def test_large_flat_backlog_is_not_sustainable():
    ok, _ = is_sustainable(_samples(0, base=10_000), target_rate=1000)   # 10 s of data waiting
    assert not ok


def test_too_few_samples_is_not_sustainable():
    ok, det = is_sustainable(_samples(0, n=5), target_rate=1000, warmup_s=10)
    assert not ok and det["reason"] == "too_few_samples"


def test_find_capacity_stops_at_first_failure_and_ignores_failed_experiments():
    limit = 2500
    calls = []

    def step(rate):
        calls.append(rate)
        if rate == 1000:
            return {"status": "failed", "sustainable": False}          # experiment error, not a capacity result
        return {"status": "ok", "sustainable": rate <= limit, "generator_behind": False}

    cap, rows = find_capacity(step, [4000, 500, 1000, 2000, 8000])
    assert cap == 2000 and calls == [500, 1000, 2000, 4000]            # stops after 4000 failed; 8000 never run
    assert len(rows) == 4


def test_find_capacity_none_when_lowest_fails():
    cap, _ = find_capacity(lambda r: {"status": "ok", "sustainable": False}, [100, 200])
    assert cap is None


def test_generator_that_fell_behind_never_counts_as_capacity():
    cap, _ = find_capacity(lambda r: {"status": "ok", "sustainable": True, "generator_behind": True}, [100, 200])
    assert cap is None
