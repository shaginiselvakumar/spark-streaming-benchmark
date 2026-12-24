import io
import json
import pandas as pd
from bd31.measure import analyze_records
from bd31 import analysis


def _rec(seq, ts, append):
    return (append, json.dumps({"seq": seq, "event_ts_ms": ts}).encode())


def test_loss_duplicates_and_latency():
    recs = [_rec(0, 1000, 1010), _rec(1, 1000, 1020), _rec(1, 1000, 1030), _rec(3, 1000, 1100), (5, b"not json")]
    m = analyze_records(recs, first_seq=0, last_seq=3)
    assert m["expected"] == 4 and m["received_unique"] == 3 and m["missing"] == 1
    assert m["duplicates"] == 1 and m["unparseable"] == 1
    assert m["latency_p50_ms"] == 25.0 and m["latency_max_ms"] == 100.0


def test_seq_outside_range_is_not_counted_as_received():
    m = analyze_records([_rec(99, 0, 1)], first_seq=0, last_seq=3)
    assert m["received_unique"] == 0 and m["missing"] == 4


CSV = """experiment_id,started_utc,engine,mode,instances,target_rate,achieved_rate,step_duration_s,sustainable,backlog_slope_eps,final_backlog,generator_behind,sent,missing,duplicates,latency_p50_ms,latency_p99_ms,status,notes
a,t,spark,micro-batch,1,500,500,60,True,0,10,False,30000,0,0,100,300,ok,
b,t,spark,micro-batch,1,1000,1000,60,False,400,9000,False,60000,0,0,100,300,ok,
c,t,spark,micro-batch,2,1000,1000,60,True,0,10,False,60000,0,0,100,300,ok,
d,t,spark,micro-batch,2,2000,1500,60,True,0,10,True,90000,0,0,100,300,ok,
e,t,spark,micro-batch,2,2000,2000,60,True,0,10,False,120000,0,0,100,300,failed,boom
"""


def test_capacity_and_demand_tables_use_only_valid_rows():
    df = analysis.load(io.StringIO(CSV))
    cap = analysis.capacity_table(df)
    got = cap[["engine", "mode", "instances", "max_sustainable_rate", "n_repeats"]].to_dict("records")
    assert got == [
        {"engine": "spark", "mode": "micro-batch", "instances": 1, "max_sustainable_rate": 500.0, "n_repeats": 1},
        {"engine": "spark", "mode": "micro-batch", "instances": 2, "max_sustainable_rate": 1000.0, "n_repeats": 1}]
    dem = analysis.demand_table(df)
    assert dem[dem.target_rate == 1000].min_instances.iloc[0] == 2
    s = analysis.summary(df)
    assert s["failed"] == 1 and s["generator_behind"] == 1


def test_preprocess_cli_end_to_end_on_synthetic_file(tmp_path):
    import subprocess, sys
    from pathlib import Path
    from bd31.make_synthetic import make
    raw, out = tmp_path / "raw.parquet", tmp_path / "clean.parquet"
    make(2000).to_parquet(raw)
    root = Path(__file__).resolve().parents[1]
    res = subprocess.run([sys.executable, "-m", "bd31.preprocess", "--input", str(raw), "--month", "2024-01",
                          "--output", str(out)], capture_output=True, text=True, cwd=root,
                         env={**__import__("os").environ, "PYTHONPATH": str(root / "src")})
    assert res.returncode == 0, res.stderr
    clean = pd.read_parquet(out)
    rep = json.loads(out.with_suffix(".report.json").read_text())
    assert rep["rows_in"] == 2000 and rep["rows_out"] == len(clean) and 0 < len(clean) < 2000
    assert clean["seq"].is_unique if "seq" in clean else True


def test_capacity_aggregates_repetitions_and_demand_needs_half_of_them():
    header = CSV.splitlines()[0].replace("instances,", "instances,repeat,")
    def row(rep, inst, rate, ok):
        return f"x,t,spark,micro-batch,{inst},{rep},{rate},{rate},60,{ok},0,0,False,1,0,0,1,1,ok,"
    body = "\n".join([row(1, 2, 1000, True), row(1, 2, 2000, False), row(2, 2, 1000, True), row(2, 2, 2000, True),
                      row(3, 2, 1000, True), row(3, 2, 2000, False), row(1, 4, 2000, True), row(2, 4, 2000, True)])
    df = analysis.load(io.StringIO(header + "\n" + body + "\n"))
    cap = analysis.capacity_table(df).set_index("instances")
    assert cap.loc[2, "max_sustainable_rate"] == 1000 and cap.loc[2, "min_rate"] == 1000 and cap.loc[2, "max_rate"] == 2000
    assert cap.loc[2, "n_repeats"] == 3 and cap.loc[4, "max_sustainable_rate"] == 2000
    dem = analysis.demand_table(df)
    assert dem[dem.target_rate == 2000].min_instances.iloc[0] == 4     # 2 cores: only 1 of 3 repeats sustained 2000
    assert dem[dem.target_rate == 1000].min_instances.iloc[0] == 2
