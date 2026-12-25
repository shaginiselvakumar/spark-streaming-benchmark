"""Reproduce the audited BD-31 tables with Python 3.11, standard library only."""
import csv, json, itertools
from statistics import median
from pathlib import Path
from collections import Counter
import sys

root = Path(sys.argv[1])
out = Path(sys.argv[2])
out.mkdir(exist_ok=True, parents=True)
def read(file):
    with (root/file).open(encoding="utf-8-sig",newline="") as f:
        return list(csv.DictReader(f))
def save(name, rows):
    with (out/(name+".csv")).open("w",newline="",encoding="utf8") as f:
        writer=csv.DictWriter(f, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
def label(r):
    return {"micro-batch":"Spark micro-batch","continuous":"Spark continuous"}.get(r["mode"], {"flink":"Flink","kstreams":"Kafka Streams"}.get(r["engine"]))
def key(r):
    return (label(r), int(r["instances"]), int(r["repeat"]), int(float(r["target_rate"])))
def med(rows,k):
    a=[float(r[k]) for r in rows if r.get(k)]
    return round(median(a),3) if a else None
def ok(r):
    return r["status"]=="ok" and r["generator_behind"]=="False" and r["sustainable"]=="True"

# From the persisted command, not hard-coded achieved throughput.
commands=[json.loads(line) for line in (root/"commands.jsonl").read_text().splitlines()]
cmd=next(c for c in commands if c[-1].endswith("runs.csv"))
rates=list(map(int,cmd[cmd.index("--rates")+1].split(",")))
workers=list(map(int,cmd[cmd.index("--cores")+1].split(",")))
repeats=range(1,1+int(cmd[cmd.index("--repeats")+1]))
engines=["Spark micro-batch","Spark continuous","Flink","Kafka Streams"]
rows=read("runs.csv")
by={key(r):r for r in rows}
assert len(by)==len(rows)==len({r["experiment_id"] for r in rows})
audit=[]
for k in itertools.product(engines, workers, repeats, rates):
    r=by.get(k)
    if not r: reason="not run"
    elif r["experiment_id"]=="6c5ea1eb": reason="metadata timeout"
    elif r["experiment_id"]=="abfaaca1": reason="post-timeout overlap"
    elif r["status"]!="ok": reason="execution failure"
    elif r["generator_behind"]!="False": reason="generator behind"
    elif ok(r):
        m=json.loads(r["notes"])
        assert int(r["sent"])>0 and int(r["duplicates"])==int(r["missing"])==m["unparseable"]==0
        assert m["partitions"]==k[1] and m["n_used"]>=3
        assert float(r["backlog_slope_eps"])<=m["slope_limit_eps"] and int(r["final_backlog"])<=m["final_limit"]
        reason="pass"
    else: reason="unsustainable"
    audit.append(dict(engine=k[0],workers=k[1],repeat=k[2],target=k[3],experiment_id=r["experiment_id"] if r else "",finding=reason))
assert len([a for a in audit if a["experiment_id"]])==len(rows)
save("coverage",audit)
cap=[]; perf=[]; demand=[]
for e in engines:
    for w in workers:
        group=[r for r in rows if key(r)[:2]==(e,w) and r["experiment_id"]!="abfaaca1" and r["status"]=="ok" and r["generator_behind"]=="False"]
        best=[max([key(r)[3] for r in group if ok(r) and key(r)[2]==j],default=None) for j in repeats]
        vals=[x for x in best if x is not None]
        cap.append(dict(engine=e,workers=w,**{f"repeat_{i+1}":x for i,x in enumerate(best)},median_best=median(vals) if vals else None,at_grid_top=best.count(max(rates)),usable_repeats=len(vals)))
        for rate in rates:
            sub=[r for r in group if key(r)[3]==rate]
            good=[r for r in sub if ok(r)]
            perf.append(dict(engine=e,workers=w,target=rate,valid=len(sub),passes=len(good),**{k:med(good,k) for k in ["achieved_rate","latency_p50_ms","latency_p99_ms","cpu_mean_pct","mem_mean_mb","final_backlog"]}))
    for rate in rates:
        eligible=[r["workers"] for r in perf if r["engine"]==e and r["target"]==rate and r["passes"]>len(repeats)/2]
        demand.append(dict(engine=e,target=rate,minimum_tested_workers=min(eligible,default=None)))
save("capacity",cap);save("performance",perf);save("demand",demand)
trig=[]
for ms in [500,1000,2000]:
    sub=read(f"trigger_{ms}.csv")
    assert len(sub)==3 and all(ok(r) and int(r["missing"])==int(r["duplicates"])==0 for r in sub)
    trig.append(dict(trigger_ms=ms,**{k:med(sub,k) for k in ["latency_p50_ms","latency_p99_ms","cpu_mean_pct","mem_mean_mb"]},min_p99=min(float(r["latency_p99_ms"]) for r in sub),max_p99=max(float(r["latency_p99_ms"]) for r in sub)))
save("trigger_summary",trig)
crashes=[]
for r in read("failures.csv"):
    assert int(r["received_unique"])+int(r["missing"])==int(r["sent"])
    crashes.append(dict(engine=label(r),sent=r["sent"],missing=r["missing"],duplicates=r["duplicates"],duplicate_pct=round(100*int(r["duplicates"])/int(r["sent"]),4),gap_s=int(r["outage_ms"])/1000,restart_s=int(r["restart_to_first_output_ms"])/1000))
save("recovery",crashes)
print(Counter(a["finding"] for a in audit))
print("Total events in passing sweep steps",sum(int(r["sent"]) for r in rows if ok(r)))
print("Highest target actual range",min(float(r["achieved_rate"]) for r in rows if ok(r) and key(r)[3]==max(rates)),max(float(r["achieved_rate"]) for r in rows if ok(r) and key(r)[3]==max(rates)))
