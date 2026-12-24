"""Sequential laptop campaign. One directory per invocation, original evidence preserved."""
import csv
import datetime as dt
import json
from pathlib import Path
import subprocess
import sys

ENGINES = ["spark-continuous", "spark-microbatch", "flink", "kstreams"]
PILOT = [500, 1000, 2000, 4000, 8000, 16000]


def read(path):
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def grid(pilot):
    valid = [int(float(r["target_rate"])) for r in pilot if r["status"] == "ok"
             and r["generator_behind"] == "False" and r["sustainable"] == "True"]
    peak = max(valid, default=500)
    return sorted({250, 500, 1000, peak * 2, *[r for r in PILOT if r <= peak]})


def main():
    folder = Path("results/campaigns") / dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    folder.mkdir(parents=True)
    print(folder, flush=True)

    def run(module, *args):
        cmd = [sys.executable, "-u", "-m", "bd31." + module, *map(str,args)]
        with (folder / "commands.jsonl").open("a") as f:
            print(json.dumps(cmd[1:]), file=f)
        subprocess.run(cmd, check=True)

    for engine in ENGINES:
        run("sweep", "--smoke", "--engines", engine, "--cores", 2, "--results", folder/"smoke.csv")
    for engine in ENGINES:
        run("sweep", "--engines", engine, "--cores", 1, "--rates", ",".join(map(str,PILOT)),
            "--step-duration", 30, "--warmup", 10, "--results", folder/"pilot.csv")
    rates = grid(read(folder/"pilot.csv"))
    print("Pilot-selected rates", rates, flush=True)
    for engine in ENGINES:
        run("failure_test", "--engine", engine, "--results", folder/"failures.csv")
    for ms in [500, 1000, 2000]:
        run("sweep", "--smoke", "--engines", "spark-microbatch", "--cores", 2, "--seconds", 60,
            "--trigger", f"{ms} milliseconds", "--repeats", 3, "--results", folder/f"trigger_{ms}.csv")
    run("sweep", "--engines", ",".join(ENGINES), "--cores", "1,2,4", "--repeats", 3,
        "--rates", ",".join(map(str,rates)), "--results", folder/"runs.csv")
    run("analysis", "--results", folder/"runs.csv", "--failures", folder/"failures.csv",
        "--out-dir", folder/"tables", "--fig-dir", folder/"figures")
    print("Finished. Review failed rows and censored rates before reporting.", flush=True)


if __name__ == "__main__":
    main()
