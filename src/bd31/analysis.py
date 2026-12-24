"""Turn results/raw/runs.csv into the tables and figures used in the report.

  capacity table  : for each (engine, mode, instances) the highest sustainable target rate
  demand table    : for each (engine, mode, rate) the smallest number of instances that sustained it
Only rows with status == 'ok' and a generator that kept up are used. Failed rows are counted
and reported, never dropped silently.
"""
import argparse
from pathlib import Path

import pandas as pd


def load(path) -> pd.DataFrame:
    df = pd.read_csv(path)
    df["sustainable"] = df["sustainable"].astype(str).str.lower().isin(["true", "1"])
    df["generator_behind"] = df["generator_behind"].astype(str).str.lower().isin(["true", "1"])
    return df


def valid_rows(df: pd.DataFrame) -> pd.DataFrame:
    return df[(df["status"] == "ok") & (~df["generator_behind"])]


def capacity_table(df: pd.DataFrame) -> pd.DataFrame:
    """Highest sustainable rate per repetition, then median / min / max over the repetitions."""
    ok = valid_rows(df)
    ok = ok[ok["sustainable"]].copy()
    if "repeat" not in ok:
        ok["repeat"] = 1
    per_rep = (ok.groupby(["engine", "mode", "instances", "repeat"])["target_rate"].max().rename("cap").reset_index())
    t = (per_rep.groupby(["engine", "mode", "instances"])["cap"]
         .agg(max_sustainable_rate="median", min_rate="min", max_rate="max", n_repeats="count").reset_index())
    return t.sort_values(["engine", "mode", "instances"]).reset_index(drop=True)


def demand_table(df: pd.DataFrame) -> pd.DataFrame:
    """For each rate: the smallest number of instances at which at least half of the valid repetitions were sustainable."""
    ok = valid_rows(df)
    g = (ok.groupby(["engine", "mode", "instances", "target_rate"])["sustainable"].mean().rename("share").reset_index())
    g = g[g["share"] >= 0.5]
    t = (g.groupby(["engine", "mode", "target_rate"])["instances"].min().rename("min_instances").reset_index())
    return t.sort_values(["engine", "mode", "target_rate"]).reset_index(drop=True)


def failure_table(path) -> pd.DataFrame:
    """One row per engine and core count: worst missing / repeated counts and median outage over the failure tests."""
    f = pd.read_csv(path)
    f = f[f["status"].isin(["ok", "no_recovery"])]
    return (f.groupby(["engine", "mode", "instances"])
             .agg(tests=("status", "count"), max_missing=("missing", "max"), max_duplicates=("duplicates", "max"),
                  median_outage_ms=("outage_ms", "median"), not_recovered=("status", lambda s: int((s == "no_recovery").sum())))
             .reset_index())


def summary(df: pd.DataFrame) -> dict:
    return {"rows": len(df), "ok": int((df["status"] == "ok").sum()), "failed": int((df["status"] != "ok").sum()),
            "generator_behind": int(df["generator_behind"].sum()),
            "rows_with_loss": int((pd.to_numeric(df["missing"], errors="coerce").fillna(0) > 0).sum()),
            "rows_with_duplicates": int((pd.to_numeric(df["duplicates"], errors="coerce").fillna(0) > 0).sum())}


def plot_capacity(cap: pd.DataFrame, out_png: Path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(6, 4))
    for (engine, mode), g in cap.groupby(["engine", "mode"]):
        ax.errorbar(g["instances"], g["max_sustainable_rate"], marker="o", capsize=3, label=f"{engine} ({mode})",
                    yerr=[g["max_sustainable_rate"] - g["min_rate"], g["max_rate"] - g["max_sustainable_rate"]])
    ax.set_xlabel("instances (cores)")
    ax.set_ylabel("max sustainable load (events/s)")
    ax.set_title("Load capacity against instances")
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    out_png.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_png, dpi=160)
    plt.close(fig)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", default="results/raw/runs.csv")
    p.add_argument("--out-dir", default="results/processed")
    p.add_argument("--fig-dir", default="results/figures")
    p.add_argument("--failures", default="results/raw/failures.csv")
    args = p.parse_args()
    df = load(args.results)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    cap, dem = capacity_table(df), demand_table(df)
    cap.to_csv(out / "capacity.csv", index=False)
    dem.to_csv(out / "demand.csv", index=False)
    print(summary(df))
    print(cap.to_string(index=False))
    if len(cap):
        plot_capacity(cap, Path(args.fig_dir) / "capacity_vs_instances.png")
    if Path(args.failures).exists():
        ft = failure_table(args.failures)
        ft.to_csv(out / "failures_summary.csv", index=False)
        print(ft.to_string(index=False))


if __name__ == "__main__":
    main()
