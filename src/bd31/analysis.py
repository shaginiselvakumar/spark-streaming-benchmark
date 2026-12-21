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
    ok = valid_rows(df)
    ok = ok[ok["sustainable"]]
    t = (ok.groupby(["engine", "mode", "instances"])["target_rate"].max()
           .rename("max_sustainable_rate").reset_index())
    return t.sort_values(["engine", "mode", "instances"]).reset_index(drop=True)


def demand_table(df: pd.DataFrame) -> pd.DataFrame:
    ok = valid_rows(df)
    ok = ok[ok["sustainable"]]
    t = (ok.groupby(["engine", "mode", "target_rate"])["instances"].min()
           .rename("min_instances").reset_index())
    return t.sort_values(["engine", "mode", "target_rate"]).reset_index(drop=True)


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
        ax.plot(g["instances"], g["max_sustainable_rate"], marker="o", label=f"{engine} ({mode})")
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


if __name__ == "__main__":
    main()
