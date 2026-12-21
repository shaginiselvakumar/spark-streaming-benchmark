"""Clean one NYC TLC yellow-taxi parquet file and write the event table used by the generator.

Cleaning rules are applied in a fixed order and the number of rows removed by each rule is
written to a JSON report, so the preprocessing step can be described and reproduced exactly.

Usage:
    python -m bd31.preprocess --input data/raw/yellow_tripdata_2024-01.parquet --month 2024-01 \
        --max-rows 500000 --output data/processed/trips_clean.parquet
"""
import argparse
import json
from pathlib import Path

import pandas as pd

from bd31.schema import SOURCE_TO_EVENT

MAX_DURATION_S = 6 * 3600     # trips longer than 6 hours are treated as meter errors
MAX_DISTANCE_MILES = 100.0
MAX_FARE = 500.0


def clean_trips(df: pd.DataFrame, month: str | None = None):
    """Return (clean_df, report). `month` is 'YYYY-MM'; rows picked up outside it are dropped."""
    missing = [c for c in SOURCE_TO_EVENT if c not in df.columns]
    if missing:
        raise ValueError(f"input file lacks expected columns: {missing}")

    report = {"rows_in": int(len(df)), "removed": {}}
    df = df[list(SOURCE_TO_EVENT)].copy()

    def drop(name, keep_mask):
        nonlocal df
        removed = int((~keep_mask).sum())
        report["removed"][name] = removed
        df = df[keep_mask]

    # passenger_count is often missing and is not used by the pipeline: 0 means "unknown".
    df["passenger_count"] = df["passenger_count"].fillna(0)

    required = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
                "trip_distance", "fare_amount", "tip_amount", "total_amount", "payment_type"]
    drop("r1_missing_required_value", df[required].notna().all(axis=1))

    pick = pd.to_datetime(df["tpep_pickup_datetime"])
    drop_ = pd.to_datetime(df["tpep_dropoff_datetime"])
    if month is not None:
        drop("r2_pickup_outside_month", pick.dt.strftime("%Y-%m") == month)
        pick, drop_ = pick.loc[df.index], drop_.loc[df.index]
    else:
        report["removed"]["r2_pickup_outside_month"] = 0

    duration = (drop_ - pick).dt.total_seconds()
    drop("r3_dropoff_not_after_pickup", duration > 0)
    duration = duration.loc[df.index]
    drop("r4_duration_over_6h", duration <= MAX_DURATION_S)
    drop("r5_distance_out_of_range", (df["trip_distance"] > 0) & (df["trip_distance"] <= MAX_DISTANCE_MILES))
    drop("r6_fare_out_of_range", (df["fare_amount"] > 0) & (df["fare_amount"] <= MAX_FARE))
    drop("r7_nonpositive_total_or_negative_tip", (df["total_amount"] > 0) & (df["tip_amount"] >= 0))

    df = df.sort_values("tpep_pickup_datetime", kind="stable").reset_index(drop=True)
    df = df.rename(columns=SOURCE_TO_EVENT)
    for col in ("pickup_ts", "dropoff_ts"):
        df[col] = pd.to_datetime(df[col]).dt.strftime("%Y-%m-%d %H:%M:%S")
    for col in ("pu_location_id", "do_location_id", "passenger_count", "payment_type"):
        df[col] = df[col].astype("int32")
    for col in ("trip_distance", "fare_amount", "tip_amount", "total_amount"):
        df[col] = df[col].astype("float64").round(2)

    report["rows_out"] = int(len(df))
    return df, report


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", required=True, help="TLC yellow taxi parquet file")
    p.add_argument("--output", default="data/processed/trips_clean.parquet")
    p.add_argument("--month", help="expected pickup month, YYYY-MM (recommended)")
    p.add_argument("--max-rows", type=int, default=0,
                   help="keep only the first N rows after sorting by pickup time (0 = all); keeps RAM low")
    args = p.parse_args()

    raw = pd.read_parquet(args.input)
    clean, report = clean_trips(raw, args.month)
    if args.max_rows and len(clean) > args.max_rows:
        clean = clean.iloc[: args.max_rows].copy()
        report["rows_out_after_max_rows"] = int(len(clean))
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    clean.to_parquet(out, index=False)
    report["input_file"] = Path(args.input).name
    report["output_file"] = str(out)
    out.with_suffix(".report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
