"""Write a SMALL SYNTHETIC file with the same columns as a TLC yellow-taxi file, including some
deliberately bad rows. Only for checking that the pipeline runs before the real data is downloaded.
Never use it for any result that goes into the report.

    python -m bd31.make_synthetic --output data/raw/synthetic_yellow_2024-01.parquet --rows 20000
"""
import argparse

import numpy as np
import pandas as pd


def make(rows: int, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    start = pd.Timestamp("2024-01-01")
    pickup = start + pd.to_timedelta(rng.integers(0, 30 * 24 * 3600, rows), unit="s")
    duration = rng.integers(120, 3600, rows)
    dist = np.round(rng.gamma(2.0, 1.5, rows) + 0.1, 2)
    fare = np.round(3 + dist * 2.8, 2)
    tip = np.round(fare * rng.choice([0, 0.1, 0.2, 0.25], rows), 2)
    df = pd.DataFrame({
        "VendorID": rng.integers(1, 3, rows),
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": pickup + pd.to_timedelta(duration, unit="s"),
        "passenger_count": rng.integers(1, 5, rows).astype(float),
        "trip_distance": dist,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": rng.integers(1, 264, rows),
        "DOLocationID": rng.integers(1, 264, rows),
        "payment_type": rng.integers(1, 3, rows),
        "fare_amount": fare, "extra": 0.5, "mta_tax": 0.5, "tip_amount": tip,
        "tolls_amount": 0.0, "improvement_surcharge": 1.0, "total_amount": np.round(fare + tip + 2.0, 2),
        "congestion_surcharge": 2.5, "Airport_fee": 0.0,
    })
    bad = rng.choice(rows, size=max(1, rows // 50), replace=False)       # about 2 % bad rows
    df.loc[bad[: len(bad) // 3], "trip_distance"] = 0.0
    df.loc[bad[len(bad) // 3: 2 * len(bad) // 3], "fare_amount"] = -3.0
    df.loc[bad[2 * len(bad) // 3:], "tpep_dropoff_datetime"] = pd.Timestamp("2024-01-01")
    return df


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--output", default="data/raw/synthetic_yellow_2024-01.parquet")
    ap.add_argument("--rows", type=int, default=20000)
    a = ap.parse_args()
    make(a.rows).to_parquet(a.output, index=False)
    print(f"wrote {a.rows} synthetic rows to {a.output}")
