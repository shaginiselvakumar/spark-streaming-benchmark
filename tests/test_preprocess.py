import pandas as pd
from bd31.preprocess import clean_trips


def _row(**kw):
    base = dict(tpep_pickup_datetime="2024-01-05 10:00:00", tpep_dropoff_datetime="2024-01-05 10:20:00",
                PULocationID=161, DOLocationID=236, passenger_count=1.0, trip_distance=3.0,
                fare_amount=15.0, tip_amount=3.0, total_amount=21.0, payment_type=1)
    base.update(kw)
    return base


def test_each_rule_removes_exactly_its_row():
    rows = [
        _row(),                                                       # good
        _row(fare_amount=None),                                       # r1
        _row(tpep_pickup_datetime="2002-12-31 23:00:00",
             tpep_dropoff_datetime="2002-12-31 23:30:00"),            # r2
        _row(tpep_dropoff_datetime="2024-01-05 09:00:00"),            # r3
        _row(tpep_dropoff_datetime="2024-01-05 18:00:00"),            # r4 (8 h)
        _row(trip_distance=0.0),                                      # r5
        _row(fare_amount=-5.0),                                       # r6
        _row(tip_amount=-1.0),                                        # r7
        _row(passenger_count=None),                                   # kept, filled with 0
    ]
    clean, rep = clean_trips(pd.DataFrame(rows), "2024-01")
    assert rep["rows_in"] == 9 and rep["rows_out"] == 2
    for rule in ["r1_missing_required_value", "r2_pickup_outside_month", "r3_dropoff_not_after_pickup",
                 "r4_duration_over_6h", "r5_distance_out_of_range", "r6_fare_out_of_range",
                 "r7_nonpositive_total_or_negative_tip"]:
        assert rep["removed"][rule] == 1, rule
    assert sorted(clean["passenger_count"]) == [0, 1]


def test_output_columns_types_and_order():
    rows = [_row(tpep_pickup_datetime="2024-01-05 11:00:00", tpep_dropoff_datetime="2024-01-05 11:10:00"), _row()]
    clean, _ = clean_trips(pd.DataFrame(rows), "2024-01")
    assert list(clean["pickup_ts"]) == ["2024-01-05 10:00:00", "2024-01-05 11:00:00"]   # sorted by pickup
    assert clean["pu_location_id"].dtype == "int32" and clean["fare_amount"].dtype == "float64"


def test_missing_column_is_reported():
    import pytest
    with pytest.raises(ValueError):
        clean_trips(pd.DataFrame([{"a": 1}]))
