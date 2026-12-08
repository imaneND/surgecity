from surgecity.quality import trips_suite, validate
from surgecity.silver_rules import type_trips
from tests.unit.test_silver_rules import COLS, row


def test_gx_passes_on_clean_batch(spark):
    df = type_trips(spark.createDataFrame([row()] * 50, COLS))
    res = validate(df, trips_suite())
    assert res.success and res.success_pct == 100.0


def test_gx_fails_on_dirty_batch(spark):
    rows = [row()] * 10 + [row(trip_distance=-3.0)] * 10  # 50 % de distances invalides
    df = type_trips(spark.createDataFrame(rows, COLS))
    res = validate(df, trips_suite())
    assert not res.success and res.success_pct < 100.0


def test_gx_can_be_called_twice(spark):  # le contexte est réutilisé entre micro-lots
    df = type_trips(spark.createDataFrame([row()] * 5, COLS))
    assert validate(df, trips_suite()).success
    assert validate(df, trips_suite()).success
