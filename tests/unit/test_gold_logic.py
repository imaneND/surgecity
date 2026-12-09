from datetime import datetime, timedelta

from surgecity.gold_logic import FEATURE_COLS, add_tension_label, build_features, densify


def _demand(spark):
    t0 = datetime(2025, 10, 1, 0, 0)
    # zone 1 : demande 0..199 croissante, un créneau manquant (trou) au créneau 5
    rows = [(1, t0 + timedelta(minutes=15 * i), i) for i in range(200) if i != 5]
    return spark.createDataFrame(rows, "zone int, slot_start timestamp, demand int")


def _ref(spark):
    zones = spark.createDataFrame([(1,)], "zone int")
    cal = spark.createDataFrame([("2025-10-01", 0)], "d string, is_holiday int").selectExpr(
        "to_date(d) as slot_date", "is_holiday"
    )
    wx = spark.sql(
        "select explode(sequence(to_timestamp('2025-10-01'), to_timestamp('2025-10-03'),"
        " interval 1 hour)) as hour_ts"
    ).selectExpr("hour_ts", "10.0 as temperature_2m", "0.0 as precipitation", "5.0 as wind_speed_10m")
    return zones, cal, wx


def test_densify_fills_missing_slots_with_zero(spark):
    zones, _, _ = _ref(spark)
    dense = densify(_demand(spark), zones, "2025-10-01 00:00:00", "2025-10-01 04:00:00")
    assert dense.count() == 17  # 4h / 15min + 1
    missing = dense.filter("slot_start = to_timestamp('2025-10-01 01:15:00')").collect()[0]
    assert missing["demand"] == 0


def test_lags_use_only_the_past_and_horizon_is_30min(spark):
    zones, cal, wx = _ref(spark)
    dense = densify(_demand(spark), zones, "2025-10-01 00:00:00", "2025-10-03 00:00:00")
    f = build_features(dense, wx, cal)
    r = f.filter("slot_start = to_timestamp('2025-10-01 05:00:00')").collect()[0]  # i = 20
    assert r["lag_1"] == 19 and r["lag_4"] == 16
    assert r["y_demand"] == 22  # créneau t + 30 min = i + 2
    assert r["roll_mean_4"] == (16 + 17 + 18 + 19) / 4
    assert r["temperature_2m"] == 10.0
    r96 = f.filter("slot_start = to_timestamp('2025-10-02 00:00:00')").collect()[0]  # i = 96
    assert r96["lag_96"] == 0  # même créneau la veille
    assert set(FEATURE_COLS).issubset(set(f.columns))


def test_tension_threshold_learned_before_cutoff(spark):
    zones, cal, wx = _ref(spark)
    dense = densify(_demand(spark), zones, "2025-10-01 00:00:00", "2025-10-03 00:00:00")
    f = build_features(dense, wx, cal)
    out = add_tension_label(f, "2025-10-02 00:00:00")
    assert "tension" in out.columns and "p90_demand" in out.columns


def test_surge_rule(spark):
    from surgecity.gold_logic import surge_multiplier

    df = spark.createDataFrame([(0.2,), (0.5,), (0.8,), (1.0,)], "p double")
    out = [r[0] for r in df.select(surge_multiplier(df.p)).collect()]
    assert out == [1.0, 1.0, 1.9, 2.5]
