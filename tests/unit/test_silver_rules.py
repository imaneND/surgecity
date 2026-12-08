from surgecity.silver_rules import split_valid_invalid

COLS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]


def row(**over):
    base = dict(
        VendorID=1,
        tpep_pickup_datetime="2025-10-01 08:00:00",
        tpep_dropoff_datetime="2025-10-01 08:20:00",
        passenger_count=1.0,
        trip_distance=3.2,
        PULocationID=132,
        DOLocationID=161,
        payment_type=1,
        fare_amount=14.5,
        tip_amount=2.0,
        total_amount=19.0,
    )
    base.update(over)
    return tuple(base[c] for c in COLS)


def test_valid_row_passes(spark):
    df = spark.createDataFrame([row()], COLS)
    valid, invalid = split_valid_invalid(df)
    assert valid.count() == 1 and invalid.count() == 0


def test_rejects_with_reason(spark):
    rows = [
        row(trip_distance=-1.0),
        row(tpep_dropoff_datetime="2025-10-01 07:00:00"),
        row(PULocationID=999),
        row(fare_amount=-5.0),
    ]
    _, invalid = split_valid_invalid(spark.createDataFrame(rows, COLS))
    reasons = {r["reject_reason"] for r in invalid.collect()}
    assert reasons == {"distance_invalid", "duration_not_positive", "pickup_zone_invalid", "fare_invalid"}


def test_trip_id_is_deterministic(spark):
    df = spark.createDataFrame([row(), row()], COLS)
    valid, _ = split_valid_invalid(df)
    assert valid.select("trip_id").distinct().count() == 1  # doublon exact = même id


def test_iso_timestamps_from_json_stream(spark):
    df = spark.createDataFrame(
        [row(tpep_pickup_datetime="2025-10-01T08:00:00.000", tpep_dropoff_datetime="2025-10-01T08:20:00.000")], COLS
    )
    valid, _ = split_valid_invalid(df)
    assert valid.count() == 1
