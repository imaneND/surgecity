from surgecity.pii import age_band, pseudonymize


def test_pseudonymize_is_stable_and_not_clear(spark):
    df = spark.createDataFrame([(42,), (42,), (43,)], ["passenger_id"])
    out = df.select(pseudonymize(df.passenger_id, "s3l").alias("k")).collect()
    assert out[0]["k"] == out[1]["k"] != out[2]["k"]
    assert len(out[0]["k"]) == 64


def test_salt_changes_hash(spark):
    df = spark.createDataFrame([(42,)], ["id"])
    a = df.select(pseudonymize(df.id, "a")).collect()[0][0]
    b = df.select(pseudonymize(df.id, "b")).collect()[0][0]
    assert a != b


def test_age_band(spark):
    df = spark.createDataFrame([(2005,), (1990,), (1950,), (None,)], "birth_year int")
    bands = [r[0] for r in df.select(age_band(df.birth_year, 2026)).collect()]
    assert bands == ["18-24", "35-49", "65+", "unknown"]
