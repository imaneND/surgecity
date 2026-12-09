import os
from datetime import datetime

CUBE = os.path.join(os.path.dirname(__file__), "..", "..", "spark_jobs", "batch", "cube_demand.sql")


def test_cube_sql_runs_and_totals_match(spark):
    d = spark.createDataFrame(
        [
            (1, datetime(2025, 10, 1, 8, 0), 10),
            (1, datetime(2025, 10, 1, 8, 15), 20),
            (2, datetime(2025, 10, 2, 9, 0), 5),
        ],
        "zone int, slot_start timestamp, demand int",
    )
    z = spark.createDataFrame([(1, "Manhattan"), (2, "Queens")], "zone int, borough string")
    w = spark.createDataFrame([(datetime(2025, 10, 1, 8, 0), 1.2)], "hour_ts timestamp, precipitation double")
    d.createOrReplaceTempView("demand")
    z.createOrReplaceTempView("zones")
    w.createOrReplaceTempView("weather")
    out = spark.sql(open(CUBE).read())
    grand = out.filter("borough is null and hour is null and dow is null and weather is null").collect()
    assert grand[0]["total_trips"] == 35  # niveau le plus agrégé = total
    man = out.filter("borough = 'Manhattan' and hour is null and dow is null and weather is null").collect()
    assert man[0]["total_trips"] == 30
    rain = out.filter("borough = 'Manhattan' and weather = 'pluie' and hour is null and dow is null").collect()
    assert rain[0]["total_trips"] == 30  # la pluie est horaire : 08:00 et 08:15
