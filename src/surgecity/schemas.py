"""Schémas Spark des sources. Les noms de colonnes TLC sont conservés tels quels."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Colonnes TLC (Yellow Taxi) conservées en Bronze. Les timestamps restent des chaînes
# dans le flux JSON ; ils sont typés en Silver (clean_trips).
TLC_COLUMNS = [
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

TRIP_JSON_SCHEMA = StructType(
    [
        StructField("VendorID", LongType()),
        StructField("tpep_pickup_datetime", StringType()),
        StructField("tpep_dropoff_datetime", StringType()),
        StructField("passenger_count", DoubleType()),
        StructField("trip_distance", DoubleType()),
        StructField("PULocationID", LongType()),
        StructField("DOLocationID", LongType()),
        StructField("payment_type", LongType()),
        StructField("fare_amount", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("total_amount", DoubleType()),
    ]
)

# Les enveloppes Debezium (JsonConverter sans schéma) sont lues avec get_json_object ;
# le contenu `after`/`before` est ensuite typé table par table :
CDC_TABLE_SCHEMAS = {
    "bookings": StructType(
        [
            StructField("booking_id", LongType()),
            StructField("passenger_id", LongType()),
            StructField("driver_id", LongType()),
            StructField("pickup_zone", LongType()),
            StructField("dropoff_zone", LongType()),
            StructField("requested_at", LongType()),  # ms epoch (time.precision.mode=connect)
            StructField("status", StringType()),
            StructField("surge_multiplier", DoubleType()),
            StructField("fare_estimate", DoubleType()),
            StructField("updated_at", LongType()),
        ]
    ),
    "passengers": StructType(
        [
            StructField("passenger_id", LongType()),
            StructField("birth_year", LongType()),
            StructField("created_at", LongType()),
        ]
    ),
    "drivers": StructType(
        [
            StructField("driver_id", LongType()),
            StructField("home_zone", LongType()),
            StructField("status", StringType()),
            StructField("created_at", LongType()),
        ]
    ),
}

# Schéma des tables Bronze alimentées par Kafka (créées vides au démarrage : un lecteur
# de flux Delta exige que la table existe déjà).
BRONZE_KAFKA_SCHEMA = StructType(
    [
        StructField("value", StringType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("kafka_ts", TimestampType()),
        StructField("ingested_at", TimestampType()),
        StructField("source", StringType()),
    ]
)
