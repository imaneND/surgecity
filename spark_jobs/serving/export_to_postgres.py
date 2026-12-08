"""EXPORT Gold -> PostgreSQL 'serving' (rôle C) : alimente Superset et Grafana."""
 
from surgecity import config
from surgecity.config import path
from surgecity.spark_session import get_spark
 
JDBC = f"jdbc:postgresql://{config.PG_HOST}:{config.PG_PORT}/{config.PG_DB}"
PROPS = {"user": config.PG_USER, "password": config.PG_PASSWORD, "driver": "org.postgresql.Driver"}
 
TABLES = {  # (couche, table Delta) -> table PostgreSQL
    ("gold", "cube_demand"): "cube_demand",
    ("gold", "demand_serving"): "demand_serving",
    ("silver", "zones"): "zones",
    ("gold", "booking_kpis"): "booking_kpis",
}
 
 
def main() -> None:
    spark = get_spark("export-serving")
    for (layer, table), target in TABLES.items():
        try:
            df = spark.read.format("delta").load(path(layer, table))
        except Exception as exc:  # table pas encore produite (ex. booking_kpis sans CDC)
            print(f"[export] {layer}.{table} ignorée : {type(exc).__name__}")
            continue
        (df.write.mode("overwrite").option("truncate", "true").jdbc(JDBC, target, properties=PROPS))
        print(f"[export] {layer}.{table} -> serving.{target}")
 
 
if __name__ == "__main__":
    main()
