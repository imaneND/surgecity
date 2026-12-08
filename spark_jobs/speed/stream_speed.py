"""CHEMIN SPEED (Lambda) : UNE application Spark qui lance les requêtes de streaming.

  Kafka tlc.trips    -> Bronze -> Silver (GX, quarantaine, MERGE) -> Gold speed
  Kafka cdc.public.* -> Bronze -> Silver (pseudonymisation, MERGE, droit à l'effacement)

--layers permet de développer et tester couche par couche :
  --layers bronze,silver          (rôle A, avant que Gold speed existe)
  --layers bronze,silver,gold     (défaut : chaîne complète)
"""

import argparse

from surgecity.spark_session import get_spark


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--layers", default="bronze,silver,gold")
    layers = set(ap.parse_args().layers.split(","))

    spark = get_spark("speed-layer")
    queries = []
    if layers & {"bronze", "silver"}:
        import bronze_silver as bs  # dossier du script = sys.path (comportement de spark-submit)

        if "bronze" in layers:
            queries += [bs.start_bronze_trips(spark), bs.start_bronze_cdc(spark)]
        if "silver" in layers:
            queries += [bs.start_silver_trips(spark), bs.start_silver_cdc(spark)]
    if "gold" in layers:
        import gold_speed

        queries.append(gold_speed.start_gold_speed(spark))

    print(f"[speed] {len(queries)} requêtes de streaming démarrées ({', '.join(sorted(layers))})")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
