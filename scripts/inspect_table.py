"""Aperçu d'une table Delta : inspect_table.py <couche> <table> [colonne_de_regroupement]

make inspect T=silver/trips_batch
make inspect T=quarantine/trips_batch G=reject_reason
"""

import sys

from surgecity.config import path
from surgecity.spark_session import get_spark

layer, table = sys.argv[1], sys.argv[2]
spark = get_spark("inspect")
df = spark.read.format("delta").load(path(layer, table))
print(f"\n=== {layer}.{table} : {df.count():,} lignes ===")
df.printSchema()
if len(sys.argv) > 3:
    df.groupBy(sys.argv[3]).count().orderBy("count", ascending=False).show(50, truncate=False)
else:
    df.show(5, truncate=False)
