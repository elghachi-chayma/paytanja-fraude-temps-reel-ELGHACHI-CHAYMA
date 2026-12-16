"""Bronze -> Silver pour un jour donne : nettoyage, typage, deduplication. Idempotent."""
import argparse
from pyspark.sql import functions as F
from lakehouse import get_spark, du_jour

parser = argparse.ArgumentParser()
parser.add_argument("--date", required=True)
jour = parser.parse_args().date

spark = get_spark("bronze-vers-silver")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
spark.sql("""
    CREATE TABLE IF NOT EXISTS lake.silver.transactions (
        tx_id STRING, carte_id STRING, ville STRING, lat DOUBLE, lon DOUBLE,
        commercant_id STRING, montant DOUBLE, ts TIMESTAMP, fraude_injectee STRING
    ) USING iceberg PARTITIONED BY (days(ts))
""")

bronze = spark.table("lake.bronze.transactions").where(du_jour("ts", jour))
nb_bronze = bronze.count()

propres = (bronze
           .where(F.col("tx_id").isNotNull() & F.col("carte_id").isNotNull()
                  & F.col("ville").isNotNull() & (F.col("montant") > 0))
           .dropDuplicates(["tx_id"])
           .select("tx_id", "carte_id", "ville", "lat", "lon", "commercant_id",
                   "montant", "ts", "fraude_injectee"))
nb_silver = propres.count()

# Remplace uniquement les partitions du jour : relancer le job ne cree aucun doublon.
propres.writeTo("lake.silver.transactions").overwritePartitions()
print(f"[{jour}] Bronze : {nb_bronze} lignes -> Silver : {nb_silver} lignes "
      f"({nb_bronze - nb_silver} rejetees)")
spark.stop()
