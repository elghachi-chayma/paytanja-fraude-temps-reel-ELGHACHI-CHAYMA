"""Silver -> Gold : KPI par jour et par ville + moyenne par carte. Idempotent."""
import argparse
from pyspark.sql import functions as F
from lakehouse import get_spark, du_jour

parser = argparse.ArgumentParser()
parser.add_argument("--date", required=True)
jour = parser.parse_args().date

spark = get_spark("silver-vers-gold")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
spark.sql("""
    CREATE TABLE IF NOT EXISTS lake.gold.kpi_jour_ville (
        jour DATE, ville STRING, nb_transactions BIGINT, montant_total DOUBLE,
        nb_alertes_montant_anormal BIGINT, nb_alertes_rafale BIGINT
    ) USING iceberg PARTITIONED BY (jour)
""")

silver = spark.table("lake.silver.transactions").where(du_jour("ts", jour))
tx = silver.groupBy("ville").agg(F.count("*").alias("nb_transactions"),
                                 F.round(F.sum("montant"), 2).alias("montant_total"))

# Les alertes n'ont pas de ville : on la retrouve par jointure sur tx_id avec Silver.
alertes = (spark.table("lake.bronze.alertes").where(du_jour("ts_transaction", jour))
           .join(silver.select("tx_id", "ville"), "tx_id")
           .groupBy("ville")
           .agg(F.sum(F.when(F.col("regle") == "montant_anormal", 1).otherwise(0)).alias("a_montant"),
                F.sum(F.when(F.col("regle") == "rafale", 1).otherwise(0)).alias("a_rafale")))

kpi = (tx.join(alertes, "ville", "left")
       .select(F.lit(jour).cast("date").alias("jour"), "ville",
               F.col("nb_transactions").cast("bigint"),
               F.col("montant_total").cast("double"),
               F.coalesce(F.col("a_montant"), F.lit(0)).cast("bigint").alias("nb_alertes_montant_anormal"),
               F.coalesce(F.col("a_rafale"), F.lit(0)).cast("bigint").alias("nb_alertes_rafale")))
kpi.writeTo("lake.gold.kpi_jour_ville").overwritePartitions()

# Moyenne par carte sur tout l'historique Silver : table lue par la regle "montant anormal".
moyenne = (spark.table("lake.silver.transactions").groupBy("carte_id")
           .agg(F.round(F.avg("montant"), 2).alias("moyenne_carte"),
                F.count("*").alias("nb_transactions"))
           .withColumn("maj_le", F.current_timestamp()))
moyenne.writeTo("lake.gold.moyenne_carte").using("iceberg").createOrReplace()

print(f"--- Gold : KPI du {jour} ---")
spark.table("lake.gold.kpi_jour_ville").where(F.col("jour") == F.lit(jour).cast("date")).orderBy("ville").show(truncate=False)
print("cartes dans lake.gold.moyenne_carte :", spark.table("lake.gold.moyenne_carte").count())
spark.stop()
