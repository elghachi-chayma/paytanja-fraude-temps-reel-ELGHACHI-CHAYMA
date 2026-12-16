"""Controle qualite de Silver pour un jour. Code de sortie 1 si un controle echoue (bloque Gold)."""
import argparse, sys
from pyspark.sql import functions as F
from lakehouse import get_spark, du_jour

parser = argparse.ArgumentParser()
parser.add_argument("--date", required=True)
jour = parser.parse_args().date

spark = get_spark("controle-qualite")
silver = spark.table("lake.silver.transactions").where(du_jour("ts", jour))

erreurs = []
nb = silver.count()
if nb == 0:
    erreurs.append(f"aucune transaction en Silver pour le {jour}")
else:
    if silver.where(F.col("montant") <= 0).limit(1).count() > 0:
        erreurs.append("montants negatifs ou nuls")
    if silver.where(F.col("carte_id").isNull() | F.col("ts").isNull()).limit(1).count() > 0:
        erreurs.append("carte_id ou ts manquant")
    if nb != silver.select("tx_id").distinct().count():
        erreurs.append("doublons de tx_id")
    bronze_valides = (spark.table("lake.bronze.transactions").where(du_jour("ts", jour))
                      .where(F.col("carte_id").isNotNull() & F.col("ville").isNotNull() & (F.col("montant") > 0))
                      .select("tx_id").distinct().count())
    if bronze_valides != nb:
        erreurs.append(f"ecart Bronze/Silver : {bronze_valides} valides en Bronze, {nb} en Silver")

spark.stop()
if erreurs:
    print("CONTROLE QUALITE ECHOUE :", "; ".join(erreurs), file=sys.stderr)
    sys.exit(1)
print(f"Controle qualite OK : {nb} transactions le {jour}")
