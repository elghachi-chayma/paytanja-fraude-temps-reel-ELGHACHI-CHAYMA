"""Evaluation des regles bonus sur une fenetre UTC. A lancer apres alertes_vers_bronze et silver_transactions.
commercant_risque : une transaction = une fraude.
voyage_impossible : une alerte est juste si elle tombe sur la transaction injectee ou dans les 60 s qui suivent
(la transaction de retour dans la ville d'origine forme aussi une paire impossible)."""
import argparse, os, sys
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "batch"))
from lakehouse import get_spark

parser = argparse.ArgumentParser()
parser.add_argument("--debut", required=True)
parser.add_argument("--fin", required=True)
args = parser.parse_args()

spark = get_spark("evaluation-bonus")
d, f = F.lit(args.debut).cast("timestamp"), F.lit(args.fin).cast("timestamp")
tx = spark.table("lake.silver.transactions").where((F.col("ts") >= d) & (F.col("ts") <= f)).cache()
al = (spark.table("lake.bronze.alertes")
      .where((F.col("ts_transaction") >= d) & (F.col("ts_transaction") <= f))
      .withColumn("latence_s", F.col("ts_alerte").cast("double") - F.col("ts_transaction").cast("double"))
      .cache())


def pct(x):
    return "n/a" if x is None else f"{100 * x:.1f} %"


def ratio(a, b):
    return None if not b else a / b


def afficher(nom, unite, n_p, n_det, n_a, n_tp, a_df):
    r = a_df.agg(F.expr("percentile_approx(latence_s, 0.5)").alias("p50"),
                 F.expr("percentile_approx(latence_s, 0.95)").alias("p95"),
                 F.avg((F.col("latence_s") < 5).cast("double")).alias("sous5")).first()
    print(f"\nRegle {nom}  (unite : {unite})")
    print(f"  positifs (verite terrain) : {n_p}")
    print(f"  alertes emises            : {n_a}  (dont fausses : {n_a - n_tp})")
    print(f"  fraudes detectees         : {n_det}")
    print(f"  PRECISION                 : {pct(ratio(n_tp, n_a))}")
    print(f"  RAPPEL                    : {pct(ratio(n_det, n_p))}")
    lat = "n/a" if r["p50"] is None else f"{r['p50']:.2f} s / {r['p95']:.2f} s"
    print(f"  latence p50 / p95         : {lat}")
    print(f"  alertes en moins de 5 s   : {pct(r['sous5'])}")


print("=" * 70)
print(f"Fenetre : {args.debut} -> {args.fin} UTC, {tx.count()} transactions, "
      f"{tx.where(F.col('fraude_injectee').isNotNull()).count()} injectees")
print("=" * 70)

# commercant_risque
P = tx.where(F.col("fraude_injectee") == "commercant_risque").select("tx_id")
A = al.where(F.col("regle") == "commercant_risque")
afficher("commercant_risque", "transaction", P.count(),
         P.join(A.select("tx_id").distinct(), "tx_id").count(),
         A.count(), A.join(P, "tx_id").count(), A)

# voyage_impossible
P = (tx.where(F.col("fraude_injectee") == "voyage_impossible")
     .select(F.col("tx_id").alias("p_tx"), F.col("carte_id").alias("p_carte"), F.col("ts").alias("p_ts")))
A = al.where(F.col("regle") == "voyage_impossible")
j = A.join(P, (A.carte_id == P.p_carte) & (A.ts_transaction >= P.p_ts) &
           (A.ts_transaction <= P.p_ts + F.expr("INTERVAL 60 SECONDS")))
sur_injectee = A.join(P, A.tx_id == P.p_tx).count()
afficher("voyage_impossible", "transaction injectee", P.count(),
         j.select("p_tx").distinct().count(),
         A.count(), j.select("tx_id").distinct().count(), A)
print(f"  alertes sur la transaction injectee elle-meme : {sur_injectee} / {A.count()}")
spark.stop()