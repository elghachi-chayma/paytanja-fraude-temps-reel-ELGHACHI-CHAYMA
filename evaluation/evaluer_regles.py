"""Evaluation des regles de detection : precision et rappel, par requetes Spark.

Verite terrain : fraude_injectee dans Silver (jamais utilisee par les regles).
Alertes        : lake.bronze.alertes (publiees par le streaming).
Fenetre        : seules les minutes ou le streaming a emis au moins une alerte sont evaluees
                 (sinon les periodes ou Spark etait arrete feraient chuter le rappel). --debut/--fin (UTC) permettent de la forcer.
Granularite    : montant_anormal = une transaction ; rafale = un EPISODE (transactions injectees d'une meme carte
                 espacees de moins de 60 s). Un episode est detecte si une alerte rafale de cette carte tombe entre
                 son debut et sa fin + 60 s. Une rafale ne peut etre signalee qu'a partir de sa 6e transaction :
                 le rappel par transaction est donne a titre indicatif.
"""
import argparse, csv, os, sys
from pyspark.sql import Window, functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "batch"))
from lakehouse import get_spark

parser = argparse.ArgumentParser()
parser.add_argument("--debut", help="UTC, ex. '2026-12-16 08:40:00'")
parser.add_argument("--fin", help="UTC, ex. '2026-12-16 21:30:00'")
args = parser.parse_args()

spark = get_spark("evaluation")

alertes_brutes = spark.table("lake.bronze.alertes")
tx = spark.table("lake.silver.transactions").select("tx_id", "carte_id", "ts", "fraude_injectee")
if args.debut:
    tx = tx.where(F.col("ts") >= F.lit(args.debut).cast("timestamp"))
if args.fin:
    tx = tx.where(F.col("ts") <= F.lit(args.fin).cast("timestamp"))

couvertes = alertes_brutes.select(F.date_trunc("minute", "ts_transaction").alias("minute")).distinct()
ev = (tx.withColumn("minute", F.date_trunc("minute", "ts")).join(couvertes, "minute")
      .drop("minute").cache())
n_tx = ev.count()
n_min = ev.select(F.date_trunc("minute", "ts")).distinct().count()
bornes = ev.agg(F.min("ts"), F.max("ts")).first()

al = (alertes_brutes
      .join(ev.select("tx_id", F.col("ts").alias("ts_tx"), "fraude_injectee"), "tx_id")
      .withColumn("latence_s", F.col("ts_alerte").cast("double") - F.col("ts_transaction").cast("double"))
      .cache())


def ratio(a, b):
    return None if not b else a / b


def latence(regle):
    r = (al.where(F.col("regle") == regle)
         .agg(F.expr("percentile_approx(latence_s, 0.5)").alias("p50"),
              F.expr("percentile_approx(latence_s, 0.95)").alias("p95"),
              F.max("latence_s").alias("max"),
              F.avg((F.col("latence_s") < 5).cast("double")).alias("sous5"))
         .first())
    return {"latence_p50_s": r["p50"], "latence_p95_s": r["p95"],
            "latence_max_s": r["max"], "part_sous_5s": r["sous5"]}


lignes = []

# ---- Regle 1 : montant anormal (une transaction = une fraude) ----
m_pos = ev.where(F.col("fraude_injectee") == "montant_anormal").count()
m_al = al.where(F.col("regle") == "montant_anormal")
m_n = m_al.count()
m_tp = m_al.where(F.col("fraude_injectee") == "montant_anormal").count()
lignes.append(dict(regle="montant_anormal", unite="transaction", positifs=m_pos, detectes=m_tp,
                   alertes=m_n, faux_positifs=m_n - m_tp,
                   precision=ratio(m_tp, m_n), rappel=ratio(m_tp, m_pos), **latence("montant_anormal")))

# ---- Regle 2 : rafale (episodes) ----
w = Window.partitionBy("carte_id").orderBy("ts")
episodes = (ev.where(F.col("fraude_injectee") == "rafale")
            .withColumn("prec", F.lag("ts").over(w))
            .withColumn("nouveau", F.when(F.col("prec").isNull() |
                                          ((F.col("ts").cast("double") - F.col("prec").cast("double")) > 60), 1).otherwise(0))
            .withColumn("ep", F.sum("nouveau").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
            .groupBy("carte_id", "ep")
            .agg(F.min("ts").alias("debut"), F.max("ts").alias("fin"), F.count("*").alias("n"))
            .cache())
ar = (al.where(F.col("regle") == "rafale")
      .select(F.col("tx_id").alias("a_tx"), F.col("carte_id").alias("a_carte"), F.col("ts_tx").alias("a_ts")))
ep = episodes.select(F.col("carte_id").alias("e_carte"), "ep", "debut", "fin")
j = ar.join(ep, (ar.a_carte == ep.e_carte) & (ar.a_ts >= ep.debut) &
            (ar.a_ts <= ep.fin + F.expr("INTERVAL 60 SECONDS")), "left").cache()

r_n = ar.count()
r_tp = j.where(F.col("ep").isNotNull()).select("a_tx").distinct().count()
r_ep = episodes.count()
r_ep_det = j.where(F.col("ep").isNotNull()).select("e_carte", "ep").distinct().count()
lignes.append(dict(regle="rafale", unite="episode", positifs=r_ep, detectes=r_ep_det,
                   alertes=r_n, faux_positifs=r_n - r_tp,
                   precision=ratio(r_tp, r_n), rappel=ratio(r_ep_det, r_ep), **latence("rafale")))

# Indicateurs complementaires pour l'analyse critique
tx_raf = ev.where(F.col("fraude_injectee") == "rafale")
n_tx_raf = tx_raf.count()
n_tx_raf_alertees = tx_raf.join(ar.select(F.col("a_tx").alias("tx_id")).distinct(), "tx_id").count()
delai = (j.where(F.col("ep").isNotNull()).groupBy("e_carte", "ep", "debut")
         .agg(F.min("a_ts").alias("premiere"))
         .select((F.col("premiere").cast("double") - F.col("debut").cast("double")).alias("d"))
         .agg(F.expr("percentile_approx(d, 0.5)").alias("p50")).first()["p50"])
n_fraudes = ev.where(F.col("fraude_injectee").isNotNull()).count()


def pct(x):
    return "n/a" if x is None else f"{100 * x:.1f} %"


def sec(x):
    return "n/a" if x is None else f"{x:.2f} s"


print("=" * 78)
print(f"Fenetre evaluee : {n_min} minutes couvertes, {n_tx} transactions "
      f"({bornes[0]} -> {bornes[1]}), {n_fraudes} injectees")
print("=" * 78)
for l in lignes:
    print(f"\nRegle {l['regle']}  (unite d'evaluation : {l['unite']})")
    print(f"  positifs (verite terrain)  : {l['positifs']}")
    print(f"  alertes emises             : {l['alertes']}  (dont fausses : {l['faux_positifs']})")
    print(f"  fraudes detectees          : {l['detectes']}")
    print(f"  PRECISION                  : {pct(l['precision'])}")
    print(f"  RAPPEL                     : {pct(l['rappel'])}")
    print(f"  latence alerte p50 / p95 / max : {sec(l['latence_p50_s'])} / {sec(l['latence_p95_s'])} / {sec(l['latence_max_s'])}")
    print(f"  alertes emises en moins de 5 s : {pct(l['part_sous_5s'])}")
print("\nIndicateurs complementaires (rafale)")
print(f"  rappel par transaction (strict) : {n_tx_raf_alertees} / {n_tx_raf} = {pct(ratio(n_tx_raf_alertees, n_tx_raf))}")
print(f"  delai median entre le debut de l'episode et la 1re alerte : {sec(delai)}")

chemin = os.path.join(os.path.dirname(os.path.abspath(__file__)), "resultats_evaluation.csv")
with open(chemin, "w", newline="", encoding="utf-8") as f:
    champs = list(lignes[0].keys())
    ecr = csv.DictWriter(f, fieldnames=champs)
    ecr.writeheader()
    for l in lignes:
        ecr.writerow({k: (round(v, 4) if isinstance(v, float) else v) for k, v in l.items()})
print("\nResultats enregistres dans evaluation/resultats_evaluation.csv")
spark.stop()

