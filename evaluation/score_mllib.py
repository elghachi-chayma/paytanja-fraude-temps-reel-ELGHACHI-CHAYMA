"""Bonus MLlib : score de fraude (regression logistique) appris sur la couche Silver.
Decoupage chronologique 70/30. A lancer Spark streaming arrete."""
import os, sys
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window, functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "batch"))
from lakehouse import get_spark

spark = get_spark("score-mllib")
tx = spark.table("lake.silver.transactions").withColumn("t", F.col("ts").cast("double"))

w_hist = Window.partitionBy("carte_id").orderBy("t").rowsBetween(Window.unboundedPreceding, -1)
w_min = Window.partitionBy("carte_id").orderBy("t").rangeBetween(-60, 0)
w_prev = Window.partitionBy("carte_id").orderBy("t")

df = (tx.withColumn("moy_prec", F.avg("montant").over(w_hist))
        .withColumn("ratio", F.coalesce(F.col("montant") / F.col("moy_prec"), F.lit(1.0)))
        .withColumn("nb_1min", F.count(F.lit(1)).over(w_min).cast("double"))
        .withColumn("surveille", F.col("commercant_id").isin("M097", "M098", "M099", "M100").cast("double"))
        .withColumn("label", F.when(F.col("fraude_injectee").isNotNull(), 1.0).otherwise(0.0)))

features = ["montant", "ratio", "nb_1min", "surveille"]
if {"lat", "lon"} <= set(tx.columns):
    lat0, lon0 = F.lag("lat").over(w_prev), F.lag("lon").over(w_prev)
    dlat, dlon = F.radians(F.col("lat") - lat0), F.radians(F.col("lon") - lon0)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat0)) * F.cos(F.radians("lat")) * F.sin(dlon / 2) ** 2
    km = 2 * 6371 * F.asin(F.sqrt(a))
    dt_h = F.greatest(F.col("t") - F.lag("t").over(w_prev), F.lit(1.0)) / 3600
    df = df.withColumn("vitesse_kmh", F.coalesce(F.least(km / dt_h, F.lit(2000.0)), F.lit(0.0)))
    features.append("vitesse_kmh")

coupure = df.agg(F.expr("percentile_approx(t, 0.7)")).first()[0]
train, test = df.where(F.col("t") <= coupure), df.where(F.col("t") > coupure)
npos, nneg = train.where("label = 1").count(), train.where("label = 0").count()
poids = nneg / max(npos, 1)
train = train.withColumn("poids", F.when(F.col("label") == 1, F.lit(poids)).otherwise(F.lit(1.0)))

pipe = Pipeline(stages=[
    VectorAssembler(inputCols=features, outputCol="brut"),
    StandardScaler(inputCol="brut", outputCol="features"),
    LogisticRegression(featuresCol="features", labelCol="label", weightCol="poids", maxIter=50)])
modele = pipe.fit(train)

pred = modele.transform(test).withColumn("score", vector_to_array("probability")[1]).cache()
tp = pred.where("label = 1 AND prediction = 1").count()
fp = pred.where("label = 0 AND prediction = 1").count()
fn = pred.where("label = 1 AND prediction = 0").count()
auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction",
                                    metricName="areaUnderROC").evaluate(pred)
aupr = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction",
                                     metricName="areaUnderPR").evaluate(pred)

print("=" * 70)
print(f"Apprentissage : {train.count()} tx ({npos} fraudes) | Test : {pred.count()} tx ({tp + fn} fraudes)")
print(f"Variables : {features}")
print("Coefficients (variables centrees-reduites) :")
for nom, c in zip(features, modele.stages[-1].coefficients):
    print(f"   {nom:14s} {c:+.3f}")
print(f"PRECISION : {100 * tp / max(tp + fp, 1):.1f} %   RAPPEL : {100 * tp / max(tp + fn, 1):.1f} %")
print(f"AUC ROC : {auc:.4f}   AUC PR : {aupr:.4f}")
print("Rappel par type de fraude (test) :")
(pred.where("label = 1").groupBy("fraude_injectee")
     .agg(F.count("*").alias("n"), F.round(F.avg("prediction"), 3).alias("rappel"))
     .show(truncate=False))

scores = (modele.transform(df).withColumn("score", vector_to_array("probability")[1])
          .select("tx_id", "carte_id", "ts", "montant", "fraude_injectee", "score",
                  F.col("prediction").alias("alerte_ml")))
scores.writeTo("lake.gold.score_ml").createOrReplace()
print("Table lake.gold.score_ml ecrite :", spark.table("lake.gold.score_ml").count(), "lignes")
spark.stop()