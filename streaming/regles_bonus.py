"""Regles bonus : commercant a risque et voyage impossible.
- commercant_risque : jointure flux-table statique avec une liste de surveillance.
- voyage_impossible : auto-jointure flux-flux sur carte_id (deux transactions en moins de 30 min
  dans deux villes distantes de plus de 300 km). Etat purge grace aux watermarks.
Comme les autres regles, elles ne lisent jamais fraude_injectee (supprimee a la lecture)."""
from pyspark.sql import functions as F

SEUIL_KM = 300
FENETRE = "30 MINUTES"
LISTE = "reference/commercants_surveilles.csv"


def distance_km(la1, lo1, la2, lo2):
    """Haversine, meme formule (rayon 6371 km) que le generateur."""
    p1, p2 = F.radians(la1), F.radians(la2)
    h = (F.pow(F.sin((p2 - p1) / 2), 2)
         + F.cos(p1) * F.cos(p2) * F.pow(F.sin(F.radians(lo2 - lo1) / 2), 2))
    return 2 * 6371 * F.asin(F.sqrt(h))


def _formater(df):
    return df.select(F.col("carte_id").alias("key"),
                     F.to_json(F.struct("tx_id", "carte_id", "regle", "score",
                                        "ts_transaction", "ts_alerte")).alias("value"))


def demarrer_regles_bonus(spark, lire, bootstrap, checkpoints, kafka_sink):
    # ---- Commercant a risque (sans etat) ----
    surveilles = spark.read.option("header", True).csv(LISTE).select("commercant_id")
    risque = (lire().join(F.broadcast(surveilles), "commercant_id", "inner")
              .select("tx_id", "carte_id",
                      F.lit("commercant_risque").alias("regle"), F.lit(1.0).alias("score"),
                      F.col("ts").alias("ts_transaction"), F.current_timestamp().alias("ts_alerte")))
    q_risque = (_formater(risque).writeStream.format("kafka")
                .options(**kafka_sink).option("topic", "alertes")
                .option("checkpointLocation", f"{checkpoints}/commercant_risque")
                .outputMode("append").trigger(processingTime="2 seconds").start())

    # ---- Voyage impossible (auto-jointure flux-flux) ----
    a = (lire().select(F.col("tx_id").alias("a_tx"), F.col("carte_id").alias("a_carte"),
                       F.col("ville").alias("a_ville"), F.col("lat").alias("a_lat"),
                       F.col("lon").alias("a_lon"), F.col("ts").alias("a_ts"))
         .withWatermark("a_ts", "30 seconds"))
    b = (lire().select(F.col("tx_id").alias("b_tx"), F.col("carte_id").alias("b_carte"),
                       F.col("ville").alias("b_ville"), F.col("lat").alias("b_lat"),
                       F.col("lon").alias("b_lon"), F.col("ts").alias("b_ts"))
         .withWatermark("b_ts", "30 seconds"))
    paires = a.join(b, F.expr(f"a_carte = b_carte AND b_ts > a_ts AND b_ts <= a_ts + INTERVAL {FENETRE}"), "inner")
    voyage = (paires.where(F.col("a_ville") != F.col("b_ville"))
              .where(distance_km(F.col("a_lat"), F.col("a_lon"), F.col("b_lat"), F.col("b_lon")) > SEUIL_KM)
              .select(F.col("b_tx").alias("tx_id"), F.col("b_carte").alias("carte_id"),
                      F.lit("voyage_impossible").alias("regle"), F.lit(1.0).alias("score"),
                      F.col("b_ts").alias("ts_transaction")))

    def ecrire_voyage(batch_df, batch_id):
        # Une transaction peut former plusieurs paires : une alerte par tx_id.
        alertes = (batch_df.dropDuplicates(["tx_id"])
                   .select("tx_id", "carte_id", "regle", "score", "ts_transaction",
                           F.current_timestamp().alias("ts_alerte")))
        (_formater(alertes).write.format("kafka")
         .options(**kafka_sink).option("topic", "alertes").save())

    q_voyage = (voyage.writeStream.outputMode("append").foreachBatch(ecrire_voyage)
                .option("checkpointLocation", f"{checkpoints}/voyage_impossible")
                .trigger(processingTime="2 seconds").start())
    return q_risque, q_voyage
