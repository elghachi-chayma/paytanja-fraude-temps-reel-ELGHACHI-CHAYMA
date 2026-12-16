"""Detection de fraude en streaming : montant anormal + rafale -> topic Kafka 'alertes'."""
import os
import pyspark
from pyspark.sql import SparkSession, functions as F, types as T

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
CHECKPOINTS = os.getenv("CHECKPOINTS", "/checkpoints")
REFERENCE = os.getenv("REFERENCE_MOYENNES", "reference/moyennes_cartes.csv")
SEUIL_MONTANT = 10      # montant > 10 x moyenne de la carte
SEUIL_RAFALE = 5        # plus de 5 transactions en 1 minute
KAFKA_SINK = {"kafka.bootstrap.servers": BOOTSTRAP, "kafka.acks": "all",
              "kafka.enable.idempotence": "true"}

connecteur = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
spark = (SparkSession.builder.appName("paytanja-detection").master("local[2]")
         .config("spark.jars.packages", connecteur)
         .config("spark.driver.memory", "1g")
         .config("spark.sql.shuffle.partitions", "6")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([
    T.StructField("tx_id", T.StringType()),
    T.StructField("carte_id", T.StringType()),
    T.StructField("ville", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("commercant_id", T.StringType()),
    T.StructField("montant", T.DoubleType()),
    T.StructField("ts", T.TimestampType()),
    T.StructField("fraude_injectee", T.StringType()),
])

brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load())

# fraude_injectee est supprimee ici : elle ne sert qu'a l'evaluation, jamais aux regles.
transactions = (brut.select(F.from_json(F.col("value").cast("string"), schema).alias("t"))
                .select("t.*").drop("fraude_injectee")
                .where(F.col("tx_id").isNotNull()))

# Table de reference (jointure flux-table statique), lue UNE fois au demarrage.
moyennes = (spark.read.option("header", True).csv(REFERENCE)
            .select("carte_id", F.col("moyenne_carte").cast("double")))


def formater(df):
    """Colonnes cle/valeur attendues par le puits Kafka."""
    return df.select(
        F.col("carte_id").alias("key"),
        F.to_json(F.struct("tx_id", "carte_id", "regle", "score",
                           "ts_transaction", "ts_alerte")).alias("value"))


# ---- Regle 1 : montant anormal (sans etat) --------------------------------
montant_anormal = (transactions
    .join(F.broadcast(moyennes), "carte_id", "left")
    .where(F.col("montant") > SEUIL_MONTANT * F.col("moyenne_carte"))
    .select("tx_id", "carte_id",
            F.lit("montant_anormal").alias("regle"), F.lit(1.0).alias("score"),
            F.col("ts").alias("ts_transaction"), F.current_timestamp().alias("ts_alerte")))

q1 = (formater(montant_anormal).writeStream.format("kafka")
      .options(**KAFKA_SINK).option("topic", "alertes")
      .option("checkpointLocation", f"{CHECKPOINTS}/montant_anormal")
      .outputMode("append").trigger(processingTime="1 second").start())

# ---- Regle 2 : rafale (event time, fenetre glissante, watermark) ----------
rafale = (transactions
    .withWatermark("ts", "30 seconds")
    .groupBy(F.window("ts", "1 minute", "10 seconds"), "carte_id")
    .agg(F.count("*").alias("nb"),
         F.max_by("tx_id", "ts").alias("tx_id"),
         F.max("ts").alias("ts_transaction"))
    .where(F.col("nb") > SEUIL_RAFALE))


def ecrire_rafale(batch_df, batch_id):
    # Une transaction appartient a 6 fenetres glissantes : on garde une alerte par tx_id.
    alertes = (batch_df.dropDuplicates(["tx_id"])
               .select("tx_id", "carte_id",
                       F.lit("rafale").alias("regle"), F.lit(1.0).alias("score"),
                       "ts_transaction", F.current_timestamp().alias("ts_alerte")))
    (formater(alertes).write.format("kafka")
     .options(**KAFKA_SINK).option("topic", "alertes").save())
from service_cassandra import demarrer_service_cassandra
q3 = demarrer_service_cassandra(transactions, CHECKPOINTS)

q2 = (rafale.writeStream.outputMode("update")
      .foreachBatch(ecrire_rafale)
      .option("checkpointLocation", f"{CHECKPOINTS}/rafale")
      .trigger(processingTime="1 second").start())


print("Détection démarrée : montant_anormal + rafale -> topic alertes")
spark.streams.awaitAnyTermination()