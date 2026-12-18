"""Pipeline streaming PayTanja : detection (2 regles) + service Cassandra + historique Iceberg Bronze."""
import os
import pyspark
from pyspark.sql import SparkSession, functions as F, types as T

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
CHECKPOINTS = os.getenv("CHECKPOINTS", "/checkpoints")
WAREHOUSE = os.getenv("WAREHOUSE", "/warehouse")
REFERENCE = os.getenv("REFERENCE_MOYENNES", "reference/moyennes_cartes.csv")
SEUIL_MONTANT = 10      # montant > 10 x moyenne de la carte
SEUIL_RAFALE = 5        # plus de 5 transactions en 1 minute
KAFKA_SINK = {"kafka.bootstrap.servers": BOOTSTRAP, "kafka.acks": "all",
              "kafka.enable.idempotence": "true"}

kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
iceberg_pkg = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"

spark = (SparkSession.builder.appName("paytanja-streaming").master("local[2]")
         .config("spark.jars.packages", f"{kafka_pkg},{iceberg_pkg}")
         .config("spark.driver.memory", "1g")
         .config("spark.sql.shuffle.partitions", "6")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.lake.type", "hadoop")      # TP local uniquement (voir chapitre 4)
         .config("spark.sql.catalog.lake.warehouse", WAREHOUSE)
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


def lire_transactions(offsets, max_par_batch=None):
    lecteur = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", BOOTSTRAP)
               .option("subscribe", "transactions")
               .option("startingOffsets", offsets)
               .option("failOnDataLoss", "false"))
    if max_par_batch:
        lecteur = lecteur.option("maxOffsetsPerTrigger", max_par_batch)
    return (lecteur.load()
            .select(F.from_json(F.col("value").cast("string"), schema).alias("t"))
            .select("t.*").where(F.col("tx_id").isNotNull()))


# Les regles ne voient JAMAIS fraude_injectee : elle est supprimee ici.
transactions = lire_transactions("latest").drop("fraude_injectee")

# Table de reference (jointure flux-table statique), lue UNE fois au demarrage.
def charger_moyennes():
    """Moyenne par carte : table Gold (Iceberg) si elle existe, sinon CSV d'amorcage.
    La table est lue UNE fois au demarrage (version figee) : apres le batch quotidien, on relance le job."""
    if os.getenv("MOYENNES_SOURCE") == "csv":
        print("Reference : CSV (MOYENNES_SOURCE=csv)", flush=True)
        return (spark.read.option("header", True).csv(REFERENCE)
                .select("carte_id", F.col("moyenne_carte").cast("double")))
    try:
        gold = (spark.table("lake.gold.moyenne_carte")
                .select("carte_id", F.col("moyenne_carte").cast("double")))
        if gold.limit(1).count() > 0:
            print("Reference : table Gold lake.gold.moyenne_carte", flush=True)
            return gold
    except Exception as erreur:
        print("Table Gold indisponible, repli sur le CSV :", type(erreur).__name__, flush=True)
    print("Reference : CSV d'amorcage", flush=True)
    return (spark.read.option("header", True).csv(REFERENCE)
            .select("carte_id", F.col("moyenne_carte").cast("double")))


moyennes = charger_moyennes()


def formater(df):
    return df.select(
        F.col("carte_id").alias("key"),
        F.to_json(F.struct("tx_id", "carte_id", "regle", "score",
                           "ts_transaction", "ts_alerte")).alias("value"))


# ---- Regle 1 : montant anormal ---------------------------------------------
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
    alertes = (batch_df.dropDuplicates(["tx_id"])
               .select("tx_id", "carte_id",
                       F.lit("rafale").alias("regle"), F.lit(1.0).alias("score"),
                       "ts_transaction", F.current_timestamp().alias("ts_alerte")))
    (formater(alertes).write.format("kafka")
     .options(**KAFKA_SINK).option("topic", "alertes").save())


q2 = (rafale.writeStream.outputMode("update")
      .foreachBatch(ecrire_rafale)
      .option("checkpointLocation", f"{CHECKPOINTS}/rafale")
      .trigger(processingTime="1 second").start())

# ---- Service Cassandra : 20 dernieres transactions par carte ---------------
from service_cassandra import demarrer_service_cassandra
q3 = demarrer_service_cassandra(transactions, CHECKPOINTS)

# ---- Historique : Iceberg Bronze, MERGE idempotent sur tx_id ---------------
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql("""
    CREATE TABLE IF NOT EXISTS lake.bronze.transactions (
        tx_id STRING, carte_id STRING, ville STRING, lat DOUBLE, lon DOUBLE,
        commercant_id STRING, montant DOUBLE, ts TIMESTAMP,
        fraude_injectee STRING, ingere_le TIMESTAMP
    ) USING iceberg PARTITIONED BY (days(ts))
""")


def ecrire_bronze(batch_df, batch_id):
    # Doublons DANS le micro-batch : on garde une ligne par tx_id.
    lot = batch_df.dropDuplicates(["tx_id"]).withColumn("ingere_le", F.current_timestamp())
    bornes = lot.agg(F.min("ts"), F.max("ts")).first()
    if bornes[0] is None:
        return
    fmt = "%Y-%m-%d %H:%M:%S.%f"
    lot.createOrReplaceTempView("lot_bronze")
    # Doublons AVEC la table (rejeu apres redemarrage) : MERGE ne reinsere pas un tx_id deja present.
    # Les bornes de ts permettent a Iceberg d'elaguer les partitions lues.
    lot.sparkSession.sql(f"""
        MERGE INTO lake.bronze.transactions t
        USING lot_bronze s
        ON t.tx_id = s.tx_id
           AND t.ts >= TIMESTAMP '{bornes[0].strftime(fmt)}'
           AND t.ts <= TIMESTAMP '{bornes[1].strftime(fmt)}'
        WHEN NOT MATCHED THEN INSERT *
    """)


# Bronze garde fraude_injectee (utile a l'evaluation uniquement) : flux separe, lu depuis earliest.
historique = lire_transactions("earliest", 5000)
q4 = (historique.writeStream.foreachBatch(ecrire_bronze)
      .option("checkpointLocation", f"{CHECKPOINTS}/bronze")
      .trigger(processingTime="10 seconds").start())

# ---- Regles bonus (activees seulement si BONUS_REGLES=1) -------------------
if os.getenv("BONUS_REGLES") == "1":
    from regles_bonus import demarrer_regles_bonus
    demarrer_regles_bonus(spark, lambda: lire_transactions("latest").drop("fraude_injectee"),
                          BOOTSTRAP, CHECKPOINTS, KAFKA_SINK)
    print("Regles bonus actives : commercant_risque, voyage_impossible", flush=True)

print("Pipeline demarre : regles + Cassandra + Iceberg Bronze")
from arret_propre import attendre_et_arreter_proprement
attendre_et_arreter_proprement(spark)