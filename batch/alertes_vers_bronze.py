"""Copie le topic Kafka 'alertes' dans Iceberg (lake.bronze.alertes), de facon idempotente."""
from pyspark.sql import functions as F, types as T
from lakehouse import get_spark, BOOTSTRAP

spark = get_spark("alertes-vers-bronze", avec_kafka=True)
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql("""
    CREATE TABLE IF NOT EXISTS lake.bronze.alertes (
        tx_id STRING, carte_id STRING, regle STRING, score DOUBLE,
        ts_transaction TIMESTAMP, ts_alerte TIMESTAMP
    ) USING iceberg PARTITIONED BY (days(ts_transaction))
""")

schema = T.StructType([
    T.StructField("tx_id", T.StringType()),
    T.StructField("carte_id", T.StringType()),
    T.StructField("regle", T.StringType()),
    T.StructField("score", T.DoubleType()),
    T.StructField("ts_transaction", T.TimestampType()),
    T.StructField("ts_alerte", T.TimestampType()),
])

brut = (spark.read.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "alertes")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load())

# Une alerte = un couple (tx_id, regle) : le topic est at-least-once, on dedoublonne ici.
alertes = (brut.select(F.from_json(F.col("value").cast("string"), schema).alias("a")).select("a.*")
           .where(F.col("tx_id").isNotNull() & F.col("regle").isNotNull())
           .groupBy("tx_id", "regle")
           .agg(F.first("carte_id").alias("carte_id"), F.max("score").alias("score"),
                F.min("ts_transaction").alias("ts_transaction"), F.min("ts_alerte").alias("ts_alerte"))
           .select("tx_id", "carte_id", "regle", "score", "ts_transaction", "ts_alerte"))
alertes.createOrReplaceTempView("lot_alertes")

spark.sql("""
    MERGE INTO lake.bronze.alertes t
    USING lot_alertes s
    ON t.tx_id = s.tx_id AND t.regle = s.regle
    WHEN NOT MATCHED THEN INSERT *
""")
print("alertes dans Bronze :", spark.table("lake.bronze.alertes").count())
spark.stop()
