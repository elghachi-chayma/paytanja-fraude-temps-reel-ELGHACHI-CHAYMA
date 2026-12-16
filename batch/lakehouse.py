"""Session Spark commune aux jobs batch (catalogue Iceberg 'lake')."""
import os
from pyspark.sql import SparkSession

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
WAREHOUSE = os.getenv("WAREHOUSE", "/warehouse")
ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"


def get_spark(nom, avec_kafka=False):
    paquets = ICEBERG
    if avec_kafka:
        import pyspark
        paquets += f",org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
    spark = (SparkSession.builder.appName(nom).master("local[2]")
             .config("spark.jars.packages", paquets)
             .config("spark.driver.memory", "1g")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lake.type", "hadoop")      # TP local uniquement
             .config("spark.sql.catalog.lake.warehouse", WAREHOUSE)
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def du_jour(colonne, jour):
    """Condition SQL : la colonne appartient au jour donne (permet l'elagage des partitions)."""
    return (f"{colonne} >= TIMESTAMP '{jour} 00:00:00' "
            f"AND {colonne} < TIMESTAMP '{jour} 00:00:00' + INTERVAL 1 DAY")
