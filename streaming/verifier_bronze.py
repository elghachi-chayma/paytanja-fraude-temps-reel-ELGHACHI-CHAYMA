"""Controle de Bronze : nombre de lignes, tx_id distincts, derniers snapshots."""
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("verif-bronze").master("local[1]")
         .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
         .config("spark.driver.memory", "700m")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.lake.type", "hadoop")
         .config("spark.sql.catalog.lake.warehouse", "/warehouse")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

t = spark.table("lake.bronze.transactions")
print("lignes        :", t.count())
print("tx_id distincts:", t.select("tx_id").distinct().count())
spark.sql("SELECT committed_at, operation FROM lake.bronze.transactions.snapshots "
          "ORDER BY committed_at DESC LIMIT 5").show(truncate=False)
