"""Partie 1 - Spark Structured Streaming : Kafka -> nettoyage/typage -> HDFS (Parquet) + métriques temps réel (MongoDB)."""
from pyspark.sql import SparkSession, functions as F
from common import CFG, read_kafka, parse_clean, write_mongo

HDFS, CKPT = CFG["hdfs"]["base"], CFG["hdfs"]["checkpoints"]

spark = (SparkSession.builder.appName("fraud-streaming")
         .config("spark.sql.shuffle.partitions", "4").config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

clean = parse_clean(read_kafka(spark))            # table infinie typée et nettoyée

# ---- Sink 1 : Data Lake HDFS en Parquet (colonnaire, compressé, partitionné par jour) ----
q_parquet = (clean.writeStream.format("parquet").outputMode("append")
             .option("path", f"{HDFS}/transactions").option("checkpointLocation", f"{CKPT}/transactions")
             .partitionBy("dt").trigger(processingTime="10 seconds").start())

# ---- Sink 2 : métriques temps réel (fenêtre 1 min, mode update) -> MongoDB par upsert ----
per_min = (clean.groupBy(F.window("event_time", "1 minute"), "type")
           .agg(F.count("*").alias("nb_tx"), F.sum("amount").alias("total_amount"), F.sum("isFraud").alias("nb_fraud"))
           .select(F.col("window.start").cast("string").alias("window_start"), F.col("window.end").cast("string").alias("window_end"),
                   "type", "nb_tx", "total_amount", "nb_fraud")
           .withColumn("_id", F.concat_ws("|", "window_start", "type")))
q_min = (per_min.writeStream.outputMode("update").foreachBatch(lambda df, _id: write_mongo(df, "metrics_per_minute"))
         .option("checkpointLocation", f"{CKPT}/metrics_minute").trigger(processingTime="10 seconds").start())

# ---- Sink 3 : cumul par type (montant total par type) ----
by_type = (clean.groupBy("type").agg(F.count("*").alias("nb_tx"), F.sum("amount").alias("total_amount"), F.sum("isFraud").alias("nb_fraud"))
           .withColumn("_id", F.col("type")))
q_type = (by_type.writeStream.outputMode("update").foreachBatch(lambda df, _id: write_mongo(df, "metrics_by_type"))
          .option("checkpointLocation", f"{CKPT}/metrics_type").trigger(processingTime="10 seconds").start())

# ---- Console : suivi en direct pour la démo ----
q_console = (per_min.drop("_id").writeStream.outputMode("update").format("console").option("truncate", "false")
             .option("numRows", 10).option("checkpointLocation", f"{CKPT}/console").trigger(processingTime="30 seconds").start())

spark.streams.awaitAnyTermination()
