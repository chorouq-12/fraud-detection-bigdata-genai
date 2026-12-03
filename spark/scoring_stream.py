"""Partie 3 (phase 2 du TP5, "l'action") : scoring temps réel. Kafka -> modèle chargé depuis HDFS -> alertes MongoDB."""
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from common import CFG, read_kafka, parse_clean, add_features, write_mongo

HDFS, CKPT = CFG["hdfs"]["base"], CFG["hdfs"]["checkpoints"]
spark = SparkSession.builder.appName("fraud-scoring-stream").config("spark.sql.shuffle.partitions", "4").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Tables de référence statiques (calculées en batch) jointes au flux : stream-static join, sans contrainte de temps
acct = spark.read.parquet(f"{HDFS}/ref/account_stats")
typ = spark.read.parquet(f"{HDFS}/ref/type_stats")
model = PipelineModel.load(f"{HDFS}/models/best_fraud_model")

feat = add_features(parse_clean(read_kafka(spark), dedup=False), acct, typ)
scored = model.transform(feat).withColumn("fraud_probability", vector_to_array("probability")[1])
alerts = (scored.filter("prediction = 1.0")
          .select(F.col("tx_id").alias("_id"), "tx_id", "step", "hour_of_day", "type", "amount", "nameOrig", "nameDest",
                  "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest", "isFraud", "errorBalanceOrig",
                  "errorBalanceDest", "orig_drained", "amount_dev", "amount_z", "acct_hourly_rate", "acct_tx_count",
                  "fraud_probability", F.date_format("event_time", "yyyy-MM-dd HH:mm:ss").alias("event_time"),
                  F.lit("stream").alias("source")))

def sink(batch_df, batch_id):
    n = batch_df.count()
    print(f"[scoring] micro-batch {batch_id} : {n} alerte(s)")
    if n:
        write_mongo(batch_df, "fraud_alerts")          # upsert sur _id = tx_id (idempotent)

(alerts.writeStream.outputMode("append").foreachBatch(sink)
 .option("checkpointLocation", f"{CKPT}/scoring").trigger(processingTime="10 seconds").start().awaitTermination())
