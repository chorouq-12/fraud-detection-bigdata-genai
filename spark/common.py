"""Briques communes : configuration .ini, schéma JSON, nettoyage, features, écriture MongoDB (connecteur officiel)."""
import configparser, os
from pyspark.sql import functions as F, types as T

CONFIG_PATH = os.getenv("APP_CONFIG", "/opt/spark/work-dir/config.ini")
CFG = configparser.ConfigParser()
CFG.read(CONFIG_PATH)

TYPES = ["PAYMENT", "CASH_IN", "CASH_OUT", "TRANSFER", "DEBIT"]

SCHEMA = T.StructType([
    T.StructField("tx_id", T.StringType()), T.StructField("step", T.IntegerType()),
    T.StructField("type", T.StringType()), T.StructField("amount", T.DoubleType()),
    T.StructField("nameOrig", T.StringType()), T.StructField("oldbalanceOrg", T.DoubleType()),
    T.StructField("newbalanceOrig", T.DoubleType()), T.StructField("nameDest", T.StringType()),
    T.StructField("oldbalanceDest", T.DoubleType()), T.StructField("newbalanceDest", T.DoubleType()),
    T.StructField("isFraud", T.IntegerType()), T.StructField("timestamp", T.StringType()),
])

NUM_FEATURES = ["amount", "log_amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest",
                "errorBalanceOrig", "errorBalanceDest", "orig_drained", "amount_to_balance", "amount_dev", "amount_z",
                "acct_hourly_rate", "acct_tx_count", "amount_vs_type", "hour_of_day"]


def read_kafka(spark):
    """Lecture du flux Kafka (la colonne value est binaire : cast en string dans parse_clean)."""
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", CFG["kafka"]["bootstrap"]).option("subscribe", CFG["kafka"]["topic"])
            .option("startingOffsets", CFG["kafka"]["starting_offsets"])
            .option("maxOffsetsPerTrigger", CFG["kafka"]["max_offsets_per_trigger"]).option("failOnDataLoss", "false").load())


def parse_clean(raw, dedup=True):
    """JSON -> colonnes typées, nettoyage, colonnes dérivées. Uniquement des fonctions natives (pas d'UDF : Catalyst optimise)."""
    parsed = (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("j"), F.col("timestamp").alias("kafka_ts"))
              .select("j.*", "kafka_ts"))
    df = (parsed.dropna(subset=["tx_id", "type", "amount", "nameOrig", "nameDest", "step"])
          .withColumn("type", F.upper(F.trim("type")))
          .filter((F.col("amount") > 0) & F.col("type").isin(TYPES))
          .fillna({"oldbalanceOrg": 0.0, "newbalanceOrig": 0.0, "oldbalanceDest": 0.0, "newbalanceDest": 0.0, "isFraud": 0})
          .withColumn("event_time", F.coalesce(F.to_timestamp("timestamp"), F.col("kafka_ts")))
          .withColumn("hour_of_day", (F.col("step") % 24).cast("int"))
          .withColumn("dt", F.to_date("event_time")))
    if dedup:
        df = df.withWatermark("event_time", "10 minutes").dropDuplicates(["tx_id", "event_time"])
    return df.select("tx_id", "step", "hour_of_day", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
                     "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud", "event_time", "dt")


def build_stats(df):
    """Statistiques de référence (historique HDFS) : comportement habituel par compte et par type."""
    acct = (df.groupBy("nameOrig")
            .agg(F.avg("amount").alias("acct_mean"), F.coalesce(F.stddev_samp("amount"), F.lit(0.0)).alias("acct_std"),
                 F.count("*").alias("acct_tx_count"), F.countDistinct("step").alias("n_steps"))
            .withColumn("acct_hourly_rate", F.col("acct_tx_count") / F.col("n_steps")).drop("n_steps"))
    typ = df.groupBy("type").agg(F.avg("amount").alias("type_mean"))
    return acct, typ


def add_features(df, acct, typ):
    """Feature engineering identique en batch (entraînement) et en streaming (jointure stream-statique)."""
    d = df.join(F.broadcast(typ), "type", "left").join(acct, "nameOrig", "left")
    return (d
            .withColumn("acct_mean", F.coalesce("acct_mean", F.col("amount")))        # compte inconnu -> écart nul
            .withColumn("acct_std", F.coalesce("acct_std", F.lit(0.0)))
            .withColumn("acct_tx_count", F.coalesce("acct_tx_count", F.lit(0)).cast("double"))
            .withColumn("acct_hourly_rate", F.coalesce("acct_hourly_rate", F.lit(0.0)))
            .withColumn("type_mean", F.coalesce("type_mean", F.col("amount")))
            .withColumn("log_amount", F.log1p("amount"))
            .withColumn("errorBalanceOrig", F.abs(F.abs(F.col("newbalanceOrig") - F.col("oldbalanceOrg")) - F.col("amount")))
            .withColumn("errorBalanceDest", F.abs(F.abs(F.col("newbalanceDest") - F.col("oldbalanceDest")) - F.col("amount")))
            .withColumn("orig_drained", ((F.col("newbalanceOrig") == 0) & (F.col("oldbalanceOrg") > 0)).cast("int"))
            .withColumn("amount_to_balance", F.col("amount") / (F.col("oldbalanceOrg") + 1.0))
            .withColumn("amount_dev", F.col("amount") - F.col("acct_mean"))            # écart à la moyenne du compte
            .withColumn("amount_z", F.col("amount_dev") / (F.col("acct_std") + 1.0))
            .withColumn("amount_vs_type", F.col("amount") / (F.col("type_mean") + 1.0))
            .withColumn("label", F.col("isFraud").cast("double")))


def write_mongo(df, collection, mode="append"):
    """Écriture via le connecteur officiel mongo-spark-connector 10.x.
    append  : upsert (operationType=replace) sur la colonne _id -> idempotent, sans doublons même en cas de rejeu ;
    overwrite : remplace la collection."""
    w = (df.write.format("mongodb").mode(mode)
         .option("connection.uri", CFG["mongo"]["uri"]).option("database", CFG["mongo"]["database"])
         .option("collection", collection))
    if mode == "append":
        w = w.option("operationType", "replace").option("idFieldList", "_id")
    w.save()
