"""Partie 2 - HDFS (Parquet) -> Data Lab MongoDB : modèle graphe (nodes = comptes, edges = transactions agrégées)."""
from pyspark.sql import SparkSession, functions as F
from common import CFG, write_mongo

HDFS = CFG["hdfs"]["base"]
MAX_EDGES = int(CFG["ml"]["max_edges"])            # taille max du graphe exporté (hors arêtes frauduleuses)

spark = SparkSession.builder.appName("extract-graph").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = spark.read.parquet(f"{HDFS}/transactions")      # lecture colonnaire : seules les colonnes utiles sont lues

edges = (df.groupBy("nameOrig", "nameDest")
         .agg(F.count("*").alias("n_tx"), F.round(F.sum("amount"), 2).alias("total_amount"),
              F.sum("isFraud").alias("n_fraud"), F.collect_set("type").alias("types"))
         .withColumn("fraud_ratio", F.round(F.col("n_fraud") / F.col("n_tx"), 3))
         .withColumnRenamed("nameOrig", "source").withColumnRenamed("nameDest", "target")).cache()

# Degrés calculés sur le graphe COMPLET (avant sélection) pour ne pas biaiser la centralité
out = edges.groupBy("source").agg(F.countDistinct("target").alias("out_degree"), F.sum("total_amount").alias("total_sent"),
                                  F.sum("n_fraud").alias("n_fraud_sent")).withColumnRenamed("source", "id")
inn = edges.groupBy("target").agg(F.countDistinct("source").alias("in_degree"), F.sum("total_amount").alias("total_received"),
                                  F.sum("n_fraud").alias("n_fraud_received")).withColumnRenamed("target", "id")
nodes_all = (out.join(inn, "id", "full_outer")
             .fillna(0, subset=["out_degree", "in_degree", "n_fraud_sent", "n_fraud_received"])
             .fillna(0.0, subset=["total_sent", "total_received"])
             .withColumn("kind", F.when(F.col("id").startswith("M"), "merchant").otherwise("customer")))

# Sélection : toutes les arêtes frauduleuses + les plus gros flux
sel = edges.filter("n_fraud > 0").unionByName(edges.orderBy(F.desc("total_amount")).limit(MAX_EDGES)).dropDuplicates(["source", "target"]).cache()
ids = sel.select(F.col("source").alias("id")).union(sel.select(F.col("target").alias("id"))).distinct()
nodes = nodes_all.join(ids, "id", "inner").withColumn("_id", F.col("id"))
sel = sel.withColumn("_id", F.concat_ws("|", "source", "target"))

write_mongo(nodes, "nodes", mode="overwrite")
write_mongo(sel, "edges", mode="overwrite")
print(f"[extract] {nodes.count()} noeuds, {sel.count()} arêtes écrits dans MongoDB (base 'fraud')")
print("[extract] Top 5 hubs (in_degree) parmi les comptes recevant de la fraude :")
nodes.filter("n_fraud_received > 0").orderBy(F.desc("in_degree")).select("id", "in_degree", "total_received", "n_fraud_received").show(5, False)
