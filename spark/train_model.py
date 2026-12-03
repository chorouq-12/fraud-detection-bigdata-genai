"""Partie 3 (phase 1 du TP5, "le cerveau") : entraînement Spark MLlib sur les données froides HDFS."""
import json, os, time
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from common import CFG, NUM_FEATURES, build_stats, add_features, write_mongo

HDFS, SELECT_BY, OUT = CFG["hdfs"]["base"], CFG["ml"]["select_by"], CFG["ml"]["output_dir"]

spark = SparkSession.builder.appName("fraud-ml").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
raw = spark.read.parquet(f"{HDFS}/transactions")

# Statistiques de référence : sauvegardées sur HDFS pour être rejouées à l'identique en streaming (scoring_stream.py)
acct, typ = build_stats(raw)
acct.write.mode("overwrite").parquet(f"{HDFS}/ref/account_stats")
typ.write.mode("overwrite").parquet(f"{HDFS}/ref/type_stats")
df = add_features(raw, spark.read.parquet(f"{HDFS}/ref/account_stats"), spark.read.parquet(f"{HDFS}/ref/type_stats")).cache()

# Déséquilibre de classes : pondération inverse de la fréquence
cnt = {r["label"]: r["count"] for r in df.groupBy("label").count().collect()}
pos, neg = cnt.get(1.0, 0), cnt.get(0.0, 0)
print(f"[ml] {pos} fraudes / {neg} légitimes ({100.0 * pos / max(pos + neg, 1):.3f} %)")
df = df.withColumn("weight", F.when(F.col("label") == 1.0, neg / max(pos, 1)).otherwise(1.0))
train, test = df.randomSplit([0.8, 0.2], seed=42)

# Pipeline = Transformers (indexer, encoder, assembler) + Estimator final : une seule "usine" rejouable
indexer = StringIndexer(inputCol="type", outputCol="type_idx", handleInvalid="keep")
ohe = OneHotEncoder(inputCols=["type_idx"], outputCols=["type_vec"], dropLast=False)
asm = VectorAssembler(inputCols=NUM_FEATURES + ["type_vec"], outputCol="features", handleInvalid="keep")
type_names = [f"type_{t}" for t in indexer.fit(df).labels] + ["type_unknown"]
feature_names = NUM_FEATURES + type_names

models = {
    "LogisticRegression": LogisticRegression(featuresCol="features", labelCol="label", weightCol="weight", maxIter=50, regParam=0.01),
    "RandomForest": RandomForestClassifier(featuresCol="features", labelCol="label", weightCol="weight", numTrees=100, maxDepth=8, seed=42),
}

def evaluate(preds):
    ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
    c = {(r["label"], r["prediction"]): r["count"] for r in preds.groupBy("label", "prediction").count().collect()}
    tp, fn, fp, tn = c.get((1.0, 1.0), 0), c.get((1.0, 0.0), 0), c.get((0.0, 1.0), 0), c.get((0.0, 0.0), 0)
    rec, prec = tp / max(tp + fn, 1), tp / max(tp + fp, 1)
    return {"areaUnderROC": ev.setMetricName("areaUnderROC").evaluate(preds), "areaUnderPR": ev.setMetricName("areaUnderPR").evaluate(preds),
            "recall": rec, "precision": prec, "f1": 2 * rec * prec / max(rec + prec, 1e-9),
            "confusion_matrix": {"TP": tp, "FN": fn, "FP": fp, "TN": tn}}

results, fitted = {}, {}
for name, clf in models.items():
    pm = Pipeline(stages=[indexer, ohe, asm, clf]).fit(train)
    results[name] = evaluate(pm.transform(test))
    fitted[name] = pm
    print(f"\n=== {name} ===\n" + json.dumps(results[name], indent=2))

best = max(results, key=lambda k: results[k][SELECT_BY])
best_model, last = fitted[best], fitted[best].stages[-1]
print(f"\n[ml] Meilleur modèle selon {SELECT_BY} : {best}")
w = last.featureImportances.toArray() if best == "RandomForest" else [abs(c) for c in last.coefficients.toArray()]
results.update(best_model=best, selected_by=SELECT_BY, dataset={"fraud": pos, "legit": neg},
               top_features=[{"feature": f, "weight": float(x)} for f, x in sorted(zip(feature_names, w), key=lambda t: -t[1])[:10]])
os.makedirs(OUT, exist_ok=True)
json.dump(results, open(f"{OUT}/metrics_ml.json", "w"), indent=2)

# Versioning du modèle (cours 5.3) : une version horodatée + l'alias "best" utilisé par le streaming
version = time.strftime("%Y%m%d_%H%M%S")
best_model.write().overwrite().save(f"{HDFS}/models/fraud_{version}")
best_model.write().overwrite().save(f"{HDFS}/models/best_fraud_model")
print(f"[ml] modèle sauvegardé : {HDFS}/models/fraud_{version} (+ alias best_fraud_model)")

# Alertes sur le jeu de test -> MongoDB (consommées par l'agent IA)
scored = (best_model.transform(test).withColumn("fraud_probability", vector_to_array("probability")[1])
          .filter("prediction = 1.0").orderBy(F.desc("fraud_probability")).limit(200)
          .select(F.col("tx_id").alias("_id"), "tx_id", "step", "hour_of_day", "type", "amount", "nameOrig", "nameDest",
                  "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest", "isFraud", "errorBalanceOrig",
                  "errorBalanceDest", "orig_drained", "amount_dev", "amount_z", "acct_hourly_rate", "acct_tx_count",
                  "fraud_probability", F.date_format("event_time", "yyyy-MM-dd HH:mm:ss").alias("event_time"),
                  F.lit(best).alias("model"), F.lit("batch").alias("source")))
write_mongo(scored, "fraud_alerts", mode="overwrite")
print(f"[ml] {scored.count()} alertes écrites dans MongoDB (collection fraud_alerts)")
