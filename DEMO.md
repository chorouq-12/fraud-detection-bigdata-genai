# Script de démonstration (5-7 min)
1. **(30 s)** `docker compose ps` : Kafka, HDFS, Spark, MongoDB. Montrer Spark UI :8080 et HDFS UI :9870.
2. **(1 min)** `make stream` puis `make produce` : messages visibles dans Kafdrop (:9000) ; console Spark avec volume/min par type.
3. **(45 s)** HDFS UI > Browse > `/datalake/transactions/dt=...` : fichiers Parquet. Mongo-Express (:8082) : collections `metrics_by_type`, `metrics_per_minute`.
4. **(1 min)** `make extract` + `make export` ; importer dans Gephi, lancer Modularité + degré, ForceAtlas 2 : montrer les hubs mules.
5. **(1 min 30)** `make train` : AUC, rappel, matrice de confusion LogReg vs RF (`output/metrics_ml.json`) ; puis `make score` + `make produce` : alertes live dans `fraud_alerts`.
6. **(1 min 30)** `make agent` : alerte -> explication conseiller -> email client ; ouvrir `output/emails/<tx_id>.txt`.
7. **(30 s)** Conclusion : limites et perspectives.
