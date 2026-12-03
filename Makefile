# Packages identiques à ceux du cours (Kafka 3.5.0 + connecteur MongoDB 10.3.0, cf. TP5)
PKGS = org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0
SUBMIT = docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.jars.ivy=/tmp/ivy \
  --driver-memory 1g --executor-memory 1g --total-executor-cores 2 --packages $(PKGS)
JOBS = /opt/spark/work-dir

up:        ## démarre le cluster + dossiers HDFS
	docker compose up -d --build
	sleep 25
	docker exec namenode hdfs dfs -mkdir -p /datalake /checkpoints
test:      ## tests unitaires (simulateur)
	python3 -m unittest discover -s tests -v
stream:    ## Partie 1 : Kafka -> HDFS Parquet + métriques MongoDB (Ctrl+C pour arrêter)
	$(SUBMIT) $(JOBS)/streaming_job.py
produce:   ## Partie 1 : producteur Kafka (depuis l'hôte)
	python3 producer/kafka_producer.py --n 200000 --rate 0
extract:   ## Partie 2 : HDFS -> MongoDB (nodes / edges)
	$(SUBMIT) $(JOBS)/extract_to_mongo.py
export:    ## Partie 2 : MongoDB -> CSV Gephi
	python3 spark/export_gephi.py --out output/gephi
train:     ## Partie 3, phase 1 : entraînement MLlib (batch)
	$(SUBMIT) $(JOBS)/train_model.py
score:     ## Partie 3, phase 2 : scoring temps réel (modèle chargé depuis HDFS)
	$(SUBMIT) $(JOBS)/scoring_stream.py
agent:     ## Partie 4 : agent IA (LLM_PROVIDER=ollama|openai|mock)
	python3 agent/fraud_agent.py --limit 5
down:
	docker compose down
