# Détection de fraude en temps réel — Big Data & IA générative

Plateforme de bout en bout qui ingère un flux de transactions bancaires, les stocke dans un Data Lake, détecte la fraude avec Spark MLlib (en batch et en temps réel) et utilise un **agent LLM** pour expliquer chaque alerte au conseiller et rédiger l'email au client.

Projet réalisé en binôme dans le cadre du titre RNCP *Expert en ingénierie des données* (École Hexagone, Bloc 1 — Big Data et IA avec Spark et Hadoop).

**Stack :** Python · Kafka · Spark 3.5 (Structured Streaming, MLlib) · HDFS / Parquet · MongoDB · Gephi · Ollama (Llama 3) / GPT-4o · Docker Compose

## Ce que fait le projet

| Étape | Ce qui est fait | Fichiers |
|---|---|---|
| 1. Collecte et streaming | Simulateur de transactions de type PaySim (scénarios victime → compte mule → cash-out) publié dans Kafka ; Spark Structured Streaming nettoie, enrichit et déduplique (watermark) puis écrit en Parquet partitionné sur HDFS ; métriques par minute et par type dans MongoDB | `producer/`, `spark/streaming_job.py`, `spark/common.py` |
| 2. Analyse de réseau | Graphe émetteurs → destinataires (degrés, flux, fraudes) dans MongoDB, exporté vers Gephi pour repérer les comptes mules (hubs) | `spark/extract_to_mongo.py`, `spark/export_gephi.py` |
| 3. Machine learning | Feature engineering commun batch / streaming, pipeline MLlib, régression logistique vs Random Forest, gestion du déséquilibre de classes, sélection sur AUC-PR, modèle versionné sur HDFS puis scoring en temps réel depuis Kafka | `spark/train_model.py`, `spark/scoring_stream.py` |
| 4. Agent IA générative | Pour chaque alerte : motifs de risque + contexte réseau → LLM (sortie JSON) → explication pour le conseiller et email client | `agent/fraud_agent.py` |

## Agent LLM et garde-fous

- **LLM au choix** par variable d'environnement : Llama 3 en local via Ollama (aucune donnée bancaire envoyée à l'extérieur), GPT-4o via API, ou mode `mock` sans LLM.
- **Sortie structurée** : JSON validé (`explication_conseiller`, `email_objet`, `email_corps`), avec un gabarit de repli si le LLM est indisponible ou si sa réponse est invalide.
- **Garde-fous dans le prompt** : aucun lien cliquable (anti-phishing), jamais de demande de code ou de mot de passe, pas d'accusation de fraude (« opération inhabituelle »), rien d'inventé hors des données fournies, score du modèle non communiqué au client, comptes masqués.

## Architecture

Pipeline complet : **Kafka → Spark Streaming → HDFS (Parquet) → MongoDB → Gephi**, puis **Spark MLlib** (fraude) et **agent LLM** (explication conseiller + email client).

```
producer ──► Kafka ──► Spark Streaming ──► HDFS /datalake/transactions (Parquet, partitionné par jour)
                              └──► MongoDB (metrics_per_minute, metrics_by_type)
HDFS ──► extract_to_mongo.py ──► MongoDB (nodes, edges) ──► export_gephi.py ──► Gephi
HDFS ──► train_model.py (LogReg vs RF) ──► modèle HDFS ──► scoring_stream.py (Kafka) ──► MongoDB (fraud_alerts) ──► fraud_agent.py (LLM) ──► emails
```

## Prérequis
Docker + Docker Compose (≈ 8 Go de RAM pour Docker ; images officielles du cours : apache/spark:3.5.0), Python 3.10+, Gephi 0.10 (hôte).
`pip install -r requirements.txt` (producteur, export Gephi, agent sur l'hôte).

## Exécution pas à pas
```bash
make up                      # 1. cluster (Kafka, HDFS, Spark, MongoDB, Kafdrop, Mongo-Express) + dossiers HDFS
make test                    #    tests unitaires du simulateur
make stream                  # 2. (terminal 1) Spark Streaming : laisser tourner
make produce                 # 3. (terminal 2) 200 000 transactions JSON dans Kafka
#    -> attendre la fin, vérifier HDFS (:9870) et Mongo-Express (:8082), puis Ctrl+C sur make stream
make extract                 # 4. HDFS -> MongoDB (graphe nodes/edges)
make export                  # 5. MongoDB -> output/gephi/{nodes,edges}.csv  (à ouvrir dans Gephi)
make train                   # 6. MLlib batch : output/metrics_ml.json, modèle sur HDFS, alertes MongoDB
make score                   # 7. (terminal 1) scoring temps réel ; relancer make produce (terminal 2) pour voir des alertes live
docker compose --profile llm up -d ollama && docker exec ollama ollama pull llama3
make agent                   # 8. agent IA (LLM_PROVIDER=openai OPENAI_API_KEY=... pour GPT-4o ; =mock pour tester sans LLM)
```
Configuration des jobs : `spark/config.ini` (Kafka, HDFS, MongoDB, ML). Packages Spark (Kafka 3.5.0, mongo-spark-connector 10.3.0) passés via `--packages` dans le `Makefile`, comme dans le TP5 du cours.
Avec le vrai dataset PaySim : `python3 producer/kafka_producer.py --csv PS_20174392719_1491204439457_log.csv --n 500000 --rate 0`.

## Interfaces
Spark Master http://localhost:8080 · Worker :8081 · Spark UI :4040 · HDFS http://localhost:9870 · **Kafdrop http://localhost:9000** · **Mongo-Express http://localhost:8082** · MongoDB localhost:27017 (base `fraud`).

## Débogage du streaming (cours 4.6)
Les checkpoints sont sur HDFS : `docker exec namenode hdfs dfs -ls /checkpoints/transactions/offsets` et `.../commits`.
Si le plus grand numéro de `offsets` > celui de `commits` : « batch fantôme » (micro-batch planifié mais non validé). Ne jamais partager un `checkpointLocation` entre deux jobs ; après un changement de schéma, supprimer le checkpoint concerné (`hdfs dfs -rm -r /checkpoints/<job>`).

## Import dans Gephi
1. *Fichier > Importer tableur* : `nodes.csv` (Table de noeuds, séparateur virgule, `Id`/`Label`), puis `edges.csv` (Table d'arêtes, type *Directed*, `Weight`).
2. *Statistiques* : Degré moyen (Degré entrant/sortant), **Modularité**, éventuellement PageRank.
3. *Apparence* : taille = degré entrant, couleur = classe de modularité. *Disposition* : ForceAtlas 2.
4. Les comptes `C99xxxxxxx` (mules du simulateur) doivent apparaître comme hubs à fort degré entrant.

## Dépannage rapide
- Premier lancement lent : les `--packages` sont téléchargés puis mis en cache (volume `ivy_cache`).
- `make stream` ne voit pas Kafka : vérifier `docker compose ps` et que `kafka-init` a bien créé le topic.
- Erreur HDFS « could not be replicated » : attendre que le datanode soit enregistré (http://localhost:9870 > Datanodes).
- Mémoire insuffisante : réduire `--n` du producteur ou `MAX_EDGES`.
