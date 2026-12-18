# Projet UrgenceNet.ma | Pipeline Big Data (EMSI 5DDSIR-G4)

**Binôme :** Mohamed Amine Bahadi & Fatima Zahrae Moutaoukil  
**Module :** Écosystème Big Data 2 — 5DDSIR-G04

## Stack technique et versions
- **Apache Spark :** `3.5.3` (1 Master + 2 Workers Standalone, 4 vCPU, 4 Go RAM)
- **Apache Kafka :** `3.8.0` (mode KRaft sans ZooKeeper, topic `urgences` à 3 partitions)
- **MinIO :** stockage objet compatible S3 (bucket `lake` structuré en couches `bronze/`, `silver/`, `gold/`)
- **Connecteurs Spark :** `org.apache.hadoop:hadoop-aws:3.3.4`, `com.amazonaws:aws-java-sdk-bundle:1.12.262`
- **Jalon 2 :** `spark-sql-kafka-0-10_2.12:3.5.3`, Delta Lake `delta-spark_2.12:3.2.0`, GraphFrames `graphframes-spark3_2.12:0.9.3` (+ module Python `graphframes==0.6`), GraphX (Scala)
- **Environnement :** JupyterLab + PySpark (Python 3)

## Architecture du dépôt
- `docker-compose.yml` : déploiement du cluster (Kafka, Spark Master, 2 Workers, MinIO, Jupyter)
- `work/producer.py` : générateur d'événements d'urgences (`--mode file` et `--mode kafka`)
- `work/facilities.json` : référentiel des 40 établissements hospitaliers
- `work/jalon1_batch_urgencenet.ipynb` : notebook PySpark des Parties 1, 2 (RDD) et 3 (Spark SQL / DataFrames / Parquet)
- `work/jalon2_streaming_gold_graphes.ipynb` : notebook PySpark des Parties 4 (Structured Streaming), 5 (Gold Delta Lake) et 6 (GraphFrames)
- `work/graphx_transferts.scala` et `work/graphx_transferts.sh` : Datasets typés et GraphX en Scala (Partie 6)

## Lancement du projet (Jalon 1)
1. Démarrer l'infrastructure Docker :
   ```bash
   docker compose up -d
   ```

## Lancement du Jalon 2
1. Relancer la stack si le `docker-compose.yml` a changé (installation de GraphFrames dans Jupyter) :
   ```bash
   docker compose up -d --force-recreate jupyter
   ```
2. Le notebook du Jalon 1 doit avoir été exécuté une fois (couche `silver/urgences_history/` présente dans MinIO).
3. Dans un terminal JupyterLab, lancer le producteur temps réel :
   ```bash
   cd /opt/spark/work-dir && python3 producer.py --mode kafka --rate 20
   ```
4. Ouvrir `jalon2_streaming_gold_graphes.ipynb` et exécuter les cellules dans l'ordre (la Partie 4 observe le flux pendant 4 minutes).
5. Partie GraphX en Scala, dans un terminal JupyterLab :
   ```bash
   cd /opt/spark/work-dir && bash graphx_transferts.sh
   ```

### Organisation du Data Lake après le Jalon 2
- `bronze/stream/urgences/` : messages Kafka bruts (Parquet, partitionné par `ingest_date`)
- `silver/urgences_stream/` : événements temps réel dédoublonnés (Parquet, partitionné par `city`)
- `gold/flux_arrivees_5min/`, `gold/alertes_attente/` : tables Delta alimentées en continu (MERGE dans `foreachBatch`)
- `gold/kpi_etablissement/`, `gold/kpi_ville_jour/`, `gold/transferts/`, `gold/graphe_centralite/` : tables Delta batch
- `gold/graphx_centralite/` : résultats GraphX (Parquet)
- `checkpoints/` : checkpoints des requêtes streaming

### Compléments du Jalon 2 (cahier des charges)
- `work/streaming_console.sh` : sink console (modes append et complete), Partie 4
- `work/streaming_fenetres.sh [secondes]` : jointure stream-static (wait_band), Silver `urgences_clean`, fenêtres tumbling / sliding / session, Gold Delta `kpi_facility_10min` (relancer le script reprend au checkpoint)
- `work/p5_controle.sh "étiquette"` : comptages avant / après redémarrage, `DESCRIBE HISTORY`, offsets du checkpoint
- `work/graphe_anomalies.sh` : graphe patients / établissements / services, contrôles, anomalies, export Parquet par groupe dans `gold/graph_analysis/`
- `work/graphe_visualisation.py` : sous-graphe des transferts (NetworkX / Matplotlib), image `sous_graphe_transferts.png`
- `captures_jalon2/` : captures d'écran du rapport
