# Projet UrgenceNet.ma | Pipeline Big Data (EMSI 5DDSIR-G4)

**Binôme :** Mohamed Amine Bahadi & Fatima Zahrae Moutaoukil  
**Module :** Écosystème Big Data 2 — 5DDSIR-G04

## Stack technique et versions
- **Apache Spark :** `3.5.3` (1 Master + 2 Workers Standalone, 4 vCPU, 4 Go RAM)
- **Apache Kafka :** `3.8.0` (mode KRaft sans ZooKeeper, topic `urgences` à 3 partitions)
- **MinIO :** stockage objet compatible S3 (bucket `lake` structuré en couches `bronze/`, `silver/`, `gold/`)
- **Connecteurs Spark :** `org.apache.hadoop:hadoop-aws:3.3.4`, `com.amazonaws:aws-java-sdk-bundle:1.12.262`
- **Environnement :** JupyterLab + PySpark (Python 3)

## Architecture du dépôt
- `docker-compose.yml` : déploiement du cluster (Kafka, Spark Master, 2 Workers, MinIO, Jupyter)
- `work/producer.py` : générateur d'événements d'urgences (`--mode file` et `--mode kafka`)
- `work/facilities.json` : référentiel des 40 établissements hospitaliers
- `work/jalon1_batch_urgencenet.ipynb` : notebook PySpark des Parties 1, 2 (RDD) et 3 (Spark SQL / DataFrames / Parquet)

## Lancement du projet (Jalon 1)
1. Démarrer l'infrastructure Docker :
   ```bash
   docker compose up -d
