#!/bin/bash
# Partie 6 : graphe élargi (patients, établissements, services), anomalies, exports Parquet. Usage : bash graphe_anomalies.sh
cd "$(dirname "$0")"
/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,io.graphframes:graphframes-spark3_2.12:0.9.3 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  graphe_anomalies.py
