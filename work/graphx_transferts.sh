#!/bin/bash
# Lance la partie GraphX (Scala) du Jalon 2 sur le cluster Spark du projet.
# Usage (terminal JupyterLab) : bash graphx_transferts.sh
cd "$(dirname "$0")"
/opt/spark/bin/spark-shell \
  --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.sql.shuffle.partitions=8 \
  -i graphx_transferts.scala
