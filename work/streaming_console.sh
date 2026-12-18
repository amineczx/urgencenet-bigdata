#!/bin/bash
# Lance le sink console (Partie 4) sur le cluster Spark. Usage : bash streaming_console.sh
cd "$(dirname "$0")"
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  streaming_console.py
