# Contrôle Partie 5 : comptages Silver / Gold, historique Delta, offsets du checkpoint (preuve de reprise)
import sys
from pyspark.sql import SparkSession, functions as F
spark = (SparkSession.builder.appName("UrgenceNet-Jalon2-Controle")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
LAKE = "s3a://lake"
etiquette = sys.argv[1] if len(sys.argv) > 1 else "controle"
print(f"##### {etiquette} #####")
s = spark.read.parquet(f"{LAKE}/silver/urgences_clean")
total = s.count(); uniques = s.select("visit_id", "status").distinct().count()
print(f"Silver urgences_clean : {total} lignes | couples (visit_id, status) distincts : {uniques} | doublons : {total - uniques}")
k = spark.read.format("delta").load(f"{LAKE}/gold/kpi_facility_10min")
print(f"Gold kpi_facility_10min : {k.count()} lignes, passages cumulés = {k.agg(F.sum('passages')).first()[0]}")
print("=== DESCRIBE HISTORY (Delta Gold kpi_facility_10min) ===")
(spark.sql(f"DESCRIBE HISTORY delta.`{LAKE}/gold/kpi_facility_10min`")
 .select("version", "timestamp", "operation", F.col("operationMetrics.numTargetRowsInserted").alias("inserted"),
         F.col("operationMetrics.numTargetRowsUpdated").alias("updated"))
 .orderBy(F.desc("version")).show(8, truncate=False))
print("=== Checkpoint Structured Streaming : dernier fichier d'offsets de p5_silver ===")
off = spark.read.text(f"{LAKE}/checkpoints/p5_silver/offsets/*").withColumn("f", F.input_file_name())
fichiers = sorted({r.f for r in off.select("f").distinct().collect()}, key=lambda x: int(x.split("/")[-1]))
last = fichiers[-1]
print("batch", last.split("/")[-1], "->", [r.value for r in spark.read.text(last).collect()][-1])
print("=== Fenêtre session (inactivité 5 min) par desk_id, calculée en batch sur la Silver ===")
(s.filter((F.col("status") == "TRIAGED") & F.col("desk_id").isNotNull())
 .groupBy(F.session_window("evt_time", "5 minutes"), "desk_id")
 .agg(F.count("*").alias("triages"))
 .select(F.col("session_window.start").alias("debut"), F.col("session_window.end").alias("fin"), "desk_id", "triages")
 .withColumn("duree_min", F.round((F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60.0 - 5, 1))
 .orderBy(F.desc("duree_min")).show(6, truncate=False))
spark.stop()
