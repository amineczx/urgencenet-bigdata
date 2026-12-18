# UrgenceNet.ma | Jalon 2 - Partie 5 : pipeline de production Spark-Kafka
# Nettoyage + jointure stream-static (wait_band) -> Silver ; fenêtres tumbling / sliding / session ; Gold Delta.
# Usage : bash streaming_fenetres.sh [durée_en_secondes]   (producteur actif dans un autre terminal)
# Relancer le script reprend au dernier offset enregistré dans les checkpoints (s3a://lake/checkpoints/p5_*).
import sys
import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

DUREE = int(sys.argv[1]) if len(sys.argv) > 1 else 120
LAKE = "s3a://lake"
CKPT = f"{LAKE}/checkpoints"
SILVER_CLEAN = f"{LAKE}/silver/urgences_clean"
KPI_10MIN = f"{LAKE}/gold/kpi_facility_10min"

spark = (SparkSession.builder.appName("UrgenceNet-Jalon2-Partie5")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("visit_id", StringType()), StructField("patient_id", StringType()),
    StructField("facility_id", StringType()), StructField("city", StringType()),
    StructField("status", StringType()), StructField("priority", IntegerType()),
    StructField("wait_minutes", IntegerType()), StructField("department", StringType()),
    StructField("desk_id", StringType()), StructField("transfer_to", StringType()),
    StructField("event_time", TimestampType()),
])
fac_schema = StructType([
    StructField("facility_id", StringType()), StructField("name", StringType()), StructField("city", StringType()),
    StructField("hospital_group", StringType()), StructField("type", StringType()), StructField("beds", IntegerType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
])
facilities = (spark.read.schema(fac_schema).option("multiline", "true").json(f"{LAKE}/bronze/history/facilities.json")
              .select("facility_id", "name", "type", "hospital_group"))

raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "urgences").option("startingOffsets", "latest").option("failOnDataLoss", "false").load())
events = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"), F.col("timestamp").alias("kafka_ts"))
          .select("e.*", "kafka_ts")
          # Le producteur simule les statuts suivants dans le futur : on plafonne à l'heure de réception Kafka
          # pour que le watermark ne saute pas en avant et n'écarte pas les arrivées.
          .withColumn("evt_time", F.least(F.col("event_time"), F.col("kafka_ts"))))

wait_band = (F.when(F.col("wait_minutes").isNull(), F.lit(None))
             .when(F.col("wait_minutes") < 15, "court")
             .when(F.col("wait_minutes") <= 45, "moyen").otherwise("long"))

# 1. Silver : dédoublonnage (watermark) + jointure stream-static avec le référentiel + wait_band
silver = (events.withWatermark("kafka_ts", "2 minutes")
          .dropDuplicatesWithinWatermark(["visit_id", "status"])
          .join(F.broadcast(facilities), "facility_id", "left")
          .withColumn("wait_band", wait_band)
          .withColumn("event_date", F.to_date("evt_time")))
q_silver = (silver.writeStream.format("parquet").option("path", SILVER_CLEAN)
            .option("checkpointLocation", f"{CKPT}/p5_silver").partitionBy("city", "event_date")
            .outputMode("append").trigger(processingTime="10 seconds").queryName("p5_silver_clean").start())

# 2. Fenêtre tumbling 10 min par établissement : passages (ARRIVED) et délai moyen (CARE_STARTED) -> Delta Gold
tumbling = (events.join(F.broadcast(facilities.select("facility_id", "hospital_group")), "facility_id", "left")
            .withWatermark("evt_time", "10 minutes")
            .groupBy(F.window("evt_time", "10 minutes"), "facility_id", "city", "hospital_group")
            .agg(F.approx_count_distinct(F.when(F.col("status") == "ARRIVED", F.col("visit_id")), 0.01).alias("passages"),
                 F.round(F.avg(F.when(F.col("status") == "CARE_STARTED", F.col("wait_minutes"))), 2).alias("delai_moyen_min"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "facility_id", "city", "hospital_group", "passages", "delai_moyen_min"))

def upsert_kpi(batch_df, batch_id):
    batch_df.createOrReplaceTempView("kpi_batch")
    if not spark._jvm.io.delta.tables.DeltaTable.isDeltaTable(spark._jsparkSession, KPI_10MIN):
        batch_df.write.format("delta").mode("overwrite").save(KPI_10MIN)
        return
    batch_df.sparkSession.sql(f"""MERGE INTO delta.`{KPI_10MIN}` t USING kpi_batch s
        ON t.window_start = s.window_start AND t.facility_id = s.facility_id
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

q_tumbling = (tumbling.writeStream.foreachBatch(upsert_kpi).option("checkpointLocation", f"{CKPT}/p5_kpi_10min")
              .outputMode("update").trigger(processingTime="15 seconds").queryName("p5_tumbling_10min").start())

# 3. Fenêtre sliding : 10 min glissant toutes les 5 min, taux de cas prioritaires (priorité 1-2 parmi TRIAGED)
sliding = (events.filter(F.col("status") == "TRIAGED").withWatermark("evt_time", "10 minutes")
           .groupBy(F.window("evt_time", "10 minutes", "5 minutes"), "facility_id")
           .agg(F.count("*").alias("triages"),
                F.round(F.sum(F.when(F.col("priority") <= 2, 1).otherwise(0)) / F.count("*") * 100, 1).alias("taux_prioritaires_pct"))
           .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"), "facility_id", "triages", "taux_prioritaires_pct"))

def show_sliding(df, bid):
    print(f"\n=== Sliding 10 min / pas 5 min : taux de cas prioritaires (micro-batch {bid}) ===", flush=True)
    df.orderBy(F.desc("triages"), "debut").show(6, truncate=False)

q_sliding = (sliding.writeStream.foreachBatch(show_sliding).option("checkpointLocation", f"{CKPT}/p5_sliding")
             .outputMode("update").trigger(processingTime="30 seconds").queryName("p5_sliding_10_5").start())

# 4. Fenêtre session : inactivité de 5 min par poste de triage (desk_id) -> durée de la session d'activité
session = (events.filter((F.col("status") == "TRIAGED") & F.col("desk_id").isNotNull())
           .withWatermark("evt_time", "1 minute")
           .groupBy(F.session_window("evt_time", "5 minutes"), "desk_id")
           .agg(F.count("*").alias("triages"))
           .select(F.col("session_window.start").alias("debut"), F.col("session_window.end").alias("fin"), "desk_id", "triages")
           .withColumn("duree_min", F.round((F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60.0 - 5, 1)))

def show_session(df, bid):
    # Mode append obligatoire pour session_window : une session n'est émise qu'une fois close (watermark dépassé)
    n = df.count()
    print(f"\n=== Session (inactivité 5 min) par desk_id : {n} session(s) close(s) (micro-batch {bid}) ===", flush=True)
    if n:
        df.orderBy(F.desc("duree_min")).show(6, truncate=False)
        df.write.format("delta").mode("append").save(f"{LAKE}/gold/sessions_triage")

q_session = (session.writeStream.foreachBatch(show_session).option("checkpointLocation", f"{CKPT}/p5_session")
             .outputMode("append").trigger(processingTime="30 seconds").queryName("p5_session_desk").start())

print(f"Requêtes actives : {[q.name for q in spark.streams.active]} | durée : {DUREE} s", flush=True)
time.sleep(DUREE)
for q in spark.streams.active:
    q.stop()
spark.stop()
