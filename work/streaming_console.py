# UrgenceNet.ma | Jalon 2 - Partie 4 : sink console (append puis complete) sur le topic Kafka "urgences"
# Lancement (terminal JupyterLab, producteur actif) : bash streaming_console.sh
import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

spark = (SparkSession.builder.appName("UrgenceNet-Jalon2-Console")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("visit_id", StringType()), StructField("patient_id", StringType()),
    StructField("facility_id", StringType()), StructField("city", StringType()),
    StructField("status", StringType()), StructField("priority", IntegerType()),
    StructField("wait_minutes", IntegerType()), StructField("department", StringType()),
    StructField("desk_id", StringType()), StructField("transfer_to", StringType()),
    StructField("event_time", TimestampType()),
])

events = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:9092").option("subscribe", "urgences")
          .option("startingOffsets", "latest").option("failOnDataLoss", "false").load()
          .select(F.from_json(F.col("value").cast("string"), schema).alias("e")).select("e.*"))

# 1. Flux brut typé -> console, outputMode append, micro-batch toutes les 10 s
print("\n##### Requête 1 : flux brut (console, append) #####", flush=True)
q1 = (events.select("visit_id", "facility_id", "city", "status", "priority", "wait_minutes", "event_time")
      .writeStream.format("console").outputMode("append").option("truncate", "false").option("numRows", 5)
      .trigger(processingTime="10 seconds").queryName("console_flux_brut").start())
time.sleep(45)
q1.stop()

# 2. Passages (TRIAGED) par ville et par priorité -> console, outputMode complete
print("\n##### Requête 2 : passages par ville et priorité (console, complete) #####", flush=True)
q2 = (events.filter(F.col("status") == "TRIAGED").groupBy("city", "priority").count()
      .orderBy("city", "priority")
      .writeStream.format("console").outputMode("complete").option("truncate", "false").option("numRows", 8)
      .trigger(processingTime="10 seconds").queryName("console_ville_priorite").start())
time.sleep(45)
q2.stop()
spark.stop()
