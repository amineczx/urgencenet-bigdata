# UrgenceNet.ma | Jalon 2 - Partie 6 : graphe complet (patients, établissements, services), anomalies, export par groupe, visualisation
# Usage : bash graphe_anomalies.sh   (GraphFrames déjà utilisé dans le notebook ; ici : graphe élargi + contrôles)
from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame

spark = (SparkSession.builder.appName("UrgenceNet-Jalon2-Graphe")
         .config("spark.sql.shuffle.partitions", "8").config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sparkContext.setCheckpointDir("s3a://lake/checkpoints/graphframes")
LAKE = "s3a://lake"

ev = spark.read.parquet(f"{LAKE}/silver/urgences_history")
fac = (spark.read.option("multiline", "true").json(f"{LAKE}/bronze/history/facilities.json")
       .select("facility_id", "name", "city", "hospital_group", "type"))

# ---- 1. Sommets : préfixes P- (patients), F- (établissements), D- (services) -> aucune collision d'identifiants
v_fac = fac.select(F.col("facility_id").alias("id"), F.lit("ETABLISSEMENT").alias("type_sommet"), "hospital_group", "city", "name")
v_pat = (ev.join(fac.select("facility_id", "hospital_group"), "facility_id")
         .groupBy("patient_id").agg(F.first("hospital_group").alias("hospital_group"), F.first("city").alias("city"))
         .select(F.col("patient_id").alias("id"), F.lit("PATIENT").alias("type_sommet"), "hospital_group", "city", F.lit(None).cast("string").alias("name")))
v_dep = (ev.filter(F.col("department").isNotNull()).join(fac.select("facility_id", "hospital_group"), "facility_id")
         .select(F.concat(F.lit("D-"), F.col("facility_id"), F.lit("-"), F.regexp_replace("department", " ", "_")).alias("id"),
                 "hospital_group", "city", F.col("department").alias("name")).distinct()
         .select("id", F.lit("SERVICE").alias("type_sommet"), "hospital_group", "city", "name"))
vertices = v_fac.unionByName(v_pat).unionByName(v_dep).cache()

# ---- 2. Arêtes : ADMITTED_AT, TREATED_IN, HAS_DEPARTMENT, TRANSFERRED_TO
e_adm = (ev.filter("status = 'ARRIVED'").select(F.col("patient_id").alias("src"), F.col("facility_id").alias("dst"),
         F.lit("ADMITTED_AT").alias("relation"), "visit_id", "event_time"))
e_tre = (ev.filter("status = 'CARE_STARTED' AND department IS NOT NULL")
         .select(F.col("patient_id").alias("src"), F.concat(F.lit("D-"), "facility_id", F.lit("-"), F.regexp_replace("department", " ", "_")).alias("dst"),
                 F.lit("TREATED_IN").alias("relation"), "visit_id", "event_time"))
e_has = (v_dep.join(fac.select("facility_id", "hospital_group").withColumnRenamed("hospital_group", "g"), F.col("id").contains(F.col("facility_id")), "inner")
         .select(F.col("facility_id").alias("src"), F.col("id").alias("dst"), F.lit("HAS_DEPARTMENT").alias("relation"),
                 F.lit(None).cast("string").alias("visit_id"), F.lit(None).cast("timestamp").alias("event_time")))
e_trf = (ev.filter("status = 'TRANSFERRED' AND transfer_to IS NOT NULL")
         .select(F.col("facility_id").alias("src"), F.col("transfer_to").alias("dst"), F.lit("TRANSFERRED_TO").alias("relation"),
                 "visit_id", "event_time", "patient_id"))
edges = (e_adm.withColumn("patient_id", F.col("src")).unionByName(e_tre.withColumn("patient_id", F.col("src")))
         .unionByName(e_has.withColumn("patient_id", F.lit(None).cast("string"))).unionByName(e_trf)).cache()
g = GraphFrame(vertices, edges)

print("=== Contrôle du graphe : nombres de sommets et d'arêtes par type ===")
g.vertices.groupBy("type_sommet").count().orderBy("type_sommet").show()
g.edges.groupBy("relation").count().orderBy("relation").show()
print("=== Sommets par groupe hospitalier ===")
g.vertices.groupBy("hospital_group").pivot("type_sommet").count().orderBy("hospital_group").show()

# Cohérence : arêtes dont une extrémité n'existe pas, transferts vers soi-même
ids = vertices.select("id")
orphelines = edges.join(ids.withColumnRenamed("id", "s"), edges.src == F.col("s"), "left_anti").count() + \
             edges.join(ids.withColumnRenamed("id", "d"), edges.dst == F.col("d"), "left_anti").count()
auto_transferts = edges.filter("relation = 'TRANSFERRED_TO' AND src = dst").count()
print(f"Contrôle de cohérence : arêtes vers un sommet inexistant = {orphelines} | transferts vers soi-même = {auto_transferts}")

# ---- 3. Transferts entre groupes : autorisés uniquement vers un CHU
trf = (e_trf.join(fac.select(F.col("facility_id").alias("src"), F.col("hospital_group").alias("g_src")), "src")
       .join(fac.select(F.col("facility_id").alias("dst"), F.col("hospital_group").alias("g_dst"), F.col("type").alias("type_dst")), "dst"))
inter = trf.filter("g_src <> g_dst")
print("=== Transferts entre groupes hospitaliers (par type de destination) ===")
inter.groupBy("g_src", "g_dst", "type_dst").count().orderBy(F.desc("count")).show(8, truncate=False)
hors_chu = inter.filter("type_dst <> 'CHU'")
print(f"Transferts inter-groupes vers un non-CHU : {hors_chu.count()} sur {trf.count()} transferts ({inter.count()} inter-groupes)")

# ---- 4. Anomalies avec seuils explicites
anom_patient = (e_trf.groupBy("patient_id").agg(F.count("*").alias("nb_transferts")).filter("nb_transferts >= 4")
                .withColumn("regle", F.lit("R1 : >= 4 transferts pour un patient")).select(F.col("patient_id").alias("entite"), "regle", F.col("nb_transferts").cast("double").alias("valeur")))
recus = trf.groupBy("dst", "g_dst").agg(F.count("*").alias("recus"))
recus_intra = trf.filter("g_src = g_dst").groupBy("dst").agg(F.count("*").alias("recus_intra"))
part = (recus.join(recus_intra, "dst", "left").na.fill(0).withColumn("part_intra", F.round(F.col("recus_intra") / F.col("recus"), 3)))
anom_part = (part.filter("part_intra < 0.20 AND recus >= 20")
             .select(F.col("dst").alias("entite"), F.lit("R2 : < 20 % des transferts reçus viennent de son groupe").alias("regle"), F.col("part_intra").alias("valeur")))
boucles = (trf.alias("a").join(trf.alias("b"), (F.col("a.src") == F.col("b.dst")) & (F.col("a.dst") == F.col("b.src")) & (F.col("a.patient_id") == F.col("b.patient_id")))
           .select("a.patient_id", "a.src", "a.dst").distinct())
anom_boucle = (boucles.groupBy("patient_id").agg(F.count("*").alias("nb")).withColumn("regle", F.lit("R3 : boucle A -> B -> A pour un même patient"))
               .select(F.col("patient_id").alias("entite"), "regle", F.col("nb").cast("double").alias("valeur")))
anom_hors_chu = (hors_chu.groupBy("dst").count().withColumn("regle", F.lit("R4 : transfert inter-groupes vers un non-CHU"))
                 .select(F.col("dst").alias("entite"), "regle", F.col("count").cast("double").alias("valeur")))
anomalies = anom_patient.unionByName(anom_part).unionByName(anom_boucle).unionByName(anom_hors_chu).cache()
print("=== Anomalies détectées par règle (seuils explicites) ===")
anomalies.groupBy("regle").agg(F.count("*").alias("nb_entites")).orderBy("regle").show(truncate=False)
anomalies.orderBy(F.desc("valeur")).show(8, truncate=False)

# ---- 5. Métriques par établissement (degrés, PageRank, composante) sur le sous-graphe des transferts
gt = GraphFrame(v_fac.select("id", "hospital_group", "city", "name"),
                e_trf.groupBy("src", "dst").agg(F.count("*").alias("poids")))
deg = gt.inDegrees.join(gt.outDegrees, "id", "outer").na.fill(0)
pr = gt.pageRank(resetProbability=0.15, maxIter=10).vertices.select("id", F.round("pagerank", 4).alias("pagerank"))
cc = gt.connectedComponents().select("id", F.col("component").alias("composante"))
metriques = (v_fac.select("id", "name", "city", "hospital_group").join(deg, "id", "left").join(pr, "id").join(cc, "id")
             .withColumnRenamed("id", "facility_id"))
print("=== Métriques par établissement (degrés, PageRank, composante connexe) ===")
metriques.orderBy(F.desc("pagerank")).show(6, truncate=False)

# ---- 6. Export Parquet séparé par groupe hospitalier (gold/graph_analysis)
OUT = f"{LAKE}/gold/graph_analysis"
metriques.write.mode("overwrite").partitionBy("hospital_group").parquet(f"{OUT}/metriques_etablissements")
(trf.groupBy("g_src", "src", "dst").agg(F.count("*").alias("nb_transferts"))
 .withColumnRenamed("g_src", "hospital_group").write.mode("overwrite").partitionBy("hospital_group").parquet(f"{OUT}/transferts"))
(anomalies.write.mode("overwrite").parquet(f"{OUT}/anomalies"))
print("Exports Parquet écrits dans", OUT, ": metriques_etablissements/ et transferts/ (partitionnés par hospital_group), anomalies/")

# ---- 7. Données du sous-graphe pour la visualisation (rendue ensuite avec NetworkX / Matplotlib)
(trf.groupBy("src", "dst").agg(F.count("*").alias("poids")).filter("poids >= 3")
 .toPandas().to_csv("/opt/spark/work-dir/sous_graphe_transferts.csv", index=False))
metriques.select("facility_id", "city", "hospital_group", "pagerank").toPandas().to_csv("/opt/spark/work-dir/sous_graphe_sommets.csv", index=False)
spark.stop()
