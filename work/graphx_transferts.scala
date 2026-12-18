// UrgenceNet.ma | Jalon 2 - Partie 6 (suite) : graphe des transferts avec l'API Dataset typée et GraphX (Scala)
// Binôme : MOUTAOUKIL Fatima Zahrae & BAHADI Mohamed Amine | Classe : 5DDSIR-G4
//
// Exécution (terminal JupyterLab ou conteneur spark-master) :
//   /opt/spark/bin/spark-shell --master spark://spark-master:7077 \
//     --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
//     --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
//     --conf spark.hadoop.fs.s3a.access.key=minioadmin \
//     --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
//     --conf spark.hadoop.fs.s3a.path.style.access=true \
//     --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
//     --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
//     -i graphx_transferts.scala
// (le script graphx_transferts.sh lance exactement cette commande)

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Dataset, SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import spark.implicits._

// ------------------------------------------------------------------
// 1. Datasets typés : chaque ligne Silver devient un objet Scala
// ------------------------------------------------------------------
case class Event(visit_id: String, patient_id: String, facility_id: String, city: String, status: String,
                 priority: Option[Int], wait_minutes: Option[Int], department: String,
                 transfer_to: Option[String], event_time: java.sql.Timestamp)

case class Facility(facility_id: String, name: String, city: String, hospital_group: String,
                    `type`: String, beds: Long, latitude: Double, longitude: Double)

case class Transfert(src: String, dst: String)

// Dans spark-shell, les case classes sont compilées dans un objet du REPL : on déclare ce
// contexte à Spark pour qu'il puisse générer les encodeurs des Datasets typés.
org.apache.spark.sql.catalyst.encoders.OuterScopes.addOuterScope(this)

val t0 = System.nanoTime()

val events: Dataset[Event] = spark.read.parquet("s3a://lake/silver/urgences_history/")
  .select("visit_id", "patient_id", "facility_id", "city", "status", "priority", "wait_minutes",
          "department", "transfer_to", "event_time")
  .as[Event]

val facilities: Dataset[Facility] = spark.read.option("multiLine", "true")
  .json("s3a://lake/bronze/history/facilities.json").as[Facility]

// Transformations typées : le compilateur vérifie les champs (e.status, e.transfer_to)
val transferts: Dataset[Transfert] = events
  .filter(e => e.status == "TRANSFERRED" && e.transfer_to.isDefined)
  .map(e => Transfert(e.facility_id, e.transfer_to.get))

println(s"Événements Silver : ${events.count()} | Transferts : ${transferts.count()}")

// groupByKey + mapGroups : délai moyen de prise en charge par ville, calculé en Scala pur
val delaiParVille = events
  .filter(e => e.status == "CARE_STARTED" && e.wait_minutes.isDefined)
  .groupByKey(_.city)
  .mapGroups { (ville, it) =>
    val delais = it.map(_.wait_minutes.get).toSeq
    (ville, delais.size, math.round(delais.sum.toDouble / delais.size * 100) / 100.0)
  }
  .toDF("ville", "prises_en_charge", "delai_moyen_min")
println("=== Délai moyen de prise en charge par ville (Dataset typé, groupByKey) ===")
delaiParVille.orderBy("ville").show(false)

// ------------------------------------------------------------------
// 2. Construction du graphe GraphX
//    Sommets : établissements (VertexId = numéro de F-xxx)
//    Arêtes  : nombre de patients transférés de src vers dst
// ------------------------------------------------------------------
def vid(id: String): VertexId = id.stripPrefix("F-").toLong

val sommets: RDD[(VertexId, (String, String, String))] =
  facilities.rdd.map(f => (vid(f.facility_id), (f.facility_id, f.name, f.city)))

val aretes: RDD[Edge[Int]] = transferts.rdd
  .map(t => ((vid(t.src), vid(t.dst)), 1))
  .reduceByKey(_ + _)
  .map { case ((s, d), n) => Edge(s, d, n) }

val graphe: Graph[(String, String, String), Int] = Graph(sommets, aretes).cache()
println(s"Sommets : ${graphe.numVertices} | Arêtes (couples src -> dst) : ${graphe.numEdges}")

def nom(id: VertexId) = f"F-$id%03d"

// ------------------------------------------------------------------
// 3. Degrés : établissements qui envoient / reçoivent le plus de couples de transfert
// ------------------------------------------------------------------
println("=== Top 5 degrés entrants (nombre d'établissements différents qui envoient vers lui) ===")
graphe.inDegrees.sortBy(-_._2).take(5).foreach { case (id, d) => println(f"${nom(id)}  in-degree = $d") }

// aggregateMessages : chaque arête envoie son poids au sommet destination -> patients reçus
val patientsRecus: VertexRDD[Int] = graphe.aggregateMessages[Int](ctx => ctx.sendToDst(ctx.attr), _ + _)
println("=== Top 5 patients reçus (aggregateMessages, somme des poids entrants) ===")
patientsRecus.join(sommets).sortBy(-_._2._1).take(5)
  .foreach { case (id, (n, (_, name, city))) => println(f"${nom(id)}  $name%-32s $city%-11s reçus = $n") }

// ------------------------------------------------------------------
// 4. PageRank, composantes connexes et triangles
// ------------------------------------------------------------------
val pr = graphe.pageRank(0.0001).vertices
println("=== Top 10 PageRank GraphX ===")
pr.join(sommets).sortBy(-_._2._1).take(10)
  .foreach { case (id, (rank, (_, name, city))) => println(f"${nom(id)}  $name%-32s $city%-11s pagerank = $rank%.4f") }

val composantes = graphe.connectedComponents().vertices
println(s"Composantes connexes : ${composantes.map(_._2).distinct().count()}")

// triangleCount exige des arêtes canoniques (srcId < dstId) sans doublon
val grapheCanonique = Graph(sommets,
  aretes.map(e => if (e.srcId < e.dstId) ((e.srcId, e.dstId), 1) else ((e.dstId, e.srcId), 1))
        .reduceByKey(_ + _).map { case ((s, d), n) => Edge(s, d, n) })
val triangles = grapheCanonique.triangleCount().vertices
println(s"Triangles dans le réseau : ${triangles.map(_._2).sum().toLong / 3}")

// ------------------------------------------------------------------
// 5. Export Gold (Parquet) : centralité GraphX par établissement
// ------------------------------------------------------------------
val resultat = pr.join(sommets).leftOuterJoin(patientsRecus)
  .map { case (id, ((rank, (fid, name, city)), recus)) => (fid, name, city, rank, recus.getOrElse(0)) }
  .toDF("facility_id", "name", "city", "pagerank_graphx", "patients_recus")
resultat.write.mode(SaveMode.Overwrite).parquet("s3a://lake/gold/graphx_centralite/")

println(f"Temps total GraphX : ${(System.nanoTime() - t0) / 1e9}%.2f s")

System.exit(0)
