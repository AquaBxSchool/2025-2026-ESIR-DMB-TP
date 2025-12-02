package tp2

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext}
import tp2.functions.{getDistKilometers, timeToLong}

import scala.Console.println

/*
Créez un graphe dont les noeuds représentent des stations de vélos et les relations représentent des
  trajets de vélos entre deux stations. Pensez à créer deux classes Station et Trip contenants les
  attributs des stations et trajets, respectivement.
*/

case class Station(name: String, id: String, lng: String, lat: String)
case class Trajet(ride_id: String, rideable_type: String, started_at: Long, ended_at: Long, member_casual: String)

object Main {
  def main(args: Array[String]): Unit = {
    val sparkConf = new SparkConf().setAppName("graphXTP").setMaster("local[1]")
    val sc = new SparkContext(sparkConf)

    val DATASET_PATH = "src/main/resources/JC-202112-citibike-tripdata.csv"
    var stations = sc.textFile(DATASET_PATH).filter(line => line.trim.nonEmpty)

    val enTete = stations.first()
    val stationsParsed = stations.filter(ligne => ligne != enTete).map(
      a=>{
        val row = a.split(',')
        (
          Station(name = row(4), id = row(5), lat = row(8), lng = row(9)),
          Trajet(row(0), row(1), timeToLong(row(2)), timeToLong(row(3)), row(12)),
          Station(name = row(6), id = row(7), lat = row(10), lng = row(11))
        )
      }).filter(a=>a._3.id.nonEmpty)

    // 0 ride_id
    // 1 rideable_type
    // 2 started_at
    // 3 ended_at
    // 4 start_station_name
    // 5 start_station_id
    // 6 end_station_name
    // 7 end_station_id
    // 8 start_lat
    // 9 start_lng
    // 10 end_lat
    // 11 end_lng
    // 12 member_casual

    var idx = Map[String, VertexId]()

    def getIndex(name: String): VertexId = {
      if (idx.contains(name)) idx(name)
      else {
        idx += (name -> (idx.size + 1))
        idx(name)
      }
    }

    val stationsRDD1: RDD[(VertexId, Station)] = stationsParsed.map { row => {
      (getIndex(row._1.id), row._1)}
    }

    val stationsRDD2: RDD[(VertexId, Station)] = stationsParsed.map { row => {
      (getIndex(row._3.id), row._3)
    }}

    val stationsRDD = stationsRDD1.union(stationsRDD2).distinct()

    val trajetsRDD: RDD[Edge[Trajet]] = stationsParsed.map { row =>
      Edge(getIndex(row._1.id), getIndex(row._3.id), row._2)
    }

    val graph: Graph[Station, Trajet] = Graph(stationsRDD, trajetsRDD)

    graph.vertices.collect()
    graph.edges.collect()

    graph.triplets.take(10).foreach(t => println(t.srcAttr + " to " + t.dstAttr))

    println("Nombre de triplets" , graph.triplets.count())
    println("Nombre de noeud" , graph.vertices.count())

    println("# Exercice 2")
    println("## Exercice 2.1")

    val date1 = timeToLong("2021-12-05 00:00:00")
    val date2 = timeToLong("2021-12-25 00:00:00")

    val subgraph = graph.subgraph(
      epred = t => t.attr.started_at >= date1 && t.attr.started_at <= date2
    )

    println("Nombre de triplets" , subgraph.triplets.count())
    println("Nombre de noeud" , subgraph.vertices.count())

    subgraph.triplets.take(10).foreach(println)

    println("## Exercice 2.2")

    val entrants: RDD[(String, Int)] = graph.vertices
      .join(graph.aggregateMessages[Int](_.sendToDst(1), _ + _))
      .map { case (id, (stationData, count)) => (stationData.name, count) }

    val sortants: RDD[(String, Int)] = graph.vertices
      .join(graph.aggregateMessages[Int](_.sendToSrc(1), _ + _))
      .map { case (id, ((stationData, count))) => (stationData.name, count) }

    println("Top 10 Entrants")

    entrants.sortBy(_._2, ascending = false).take(10).foreach(println)

    println("Top 10 Sortants")

    sortants.sortBy(_._2, ascending = false).take(10).foreach(println)

    println("# Exercice 3")
    println("## Exercice 3.1")

    val distances: VertexRDD[Double] = graph.aggregateMessages[Double](ctx => {
      if (ctx.srcAttr.id == "JC013" && ctx.dstAttr.id != "JC013") {
        ctx.sendToDst(
          getDistKilometers(ctx.srcAttr.lng.toDouble, ctx.srcAttr.lat.toDouble, ctx.dstAttr.lng.toDouble, ctx.dstAttr.lat.toDouble)
        )
      }
    },
      (a,b) => Math.min(a,b)
    )

    println("Station la plus proche de JC013")
    graph.vertices
      .join(distances)
      .map { case (id, (stationData, distance)) => (stationData, distance) }
      .sortBy(_._2, ascending = true)
      .take(1).foreach(println)

    println("# Exercice 3.2")

    val distances2: VertexRDD[Double] = graph.aggregateMessages[Double](ctx => {
      if (ctx.srcAttr.id == "JC013" && ctx.dstAttr.id != "JC013") {
        ctx.sendToDst(
          (ctx.attr.ended_at - ctx.attr.started_at)
        )
      }
    },
      (a,b) => Math.min(a,b)
    )

    println("Station la plus proche en temps de JC013")
    graph.vertices
      .join(distances2)
      .map { case (id, (stationData, distance)) => (stationData, distance) }
      .sortBy(_._2, ascending = true)
      .take(1).foreach(println)
    sc.stop()
  }
}