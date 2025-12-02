package tp2

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.dsl.expressions.longToLiteral

import scala.Console.println
/*
Créez un graphe dont les noeuds représentent des stations de vélos et les relations représentent des
  trajets de vélos entre deux stations. Pensez à créer deux classes Station et Trip contenants les
  attributs des stations et trajets, respectivement.
*/

object Main {
  def main(args: Array[String]): Unit = {
    val sparkConf = new SparkConf().setAppName("graphXTP").setMaster("local[1]")
    val sc = new SparkContext(sparkConf)

    val DATASET_PATH = "src/main/resources/JC-202112-citibike-tripdata.csv"
    var stations = sc.textFile(DATASET_PATH).filter(line => line.trim.nonEmpty)

    val enTete = stations.first()
    stations = stations.filter(ligne => ligne != enTete)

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

    case class Station(name: String, id: String, lng:String, lat:String)
    case class Trajet(
       ride_id : String,
       rideable_type : String,
       started_at: Long,
       ended_at: Long,
       member_casual: String,
   )

    var idx = Map[String, VertexId]()

    def getIndex(name: String): VertexId = {
      if (idx.contains(name)) idx(name)
      else {
        idx += (name -> (idx.size + 1))
        idx(name)
      }
    }

    def toLong(desiredTime: String) : Long = {
      val format = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
      return format.parse(desiredTime).getTime()
    }

    val stationsRDD1: RDD[(VertexId,Station)] = stations.map{line => {
        val row = line.split(',')
        (getIndex(row(5)),Station(name=row(4),id=row(5),lat=row(8),lng=row(9)))
      }
    }.distinct()

    val stationsRDD2: RDD[(VertexId,Station)] = stations.map{line => {
      val row = line.split(',')
      (getIndex(row(7)),Station(name=row(6),id=row(7),lat=row(10),lng=row(11)))
    }
    }.distinct()

    val stationsRDD = stationsRDD1.union(stationsRDD2).distinct()
    stationsRDD.collect().foreach(println)

    val trajetsRDD: RDD[Edge[Trajet]] = stations.map {line =>
      val row = line.split(',')
      Edge(getIndex(row(5)), getIndex(row(7)), Trajet(row(0), row(1), toLong(row(2)), toLong(row(3)), row(12)))
    }

    val graph : Graph[Station, Trajet] = Graph(stationsRDD, trajetsRDD)

    graph.vertices.collect()
    graph.edges.collect()

    graph.triplets.foreach(t => println(t.srcAttr + " to " + t.dstAttr))

    println("# Exercice 2")

    /*
    1. Extrayez le sous-graphe dont les intervalles temporelles de ces trajets (relations) existent entre 05-12-
      2021 et 25-12-2021. (subgraph)
    2. Calculez le nombre total de trajets entrants et sortants de chaque station et aﬃchez les 10 stations
      ayant plus de trajets sortants et ceux ayants plus de trajets entrants. (aggregateMessages)
    */

    val date1 = toLong("2021-12-05 00:00:00")
    val date2 = toLong("2021-12-25 00:00:00")

    val subgraph1 = graph.subgraph()

    val counter = subgraph1.triplets.filter(t => t.attr.started_at >= date1 && t.attr.started_at <= date2)
      .groupBy(s => s.srcId)
      .map(s => (s._1 , s._2.size))

    counter.foreach(println)

    sc.stop()
  }
}