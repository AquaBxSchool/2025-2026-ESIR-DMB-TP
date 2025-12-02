package tp1

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.storage.StorageLevel

object Main {
  def main(args: Array[String]): Unit = {

    /* Le fichier fait 100 000 lignes (après le head)
    * 
    * 
    */

    println();
    println("# Exercice 3 #");
    println()

    println();
    println("# Exercice 3 : Question 1 #");
    println()
    // Load les données
    val spark = SparkSession.builder().appName("MonSparkAMoiQueJai").master("local[*]").getOrCreate()

    import org.apache.spark.sql.functions._
    import spark.implicits._

    val pathToFile = "src/main/resources/agg_match_stats_0_100000.csv"
    val df = spark.read.option("delimiter", ",").option("header", true).csv(pathToFile)
      .withColumn("player_kills", $"player_kills".cast(IntegerType))
      .withColumn("team_placement", $"team_placement".cast(IntegerType))
      .withColumn("player_assists", $"player_assists".cast(IntegerType))
      .withColumn("player_dmg", $"player_dmg".cast(IntegerType))

    df.show()

    println();
    println("# Exercice 3 : Question 2 #");
    println()

    df.select("player_name", "player_kills", "team_placement").show()

    println();
    println("# Exercice 3 : Question 3 #");
    println()

    var rows = df.select("player_name", "match_id", "player_kills", "team_placement", "player_assists", "player_dmg")

    rows
      .groupBy($"player_name")
      .agg(
        avg(col("player_kills")).alias("avg_kills"),
        avg(col("team_placement")).alias("avg_rank"),
        count(col("player_kills")).alias("count")
      ).filter($"count" >= 4)

    println();
    println("# Exercice 3 : Question 4 et 5 #");
    println()

    val bests1 = rows
      .groupBy($"player_name")
      .agg(
        avg(col("player_kills")).alias("avg_kills"),
        avg(col("team_placement")).alias("avg_rank"),
        count(col("player_kills")).alias("count")
      ).filter($"count" >= 4)

    println("Classement par kills")
    bests1.sort($"avg_kills".desc).show(10)

    println();
    println("Classement par placement")
    bests1.sort($"avg_rank".asc).show(10)

    println();
    println("# Exercice 3 : Question 6 #");
    println()

    rows = df.filter($"player_name".isNotNull);

    println("groupBy et avg des kills par joueur")

    val bests2 = rows
      .groupBy($"player_name")
      .agg(
        avg(col("player_kills")).alias("avg_kills"),
        avg(col("team_placement")).alias("avg_rank"),
        count(col("player_kills")).alias("count")
      ).filter($"count" >= 4)

    println("Classement par kills")
    bests2.sort($"avg_kills".desc).show(10)

    println();
    println("Classement par placement")
    bests2.sort($"avg_rank".asc).show(10)

    println();
    println("# Exercice 3 : Question 7 #");
    println()

    println("Globalement, ceux qui ont le plus de kills ne sont pas forcément les meilleurs. Par contre, les ensembles sont assez similaires. ")


    println();
    println("# Exercice 4 #");
    println()
    println();
    println("# Exercice 4 : Question 1 #");
    println()

    rows
      .withColumn("score",
        col("player_dmg") * 1 + col("player_assists") * 50 + col("player_kills") * 100 + 1000 - (col("team_placement") - 1) * 10
      )
      .groupBy($"player_name")
      .agg(
        avg(col("score")).alias("mean_score"),
        count(col("score")).alias("count"),
      ).filter($"count" >= 4).sort($"mean_score".desc).show(10)

    println();
    println("# Exercice 4 : Question 2 #");
    println()

    println("Ceux qui ont le plus de kills sont plus avantagés qu'avec le classement par placement. C'est quand même mieux car ça fait une sorte de moyenne.")

    println();
    println("# Exercice 3 #");
    println();

    println();
    println("# Exercice 3 : Question 1 #");
    println()

    //println(rows.groupBy(p=>p.name).count())

    rows.persist(StorageLevel.MEMORY_ONLY)
    spark.stop()

  }
}