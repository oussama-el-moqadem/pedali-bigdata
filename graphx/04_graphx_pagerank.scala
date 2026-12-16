import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.PageRank
import org.apache.spark.storage.StorageLevel

object PedaliGraphXPageRank {

  val ITERATIONS = 10

  val RESET_PROBABILITY = 0.15

  val EPSILON = 1e-8

  val GRAPHFRAMES_PATH =
    "s3a://lake/gold/graph_analysis/result=station_metrics/"

  def run(
           graph: Graph[String, Long],
           degreesDF: DataFrame,
           spark: SparkSession
         ): DataFrame = {

    import spark.implicits._

    val sc = spark.sparkContext

    sc.setLogLevel("WARN")

    // ==============================================
    // 1. PAGERANK CONFIGURATION
    // ==============================================

    println("=" * 65)
    println("PEDALI - GRAPHX PAGERANK")
    println("=" * 65)

    println(s"Iterations : $ITERATIONS")
    println(s"Reset probability : $RESET_PROBABILITY")
    println(s"Tolerance for comparison : $EPSILON")

    require(graph.vertices.count() == 400)
    require(graph.edges.count() == 10791)

    // ==============================================
    // 2. RUN PAGERANK
    // ==============================================

    val startTime = System.nanoTime()

    val rankGraph = PageRank.run(
      graph,
      ITERATIONS,
      RESET_PROBABILITY
    )

    val pagerankDF = rankGraph.vertices
      .map {
        case (vertexId, score) =>
          (vertexId, score)
      }
      .toDF(
        "vertex_id",
        "pagerank"
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    val rankedStations = pagerankDF.count()

    val elapsedTime =
      (System.nanoTime() - startTime) / 1e9

    require(rankedStations == 400)

    println("\n" + "=" * 65)
    println("PAGERANK COMPUTATION")
    println("=" * 65)

    println(s"Ranked stations : $rankedStations")
    println(f"Execution time : $elapsedTime%.3f s")

    println("PAGERANK COMPUTATION : SUCCESS")

    // ==============================================
    // 3. ENRICH PAGERANK WITH DEGREES
    // ==============================================

    val stationMetadata = spark.read
      .parquet(PedaliGraphXAnalysis.VERTICES_PATH)
      .select(
        "vertex_id",
        "name",
        "city",
        "district",
        "zone_type",
        "capacity"
      )

    val metricsDF = degreesDF
      .join(
        pagerankDF,
        Seq("vertex_id"),
        "inner"
      )
      .join(
        stationMetadata,
        Seq("vertex_id"),
        "inner"
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    val enrichedCount = metricsDF.count()

    require(enrichedCount == 400)

    require(
      metricsDF.select("id").distinct().count()
        == 400
    )

    // ==============================================
    // 4. VALIDATE PAGERANK SCORES
    // ==============================================

    val invalidScores = metricsDF.filter(
      col("pagerank").isNull ||
        isnan(col("pagerank")) ||
        col("pagerank") <= 0.0 ||
        col("pagerank") === Double.PositiveInfinity
    ).count()

    val scoreStats = metricsDF.agg(
      min("pagerank").alias("minimum"),
      max("pagerank").alias("maximum"),
      avg("pagerank").alias("average"),
      sum("pagerank").alias("total")
    ).first()

    println("\n" + "=" * 65)
    println("PAGERANK SCORE VALIDATION")
    println("=" * 65)

    println(s"Invalid scores : $invalidScores")

    println(
      s"Minimum score : ${scoreStats.getAs[Double]("minimum")}"
    )

    println(
      s"Maximum score : ${scoreStats.getAs[Double]("maximum")}"
    )

    println(
      s"Average score : ${scoreStats.getAs[Double]("average")}"
    )

    println(
      s"Total score : ${scoreStats.getAs[Double]("total")}"
    )

    require(invalidScores == 0)

    println("PAGERANK SCORE VALIDATION : SUCCESS")

    // ==============================================
    // 5. GLOBAL TOP 20
    // ==============================================

    println("\nTOP 20 PAGERANK STATIONS")

    metricsDF.select(
        "id",
        "city",
        "inDegree",
        "outDegree",
        "arrivals",
        "departures",
        "net_balance",
        "pagerank"
      )
      .orderBy(
        desc("pagerank"),
        asc("id")
      )
      .show(20, false)

    // ==============================================
    // 6. TOP 5 PER CITY
    // ==============================================

    val cityWindow =
      org.apache.spark.sql.expressions.Window
        .partitionBy("city")
        .orderBy(
          desc("pagerank"),
          asc("id")
        )

    val topCityPageRankDF = metricsDF
      .withColumn(
        "city_rank",
        row_number().over(cityWindow)
      )
      .filter(
        col("city_rank") <= 5
      )

    println("\nTOP 5 PAGERANK PER CITY")

    topCityPageRankDF.select(
        "city",
        "city_rank",
        "id",
        "name",
        "pagerank"
      )
      .orderBy(
        "city",
        "city_rank"
      )
      .show(20, false)

    require(topCityPageRankDF.count() == 20)

    println("CITY PAGERANK RANKING : SUCCESS")

    // ==============================================
    // 7. HAY HASSANI ANALYSIS
    // ==============================================

    println("\nHAY HASSANI PAGERANK")

    val hayHassaniDF = metricsDF.filter(
      col("id") === "S-CAS-002"
    )

    hayHassaniDF.select(
      "id",
      "name",
      "inDegree",
      "outDegree",
      "arrivals",
      "departures",
      "net_balance",
      "pagerank"
    ).show(false)

    require(hayHassaniDF.count() == 1)

    // ==============================================
    // 8. LOAD GRAPHFRAMES REFERENCE
    // ==============================================

    val referenceDF = spark.read
      .parquet(GRAPHFRAMES_PATH)
      .select(
        col("id"),
        col("pagerank")
          .cast("double")
          .alias("pagerank_graphframes")
      )

    val referenceCount = referenceDF.count()

    require(referenceCount == 400)

    require(
      referenceDF.select("id")
        .distinct().count() == 400
    )

    require(
      referenceDF.filter(
        col("id").isNull ||
          col("pagerank_graphframes").isNull ||
          isnan(col("pagerank_graphframes")) ||
          col("pagerank_graphframes") <= 0.0 ||
          col("pagerank_graphframes") ===
            Double.PositiveInfinity
      ).count() == 0
    )

    println("\nGRAPHFRAMES REFERENCE")

    println(s"Reference stations : $referenceCount")

    println("GRAPHFRAMES REFERENCE : SUCCESS")

    // ==============================================
    // 9. COMPARE ALL 400 STATIONS
    // ==============================================

    val graphxScores = metricsDF.select(
      col("id"),
      col("pagerank").alias("pagerank_graphx")
    )

    val comparisonDF = graphxScores
      .join(
        referenceDF,
        Seq("id"),
        "full_outer"
      )
      .withColumn(
        "absolute_difference",
        abs(
          col("pagerank_graphx") -
            col("pagerank_graphframes")
        )
      )

    val comparedStations = comparisonDF.count()

    val missingStations = comparisonDF.filter(
      col("pagerank_graphx").isNull ||
        col("pagerank_graphframes").isNull
    ).count()

    require(comparedStations == 400)
    require(missingStations == 0)

    val differenceStats = comparisonDF.agg(
      max("absolute_difference")
        .alias("max_difference"),

      avg("absolute_difference")
        .alias("mean_difference"),

      corr(
        "pagerank_graphx",
        "pagerank_graphframes"
      ).alias("correlation")
    ).first()

    val maxDifference =
      differenceStats.getAs[Double](
        "max_difference"
      )

    val meanDifference =
      differenceStats.getAs[Double](
        "mean_difference"
      )

    val correlation =
      differenceStats.getAs[Double](
        "correlation"
      )

    val mismatches = comparisonDF.filter(
      col("absolute_difference") > EPSILON
    ).count()

    println("\n" + "=" * 65)
    println("GRAPHFRAMES VS GRAPHX PAGERANK")
    println("=" * 65)

    comparisonDF.orderBy(
      desc("pagerank_graphx"),
      asc("id")
    ).show(20, false)

    println(s"Compared stations : $comparedStations")
    println(s"Missing stations : $missingStations")

    println(
      f"Maximum absolute difference : $maxDifference%.12e"
    )

    println(
      f"Mean absolute difference : $meanDifference%.12e"
    )

    println(f"Pearson correlation : $correlation%.12f")

    println(s"Stations outside tolerance : $mismatches")

    // ==============================================
    // 10. TOP 10 COMPARISON
    // ==============================================

    val graphxTop10 = graphxScores
      .orderBy(
        desc("pagerank_graphx"),
        asc("id")
      )
      .limit(10)
      .select("id")
      .as[String]
      .collect()
      .toSet

    val graphframesTop10 = referenceDF
      .orderBy(
        desc("pagerank_graphframes"),
        asc("id")
      )
      .limit(10)
      .select("id")
      .as[String]
      .collect()
      .toSet

    val commonTop10 = graphxTop10
      .intersect(graphframesTop10)
      .size

    println("\nTOP 10 COMPARISON")

    println(s"Common top 10 stations : $commonTop10 / 10")

    println(
      f"Top 10 overlap : ${commonTop10 * 10.0}%.2f%%"
    )

    // ==============================================
    // 11. FINAL REPORT
    // ==============================================

    println("\n" + "=" * 65)
    println("PEDALI - GRAPHX PAGERANK REPORT")
    println("=" * 65)

    println(s"Iterations : $ITERATIONS")
    println(s"Reset probability : $RESET_PROBABILITY")
    println(s"Ranked stations : $rankedStations")
    println(s"Invalid scores : $invalidScores")

    println(s"Compared stations : $comparedStations")
    println(s"Missing stations : $missingStations")
    println(s"Score mismatches : $mismatches")

    println(
      f"Maximum difference : $maxDifference%.12e"
    )

    println(f"Correlation : $correlation%.12f")

    println(s"Top 10 overlap : $commonTop10 / 10")

    println(f"Computation time : $elapsedTime%.3f s")

    println("\n[PASS] PageRank computation")
    println("[PASS] Station enrichment")
    println("[PASS] Score validity")
    println("[PASS] City rankings")
    println("[PASS] GraphFrames reference coverage")

    if (mismatches == 0) {

      println("[PASS] PageRank numerical comparison")

      println("\nGRAPHX PAGERANK : SUCCESS")

    } else {

      println("[REVIEW] PageRank numerical comparison")

      println(
        "\nGRAPHX PAGERANK : COMPARISON REQUIRED"
      )
    }

    println("=" * 65)

    // Release temporary PageRank resources

    pagerankDF.unpersist(blocking = true)

    rankGraph.unpersist(blocking = true)

    metricsDF
  }
}