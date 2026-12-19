import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.storage.StorageLevel
import scala.collection.mutable

object PedaliGraphXShortestPaths {

  val LANDMARKS: Seq[VertexId] =
    Seq(1L, 101L, 201L, 301L, 2L, 202L, 203L)

  def run(
           graph: Graph[String, Long],
           stationMetricsDF: DataFrame,
           spark: SparkSession
         ): DataFrame = {

    import spark.implicits._

    spark.sparkContext.setLogLevel("WARN")

    val landmarks = LANDMARKS

    println("=" * 65)
    println("PEDALI - GRAPHX SHORTEST PATHS")
    println("=" * 65)

    println("Algorithm : GraphX ShortestPaths")
    println("Graph : Directed")
    println("Distance unit : Hops")
    println("Weighted shortest paths : false")

    println(s"Landmarks : ${landmarks.size}")

    require(graph.vertices.count() == 400)
    require(graph.edges.count() == 10791)

    // ==========================================
    // 1. LANDMARK VALIDATION
    // ==========================================

    val metadataDF = stationMetricsDF.select(
      "vertex_id",
      "id",
      "name",
      "city"
    )

    val landmarksDF = metadataDF.filter(
      col("vertex_id").isin(
        landmarks.map(x => Long.box(x)): _*
      )
    )

    println("\nSELECTED LANDMARKS")

    landmarksDF.orderBy("vertex_id")
      .show(false)

    require(landmarksDF.count() == 7)

    println("LANDMARK VALIDATION : SUCCESS")

    // ==========================================
    // 2. SHORTEST PATHS COMPUTATION
    // ==========================================

    val startTime = System.nanoTime()

    val shortestGraph = ShortestPaths.run(
      graph,
      landmarks
    )

    val distancesDF = shortestGraph.vertices
      .flatMap {

        case (vertexId, distances) =>

          landmarks.iterator.map { landmark =>

            (
              vertexId,
              landmark,
              distances.get(landmark)
            )
          }
      }
      .toDF(
        "origin_vertex_id",
        "landmark_vertex_id",
        "distance_hops"
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    val totalPairs = distancesDF.count()

    val elapsedTime =
      (System.nanoTime() - startTime) / 1e9

    require(totalPairs == 2800)

    println("\n" + "=" * 65)
    println("SHORTEST PATHS COMPUTATION")
    println("=" * 65)

    println(s"Evaluated pairs : $totalPairs")
    println(f"Execution time : $elapsedTime%.3f s")

    println("SHORTEST PATHS COMPUTATION : SUCCESS")

    // ==========================================
    // 3. ENRICH SOURCE AND DESTINATION
    // ==========================================

    val originDF = metadataDF.select(
      col("vertex_id").alias("origin_vertex_id"),
      col("id").alias("origin_station"),
      col("name").alias("origin_name"),
      col("city").alias("origin_city")
    )

    val destinationDF = metadataDF.select(
      col("vertex_id").alias("landmark_vertex_id"),
      col("id").alias("landmark_station"),
      col("name").alias("landmark_name"),
      col("city").alias("landmark_city")
    )

    val resultsDF = distancesDF
      .join(
        originDF,
        Seq("origin_vertex_id"),
        "inner"
      )
      .join(
        destinationDF,
        Seq("landmark_vertex_id"),
        "inner"
      )
      .withColumn(
        "reachable",
        col("distance_hops").isNotNull
      )
      .withColumn(
        "same_city",
        col("origin_city") === col("landmark_city")
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    require(resultsDF.count() == 2800)

    println("\nSHORTEST PATHS SAMPLE")

    resultsDF.select(
        "origin_station",
        "landmark_station",
        "distance_hops",
        "reachable",
        "same_city"
      )
      .orderBy(
        "origin_vertex_id",
        "landmark_vertex_id"
      )
      .show(25, false)

    // ==========================================
    // 4. DISTANCE INTEGRITY
    // ==========================================

    val duplicatePairs = totalPairs -
      resultsDF.select(
        "origin_vertex_id",
        "landmark_vertex_id"
      ).distinct().count()

    val invalidDistances = resultsDF.filter(
      col("distance_hops") < 0
    ).count()

    val selfPairsDF = resultsDF.filter(
      col("origin_vertex_id") ===
        col("landmark_vertex_id")
    )

    val invalidSelfDistances =
      selfPairsDF.filter(
        col("distance_hops").isNull ||
          col("distance_hops") =!= 0
      ).count()

    val invalidZeroDistances = resultsDF.filter(
      col("distance_hops") === 0 &&
        col("origin_vertex_id") =!=
          col("landmark_vertex_id")
    ).count()

    println("\n" + "=" * 65)
    println("DISTANCE INTEGRITY")
    println("=" * 65)

    println(s"Duplicate pairs : $duplicatePairs")
    println(s"Invalid distances : $invalidDistances")
    println(s"Self pairs : ${selfPairsDF.count()}")
    println(s"Invalid self distances : $invalidSelfDistances")
    println(s"Invalid zero distances : $invalidZeroDistances")

    require(duplicatePairs == 0)
    require(invalidDistances == 0)
    require(selfPairsDF.count() == 7)
    require(invalidSelfDistances == 0)
    require(invalidZeroDistances == 0)

    println("DISTANCE INTEGRITY : SUCCESS")

    // ==========================================
    // 5. ACCESSIBILITY STATISTICS
    // ==========================================

    val sameCityDF = resultsDF.filter(
      col("same_city")
    )

    val crossCityDF = resultsDF.filter(
      not(col("same_city"))
    )

    val sameCityPairs = sameCityDF.count()

    val crossCityPairs = crossCityDF.count()

    val reachableSameCity =
      sameCityDF.filter(
        col("reachable")
      ).count()

    val unreachableSameCity =
      sameCityPairs - reachableSameCity

    val reachableCrossCity =
      crossCityDF.filter(
        col("reachable")
      ).count()

    val reachablePairs = resultsDF.filter(
      col("reachable")
    ).count()

    val unreachablePairs =
      totalPairs - reachablePairs

    println("\n" + "=" * 65)
    println("NETWORK ACCESSIBILITY")
    println("=" * 65)

    println(s"Total pairs : $totalPairs")
    println(s"Reachable pairs : $reachablePairs")
    println(s"Unreachable pairs : $unreachablePairs")

    println(s"Same-city pairs : $sameCityPairs")
    println(s"Reachable same-city pairs : $reachableSameCity")
    println(s"Unreachable same-city pairs : $unreachableSameCity")

    println(s"Cross-city pairs : $crossCityPairs")
    println(s"Reachable cross-city pairs : $reachableCrossCity")

    require(sameCityPairs == 700)
    require(crossCityPairs == 2100)
    require(reachableCrossCity == 0)

    println("GEOGRAPHICAL ACCESSIBILITY : SUCCESS")

    // ==========================================
    // 6. LANDMARK STATISTICS
    // ==========================================

    val landmarkStatsDF = sameCityDF
      .groupBy(
        "landmark_station",
        "landmark_name",
        "landmark_city"
      )
      .agg(
        count(lit(1)).alias("city_stations"),

        sum(
          when(col("reachable"), 1)
            .otherwise(0)
        ).alias("reachable_stations"),

        sum(
          when(not(col("reachable")), 1)
            .otherwise(0)
        ).alias("unreachable_stations"),

        max("distance_hops")
          .alias("maximum_hops"),

        round(avg("distance_hops"), 3)
          .alias("average_hops")
      )
      .withColumn(
        "accessibility_pct",
        round(
          col("reachable_stations") * 100.0 /
            col("city_stations"),
          2
        )
      )

    println("\nLANDMARK ACCESSIBILITY STATISTICS")

    landmarkStatsDF.orderBy(
      "landmark_city",
      "landmark_station"
    ).show(false)

    require(landmarkStatsDF.count() == 7)

    // ==========================================
    // 7. HOP DISTRIBUTION
    // ==========================================

    println("\nSHORTEST PATH DISTANCE DISTRIBUTION")

    resultsDF.filter(
        col("reachable")
      )
      .groupBy("distance_hops")
      .count()
      .orderBy("distance_hops")
      .show(false)

    // ==========================================
    // 8. HAY HASSANI SCENARIO
    // ==========================================

    val hayHassaniTargetDF = resultsDF.filter(
      col("landmark_station") === "S-CAS-002"
    )

    val hayReachableCount =
      hayHassaniTargetDF.filter(
        col("reachable")
      ).count()

    val hayToMain = resultsDF.filter(
      col("origin_station") === "S-CAS-002" &&
        col("landmark_station") === "S-CAS-001"
    ).first()

    val mainToHay = resultsDF.filter(
      col("origin_station") === "S-CAS-001" &&
        col("landmark_station") === "S-CAS-002"
    ).first()

    println("\n" + "=" * 65)
    println("HAY HASSANI ACCESSIBILITY SCENARIO")
    println("=" * 65)

    resultsDF.filter(
      (
        col("origin_station") === "S-CAS-002" &&
          col("landmark_station") === "S-CAS-001"
        ) ||
        (
          col("origin_station") === "S-CAS-001" &&
            col("landmark_station") === "S-CAS-002"
          )
    ).select(
      "origin_station",
      "landmark_station",
      "distance_hops",
      "reachable"
    ).show(false)

    println(
      s"Stations reaching Hay Hassani : $hayReachableCount"
    )

    require(hayReachableCount == 1)

    require(
      hayToMain.getAs[Int]("distance_hops") == 1
    )

    require(
      mainToHay.isNullAt(
        mainToHay.fieldIndex("distance_hops")
      )
    )

    println("HAY HASSANI SHORTEST PATHS : SUCCESS")

    // ==========================================
    // 9. RABAT RECIPROCAL SCENARIO
    // ==========================================

    val rabatDF = resultsDF.filter(
      (
        col("origin_station") === "S-RAB-002" &&
          col("landmark_station") === "S-RAB-003"
        ) ||
        (
          col("origin_station") === "S-RAB-003" &&
            col("landmark_station") === "S-RAB-002"
          )
    )

    println("\nRABAT RECIPROCAL ACCESSIBILITY")

    rabatDF.select(
      "origin_station",
      "landmark_station",
      "distance_hops",
      "reachable"
    ).show(false)

    require(rabatDF.count() == 2)

    require(
      rabatDF.filter(
        col("distance_hops") === 1
      ).count() == 2
    )

    println("RABAT RECIPROCAL SCENARIO : SUCCESS")

    // ==========================================
    // 10. INDEPENDENT BFS VALIDATION
    // ==========================================

    // Local reference validation.
    // Safe here because the graph contains only
    // 400 vertices and 10791 edges.

    val vertexIds = graph.vertices
      .map(_._1)
      .collect()

    val edgePairs = graph.edges
      .map(e => (e.srcId, e.dstId))
      .collect()

    // Reverse adjacency allows BFS from a target
    // to calculate directed distances TO it.

    val reverseAdjacency = edgePairs
      .groupBy(_._2)
      .map {
        case (destination, pairs) =>
          destination -> pairs.map(_._1)
      }

    def bfsToLandmark(
                       landmark: VertexId
                     ): Map[VertexId, Int] = {

      val distances =
        mutable.Map[VertexId, Int]()

      val queue =
        mutable.Queue[VertexId]()

      distances(landmark) = 0

      queue.enqueue(landmark)

      while (queue.nonEmpty) {

        val current = queue.dequeue()

        val predecessors =
          reverseAdjacency.getOrElse(
            current,
            Array.empty[Long]
          )

        predecessors.foreach { previous =>

          if (!distances.contains(previous)) {

            distances(previous) =
              distances(current) + 1

            queue.enqueue(previous)
          }
        }
      }

      distances.toMap
    }

    val expectedDistances = landmarks.flatMap {

      landmark =>

        val bfsDistances =
          bfsToLandmark(landmark)

        vertexIds.map { vertexId =>

          (vertexId, landmark) ->
            bfsDistances.get(vertexId)
        }

    }.toMap

    val actualDistances = distancesDF.collect()
      .map { row =>

        val distance =
          if (row.isNullAt(2)) {
            None
          } else {
            Some(row.getInt(2))
          }

        (
          row.getLong(0),
          row.getLong(1)
        ) -> distance

      }.toMap

    val allKeys =
      expectedDistances.keySet union
        actualDistances.keySet

    val mismatches = allKeys.count { key =>

      expectedDistances.get(key) !=
        actualDistances.get(key)
    }

    println("\n" + "=" * 65)
    println("GRAPHX VS BFS VALIDATION")
    println("=" * 65)

    println(
      s"Expected pairs : ${expectedDistances.size}"
    )

    println(
      s"GraphX pairs : ${actualDistances.size}"
    )

    println(s"Distance mismatches : $mismatches")

    require(expectedDistances.size == 2800)
    require(actualDistances.size == 2800)
    require(mismatches == 0)

    println("BFS CROSS-VALIDATION : SUCCESS")

    // ==========================================
    // 11. FINAL REPORT
    // ==========================================

    println("\n" + "=" * 65)
    println("PEDALI - GRAPHX SHORTEST PATHS REPORT")
    println("=" * 65)

    println(s"Stations : ${vertexIds.length}")
    println(s"Landmarks : ${landmarks.size}")
    println(s"Evaluated pairs : $totalPairs")

    println(s"Reachable pairs : $reachablePairs")
    println(s"Unreachable pairs : $unreachablePairs")

    println(s"Same-city pairs : $sameCityPairs")
    println(s"Reachable same-city : $reachableSameCity")
    println(s"Unreachable same-city : $unreachableSameCity")

    println(s"Cross-city pairs : $crossCityPairs")
    println(s"Reachable cross-city : $reachableCrossCity")

    println(s"BFS mismatches : $mismatches")
    println(f"Computation time : $elapsedTime%.3f s")

    println("\n[PASS] Landmark validation")
    println("[PASS] Shortest paths computation")
    println("[PASS] Distance integrity")
    println("[PASS] Geographical accessibility")
    println("[PASS] Hay Hassani scenario")
    println("[PASS] Rabat reciprocal scenario")
    println("[PASS] Independent BFS validation")

    println("\nGRAPHX SHORTEST PATHS : SUCCESS")
    println("=" * 65)

    distancesDF.unpersist(blocking = true)

    shortestGraph.unpersistVertices(
      blocking = true
    )

    resultsDF
  }
}