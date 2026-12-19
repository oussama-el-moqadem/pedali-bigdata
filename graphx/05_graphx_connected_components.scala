import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

object PedaliGraphXConnectedComponents {

  def run(
           graph: Graph[String, Long],
           stationMetricsDF: DataFrame,
           spark: SparkSession
         ): DataFrame = {

    import spark.implicits._

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    println("=" * 65)
    println("PEDALI - GRAPHX CONNECTED COMPONENTS")
    println("=" * 65)

    println("Algorithm : Connected Components")
    println("Connectivity : Weakly connected")
    println("Vertices : 400")
    println("Edges : 10791")

    require(graph.vertices.count() == 400)
    require(graph.edges.count() == 10791)

    // ==============================================
    // 1. COMPUTE CONNECTED COMPONENTS
    // ==============================================

    val startTime = System.nanoTime()

    val ccGraph = graph.connectedComponents()

    val componentsDF = ccGraph.vertices
      .map {
        case (vertexId, componentId) =>
          (vertexId, componentId)
      }
      .toDF(
        "vertex_id",
        "component_id"
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    val classifiedStations = componentsDF.count()

    val elapsedTime =
      (System.nanoTime() - startTime) / 1e9

    println("\n" + "=" * 65)
    println("CONNECTED COMPONENTS COMPUTATION")
    println("=" * 65)

    println(s"Classified stations : $classifiedStations")
    println(f"Execution time : $elapsedTime%.3f s")

    require(classifiedStations == 400)

    require(
      componentsDF.select("vertex_id")
        .distinct().count() == 400
    )

    println("CONNECTED COMPONENTS COMPUTATION : SUCCESS")

    // ==============================================
    // 2. ENRICH COMPONENTS
    // ==============================================

    val enrichedDF = stationMetricsDF
      .join(
        componentsDF,
        Seq("vertex_id"),
        "inner"
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    val enrichedCount = enrichedDF.count()

    require(enrichedCount == 400)

    require(
      enrichedDF.select("vertex_id")
        .distinct().count() == 400
    )

    require(
      enrichedDF.filter(
        col("component_id").isNull ||
          col("city").isNull
      ).count() == 0
    )

    println("\nSTATION COMPONENT MEMBERSHIP")

    enrichedDF.select(
        "vertex_id",
        "id",
        "name",
        "city",
        "component_id",
        "pagerank"
      )
      .orderBy("vertex_id")
      .show(20, false)

    println("COMPONENT ENRICHMENT : SUCCESS")

    // ==============================================
    // 3. COMPONENT STATISTICS
    // ==============================================

    val componentStatsDF = enrichedDF
      .groupBy("component_id")
      .agg(
        count(lit(1))
          .alias("stations"),

        countDistinct("city")
          .alias("city_count"),

        sort_array(collect_set("city"))
          .alias("cities"),

        min("vertex_id")
          .alias("min_vertex_id")
      )
      .orderBy("component_id")

    val componentCount =
      componentStatsDF.count()

    println("\n" + "=" * 65)
    println("CONNECTED COMPONENT STATISTICS")
    println("=" * 65)

    componentStatsDF.show(false)

    println(s"Total components : $componentCount")

    // ==============================================
    // 4. COMPONENT LABEL VALIDATION
    // ==============================================

    val invalidLabels = componentStatsDF.filter(
      col("component_id") =!=
        col("min_vertex_id")
    ).count()

    val crossComponentEdges =
      ccGraph.triplets.filter { triplet =>

        triplet.srcAttr != triplet.dstAttr

      }.count()

    println("\n" + "=" * 65)
    println("COMPONENT INTEGRITY")
    println("=" * 65)

    println(s"Invalid component labels : $invalidLabels")

    println(
      s"Cross-component edges : $crossComponentEdges"
    )

    require(invalidLabels == 0)
    require(crossComponentEdges == 0)

    println("COMPONENT INTEGRITY : SUCCESS")

    // ==============================================
    // 5. COMPONENTS PER CITY
    // ==============================================

    val cityComponentsDF = enrichedDF
      .groupBy("city")
      .agg(
        count(lit(1))
          .alias("stations"),

        countDistinct("component_id")
          .alias("components"),

        sort_array(collect_set("component_id"))
          .alias("component_ids")
      )
      .orderBy("city")

    println("\n" + "=" * 65)
    println("CONNECTED COMPONENTS BY CITY")
    println("=" * 65)

    cityComponentsDF.show(false)

    val cityCount = cityComponentsDF.count()

    val fragmentedCities = cityComponentsDF.filter(
      col("components") > 1
    ).count()

    val mixedComponents = componentStatsDF.filter(
      col("city_count") > 1
    ).count()

    val invalidCitySizes = cityComponentsDF.filter(
      col("stations") =!= 100L
    ).count()

    println(s"Total cities : $cityCount")
    println(s"Fragmented cities : $fragmentedCities")
    println(s"Mixed components : $mixedComponents")
    println(s"Invalid city sizes : $invalidCitySizes")

    // ==============================================
    // 6. ISOLATED STATIONS
    // ==============================================

    val isolatedStationsDF = enrichedDF.filter(
      col("degree") === 0
    )

    val isolatedCount = isolatedStationsDF.count()

    val singletonComponents =
      componentStatsDF.filter(
        col("stations") === 1L
      ).count()

    println("\n" + "=" * 65)
    println("ISOLATED STATIONS ANALYSIS")
    println("=" * 65)

    println(s"Isolated stations : $isolatedCount")

    println(
      s"Singleton components : $singletonComponents"
    )

    require(isolatedCount == singletonComponents)

    if (isolatedCount > 0) {

      isolatedStationsDF.select(
        "id",
        "city",
        "component_id"
      ).show(false)
    }

    // ==============================================
    // 7. HAY HASSANI SCENARIO
    // ==============================================

    val hayHassaniDF = enrichedDF.filter(
      col("id") === "S-CAS-002"
    )

    println("\n" + "=" * 65)
    println("HAY HASSANI CONNECTIVITY")
    println("=" * 65)

    hayHassaniDF.select(
      "vertex_id",
      "id",
      "city",
      "inDegree",
      "outDegree",
      "component_id",
      "pagerank"
    ).show(false)

    require(hayHassaniDF.count() == 1)

    val hayHassani = hayHassaniDF.first()

    require(hayHassani.getAs[Int]("inDegree") == 0)
    require(hayHassani.getAs[Int]("outDegree") == 99)

    val hayComponent =
      hayHassani.getAs[Long]("component_id")

    val hayComponentSize = enrichedDF.filter(
      col("component_id") === hayComponent
    ).count()

    println(s"Hay Hassani component : $hayComponent")

    println(
      s"Component size : $hayComponentSize"
    )

    // ==============================================
    // 8. BUSINESS VALIDATION
    // ==============================================

    require(componentCount == 4)
    require(cityCount == 4)
    require(fragmentedCities == 0)
    require(mixedComponents == 0)
    require(invalidCitySizes == 0)
    require(isolatedCount == 0)
    require(hayComponentSize == 100)

    println("CITY CONNECTIVITY : SUCCESS")
    println("HAY HASSANI CONNECTIVITY : SUCCESS")

    // ==============================================
    // 9. FINAL REPORT
    // ==============================================

    println("\n" + "=" * 65)
    println("PEDALI - GRAPHX CONNECTED COMPONENTS REPORT")
    println("=" * 65)

    println(s"Stations : $classifiedStations")
    println(s"Connected components : $componentCount")
    println(s"Cities : $cityCount")

    println(s"Fragmented cities : $fragmentedCities")
    println(s"Mixed components : $mixedComponents")
    println(s"Isolated stations : $isolatedCount")

    println(
      s"Cross-component edges : $crossComponentEdges"
    )

    println(s"Invalid component labels : $invalidLabels")

    println(f"Computation time : $elapsedTime%.3f s")

    println("\n[PASS] Component computation")
    println("[PASS] Station classification")
    println("[PASS] Component label integrity")
    println("[PASS] Edge connectivity integrity")
    println("[PASS] Four independent city networks")
    println("[PASS] No isolated stations")
    println("[PASS] Hay Hassani connectivity")

    println("\nGRAPHX CONNECTED COMPONENTS : SUCCESS")
    println("=" * 65)

    componentsDF.unpersist(blocking = true)

    ccGraph.unpersistVertices(blocking = true)

    enrichedDF
  }
}