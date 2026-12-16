import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

object PedaliGraphXComparison {

  val EPSILON = 1e-8

  val BASE_PATH =
    "s3a://lake/gold/graph_analysis/"

  val INTEGER_METRICS = Seq(
    "inDegree",
    "outDegree",
    "degree",
    "arrivals",
    "departures",
    "net_balance"
  )

  val METRICS = INTEGER_METRICS :+ "pagerank"

  def run(
           graph: Graph[String, Long],
           graphxMetricsDF: DataFrame,
           spark: SparkSession
         ): DataFrame = {

    import spark.implicits._

    spark.sparkContext.setLogLevel("WARN")

    val startTime = System.nanoTime()

    println("=" * 65)
    println("PEDALI - GRAPHFRAMES VS GRAPHX")
    println("=" * 65)

    println(s"PageRank tolerance : $EPSILON")
    println(s"Metrics compared : ${METRICS.size}")

    // ==========================================
    // 1. LOAD GRAPHFRAMES REFERENCE
    // ==========================================

    val rawReferenceDF = spark.read.parquet(
      BASE_PATH + "result=station_metrics/"
    )

    // Derive total degree if it was not exported.

    val referenceDF =
      if (rawReferenceDF.columns.contains("degree")) {
        rawReferenceDF
      } else {
        rawReferenceDF.withColumn(
          "degree",
          col("inDegree") + col("outDegree")
        )
      }

    val referenceEdgesDF = spark.read.parquet(
      BASE_PATH + "result=global_edges/"
    )

    val referenceCount = referenceDF.count()

    val graphxCount = graphxMetricsDF.count()

    val referenceEdgeCount =
      referenceEdgesDF.count()

    require(referenceCount == 400)
    require(graphxCount == 400)
    require(referenceEdgeCount == 10791)

    require(
      referenceDF.select("id")
        .distinct().count() == 400
    )

    require(
      graphxMetricsDF.select("id")
        .distinct().count() == 400
    )

    require(
      METRICS.forall(referenceDF.columns.contains),
      "Missing GraphFrames metrics"
    )

    require(
      METRICS.forall(graphxMetricsDF.columns.contains),
      "Missing GraphX metrics"
    )

    println("\nREFERENCE DATA LOADING")

    println(s"GraphFrames stations : $referenceCount")
    println(s"GraphX stations : $graphxCount")
    println(s"Reference edges : $referenceEdgeCount")

    println("REFERENCE DATA : SUCCESS")

    // ==========================================
    // 2. PREPARE STATION METRICS
    // ==========================================

    val gfColumns = Seq(
      col("id"),
      col("city").alias("city_gf")
    ) ++ METRICS.map { metric =>

      col(metric).alias(s"${metric}_gf")
    }

    val gxColumns = Seq(
      col("id"),
      col("city").alias("city_gx")
    ) ++ METRICS.map { metric =>

      col(metric).alias(s"${metric}_gx")
    }

    val gfDF = referenceDF
      .select(gfColumns: _*)
      .withColumn("present_gf", lit(true))

    val gxDF = graphxMetricsDF
      .select(gxColumns: _*)
      .withColumn("present_gx", lit(true))

    val joinedDF = gxDF.join(
      gfDF,
      Seq("id"),
      "full_outer"
    )

    val missingStations = joinedDF.filter(
      col("present_gf").isNull ||
        col("present_gx").isNull ||
        col("id").isNull
    ).count()

    val comparedStations = joinedDF.count()

    val cityMismatches = joinedDF.filter(
      col("city_gf").isNull ||
        col("city_gx").isNull ||
        col("city_gf") =!= col("city_gx")
    ).count()

    println("\n" + "=" * 65)
    println("STATION IDENTITY VALIDATION")
    println("=" * 65)

    println(s"Compared stations : $comparedStations")
    println(s"Missing stations : $missingStations")
    println(s"City mismatches : $cityMismatches")

    require(comparedStations == 400)
    require(missingStations == 0)
    require(cityMismatches == 0)

    println("STATION IDENTITY : SUCCESS")

    // ==========================================
    // 3. COMPARE ALL STATION METRICS
    // ==========================================

    val withDifferencesDF =
      METRICS.foldLeft(joinedDF) {

        (df, metric) =>

          val gf = col(s"${metric}_gf")
          val gx = col(s"${metric}_gx")

          val difference = abs(gx - gf)

          val validComparison =
            if (metric == "pagerank") {

              gf.isNotNull &&
                gx.isNotNull &&
                not(isnan(gf)) &&
                not(isnan(gx)) &&
                difference <= EPSILON

            } else {

              gf.isNotNull &&
                gx.isNotNull &&
                gx === gf
            }

          df.withColumn(
            s"${metric}_difference",
            difference
          ).withColumn(
            s"${metric}_mismatch",
            when(validComparison, 0)
              .otherwise(1)
          )
      }

    val mismatchExpression = METRICS
      .map(m => col(s"${m}_mismatch"))
      .reduce(_ + _)

    val comparisonDF = withDifferencesDF
      .withColumn(
        "mismatch_count",
        mismatchExpression
      )
      .withColumn(
        "comparison_status",
        when(
          col("mismatch_count") === 0,
          "PASS"
        ).otherwise("FAIL")
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    comparisonDF.count()

    // ==========================================
    // 4. METRIC-BY-METRIC VALIDATION
    // ==========================================

    val metricSummary = METRICS.map { metric =>

      val mismatchCount = comparisonDF.filter(
        col(s"${metric}_mismatch") === 1
      ).count()

      val maxDifference = comparisonDF.agg(
        max(
          col(s"${metric}_difference")
            .cast("double")
        )
      ).first().getAs[Double](0)

      (
        metric,
        comparedStations,
        mismatchCount,
        maxDifference,
        if (mismatchCount == 0) "PASS" else "FAIL"
      )
    }

    val metricSummaryDF = metricSummary.toDF(
      "metric",
      "compared_stations",
      "mismatches",
      "max_difference",
      "status"
    )

    println("\n" + "=" * 65)
    println("METRIC BY METRIC COMPARISON")
    println("=" * 65)

    metricSummaryDF.show(false)

    val failedMetrics = metricSummaryDF.filter(
      col("status") === "FAIL"
    ).count()

    val failedStations = comparisonDF.filter(
      col("comparison_status") === "FAIL"
    ).count()

    val matchedStations =
      comparedStations - failedStations

    println(s"Failed metrics : $failedMetrics")
    println(s"Matched stations : $matchedStations")
    println(s"Failed stations : $failedStations")

    require(failedMetrics == 0)
    require(failedStations == 0)

    println("STATION METRICS COMPARISON : SUCCESS")

    // ==========================================
    // 5. VALIDATION BY CITY
    // ==========================================

    val citySummaryDF = comparisonDF
      .groupBy(
        col("city_gx").alias("city")
      )
      .agg(
        count(lit(1)).alias("stations"),

        sum(
          when(
            col("comparison_status") === "PASS",
            1
          ).otherwise(0)
        ).alias("matched_stations"),

        sum(
          when(
            col("comparison_status") === "FAIL",
            1
          ).otherwise(0)
        ).alias("failed_stations"),

        max(
          "pagerank_difference"
        ).alias("max_pagerank_difference")
      )
      .withColumn(
        "match_rate_pct",
        round(
          col("matched_stations") * 100.0 /
            col("stations"),
          2
        )
      )

    println("\n" + "=" * 65)
    println("COMPARISON BY CITY")
    println("=" * 65)

    citySummaryDF.orderBy("city").show(false)

    require(citySummaryDF.count() == 4)

    require(
      citySummaryDF.filter(
        col("stations") =!= 100 ||
          col("failed_stations") =!= 0
      ).count() == 0
    )

    println("CITY COMPARISON : SUCCESS")

    // ==========================================
    // 6. GRAPHX EDGE EXTRACTION
    // ==========================================

    val graphxEdgesDF = graph.triplets
      .map { triplet =>

        (
          triplet.srcAttr,
          triplet.dstAttr,
          triplet.attr
        )
      }
      .toDF(
        "src",
        "dst",
        "weight_gx"
      )
      .withColumn("edge_present_gx", lit(true))

    val graphframesEdgesDF = referenceEdgesDF
      .select(
        col("src"),
        col("dst"),
        col("trip_count").alias("weight_gf")
      )
      .withColumn("edge_present_gf", lit(true))

    val gxEdgeCount = graphxEdgesDF.count()

    require(gxEdgeCount == 10791)

    require(
      graphxEdgesDF.select("src", "dst")
        .distinct().count() == gxEdgeCount
    )

    require(
      graphframesEdgesDF.select("src", "dst")
        .distinct().count() == referenceEdgeCount
    )

    // ==========================================
    // 7. EDGE-BY-EDGE COMPARISON
    // ==========================================

    val edgeComparisonDF = graphxEdgesDF
      .join(
        graphframesEdgesDF,
        Seq("src", "dst"),
        "full_outer"
      )
      .withColumn(
        "weight_difference",
        abs(
          col("weight_gx") -
            col("weight_gf")
        )
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    val comparedEdges = edgeComparisonDF.count()

    val missingEdges = edgeComparisonDF.filter(
      col("edge_present_gx").isNull ||
        col("edge_present_gf").isNull ||
        col("src").isNull ||
        col("dst").isNull
    ).count()

    val weightMismatches = edgeComparisonDF.filter(
      col("weight_gx").isNull ||
        col("weight_gf").isNull ||
        col("weight_gx") =!= col("weight_gf")
    ).count()

    val edgeTotals = edgeComparisonDF.agg(
      sum("weight_gx").alias("total_gx"),
      sum("weight_gf").alias("total_gf"),
      max("weight_difference").alias("max_difference")
    ).first()

    val totalGX = edgeTotals.getAs[Long]("total_gx")
    val totalGF = edgeTotals.getAs[Long]("total_gf")

    val maximumWeightDifference =
      edgeTotals.getAs[Long]("max_difference")

    println("\n" + "=" * 65)
    println("EDGE BY EDGE COMPARISON")
    println("=" * 65)

    edgeComparisonDF.select(
      "src",
      "dst",
      "weight_gx",
      "weight_gf",
      "weight_difference"
    ).orderBy(
      desc("weight_gx"),
      asc("src"),
      asc("dst")
    ).show(15, false)

    println(s"Compared edges : $comparedEdges")
    println(s"Missing edges : $missingEdges")
    println(s"Weight mismatches : $weightMismatches")

    println(s"GraphFrames total weight : $totalGF")
    println(s"GraphX total weight : $totalGX")

    println(
      s"Maximum weight difference : $maximumWeightDifference"
    )

    require(comparedEdges == 10791)
    require(missingEdges == 0)
    require(weightMismatches == 0)
    require(totalGF == 14816L)
    require(totalGX == 14816L)
    require(maximumWeightDifference == 0L)

    println("EDGE COMPARISON : SUCCESS")

    // ==========================================
    // 8. BUSINESS SCENARIO COMPARISON
    // ==========================================

    println("\nBUSINESS SCENARIO COMPARISON")

    val businessDF = comparisonDF.filter(
      col("id").isin(
        "S-CAS-002",
        "S-RAB-002",
        "S-RAB-003",
        "S-MAR-004",
        "S-MAR-005",
        "S-MAR-006"
      )
    )

    businessDF.select(
      "id",
      "arrivals_gf",
      "arrivals_gx",
      "departures_gf",
      "departures_gx",
      "net_balance_gf",
      "net_balance_gx",
      "comparison_status"
    ).orderBy("id").show(false)

    require(businessDF.count() == 6)

    require(
      businessDF.filter(
        col("comparison_status") === "FAIL"
      ).count() == 0
    )

    println("BUSINESS SCENARIOS : SUCCESS")

    // ==========================================
    // 9. COMPARISON STATISTICS
    // ==========================================

    val totalMetricChecks =
      comparedStations * METRICS.size

    val totalMetricMismatches = comparisonDF
      .agg(sum("mismatch_count"))
      .first().getAs[Long](0)

    val maxPageRankDifference = comparisonDF
      .agg(max("pagerank_difference"))
      .first().getAs[Double](0)

    val matchRate =
      (totalMetricChecks - totalMetricMismatches) *
        100.0 / totalMetricChecks

    val elapsedTime =
      (System.nanoTime() - startTime) / 1e9

    require(totalMetricMismatches == 0)

    // ==========================================
    // 10. FINAL REPORT
    // ==========================================

    println("\n" + "=" * 65)
    println("PEDALI - FINAL GRAPH COMPARISON REPORT")
    println("=" * 65)

    println(s"GraphFrames stations : $referenceCount")
    println(s"GraphX stations : $graphxCount")
    println(s"Compared stations : $comparedStations")
    println(s"Matched stations : $matchedStations")
    println(s"Missing stations : $missingStations")

    println(s"Metrics per station : ${METRICS.size}")
    println(s"Total metric checks : $totalMetricChecks")
    println(s"Metric mismatches : $totalMetricMismatches")

    println(f"Metric match rate : $matchRate%.2f%%")

    println(
      f"Maximum PageRank difference : $maxPageRankDifference%.12e"
    )

    println(s"Compared edges : $comparedEdges")
    println(s"Missing edges : $missingEdges")
    println(s"Edge weight mismatches : $weightMismatches")

    println(s"GraphFrames total weight : $totalGF")
    println(s"GraphX total weight : $totalGX")

    println(f"Validation time : $elapsedTime%.3f s")

    println("\n[PASS] Reference data")
    println("[PASS] Station identity")
    println("[PASS] Classical degrees")
    println("[PASS] Weighted degrees")
    println("[PASS] Station balance")
    println("[PASS] PageRank equivalence")
    println("[PASS] City comparison")
    println("[PASS] Edge structure")
    println("[PASS] Edge weights")
    println("[PASS] Business scenarios")

    println("\nGRAPHFRAMES VS GRAPHX : SUCCESS")
    println("=" * 65)

    edgeComparisonDF.unpersist(blocking = true)

    comparisonDF
  }
}