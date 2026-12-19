import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

object PedaliGraphXExport {

  val SNAPSHOT_PATH =
    "s3a://lake/test/graphx_phase8_snapshot/"

  val OUTPUT_PATH =
    "s3a://lake/gold/graphx_analysis/"

  val INPUT_PATH =
    "s3a://lake/gold/graph_input/"

  val EPSILON = 1e-8

  def run(
           benchmarkDF: DataFrame,
           spark: SparkSession
         ): DataFrame = {

    import spark.implicits._

    spark.sparkContext.setLogLevel("WARN")

    val startTime = System.nanoTime()

    println("=" * 65)
    println("PEDALI - GRAPHX FINAL EXPORT")
    println("=" * 65)

    println(s"Snapshot : $SNAPSHOT_PATH")
    println(s"Output : $OUTPUT_PATH")

    // ==========================================
    // 1. RESTORE PREVIOUS RESULTS
    // ==========================================

    val rawDegreesDF = spark.read.parquet(
      SNAPSHOT_PATH + "degrees/"
    )

    val pagerankDF = spark.read.parquet(
      SNAPSHOT_PATH + "pagerank/"
    )

    val componentsDF = spark.read.parquet(
      SNAPSHOT_PATH + "components/"
    )

    val rawShortestPathsDF = spark.read.parquet(
      SNAPSHOT_PATH + "shortest_paths/"
    )

    val rawComparisonDF = spark.read.parquet(
      SNAPSHOT_PATH + "comparison/"
    )

    require(rawDegreesDF.count() == 400)
    require(pagerankDF.count() == 400)
    require(componentsDF.count() == 400)
    require(rawShortestPathsDF.count() == 2800)
    require(rawComparisonDF.count() == 400)
    require(benchmarkDF.count() == 2)

    println("\nSNAPSHOT RESTORATION")

    println("Degrees : 400")
    println("PageRank : 400")
    println("Connected components : 400")
    println("Shortest paths : 2800")
    println("Comparison : 400")
    println("Benchmark : 2")

    println("SNAPSHOT RESTORATION : SUCCESS")

    // ==========================================
    // 2. PREPARE CITY PARTITIONING
    // ==========================================

    val cityReferenceDF = componentsDF.select(
      "id",
      "city"
    )

    require(
      cityReferenceDF.select("id")
        .distinct().count() == 400
    )

    val degreesDF =

      if (rawDegreesDF.columns.contains("city")) {

        rawDegreesDF

      } else {

        rawDegreesDF.join(
          cityReferenceDF,
          Seq("id"),
          "left"
        )
      }

    val shortestPathsDF =
      rawShortestPathsDF.withColumn(
        "city",
        col("origin_city")
      )

    val comparisonDF =
      rawComparisonDF.withColumn(
        "city",
        col("city_gx")
      )

    // ==========================================
    // 3. REGISTER DATASETS
    // ==========================================

    val datasets = Seq(

      (
        "degrees",
        degreesDF,
        400L,
        true
      ),

      (
        "pagerank",
        pagerankDF,
        400L,
        true
      ),

      (
        "connected_components",
        componentsDF,
        400L,
        true
      ),

      (
        "shortest_paths",
        shortestPathsDF,
        2800L,
        true
      ),

      (
        "comparison",
        comparisonDF,
        400L,
        true
      ),

      (
        "benchmark",
        benchmarkDF,
        2L,
        false
      )
    )

    // ==========================================
    // 4. VALIDATE BEFORE EXPORT
    // ==========================================

    datasets.foreach {

      case (name, df, expectedRows, partitioned) =>

        require(
          df.count() == expectedRows,
          s"Invalid row count : $name"
        )

        if (partitioned) {

          require(df.columns.contains("city"))

          require(
            df.filter(
              col("city").isNull ||
                not(
                  col("city").isin(
                    "Casablanca",
                    "Marrakech",
                    "Rabat",
                    "Tanger"
                  )
                )
            ).count() == 0,
            s"Invalid city : $name"
          )

          require(
            df.select("city")
              .distinct().count() == 4
          )
        }
    }

    println("\nPRE-EXPORT VALIDATION : SUCCESS")

    // ==========================================
    // 5. EXPORT PARQUET DATASETS
    // ==========================================

    println("\n" + "=" * 65)
    println("GRAPHX PARQUET EXPORT")
    println("=" * 65)

    val exportResults = datasets.map {

      case (name, df, expectedRows, partitioned) =>

        val path =
          OUTPUT_PATH + s"result=$name/"

        val writer = df.write
          .mode("overwrite")
          .option("compression", "snappy")

        if (partitioned) {

          writer.partitionBy("city")
            .parquet(path)

        } else {

          writer.parquet(path)
        }

        // ================================
        // 6. READ BACK AND VALIDATE
        // ================================

        val restoredDF = spark.read
          .parquet(path)
          .select(
            df.columns.map(c => col(c)): _*
          )

        val restoredCount = restoredDF.count()

        require(
          restoredCount == expectedRows,
          s"Export count mismatch : $name"
        )

        val missingRows = df
          .exceptAll(restoredDF)
          .count()

        val unexpectedRows = restoredDF
          .exceptAll(df)
          .count()

        require(
          missingRows == 0,
          s"Missing rows : $name"
        )

        require(
          unexpectedRows == 0,
          s"Unexpected rows : $name"
        )

        println(
          s"[PASS] $name : $restoredCount rows"
        )

        (
          name,
          restoredCount,
          partitioned,
          missingRows,
          unexpectedRows,
          path,
          "PASS"
        )
    }

    val exportReportDF = exportResults.toDF(
      "dataset",
      "rows",
      "partitioned_by_city",
      "missing_rows",
      "unexpected_rows",
      "path",
      "status"
    )

    val totalExportedRows =
      exportResults.map(_._2).sum

    require(totalExportedRows == 4402L)

    println(
      s"Exported datasets : ${exportResults.size}"
    )

    println(
      s"Total exported rows : $totalExportedRows"
    )

    println("GRAPHX PARQUET EXPORT : SUCCESS")

    // ==========================================
    // 7. VALIDATE PARTITIONING
    // ==========================================

    println("\nCITY PARTITION VALIDATION")

    spark.read.parquet(
        OUTPUT_PATH + "result=connected_components/"
      )
      .groupBy("city")
      .count()
      .orderBy("city")
      .show(false)

    spark.read.parquet(
        OUTPUT_PATH + "result=shortest_paths/"
      )
      .groupBy("city")
      .count()
      .orderBy("city")
      .show(false)

    println("CITY PARTITIONING : SUCCESS")

    // ==========================================
    // 8. CONSOLIDATE GRAPH STRUCTURE
    // ==========================================

    val inputVerticesDF = spark.read.parquet(
      INPUT_PATH + "vertices/"
    )

    val inputEdgesDF = spark.read.parquet(
      INPUT_PATH + "edges/"
    )

    val vertices = inputVerticesDF.count()
    val edges = inputEdgesDF.count()

    val totalWeight = inputEdgesDF.agg(
      sum("trip_count")
    ).first().getLong(0)

    require(vertices == 400)
    require(edges == 10791)
    require(totalWeight == 14816L)

    // ==========================================
    // 9. CONSOLIDATE BUSINESS METRICS
    // ==========================================

    val deficitStations = degreesDF.filter(
      col("net_balance") < 0
    ).count()

    val surplusStations = degreesDF.filter(
      col("net_balance") > 0
    ).count()

    val balancedStations = degreesDF.filter(
      col("net_balance") === 0
    ).count()

    require(deficitStations == 160)
    require(surplusStations == 222)
    require(balancedStations == 18)

    val hayHassani = degreesDF.filter(
      col("id") === "S-CAS-002"
    ).first()

    val hayBalance = hayHassani
      .getAs[Long]("net_balance")

    require(hayBalance == -833L)

    // ==========================================
    // 10. CONSOLIDATE CONNECTIVITY
    // ==========================================

    val totalComponents = componentsDF
      .select("component_id")
      .distinct()
      .count()

    val reachablePairs = shortestPathsDF.filter(
      col("reachable")
    ).count()

    val totalPairs = shortestPathsDF.count()

    val unreachablePairs =
      totalPairs - reachablePairs

    val reachableSameCity =
      shortestPathsDF.filter(
        col("same_city") &&
          col("reachable")
      ).count()

    val sameCityPairs =
      shortestPathsDF.filter(
        col("same_city")
      ).count()

    val reachableCrossCity =
      shortestPathsDF.filter(
        not(col("same_city")) &&
          col("reachable")
      ).count()

    require(totalComponents == 4)
    require(reachablePairs == 601)
    require(unreachablePairs == 2199)
    require(sameCityPairs == 700)
    require(reachableCrossCity == 0)

    val accessibilityPct =
      reachableSameCity * 100.0 / sameCityPairs

    // ==========================================
    // 11. CONSOLIDATE COMPARISON
    // ==========================================

    val comparedStations = comparisonDF.count()

    val failedStations = comparisonDF.filter(
      col("comparison_status").isNull ||
        col("comparison_status") =!= "PASS"
    ).count()

    val metricMismatches = comparisonDF.agg(
      sum("mismatch_count")
    ).first().getLong(0)

    val maxPageRankDifference = comparisonDF.agg(
      max("pagerank_difference")
    ).first().getDouble(0)

    require(comparedStations == 400)
    require(failedStations == 0)
    require(metricMismatches == 0)
    require(maxPageRankDifference <= EPSILON)

    println("\nFINAL METRICS VALIDATION : SUCCESS")

    // ==========================================
    // 12. CREATE FINAL JSON REPORT
    // ==========================================

    val reportDF = spark.range(1).select(

      lit("Pedali Big Data").alias("project"),

      lit("GraphX").alias("phase"),

      lit(spark.version).alias("spark_version"),

      lit("SUCCESS").alias("status"),

      struct(
        lit(vertices).alias("vertices"),
        lit(edges).alias("edges"),
        lit(totalWeight).alias("total_edge_weight")
      ).alias("graph_structure"),

      struct(
        lit(deficitStations).alias("deficit_stations"),
        lit(surplusStations).alias("surplus_stations"),
        lit(balancedStations).alias("balanced_stations"),
        lit(hayBalance).alias("hay_hassani_balance")
      ).alias("station_balance"),

      struct(
        lit(totalComponents).alias("components"),
        lit(totalPairs).alias("evaluated_pairs"),
        lit(reachablePairs).alias("reachable_pairs"),
        lit(unreachablePairs).alias("unreachable_pairs"),
        lit(sameCityPairs).alias("same_city_pairs"),
        lit(reachableSameCity).alias("reachable_same_city"),
        lit(reachableCrossCity).alias("reachable_cross_city"),
        lit(accessibilityPct).alias("same_city_accessibility_pct")
      ).alias("connectivity"),

      struct(
        lit(comparedStations).alias("compared_stations"),
        lit(7).alias("metrics_per_station"),
        lit(comparedStations * 7).alias("total_metric_checks"),
        lit(metricMismatches).alias("metric_mismatches"),
        lit(failedStations).alias("failed_stations"),
        lit(maxPageRankDifference).alias("max_pagerank_difference"),
        lit(EPSILON).alias("tolerance")
      ).alias("graphframes_comparison"),

      lit(totalExportedRows).alias("exported_rows"),

      lit(exportResults.size).alias("exported_datasets")
    )

    val benchmarkReportDF = benchmarkDF.agg(
      collect_list(
        struct(
          benchmarkDF.columns.map(c => col(c)): _*
        )
      ).alias("benchmark")
    )

    val datasetReportDF = exportReportDF.agg(
      collect_list(
        struct(
          exportReportDF.columns.map(c => col(c)): _*
        )
      ).alias("exports")
    )

    val finalReportDF = reportDF
      .crossJoin(benchmarkReportDF)
      .crossJoin(datasetReportDF)

    val resultsDir =
      Paths.get("/workspace/data/results")

    Files.createDirectories(resultsDir)

    val reportPath =
      resultsDir.resolve("graphx_results.json")

    val reportJson = finalReportDF.toJSON.first()

    Files.write(
      reportPath,
      reportJson.getBytes(StandardCharsets.UTF_8)
    )

    require(Files.exists(reportPath))

    println("\nJSON REPORT EXPORT")
    println(s"Report : $reportPath")
    println("JSON REPORT : SUCCESS")

    // ==========================================
    // 13. FINAL REPORT
    // ==========================================

    val elapsedTime =
      (System.nanoTime() - startTime) / 1e9

    println("\n" + "=" * 65)
    println("PEDALI - FINAL GRAPHX REPORT")
    println("=" * 65)

    println("\nGRAPH STRUCTURE")

    println(s"Vertices : $vertices")
    println(s"Edges : $edges")
    println(s"Total edge weight : $totalWeight")

    println("\nSTATION BALANCE")

    println(s"Deficit stations : $deficitStations")
    println(s"Surplus stations : $surplusStations")
    println(s"Balanced stations : $balancedStations")
    println(s"Hay Hassani balance : $hayBalance")

    println("\nCONNECTIVITY")

    println(s"Components : $totalComponents")
    println(s"Evaluated pairs : $totalPairs")
    println(s"Reachable pairs : $reachablePairs")
    println(s"Unreachable pairs : $unreachablePairs")

    println(
      f"Same-city accessibility : $accessibilityPct%.2f%%"
    )

    println("\nGRAPHFRAMES COMPARISON")

    println(s"Compared stations : $comparedStations")
    println(s"Metric mismatches : $metricMismatches")
    println(s"Failed stations : $failedStations")

    println(
      f"Maximum PageRank difference : $maxPageRankDifference%.12e"
    )

    println("\nBENCHMARK")

    benchmarkDF.select(
      col("algorithm"),
      round(
        col("graphframes_median_s"), 3
      ).alias("graphframes_s"),
      round(
        col("graphx_median_s"), 3
      ).alias("graphx_s"),
      round(
        col("graphx_speedup"), 2
      ).alias("speedup"),
      col("winner")
    ).show(false)

    println("\nDATA LAKE")

    println(
      s"Validated datasets : ${exportResults.size}/6"
    )

    println(
      s"Total exported rows : $totalExportedRows"
    )

    println(
      f"Total execution time : $elapsedTime%.3f s"
    )

    println("\n[PASS] Snapshot restoration")
    println("[PASS] Dataset integrity")
    println("[PASS] Parquet export")
    println("[PASS] Export round-trip validation")
    println("[PASS] City partitioning")
    println("[PASS] Graph structure")
    println("[PASS] Business metrics")
    println("[PASS] Network connectivity")
    println("[PASS] GraphFrames comparison")
    println("[PASS] Benchmark integration")
    println("[PASS] JSON report")

    println("\nGRAPHX FINAL EXPORT : SUCCESS")
    println("=" * 65)

    exportReportDF
  }
}