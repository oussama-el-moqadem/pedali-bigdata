import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.PageRank
import org.apache.spark.storage.StorageLevel
import org.graphframes.GraphFrame

import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

import scala.collection.mutable.ArrayBuffer

object PedaliGraphBenchmark {

  val RUNS = 5
  val ITERATIONS = 10
  val RESET_PROBABILITY = 0.15
  val EPSILON = 1e-8

  val INPUT_PATH =
    "s3a://lake/gold/graph_input/"

  type DegreeResult =
    Map[Long, (Int, Int)]

  type PageRankResult =
    Map[Long, Double]

  def median(values: Seq[Double]): Double = {

    require(values.nonEmpty)

    val sorted = values.sorted
    val middle = sorted.size / 2

    if (sorted.size % 2 == 0) {
      (sorted(middle - 1) + sorted(middle)) / 2.0
    } else {
      sorted(middle)
    }
  }

  def measure[A](operation: => A): (Double, A) = {

    val start = System.nanoTime()

    val result = operation

    val elapsed =
      (System.nanoTime() - start) / 1e9

    (elapsed, result)
  }

  def run(
           spark: SparkSession
         ): DataFrame = {

    import spark.implicits._

    spark.sparkContext.setLogLevel("WARN")

    println("=" * 65)
    println("PEDALI - GRAPH PERFORMANCE BENCHMARK")
    println("=" * 65)

    println(s"Spark version : ${spark.version}")
    println(s"Measured runs : $RUNS")
    println("Warm-up runs : 1")
    println(s"PageRank iterations : $ITERATIONS")
    println(s"Reset probability : $RESET_PROBABILITY")
    println(s"Tolerance : $EPSILON")

    // ==========================================
    // 1. PREPARE COMMON INPUT
    // ==========================================

    val verticesDF = spark.read.parquet(
        INPUT_PATH + "vertices/"
      ).select(
        col("vertex_id").cast("long").alias("id")
      )
      .repartition(4)
      .persist(StorageLevel.MEMORY_AND_DISK)

    val edgesDF = spark.read.parquet(
        INPUT_PATH + "edges/"
      ).select(
        col("src_id").cast("long").alias("src"),
        col("dst_id").cast("long").alias("dst"),
        col("trip_count").cast("long")
      )
      .repartition(4)
      .persist(StorageLevel.MEMORY_AND_DISK)

    val vertexCount = verticesDF.count()
    val edgeCount = edgesDF.count()

    val totalWeight = edgesDF.agg(
      sum("trip_count")
    ).first().getLong(0)

    require(vertexCount == 400)
    require(edgeCount == 10791)
    require(totalWeight == 14816L)

    // ==========================================
    // 2. BUILD BOTH GRAPHS
    // ==========================================

    val gf = GraphFrame(
      verticesDF,
      edgesDF
    )

    val vertexRDD = verticesDF.rdd.map { row =>

      (row.getLong(0), 1)
    }

    val edgeRDD = edgesDF.rdd.map { row =>

      Edge(
        row.getLong(0),
        row.getLong(1),
        row.getLong(2)
      )
    }

    val gx = Graph(
      vertexRDD,
      edgeRDD,
      0
    ).cache()

    require(gx.vertices.count() == 400)
    require(gx.edges.count() == 10791)

    println("\nCOMMON BENCHMARK DATASET")

    println(s"Vertices : $vertexCount")
    println(s"Edges : $edgeCount")
    println(s"Total edge weight : $totalWeight")

    println(
      s"GraphFrames edge partitions : ${edgesDF.rdd.getNumPartitions}"
    )

    println(
      s"GraphX edge partitions : ${gx.edges.getNumPartitions}"
    )

    println("COMMON DATASET : SUCCESS")

    // ==========================================
    // 3. DEGREES IMPLEMENTATIONS
    // ==========================================

    def graphframesDegrees(): DegreeResult = {

      verticesDF
        .join(
          gf.inDegrees,
          Seq("id"),
          "left"
        )
        .join(
          gf.outDegrees,
          Seq("id"),
          "left"
        )
        .na.fill(
          0,
          Seq("inDegree", "outDegree")
        )
        .select(
          col("id"),
          col("inDegree").cast("int"),
          col("outDegree").cast("int")
        )
        .collect()
        .map { row =>

          row.getLong(0) -> (
            row.getInt(1),
            row.getInt(2)
          )

        }.toMap
    }

    def graphxDegrees(): DegreeResult = {

      gx.vertices
        .leftOuterJoin(gx.inDegrees)
        .leftOuterJoin(gx.outDegrees)
        .map {

          case (id, ((_, in), out)) =>

            id -> (
              in.getOrElse(0),
              out.getOrElse(0)
            )

        }
        .collect()
        .toMap
    }

    // ==========================================
    // 4. PAGERANK IMPLEMENTATIONS
    // ==========================================

    def graphframesPageRank():
    (Double, PageRankResult) = {

      val start = System.nanoTime()

      val ranked = gf.pageRank
        .resetProbability(RESET_PROBABILITY)
        .maxIter(ITERATIONS)
        .run()

      val result = ranked.vertices
        .select("id", "pagerank")
        .collect()
        .map { row =>

          row.getLong(0) -> row.getDouble(1)

        }.toMap

      val elapsed =
        (System.nanoTime() - start) / 1e9

      ranked.vertices.unpersist(blocking = true)
      ranked.edges.unpersist(blocking = true)

      (elapsed, result)
    }

    def graphxPageRank():
    (Double, PageRankResult) = {

      val start = System.nanoTime()

      val ranked = PageRank.run(
        gx,
        ITERATIONS,
        RESET_PROBABILITY
      )

      val result = ranked.vertices
        .collect()
        .toMap

      val elapsed =
        (System.nanoTime() - start) / 1e9

      ranked.unpersist(blocking = true)

      (elapsed, result)
    }

    // ==========================================
    // 5. VALIDATION FUNCTIONS
    // ==========================================

    def validateDegrees(
                         gfResult: DegreeResult,
                         gxResult: DegreeResult
                       ): Unit = {

      require(gfResult.size == 400)
      require(gxResult.size == 400)
      require(gfResult == gxResult)

      require(
        gfResult.values.map(_._1).sum == 10791
      )

      require(
        gfResult.values.map(_._2).sum == 10791
      )
    }

    def validatePageRank(
                          gfResult: PageRankResult,
                          gxResult: PageRankResult
                        ): Double = {

      require(gfResult.size == 400)
      require(gxResult.size == 400)

      require(
        gfResult.keySet == gxResult.keySet
      )

      val differences = gfResult.keys.map { id =>

        math.abs(
          gfResult(id) - gxResult(id)
        )
      }

      val maxDifference = differences.max

      require(maxDifference <= EPSILON)

      maxDifference
    }

    // ==========================================
    // 6. WARM-UP
    // ==========================================

    println("\n" + "=" * 65)
    println("BENCHMARK WARM-UP")
    println("=" * 65)

    validateDegrees(
      graphframesDegrees(),
      graphxDegrees()
    )

    val (_, warmGF) = graphframesPageRank()
    val (_, warmGX) = graphxPageRank()

    val warmDifference = validatePageRank(
      warmGF,
      warmGX
    )

    println(
      s"Warm-up PageRank difference : $warmDifference"
    )

    println("WARM-UP : SUCCESS")

    // ==========================================
    // 7. DEGREES BENCHMARK
    // ==========================================

    val measurements =
      ArrayBuffer.empty[
        (String, Int, Double, Double)
      ]

    println("\n" + "=" * 65)
    println("DEGREES BENCHMARK")
    println("=" * 65)

    for (runNumber <- 1 to RUNS) {

      val (gfMeasurement, gxMeasurement) =

        if (runNumber % 2 == 1) {

          val gfRun = measure(
            graphframesDegrees()
          )

          val gxRun = measure(
            graphxDegrees()
          )

          (gfRun, gxRun)

        } else {

          val gxRun = measure(
            graphxDegrees()
          )

          val gfRun = measure(
            graphframesDegrees()
          )

          (gfRun, gxRun)
        }

      val (gfTime, gfResult) = gfMeasurement
      val (gxTime, gxResult) = gxMeasurement

      validateDegrees(
        gfResult,
        gxResult
      )

      measurements += ((
        "Degrees",
        runNumber,
        gfTime,
        gxTime
      ))

      println(
        f"Run $runNumber%d | " +
          f"GraphFrames : $gfTime%.3f s | " +
          f"GraphX : $gxTime%.3f s | PASS"
      )
    }

    println("DEGREES BENCHMARK : SUCCESS")

    // ==========================================
    // 8. PAGERANK BENCHMARK
    // ==========================================

    println("\n" + "=" * 65)
    println("PAGERANK BENCHMARK")
    println("=" * 65)

    for (runNumber <- 1 to RUNS) {

      val (gfMeasurement, gxMeasurement) =

        if (runNumber % 2 == 1) {

          val gxRun =
            graphxPageRank()

          val gfRun =
            graphframesPageRank()

          (gfRun, gxRun)

        } else {

          val gfRun =
            graphframesPageRank()

          val gxRun =
            graphxPageRank()

          (gfRun, gxRun)
        }

      val (gfTime, gfResult) = gfMeasurement
      val (gxTime, gxResult) = gxMeasurement

      val difference = validatePageRank(
        gfResult,
        gxResult
      )

      measurements += ((
        "PageRank",
        runNumber,
        gfTime,
        gxTime
      ))

      println(
        f"Run $runNumber%d | " +
          f"GraphFrames : $gfTime%.3f s | " +
          f"GraphX : $gxTime%.3f s | PASS"
      )

      println(
        f"Maximum score difference : $difference%.12e"
      )
    }

    println("PAGERANK BENCHMARK : SUCCESS")

    // ==========================================
    // 9. RAW BENCHMARK RESULTS
    // ==========================================

    val rawResultsDF = measurements.toSeq.toDF(
      "algorithm",
      "run",
      "graphframes_seconds",
      "graphx_seconds"
    )

    println("\nBENCHMARK RAW RESULTS")

    rawResultsDF.orderBy(
      "algorithm",
      "run"
    ).show(false)

    require(rawResultsDF.count() == 10)

    // ==========================================
    // 10. PERFORMANCE SUMMARY
    // ==========================================

    val summary = Seq(
      "Degrees",
      "PageRank"
    ).map { algorithm =>

      val rows = measurements.filter(
        _._1 == algorithm
      )

      val gfTimes = rows.map(_._3)
      val gxTimes = rows.map(_._4)

      val gfMedian = median(gfTimes)
      val gxMedian = median(gxTimes)

      val speedup = gfMedian / gxMedian

      val reduction =
        (1.0 - gxMedian / gfMedian) * 100.0

      val winner =

        if (gxMedian < gfMedian) {
          "GraphX"
        } else if (gfMedian < gxMedian) {
          "GraphFrames"
        } else {
          "Tie"
        }

      (
        algorithm,
        RUNS,
        gfMedian,
        gxMedian,
        gfTimes.min,
        gfTimes.max,
        gxTimes.min,
        gxTimes.max,
        speedup,
        reduction,
        winner
      )
    }

    val summaryDF = summary.toDF(
      "algorithm",
      "runs",
      "graphframes_median_s",
      "graphx_median_s",
      "graphframes_min_s",
      "graphframes_max_s",
      "graphx_min_s",
      "graphx_max_s",
      "graphx_speedup",
      "graphx_time_reduction_pct",
      "winner"
    )

    println("\n" + "=" * 65)
    println("PERFORMANCE COMPARISON")
    println("=" * 65)

    summaryDF.select(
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
      round(
        col("graphx_time_reduction_pct"), 2
      ).alias("reduction_pct"),
      col("winner")
    ).show(false)

    // ==========================================
    // 11. EXPORT JSON REPORTS
    // ==========================================

    val resultsDirectory =
      Paths.get("/workspace/data/results")

    Files.createDirectories(resultsDirectory)

    def exportJson(
                    df: DataFrame,
                    filename: String
                  ): Unit = {

      val outputPath =
        resultsDirectory.resolve(filename)

      val json = df.toJSON
        .collect()
        .mkString("[\n", ",\n", "\n]\n")

      Files.write(
        outputPath,
        json.getBytes(StandardCharsets.UTF_8)
      )

      require(Files.exists(outputPath))

      println(s"Exported : $outputPath")
    }

    exportJson(
      rawResultsDF,
      "graph_benchmark_raw.json"
    )

    exportJson(
      summaryDF,
      "graph_benchmark_results.json"
    )

    // ==========================================
    // 12. FINAL REPORT
    // ==========================================

    println("\n" + "=" * 65)
    println("PEDALI - FINAL GRAPH BENCHMARK REPORT")
    println("=" * 65)

    println(s"Vertices : $vertexCount")
    println(s"Edges : $edgeCount")
    println("Algorithms : 2")
    println(s"Runs per implementation : $RUNS")
    println("Total measured executions : 20")
    println("Metric : Median execution time")
    println("Numerical validation : PASS")

    summary.foreach { row =>

      println(
        f"${row._1}%s | " +
          f"GraphFrames : ${row._3}%.3f s | " +
          f"GraphX : ${row._4}%.3f s | " +
          f"Speedup : ${row._9}%.2fx | " +
          s"Winner : ${row._11}"
      )
    }

    println("\n[PASS] Common input dataset")
    println("[PASS] GraphFrames construction")
    println("[PASS] GraphX construction")
    println("[PASS] Warm-up executions")
    println("[PASS] Degrees benchmark")
    println("[PASS] PageRank benchmark")
    println("[PASS] Numerical equivalence")
    println("[PASS] Performance statistics")
    println("[PASS] JSON report export")

    println("\nGRAPH BENCHMARK : SUCCESS")
    println("=" * 65)

    gx.unpersist(blocking = true)

    verticesDF.unpersist(blocking = true)
    edgesDF.unpersist(blocking = true)

    summaryDF
  }
}