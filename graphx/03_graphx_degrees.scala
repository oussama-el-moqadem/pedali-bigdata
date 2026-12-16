import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

object PedaliGraphXDegrees {

  def run(
           graph: Graph[String, Long],
           spark: SparkSession
         ): DataFrame = {

    val sc = spark.sparkContext

    import spark.implicits._

    sc.setLogLevel("WARN")

    val startTime = System.nanoTime()

    // ==============================================
    // 1. CLASSICAL DEGREES
    // ==============================================

    val inDegrees = graph.inDegrees

    val outDegrees = graph.outDegrees

    val degrees = graph.degrees

    println("=" * 65)
    println("PEDALI - GRAPHX DEGREE ANALYTICS")
    println("=" * 65)

    println("\nCLASSICAL DEGREES")

    val classicalDegrees = graph.vertices
      .leftJoin(inDegrees) {
        (_, station, value) =>
          (station, value.getOrElse(0))
      }
      .leftJoin(outDegrees) {
        (_, previous, value) =>
          (
            previous._1,
            previous._2,
            value.getOrElse(0)
          )
      }
      .leftJoin(degrees) {
        (_, previous, value) =>
          (
            previous._1,
            previous._2,
            previous._3,
            value.getOrElse(0)
          )
      }

    // ==============================================
    // 2. WEIGHTED DEGREES
    // ==============================================

    // First value  : arrivals
    // Second value : departures

    val weightedDegrees =
      graph.aggregateMessages[(Long, Long)](

        context => {

          context.sendToSrc(
            (0L, context.attr)
          )

          context.sendToDst(
            (context.attr, 0L)
          )
        },

        (a, b) => (
          a._1 + b._1,
          a._2 + b._2
        ),

        TripletFields.EdgeOnly
      )

    // ==============================================
    // 3. COMBINE ALL METRICS
    // ==============================================

    val stationMetricsRDD =
      classicalDegrees.leftJoin(weightedDegrees) {

        (_, classical, weighted) =>

          val (station, in, out, degree) =
            classical

          val (arrivals, departures) =
            weighted.getOrElse((0L, 0L))

          (
            station,
            in,
            out,
            degree,
            arrivals,
            departures,
            arrivals - departures
          )
      }

    // ==============================================
    // 4. CONVERT RESULTS TO DATAFRAME
    // ==============================================

    val metricsDF = stationMetricsRDD.map {

      case (vertexId, metrics) =>

        (
          vertexId,
          metrics._1,
          metrics._2,
          metrics._3,
          metrics._4,
          metrics._5,
          metrics._6,
          metrics._7
        )

    }.toDF(
      "vertex_id",
      "id",
      "inDegree",
      "outDegree",
      "degree",
      "arrivals",
      "departures",
      "net_balance"
    ).persist(StorageLevel.MEMORY_AND_DISK)

    val stationCount = metricsDF.count()

    val elapsedTime =
      (System.nanoTime() - startTime) / 1e9

    metricsDF.orderBy("vertex_id")
      .show(15, false)

    require(stationCount == 400)

    // ==============================================
    // 5. CLASSICAL DEGREE VALIDATION
    // ==============================================

    val totals = metricsDF.agg(

      sum("inDegree").alias("total_in"),

      sum("outDegree").alias("total_out"),

      sum("degree").alias("total_degree"),

      sum("arrivals").alias("total_arrivals"),

      sum("departures").alias("total_departures"),

      sum("net_balance").alias("global_balance")

    ).first()

    val totalIn =
      totals.getAs[Long]("total_in")

    val totalOut =
      totals.getAs[Long]("total_out")

    val totalDegree =
      totals.getAs[Long]("total_degree")

    val invalidDegrees = metricsDF.filter(

      col("degree") =!=
        (col("inDegree") + col("outDegree"))

    ).count()

    println("\n" + "=" * 65)
    println("CLASSICAL DEGREE VALIDATION")
    println("=" * 65)

    println(s"Stations : $stationCount")
    println(s"Total InDegree : $totalIn")
    println(s"Total OutDegree : $totalOut")
    println(s"Total Degree : $totalDegree")
    println(s"Invalid degrees : $invalidDegrees")

    require(totalIn == 10791L)
    require(totalOut == 10791L)
    require(totalDegree == 21582L)
    require(invalidDegrees == 0)

    println("CLASSICAL DEGREES : SUCCESS")

    // ==============================================
    // 6. WEIGHTED DEGREE VALIDATION
    // ==============================================

    val totalArrivals =
      totals.getAs[Long]("total_arrivals")

    val totalDepartures =
      totals.getAs[Long]("total_departures")

    val globalBalance =
      totals.getAs[Long]("global_balance")

    println("\n" + "=" * 65)
    println("WEIGHTED DEGREE VALIDATION")
    println("=" * 65)

    println(s"Total arrivals : $totalArrivals")
    println(s"Total departures : $totalDepartures")

    println(
      s"Total weighted degree : " +
        s"${totalArrivals + totalDepartures}"
    )

    println(s"Global balance : $globalBalance")

    require(totalArrivals == 14816L)
    require(totalDepartures == 14816L)
    require(globalBalance == 0L)

    println("WEIGHTED DEGREES : SUCCESS")

    // ==============================================
    // 7. TOP STATIONS
    // ==============================================

    println("\nTOP 10 IN-DEGREE STATIONS")

    metricsDF.orderBy(
      desc("inDegree"), asc("id")
    ).show(10, false)

    println("\nTOP 10 OUT-DEGREE STATIONS")

    metricsDF.orderBy(
      desc("outDegree"), asc("id")
    ).show(10, false)

    println("\nTOP 10 DEPARTURE STATIONS")

    metricsDF.orderBy(
      desc("departures"), asc("id")
    ).show(10, false)

    println("\nTOP 10 ARRIVAL STATIONS")

    metricsDF.orderBy(
      desc("arrivals"), asc("id")
    ).show(10, false)

    // ==============================================
    // 8. STATION BALANCE
    // ==============================================

    val deficitCount = metricsDF.filter(
      col("net_balance") < 0
    ).count()

    val surplusCount = metricsDF.filter(
      col("net_balance") > 0
    ).count()

    val balancedCount = metricsDF.filter(
      col("net_balance") === 0
    ).count()

    println("\n" + "=" * 65)
    println("STATION BALANCE ANALYSIS")
    println("=" * 65)

    println(s"Deficit stations : $deficitCount")
    println(s"Surplus stations : $surplusCount")
    println(s"Balanced stations : $balancedCount")

    require(deficitCount == 160)
    require(surplusCount == 222)
    require(balancedCount == 18)

    require(
      deficitCount +
        surplusCount +
        balancedCount == stationCount
    )

    println("\nTOP 10 DEFICIT STATIONS")

    metricsDF.orderBy(
      asc("net_balance"), asc("id")
    ).show(10, false)

    println("\nTOP 10 SURPLUS STATIONS")

    metricsDF.orderBy(
      desc("net_balance"), asc("id")
    ).show(10, false)

    println("STATION BALANCE : SUCCESS")

    // ==============================================
    // 9. HAY HASSANI BUSINESS SCENARIO
    // ==============================================

    val hayHassani = metricsDF.filter(
      col("id") === "S-CAS-002"
    )

    println("\n" + "=" * 65)
    println("HAY HASSANI DEFICIT SCENARIO")
    println("=" * 65)

    hayHassani.show(false)

    require(hayHassani.count() == 1)

    val station = hayHassani.first()

    require(station.getAs[Int]("inDegree") == 0)
    require(station.getAs[Int]("outDegree") == 99)

    require(station.getAs[Long]("arrivals") == 0L)

    require(
      station.getAs[Long]("departures") == 833L
    )

    require(
      station.getAs[Long]("net_balance") == -833L
    )

    println("HAY HASSANI SCENARIO : SUCCESS")

    // ==============================================
    // 10. FINAL REPORT
    // ==============================================

    println("\n" + "=" * 65)
    println("PEDALI - GRAPHX DEGREES REPORT")
    println("=" * 65)

    println(s"Stations : $stationCount")
    println(s"Total InDegree : $totalIn")
    println(s"Total OutDegree : $totalOut")
    println(s"Total Degree : $totalDegree")

    println(s"Total arrivals : $totalArrivals")
    println(s"Total departures : $totalDepartures")
    println(s"Global balance : $globalBalance")

    println(s"Deficit stations : $deficitCount")
    println(s"Surplus stations : $surplusCount")
    println(s"Balanced stations : $balancedCount")

    println(
      f"Computation time : $elapsedTime%.3f s"
    )

    println("\n[PASS] Classical degrees")
    println("[PASS] Weighted degrees")
    println("[PASS] Degree integrity")
    println("[PASS] Global balance conservation")
    println("[PASS] Station balance")
    println("[PASS] Hay Hassani scenario")

    println("\nGRAPHX DEGREES : SUCCESS")
    println("=" * 65)

    metricsDF
  }
}