import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel

object PedaliGraphXSetup {

    def run(sc: SparkContext, spark: SparkSession): Unit = {

        sc.setLogLevel("WARN")

        // ==============================================
        // 1. ENVIRONMENT
        // ==============================================

        println("=" * 65)
        println("PEDALI - GRAPHX ENVIRONMENT")
        println("=" * 65)

        println(s"Spark version : ${spark.version}")

        println(
            s"Scala version : ${_root_.scala.util.Properties.versionNumberString}"
        )

        println(s"Java version : ${System.getProperty("java.version")}")
        println(s"Master : ${sc.master}")
        println(s"Application : ${sc.appName}")
        println(s"Application ID : ${sc.applicationId}")
        println(s"Parallelism : ${sc.defaultParallelism}")

        assert(sc.master == "spark://spark-master:7077")
        assert(spark.version == "3.5.9")

        println("GRAPHX ENVIRONMENT : SUCCESS")

        // ==============================================
        // 2. VERTICES
        // ==============================================

        val testVertices: RDD[(VertexId, String)] =
            sc.parallelize(
                Seq(
                    (1L, "Station A"),
                    (2L, "Station B"),
                    (3L, "Station C")
                ),
                4
            )

        // ==============================================
        // 3. EDGES
        // ==============================================

        val testEdges: RDD[Edge[Long]] =
            sc.parallelize(
                Seq(
                    Edge(1L, 2L, 100L),
                    Edge(2L, 3L, 50L),
                    Edge(1L, 3L, 30L)
                ),
                4
            )

        // ==============================================
        // 4. GRAPH CONSTRUCTION
        // ==============================================

        val testGraph: Graph[String, Long] = Graph(
            testVertices,
            testEdges,
            defaultVertexAttr = "UNKNOWN",
            edgeStorageLevel = StorageLevel.MEMORY_AND_DISK,
            vertexStorageLevel = StorageLevel.MEMORY_AND_DISK
        )

        val vertexCount = testGraph.vertices.count()
        val edgeCount = testGraph.edges.count()

        val totalWeight = testGraph.edges
          .map(_.attr)
          .fold(0L)(_ + _)

        println("\n" + "=" * 65)
        println("GRAPH CONSTRUCTION")
        println("=" * 65)

        println(s"Vertices : $vertexCount")
        println(s"Edges : $edgeCount")
        println(s"Total edge weight : $totalWeight")

        assert(vertexCount == 3)
        assert(edgeCount == 3)
        assert(totalWeight == 180L)

        println("GRAPH CONSTRUCTION : SUCCESS")

        // ==============================================
        // 5. GRAPH CONTENT
        // ==============================================

        println("\nVERTICES")

        testGraph.vertices
          .collect()
          .sortBy(_._1)
          .foreach(println)

        println("\nEDGES")

        testGraph.edges
          .collect()
          .foreach(println)

        println("\nTRIPLETS")

        testGraph.triplets.collect().foreach { triplet =>

            println(
                s"${triplet.srcAttr} -> " +
                  s"${triplet.dstAttr} : " +
                  s"${triplet.attr} trips"
            )
        }

        // ==============================================
        // 6. GRAPH DEGREES
        // ==============================================

        val testInDegrees = testGraph.inDegrees
          .collect()
          .toMap

        val testOutDegrees = testGraph.outDegrees
          .collect()
          .toMap

        val testDegrees = testGraph.degrees
          .collect()
          .toMap

        println("\n" + "=" * 65)
        println("GRAPH DEGREES")
        println("=" * 65)

        println(
            f"${"Station"}%-12s " +
              f"${"InDegree"}%-12s " +
              f"${"OutDegree"}%-12s " +
              f"${"Degree"}%-12s"
        )

        for (id <- Seq(1L, 2L, 3L)) {

            val in = testInDegrees.getOrElse(id, 0)
            val out = testOutDegrees.getOrElse(id, 0)
            val total = testDegrees.getOrElse(id, 0)

            println(
                f"$id%-12d $in%-12d " +
                  f"$out%-12d $total%-12d"
            )

            assert(total == in + out)
        }

        assert(testInDegrees.values.sum == 3)
        assert(testOutDegrees.values.sum == 3)
        assert(testDegrees.values.sum == 6)

        assert(testInDegrees.getOrElse(1L, 0) == 0)
        assert(testInDegrees(2L) == 1)
        assert(testInDegrees(3L) == 2)

        assert(testOutDegrees(1L) == 2)
        assert(testOutDegrees(2L) == 1)
        assert(testOutDegrees.getOrElse(3L, 0) == 0)

        println("GRAPH DEGREES : SUCCESS")

        // ==============================================
        // 7. DISTRIBUTED EXECUTION
        // ==============================================

        val executionHosts: Array[String] =
            sc.parallelize(1 to 40, 4)
              .mapPartitions { partition =>

                  partition.foreach(_ => ())

                  Iterator(
                      java.net.InetAddress
                        .getLocalHost
                        .getHostName
                  )
              }
              .distinct()
              .collect()

        println("\nEXECUTION HOSTS")

        executionHosts.sorted.foreach(println)

        assert(executionHosts.nonEmpty)

        if (executionHosts.length >= 2) {

            println("MULTI-WORKER EXECUTION : SUCCESS")

        } else {

            println(
                "WARNING: Only one execution host observed"
            )
        }

        // ==============================================
        // 8. RELEASE TEST GRAPH
        // ==============================================

        testGraph.unpersist(blocking = true)

        // ==============================================
        // 9. FINAL REPORT
        // ==============================================

        println("\n" + "=" * 65)
        println("PEDALI - GRAPHX SETUP REPORT")
        println("=" * 65)

        println(s"Vertices : $vertexCount")
        println(s"Edges : $edgeCount")
        println(s"Total edge weight : $totalWeight")
        println(s"Execution hosts : ${executionHosts.length}")

        println("\n[PASS] Scala environment")
        println("[PASS] Spark cluster connection")
        println("[PASS] GraphX library")
        println("[PASS] Graph construction")
        println("[PASS] Weighted edges")
        println("[PASS] Degree validation")
        println("[PASS] Distributed Spark job")

        println("\nGRAPHX SETUP : SUCCESS")
        println("=" * 65)
    }
}