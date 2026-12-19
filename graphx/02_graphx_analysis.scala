import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel

object PedaliGraphXAnalysis {

  val VERTICES_PATH =
    "s3a://lake/gold/graph_input/vertices/"

  val EDGES_PATH =
    "s3a://lake/gold/graph_input/edges/"

  // ==============================================
  // 1. MINIO CONFIGURATION
  // ==============================================

  def configureMinio(sc: SparkContext): Unit = {

    val conf = sc.hadoopConfiguration

    conf.set(
      "fs.s3a.endpoint",
      "http://minio:9000"
    )

    conf.set(
      "fs.s3a.path.style.access",
      "true"
    )

    conf.set(
      "fs.s3a.connection.ssl.enabled",
      "false"
    )

    conf.set(
      "fs.s3a.impl",
      "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )

    val accessKey = sys.env.get("MINIO_ACCESS_KEY")
      .orElse(sys.env.get("MINIO_ROOT_USER"))
      .orElse(sys.env.get("AWS_ACCESS_KEY_ID"))

    val secretKey = sys.env.get("MINIO_SECRET_KEY")
      .orElse(sys.env.get("MINIO_ROOT_PASSWORD"))
      .orElse(sys.env.get("AWS_SECRET_ACCESS_KEY"))

    for {
      access <- accessKey
      secret <- secretKey
    } {
      conf.set("fs.s3a.access.key", access)

      conf.set("fs.s3a.secret.key", secret)

      conf.set(
        "fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
      )
    }

    println("=" * 65)
    println("PEDALI - MINIO CONFIGURATION")
    println("=" * 65)

    println("Endpoint : http://minio:9000")
    println("Path style access : true")
    println("Bucket : lake")

    println("MINIO CONFIGURATION : READY")
  }

  // ==============================================
  // 2. LOAD AND BUILD PEDALI GRAPH
  // ==============================================

  def loadGraph(
                 sc: SparkContext,
                 spark: SparkSession
               ): Graph[String, Long] = {

    sc.setLogLevel("WARN")

    configureMinio(sc)

    val startTime = System.nanoTime()

    val verticesDF =
      spark.read.parquet(VERTICES_PATH)

    val edgesDF =
      spark.read.parquet(EDGES_PATH)

    println("\n" + "=" * 65)
    println("PEDALI - GRAPH DATA LOADING")
    println("=" * 65)

    println("\nVERTICES SCHEMA")
    verticesDF.printSchema()

    verticesDF.show(5, false)

    println("\nEDGES SCHEMA")
    edgesDF.printSchema()

    edgesDF.show(5, false)

    val verticesCount = verticesDF.count()

    val edgesCount = edgesDF.count()

    println(s"Vertices : $verticesCount")
    println(s"Edges : $edgesCount")

    require(verticesCount == 400)
    require(edgesCount == 10791)

    println("GRAPH DATA LOADING : SUCCESS")

    // ==========================================
    // 3. DATA VALIDATION
    // ==========================================

    val duplicateVertices =
      verticesCount -
        verticesDF.select("vertex_id")
          .distinct().count()

    val duplicateStationIds =
      verticesCount -
        verticesDF.select("id")
          .distinct().count()

    val duplicateEdges =
      edgesCount -
        edgesDF.select("src_id", "dst_id")
          .distinct().count()

    val invalidVertices = verticesDF.filter(
      col("vertex_id").isNull ||
        col("id").isNull ||
        col("city").isNull
    ).count()

    val invalidEdges = edgesDF.filter(
      col("src_id").isNull ||
        col("dst_id").isNull ||
        col("trip_count").isNull ||
        col("trip_count") <= 0
    ).count()

    val sourceMapping = verticesDF.select(
      col("vertex_id").alias("src_id"),
      col("id").alias("src"),
      col("city")
    )

    val destinationMapping = verticesDF.select(
      col("vertex_id").alias("dst_id"),
      col("id").alias("dst"),
      col("city")
    )

    val orphanSources = edgesDF.join(
      sourceMapping,
      Seq("src_id", "src", "city"),
      "left_anti"
    ).count()

    val orphanDestinations = edgesDF.join(
      destinationMapping,
      Seq("dst_id", "dst", "city"),
      "left_anti"
    ).count()

    val selfLoops = edgesDF.filter(
      col("src_id") === col("dst_id")
    ).count()

    val totalWeight = edgesDF.agg(
      sum("trip_count").cast("long")
    ).first().getLong(0)

    println("\n" + "=" * 65)
    println("GRAPH INPUT VALIDATION")
    println("=" * 65)

    println(s"Duplicate vertices : $duplicateVertices")
    println(s"Duplicate station IDs : $duplicateStationIds")
    println(s"Duplicate edges : $duplicateEdges")
    println(s"Invalid vertices : $invalidVertices")
    println(s"Invalid edges : $invalidEdges")
    println(s"Orphan or mismatched sources : $orphanSources")
    println(s"Orphan or mismatched destinations : $orphanDestinations")
    println(s"Self loops : $selfLoops")
    println(s"Total edge weight : $totalWeight")

    require(duplicateVertices == 0)
    require(duplicateStationIds == 0)
    require(duplicateEdges == 0)
    require(invalidVertices == 0)
    require(invalidEdges == 0)
    require(orphanSources == 0)
    require(orphanDestinations == 0)
    require(selfLoops == 0)
    require(totalWeight == 14816L)

    println("GRAPH INPUT VALIDATION : SUCCESS")

    // ==========================================
    // 4. DATAFRAME TO RDD CONVERSION
    // ==========================================

    val verticesRDD: RDD[(VertexId, String)] =
      verticesDF.select(
        "vertex_id",
        "id"
      ).rdd.map { row =>

        (
          row.getAs[Long]("vertex_id"),
          row.getAs[String]("id")
        )
      }

    val edgesRDD: RDD[Edge[Long]] =
      edgesDF.select(
        "src_id",
        "dst_id",
        "trip_count"
      ).rdd.map { row =>

        Edge(
          row.getAs[Long]("src_id"),
          row.getAs[Long]("dst_id"),
          row.getAs[Long]("trip_count")
        )
      }

    println("\nVERTEX RDD SAMPLE")

    verticesRDD.take(5).foreach(println)

    println("\nEDGE RDD SAMPLE")

    edgesRDD.take(5).foreach(println)

    println("DATAFRAME TO RDD : SUCCESS")

    // ==========================================
    // 5. GRAPH CONSTRUCTION
    // ==========================================

    val graph: Graph[String, Long] = Graph(
      verticesRDD,
      edgesRDD,
      defaultVertexAttr = "UNKNOWN",
      edgeStorageLevel = StorageLevel.MEMORY_AND_DISK,
      vertexStorageLevel = StorageLevel.MEMORY_AND_DISK
    )

    val graphVertices = graph.vertices.count()

    val graphEdges = graph.edges.count()

    val graphWeight =
      graph.edges.map(_.attr)
        .fold(0L)(_ + _)

    val unknownVertices =
      graph.vertices.filter {
        case (_, station) =>
          station == "UNKNOWN"
      }.count()

    require(graphVertices == 400)
    require(graphEdges == 10791)
    require(graphWeight == 14816L)
    require(unknownVertices == 0)

    // ==========================================
    // 6. GRAPH TRIPLETS
    // ==========================================

    println("\nGRAPH TRIPLETS SAMPLE")

    graph.triplets.take(10).foreach { triplet =>

      println(
        s"${triplet.srcAttr} -> " +
          s"${triplet.dstAttr} : " +
          s"${triplet.attr} trips"
      )
    }

    // ==========================================
    // 7. FINAL REPORT
    // ==========================================

    val elapsedTime =
      (System.nanoTime() - startTime) / 1e9

    println("\n" + "=" * 65)
    println("PEDALI - GRAPHX BUILD REPORT")
    println("=" * 65)

    println(s"Vertices : $graphVertices")
    println(s"Edges : $graphEdges")
    println(s"Total edge weight : $graphWeight")
    println(s"Unknown vertices : $unknownVertices")

    println(
      s"Vertex partitions : ${graph.vertices.getNumPartitions}"
    )

    println(
      s"Edge partitions : ${graph.edges.getNumPartitions}"
    )

    println(f"Execution time : $elapsedTime%.3f s")

    println("\n[PASS] MinIO connection")
    println("[PASS] Parquet data loading")
    println("[PASS] Vertex validation")
    println("[PASS] Edge validation")
    println("[PASS] GraphFrames ID mapping")
    println("[PASS] DataFrame to RDD conversion")
    println("[PASS] GraphX construction")
    println("[PASS] Graph weight integrity")

    println("\nGRAPHX BUILD : SUCCESS")
    println("=" * 65)

    graph
  }
}