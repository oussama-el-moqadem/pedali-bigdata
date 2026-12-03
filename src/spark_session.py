
import os

from pyspark.sql import SparkSession


# ==========================================
# DEPENDENCIES
# ==========================================

SPARK_VERSION = os.getenv(
    "SPARK_VERSION", "3.5.9"
)

HADOOP_VERSION = os.getenv(
    "HADOOP_VERSION", "3.3.4"
)

DELTA_VERSION = os.getenv(
    "DELTA_VERSION", "3.3.2"
)

GRAPHFRAMES_VERSION = os.getenv(
    "GRAPHFRAMES_VERSION", "0.12.3"
)

PACKAGES = [
    (
        "org.apache.spark:"
        f"spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"
    ),
    (
        "org.apache.hadoop:"
        f"hadoop-aws:{HADOOP_VERSION}"
    ),
    (
        "io.delta:"
        f"delta-spark_2.12:{DELTA_VERSION}"
    ),
    (
        "io.graphframes:"
        f"graphframes-spark3_2.12:{GRAPHFRAMES_VERSION}"
    )
]


# ==========================================
# SPARK SESSION
# ==========================================

def create_spark_session(
        app_name="Pedali-BigData"
):

    spark = (
        SparkSession.builder

        # Application
        .appName(app_name)
        .master(
            os.getenv(
                "SPARK_MASTER_URL",
                "spark://spark-master:7077"
            )
        )

        # Driver
        .config(
            "spark.driver.host",
            "jupyter"
        )
        .config(
            "spark.driver.bindAddress",
            "0.0.0.0"
        )

        # Executors
        .config(
            "spark.executor.memory",
            os.getenv(
                "SPARK_EXECUTOR_MEMORY", "768m"
            )
        )
        .config(
            "spark.executor.cores",
            os.getenv(
                "SPARK_EXECUTOR_CORES", "2"
            )
        )
        .config(
            "spark.cores.max",
            os.getenv("SPARK_CORES_MAX", "4")
        )

        # Python
        .config(
            "spark.pyspark.python", "python3"
        )

        # Spark UI
        .config("spark.ui.port", "4040")

        # Maven dependencies
        .config(
            "spark.jars.packages",
            ",".join(PACKAGES)
        )
        .config(
            "spark.jars.repositories",
            "https://repo.maven.apache.org/maven2"
        )
        .config(
            "spark.jars.ivy",
            "/home/pedali/.ivy2"
        )

        # Performance
        .config(
            "spark.sql.shuffle.partitions", "4"
        )
        .config(
            "spark.default.parallelism", "4"
        )
        .config(
            "spark.sql.session.timeZone", "UTC"
        )

        # MinIO / S3A
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            os.getenv(
                "MINIO_ENDPOINT",
                "http://minio:9000"
            )
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.environ["MINIO_ROOT_USER"]
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.environ["MINIO_ROOT_PASSWORD"]
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false"
        )
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )

        # Delta Lake
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark
