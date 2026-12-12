"""Session Spark commune : Iceberg (catalogue JDBC sur Postgres) + S3A vers le S3 Onyxia."""
import os
import time
from contextlib import contextmanager
from datetime import datetime

from pyspark.sql import SparkSession

BUCKET = os.environ["BUCKET"]
PREFIX = os.environ.get("PREFIX", "bigdata_project")
RAW_PATH = f"s3a://{BUCKET}/{os.environ['RAW_KEY']}"
WAREHOUSE = os.environ["WAREHOUSE"]
ICEBERG_VERSION = "1.12.0"

PACKAGES = ",".join([
    f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{ICEBERG_VERSION}",
    "org.postgresql:postgresql:42.7.4",
])


def banner(title):
    print("=" * 66)
    print(f"== {title}")
    print(f"== {datetime.now():%Y-%m-%d %H:%M:%S} UTC | namespace={os.environ.get('KUBERNETES_NAMESPACE')}"
          f" | pod={os.environ.get('HOSTNAME')}")
    print("=" * 66, flush=True)


def get_spark(app):
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    if not endpoint.startswith("http"):
        endpoint = "https://" + endpoint
    spark = (
        SparkSession.builder.appName(app)
        # le quota du namespace (4 CPU / 4 Gi) ne laisse pas de place a des executors :
        # Spark tourne en mode local dans le pod, sur 2 coeurs.
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", "1g")
        .config("spark.dynamicAllocation.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        # catalogue Iceberg "lake" : metadonnees dans Postgres, fichiers sur S3
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config("spark.sql.catalog.lake.uri", "jdbc:postgresql://iceberg-pg:5432/iceberg")
        .config("spark.sql.catalog.lake.jdbc.user", "iceberg")
        .config("spark.sql.catalog.lake.jdbc.password", os.environ["PG_PASSWORD"])
        .config("spark.sql.catalog.lake.warehouse", WAREHOUSE)
        # acces S3 (SeaweedFS) avec les identifiants temporaires STS
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


@contextmanager
def timed(label):
    t0 = time.perf_counter()
    yield
    print(f"[temps] {label} : {time.perf_counter() - t0:.2f} s", flush=True)
