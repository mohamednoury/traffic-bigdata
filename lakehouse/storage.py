"""Configuration commune à l'écriture et à la consultation des tables."""
import os

from pyspark.sql import SparkSession

ROOT = os.getenv("LAKE_ROOT", "s3a://trafic").rstrip("/")
SILVER = ROOT + "/silver/mesures"
GOLD = ROOT + "/gold/congestion"


def session():
    options = {
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.sql.extensions": "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "2",
        "spark.ui.enabled": "false",
    }
    if ROOT.startswith("s3a://"):
        options.update({
            "spark.hadoop.fs.s3a.endpoint": os.getenv("S3_ENDPOINT", "http://minio:9000"),
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
            "spark.hadoop.fs.s3a.access.key": os.environ["AWS_ACCESS_KEY_ID"],
            "spark.hadoop.fs.s3a.secret.key": os.environ["AWS_SECRET_ACCESS_KEY"],
        })
    builder = SparkSession.builder.appName("ISSE-06").master("local[2]")
    for key, value in options.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def upsert(rows, path, name, partition):
    """Une clé déjà connue est remplacée par sa version la plus récente."""
    options = {
        "hoodie.table.name": name,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "record_id",
        "hoodie.datasource.write.partitionpath.field": partition,
        "hoodie.datasource.write.precombine.field": "batch_id",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2",
        "hoodie.metadata.enable": "false",
        "hoodie.embed.timeline.server": "false",
    }
    rows.write.format("hudi").options(**options).mode("append").save(path)
