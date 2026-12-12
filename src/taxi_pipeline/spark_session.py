"""Création de la SparkSession : Spark local + Delta Lake + accès S3A vers MinIO."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from taxi_pipeline.config import PipelineConfig

# hadoop-aws doit correspondre à la version Hadoop embarquée par PySpark 3.5 (3.3.4)
EXTRA_PACKAGES = ["org.apache.hadoop:hadoop-aws:3.3.4"]


def _base_builder(app_name: str, master: str) -> SparkSession.Builder:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Les horodatages Chicago sont en heure locale "flottante" : on évite toute conversion implicite
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    ivy_dir = os.getenv("SPARK_IVY_DIR")
    if ivy_dir:  # cache des jars pré-téléchargés dans l'image Docker
        builder = builder.config("spark.jars.ivy", ivy_dir)
    return builder


def build_spark(app_name: str, cfg: PipelineConfig) -> SparkSession:
    from delta import configure_spark_with_delta_pip

    spark_cfg = cfg.spark
    storage = cfg.storage
    builder = (
        _base_builder(app_name, spark_cfg.get("master", "local[*]"))
        .config("spark.driver.memory", spark_cfg.get("driver_memory", "2g"))
        .config("spark.sql.shuffle.partitions", str(spark_cfg.get("shuffle_partitions", 16)))
    )
    for key, value in spark_cfg.get("extra_conf", {}).items():
        builder = builder.config(key, str(value))
    packages: list[str] = []
    if not storage.local_root:  # accès S3A vers MinIO (inutile quand le datalake est sur disque local)
        packages = EXTRA_PACKAGES
        builder = (
            builder.config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.endpoint", storage.endpoint_url)
            .config("spark.hadoop.fs.s3a.access.key", storage.access_key)
            .config("spark.hadoop.fs.s3a.secret.key", storage.secret_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(storage.endpoint_url.startswith("https")).lower())
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        )
    spark = configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def warmup() -> None:
    """Télécharge les jars Delta + hadoop-aws au build de l'image (évite un téléchargement à chaque run)."""
    from delta import configure_spark_with_delta_pip

    builder = _base_builder("warmup", "local[1]")
    spark = configure_spark_with_delta_pip(builder, extra_packages=EXTRA_PACKAGES).getOrCreate()
    spark.range(1).count()
    spark.stop()


if __name__ == "__main__" and "--warmup" in sys.argv:
    warmup()
