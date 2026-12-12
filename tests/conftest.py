"""Fixtures partagées.

Une seule SparkSession pour toute la suite :
- tests unitaires : Spark local pur (fonctions DataFrame -> DataFrame, sans Delta ni stockage) ;
- tests d'intégration Spark : la même session, avec Delta, si RUN_SPARK_INTEGRATION=1
  (positionné dans l'image Docker et la CI, où les jars Delta sont disponibles).
"""

from __future__ import annotations

import os

import pytest

from helpers import RAW_COLUMNS

SPARK_INTEGRATION = os.getenv("RUN_SPARK_INTEGRATION") == "1"


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    if SPARK_INTEGRATION:
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        if os.getenv("SPARK_IVY_DIR"):
            builder = builder.config("spark.jars.ivy", os.environ["SPARK_IVY_DIR"])
        session = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def delta_spark(spark):
    if not SPARK_INTEGRATION:
        pytest.skip("Tests Spark + Delta : lancer avec RUN_SPARK_INTEGRATION=1 (make test ou CI)")
    return spark


@pytest.fixture
def make_raw(spark):
    def _make(rows):
        return spark.createDataFrame(rows, schema=", ".join(f"{c} string" for c in RAW_COLUMNS))

    return _make


@pytest.fixture
def base_config(monkeypatch):
    monkeypatch.delenv("DATALAKE_LOCAL_ROOT", raising=False)
    from taxi_pipeline.config import load_config

    return load_config()


@pytest.fixture
def local_config(monkeypatch, tmp_path):
    """Configuration pointant vers un datalake sur disque local (tmp_path)."""
    monkeypatch.setenv("DATALAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    from taxi_pipeline.config import load_config

    return load_config()
